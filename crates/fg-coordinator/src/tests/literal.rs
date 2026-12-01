use super::*;
use crate::edits::Ctx;
use arrow_array::{ArrayRef, Int64Array, StringArray, UInt64Array};

/// Rows `ids` with `x = i`, but `-1` at `changed`; with `_pos` and `_rowaddr` (file 1) when `stored`.
fn rows(ids: std::ops::Range<usize>, changed: Option<usize>, stored: bool) -> RecordBatch {
    let names: Vec<String> = ids.clone().map(|i| format!("r{i}")).collect();
    let x: Vec<i64> = ids.clone().map(|i| if Some(i) == changed { -1 } else { i as i64 }).collect();
    let (id, x): (ArrayRef, ArrayRef) = (Arc::new(StringArray::from(names)), Arc::new(Int64Array::from(x)));
    let pos: Vec<Pos> = ids.clone().map(|i| Pos(vec![0, i as i64])).collect();
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&pos));
    let addr: ArrayRef = Arc::new(UInt64Array::from(ids.map(|i| (1 << 32) | i as u64).collect::<Vec<_>>()));
    let stored = stored.then_some([("_pos", pos), ("_rowaddr", addr)]).into_iter().flatten();
    let columns = [("_id", id), ("x", x)].into_iter().chain(stored);
    RecordBatch::try_from_iter(columns).unwrap()
}

/// Syncs a 12-row table to the literal of `n` rows (`changed` differing) sent in frames of 5:
/// each frame's written rows and first index, and the addresses deleted.
async fn frames_of(n: usize, changed: Option<usize>) -> (Vec<(usize, i64)>, Option<Vec<u32>>, usize) {
    let table = futures::stream::iter([0..4, 4..8, 8..12].map(|r| Ok(rows(r, None, true))));
    let mut s = Sync::new(Some(table.boxed()));
    let mut written = vec![];
    for from in (0..n).step_by(5) {
        if let Some((tail, first)) = s.frame(&rows(from..(from + 5).min(n), changed, false)).await.unwrap() {
            written.push((tail.num_rows(), first));
        }
    }
    let held = s.held.iter().map(RecordBatch::num_rows).sum();
    let deleted = s.finish().await.unwrap().map(|d| d.iter().map(|a| a.offset()).collect());
    (written, deleted, held)
}

#[tokio::test]
async fn literal_sync_streams_its_frames_against_the_table() {
    // R1-6: a define held its whole literal, so p.table over 64 MiB was refused.
    let (written, deleted, held) = frames_of(6, Some(2)).await;
    assert_eq!(written, [(3, 0), (1, 3)], "from row 2, each frame is written as it comes");
    assert_eq!(held, 4, "rows 2..6 of the table are held, for the re-insert");
    assert_eq!(deleted.unwrap(), (2..12).collect::<Vec<_>>(), "the rest are only addresses");
    assert_eq!(frames_of(12, None).await, (vec![], None, 0), "unchanged: no version, nothing held");
    let (written, deleted, held) = frames_of(14, None).await;
    assert_eq!((written, deleted.unwrap().len(), held), (vec![(2, 0)], 0, 0), "a longer literal appends");
    let (written, deleted, _) = frames_of(0, None).await;
    assert_eq!((written, deleted.unwrap().len()), (vec![], 12), "an empty literal deletes every row");
}

#[tokio::test]
async fn a_literal_repeating_an_id_in_its_last_frame_is_refused() {
    // A define held every _id of its literal to find a repeat; now nothing holds them.
    let (c, _store) = crate::leases::tests::coordinator().await;
    let cx = Ctx { store: &c.0.store, catalog: &c.0.catalog, blocks: &c.0.blocks };
    let frames =
        |fs: Vec<RecordBatch>| -> Frames<'static> { Box::pin(futures::stream::iter(fs.into_iter().map(Ok))) };
    let head = async |name: &str| {
        let Some(t) = c.0.catalog.table_id(name).await.unwrap() else { return (None, 0) };
        let head = c.0.catalog.head(t).await.unwrap();
        (head, c.0.catalog.files(t, head.unwrap_or(0)).await.unwrap().len())
    };
    // r0's fragment is written by the sixth frame: its key-map run answers.
    let mut new: Vec<_> = (0..5).map(|i| rows(2 * i..2 * i + 2, None, false)).collect();
    new.push(rows(0..1, None, false));
    let refused = super::sync(&cx, "new", frames(new)).await;
    assert!(matches!(&refused, Err(Error::Invalid(e)) if e.contains("\"r0\"")), "{refused:?}");
    assert_eq!(head("new").await, (None, 0), "nothing is committed");
    assert_eq!(c.0.catalog.table_id("new").await.unwrap(), None, "nor is the new table made");
    // A stored table: rows before the first difference stay, so repeating one is refused too.
    super::sync(&cx, "kept", frames(vec![rows(0..10, None, false)])).await.unwrap();
    let before = head("kept").await;
    let literal = vec![rows(0..5, None, false), rows(5..10, Some(7), false), rows(2..3, None, false)];
    let refused = super::sync(&cx, "kept", frames(literal)).await;
    assert!(matches!(&refused, Err(Error::Invalid(e)) if e.contains("\"r2\"")), "{refused:?}");
    assert_eq!(head("kept").await, before, "no version");
    let moved = vec![rows(0..7, None, false), rows(8..10, None, false), rows(7..8, None, false)];
    assert!(super::sync(&cx, "kept", frames(moved)).await.unwrap(), "a row moved later is no repeat");
    // A redefinition retypes: x as text is the literal, not an append into an int column.
    let (id, x) = (rows(0..10, None, false).column(0).clone(), (0..10).map(|i| i.to_string()));
    let text =
        RecordBatch::try_from_iter([("_id", id), ("x", Arc::new(StringArray::from_iter_values(x)) as _)]);
    super::sync(&cx, "kept", frames(vec![text.unwrap()])).await.unwrap();
    let kept = c.0.catalog.table_id("kept").await.unwrap().unwrap();
    let stored = fg_store::schema::fragment_schema(cx.store, cx.catalog, kept).await.unwrap().unwrap();
    assert_eq!(stored.field_with_name("x").unwrap().data_type(), &arrow_schema::DataType::Utf8);
}

#[test]
fn one_row_over_the_frame_cap_passes_and_more_are_refused() {
    // A frame cannot hold less than one row: a 64 MiB value was refused at any frame size.
    let row = |n: usize| -> RecordBatch {
        let big: ArrayRef =
            Arc::new(arrow_array::BinaryArray::from_iter_values((0..n).map(|_| vec![0u8; 40 << 20])));
        RecordBatch::try_from_iter([("x", big)]).unwrap()
    };
    assert!(super::fits(row(1)).is_ok(), "one 40 MiB row is a frame of its own");
    let refused = super::fits(row(2));
    assert!(matches!(&refused, Err(Error::Invalid(e)) if e.contains("64 MiB")), "{refused:?}");
}
