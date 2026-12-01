use super::*;
use arrow_array::{ArrayRef, Int64Array, StringArray, UInt64Array};

/// Rows `ids` with `x = i`, but `-1` at `changed`; with `_rowaddr` in file 1 when `stored`.
fn rows(ids: std::ops::Range<usize>, changed: Option<usize>, stored: bool) -> RecordBatch {
    let names: Vec<String> = ids.clone().map(|i| format!("r{i}")).collect();
    let x: Vec<i64> = ids.clone().map(|i| if Some(i) == changed { -1 } else { i as i64 }).collect();
    let (id, x): (ArrayRef, ArrayRef) = (Arc::new(StringArray::from(names)), Arc::new(Int64Array::from(x)));
    let addr: ArrayRef = Arc::new(UInt64Array::from(ids.map(|i| (1 << 32) | i as u64).collect::<Vec<_>>()));
    let columns = [("_id", id), ("x", x)].into_iter().chain(stored.then_some(("_rowaddr", addr)));
    RecordBatch::try_from_iter(columns).unwrap()
}

/// Syncs a 12-row table to the literal of `n` rows (`changed` differing) sent in frames of 5:
/// each frame's written rows and first index, and the addresses deleted.
async fn sync(n: usize, changed: Option<usize>) -> (Vec<(usize, i64)>, Option<Vec<u32>>, usize) {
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
    let (written, deleted, held) = sync(6, Some(2)).await;
    assert_eq!(written, [(3, 0), (1, 3)], "from row 2, each frame is written as it comes");
    assert_eq!(held, 4, "rows 2..6 of the table are held, for the re-insert");
    assert_eq!(deleted.unwrap(), (2..12).collect::<Vec<_>>(), "the rest are only addresses");
    assert_eq!(sync(12, None).await, (vec![], None, 0), "unchanged: no version, nothing held");
    let (written, deleted, held) = sync(14, None).await;
    assert_eq!((written, deleted.unwrap().len(), held), (vec![(2, 0)], 0, 0), "a longer literal appends");
    let (written, deleted, _) = sync(0, None).await;
    assert_eq!((written, deleted.unwrap().len()), (vec![], 12), "an empty literal deletes every row");
}
