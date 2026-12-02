use super::*;
use crate::catalog::Catalog;
use crate::catalog::RoundRecord;
use crate::commit::{commit, commit_with};
use crate::tables::{Change, write_fragment};
use arrow_array::{ArrayRef, Int64Array, StringArray};
use fg_model::ids::Pos;
use fg_testkit::TempStore;
use std::sync::Arc;

fn run(offsets: Vec<u32>, keys: &[u8], values: Vec<i64>) -> CellRun {
    let (fragment, column, op_key, recipe) = (FileId(16), "y".into(), Key([7; 16]), Key([8; 16]));
    let keys = keys.iter().map(|k| Key([*k; 16])).collect();
    let (failed, values) = (vec![], Arc::new(Int64Array::from(values)));
    CellRun {
        fragment,
        column,
        op_key,
        recipe,
        offsets,
        keys,
        failed,
        values,
        value_meta: Default::default(),
    }
}

#[tokio::test]
async fn compaction_folds_live_rows_and_newest_cells() -> Result<()> {
    let s = TempStore::default();
    let (store, path) = (Store::new(Arc::new(s.faults.clone()), &s.url)?, s.dir.path().join("c.sqlite"));
    let catalog = Catalog::open(path.to_str().unwrap()).await?;
    let t = catalog.create_table("t").await?;
    let ids: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&[Pos(vec![1]), Pos(vec![2]), Pos(vec![3])]));
    let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos)])?;
    let change = |files, deletes| [Change { table: t, files, deletes, job: None }];
    let fragment = write_fragment(&store, t, FileId(16), &rows).await?;
    commit(&store, &catalog, &change(vec![fragment], vec![])).await?;
    catalog.set_recipe(t, "y", Key([7; 16]), &Default::default()).await?;
    let older = cellrun_io::write(&store, t, FileId(17), &run(vec![0, 2], &[1, 3], vec![10, 30])).await?;
    let newer = cellrun_io::write(&store, t, FileId(18), &run(vec![0], &[4], vec![11])).await?;
    commit(&store, &catalog, &change(vec![older, newer], vec![RowAddr::new(FileId(16), 1)])).await?;
    let head = catalog.head_row(t).await?.unwrap();
    let files = catalog.files(t, head.version).await?;
    let done = compact(&store, t, head.lance, &files, 100..110, &["_id".into(), "y".into()]).await?;
    assert_eq!(done.replaced, [FileId(16), FileId(17), FileId(18)]);
    let runs = done.written[0].extra.len();
    assert_eq!(runs, 2, "the table's index= columns get index runs, a computed one from its cells");
    let ids: Vec<(u64, u64)> = done.written.iter().map(|f| (f.id.0, f.fragment().0)).collect();
    assert_eq!(ids, [(100, 100), (101, 100)], "one fragment, one folded run on it");
    let probed = crate::keymap::probe(&store, &[&done.written[1]], &[Key([4; 16]), Key([3; 16])]).await?;
    assert!(probed.iter().all(|l| l.is_some()), "cache entries move with their cells");
    let record =
        RoundRecord { retired: done.replaced.iter().map(|f| (t, *f)).collect(), ..Default::default() };
    commit_with(&store, &catalog, &change(done.written, vec![]), record).await?;
    let head = catalog.head_row(t).await?.unwrap();
    let live: Vec<u64> = catalog.files(t, head.version).await?.iter().map(|f| f.id.0).collect();
    assert_eq!(live, [100, 101], "the swap retires the replaced files");
    let rows = crate::sql::query(&store, &catalog, "SELECT concat(_id, ':', y) FROM t ORDER BY _pos").await?;
    let rows: Vec<_> = rows[0].column(0).as_string::<i32>().iter().flatten().collect();
    assert_eq!(rows, ["a:11", "c:30"], "live rows, the newest cell of each");
    assert!(!worth(&files) && worth(&vec![files[1].clone(); FOLD + 1]));
    Ok(())
}

#[test]
fn compaction_plan_folds_runs_and_sizes_fragments() {
    let file = |id: u64, fragment: u64, rows: u64, size: u64, column: Option<&str>| File {
        table_id: fg_model::ids::TableId(1),
        id: FileId(id),
        fragment: FileId(fragment),
        column_name: column.map(String::from),
        op_key: None,
        value_type: None,
        version: 1,
        rows,
        tail_start: 0,
        tail_end: 0,
        size,
        retired: None,
        extra: "[]".into(),
        span: String::new(),
    };
    let ids = |groups: Vec<Vec<FileId>>| -> Vec<Vec<u64>> {
        groups.iter().map(|g| g.iter().map(|f| f.0).collect()).collect()
    };
    // Three fragments of 1M rows: two fill a 2M target; the third alone is not worth rewriting.
    let mut files: Vec<File> = (1..=3).map(|i| file(i, i, 1_000_000, 1 << 20, None)).collect();
    assert_eq!(ids(plan(&files, 0)), [vec![1, 2]]);
    assert_eq!(ids(plan(&files, 300_000)), [vec![1, 2, 3]], "past 200 kB of manifest the target is 4M");
    // A fragment with more than 8 runs on a column is folded alone.
    files.extend((10..=18).map(|i| file(i, 3, 1_000_000, 1 << 10, Some("y"))));
    assert_eq!(ids(plan(&files, 0)), [vec![1, 2], vec![3]]);
    // A group stays under the 256 MiB estimate of its files.
    let big: Vec<File> = (1..=4).map(|i| file(i, i, 1000, 100 << 20, None)).collect();
    assert_eq!(ids(plan(&big, 0)), [vec![1, 2], vec![3, 4]]);
    // Size tiers: eight new 10k-row fragments compact without the 80k-row one before them.
    let mut tiered = vec![file(1, 1, 80_000, 1 << 20, None)];
    tiered.extend((2..=9).map(|i| file(i, i, 10_000, 1 << 17, None)));
    assert_eq!(ids(plan(&tiered, 0)), [(2..=9).collect::<Vec<u64>>()]);
}

#[tokio::test]
async fn a_compaction_keeps_deletes_made_after_it_read() -> Result<()> {
    let s = TempStore::default();
    let (store, path) = (Store::new(Arc::new(s.faults.clone()), &s.url)?, s.dir.path().join("c.sqlite"));
    let catalog = Catalog::open(path.to_str().unwrap()).await?;
    let t = catalog.create_table("t").await?;
    let ids: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c", "d"]));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&(1..5).map(|i| Pos(vec![i])).collect::<Vec<_>>()));
    let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos)])?;
    let change = |files, deletes| [Change { table: t, files, deletes, job: None }];
    commit(&store, &catalog, &change(vec![write_fragment(&store, t, FileId(16), &rows).await?], vec![]))
        .await?;
    commit(&store, &catalog, &change(vec![], vec![RowAddr::new(FileId(16), 0)])).await?; // a, before the read
    let head = catalog.head_row(t).await?.unwrap();
    let done = compact(&store, t, head.lance, &catalog.files(t, head.version).await?, 100..110, &[]).await?;
    // An edit voids c after the compaction read: the rewrite must not bring it back.
    commit(&store, &catalog, &change(vec![], vec![RowAddr::new(FileId(16), 2)])).await?;
    let moves = moved(&store, t, head.lance, &done.replaced, &done.written).await?;
    let voided = rebased(&store, &catalog, t, &moves).await?;
    assert_eq!(voided, [RowAddr::new(FileId(100), 1)], "c is row 1 of b, c, d");
    // A stored link's rows follow the rewrite (a went before it read); another fragment's stay.
    let loc = |f, row, n| fg_model::formats::Loc { file: FileId(f), row, n };
    assert_eq!(moves.locs(&[loc(16, 0, 4), loc(9, 2, 1)]), [loc(100, 0, 3), loc(9, 2, 1)]);
    assert_eq!(moves.locs(&[loc(16, 0, 1), loc(16, 3, 1)]), [loc(100, 2, 1)]);
    let record =
        RoundRecord { retired: done.replaced.iter().map(|f| (t, *f)).collect(), ..Default::default() };
    commit_with(&store, &catalog, &change(done.written, voided), record).await?;
    let rows = crate::sql::query(&store, &catalog, "SELECT _id FROM t ORDER BY _pos").await?;
    let rows: Vec<_> = rows.iter().flat_map(|b| b.column(0).as_string::<i32>().iter().flatten()).collect();
    assert_eq!(rows, ["b", "d"]);
    Ok(())
}

#[tokio::test]
async fn a_rewrite_of_a_table_with_no_version_rewrites_nothing() -> Result<()> {
    // A round widens a view's table that the view's relet dropped meanwhile: no files, no error.
    let s = TempStore::default();
    let (store, path) = (Store::new(Arc::new(s.faults.clone()), &s.url)?, s.dir.path().join("c.sqlite"));
    let catalog = Catalog::open(path.to_str().unwrap()).await?;
    let empty = catalog.create_table("t").await?;
    for t in [empty, TableId(999)] {
        let cast = Reshape::Cast("v", &DataType::Float64);
        rewrite_all(&store, &catalog, t, &cast, async |n| Err(Error::Invalid(format!("asked for {n} ids"))))
            .await?;
    }
    Ok(())
}
