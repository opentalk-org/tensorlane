use super::*;
use crate::catalog::Catalog;
use crate::commit::commit;
use crate::tables::{Change, file_path};
use arrow_array::{Array, ArrayRef, Int64Array, StringArray};
use fg_model::ids::Pos;
use fg_testkit::TempStore;
use std::sync::Arc;

fn run(offsets: Vec<u32>, keys: &[u8], values: Vec<i64>) -> CellRun {
    let (fragment, column, op_key, failed) = (FileId(16), "y".into(), Key([7; 16]), vec![]);
    let keys = keys.iter().map(|k| Key([*k; 16])).collect();
    CellRun { fragment, column, op_key, offsets, keys, failed, values: Arc::new(Int64Array::from(values)) }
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
    let done = compact(&store, t, head.lance, &files, 100..110).await?;
    assert_eq!(done.replaced, [FileId(16), FileId(17), FileId(18)]);
    let ids: Vec<(u64, u64)> = done.written.iter().map(|f| (f.id.0, f.fragment.0)).collect();
    assert_eq!(ids, [(100, 100), (101, 100)], "one fragment, one folded run on it");
    let (all, f100) = (lance_io::ReadBatchParams::RangeFull, file_path(&store, t, "f100"));
    let fragment = crate::tables::read_file(&store, &f100, 0, all).await?;
    let text: Vec<_> = fragment.column(0).as_string::<i32>().iter().flatten().collect();
    assert_eq!(text, ["a", "c"], "the deleted row is gone");
    let folded = cellrun_io::read(&store, &done.written[1]).await?;
    assert_eq!((folded.offsets, folded.keys), (vec![0, 1], vec![Key([4; 16]), Key([3; 16])]));
    let values = folded.values.as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec();
    assert_eq!(values, [11, 30], "the newest cell of each row");
    assert!(!worth(&files) && worth(&vec![done.written[1].clone(); FOLD + 1]));
    Ok(())
}
