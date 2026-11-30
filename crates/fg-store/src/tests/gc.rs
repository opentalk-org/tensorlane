use super::*;
use crate::cellrun_io::{Ref, write, write_with_refs};
use crate::commit::commit;
use crate::tables::{Change, write_fragment};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_model::formats::CellRun;
use fg_model::ids::{Key, Pos};
use fg_testkit::{Op, TempStore};
use std::sync::Arc;

fn run(op: u8, values: Vec<i64>) -> CellRun {
    let n = values.len() as u32;
    let (fragment, column, op_key, failed) = (FileId(16), "y".into(), Key([op; 16]), vec![]);
    let keys = (0..n).map(|i| Key([op + i as u8 * 16; 16])).collect();
    CellRun {
        fragment,
        column,
        op_key,
        offsets: (0..n).collect(),
        keys,
        failed,
        values: Arc::new(Int64Array::from(values)),
    }
}

#[tokio::test]
async fn sweep_keeps_the_head_pins_and_referenced_runs() -> Result<()> {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await?;
    let t = catalog.create_table("t").await?;
    let ids: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&[Pos(vec![1]), Pos(vec![2])]));
    let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos)])?;
    let change = |files| [Change { table: t, files, deletes: vec![], job: None }];
    commit(&store, &catalog, &change(vec![write_fragment(&store, t, FileId(16), &rows).await?])).await?;
    catalog.set_recipe(t, "y", Key([1; 16]), &Default::default()).await?;
    // Run 20 holds values that run 21 (same op key) hits; run 22 is referenced by nothing.
    let source = write(&store, t, FileId(20), &run(1, vec![10, 20])).await?;
    let lone = write(&store, t, FileId(22), &run(2, vec![5, 6])).await?;
    commit(&store, &catalog, &change(vec![source, lone])).await?;
    let at = |row| Ref { table: t, file: FileId(20), row };
    let hits = write_with_refs(&store, t, FileId(21), &run(1, vec![0, 0]), &[(0, at(0)), (1, at(1))]).await?;
    commit(&store, &catalog, &change(vec![hits])).await?;
    let retire = "UPDATE files SET retired = 3 WHERE id IN (20, 22)";
    on!(catalog, p => sqlx::query(retire).execute(p).await.map(drop)).ctx("catalog")?;
    let versions = catalog.versions(t).await?;
    let keep_all = GcPlan { before: 0, ..Default::default() };
    assert!(removable(t, &versions, &keep_all).is_empty(), "all inside the retention window");
    let pinned = GcPlan { before: i64::MAX as u64, reading: vec![(t, 2)], ..Default::default() };
    assert_eq!(removable(t, &versions, &pinned), [1], "the head and read versions stay");
    s.faults.take_requests();
    let plan = GcPlan { before: i64::MAX as u64, ..Default::default() };
    let report = sweep(&store, &catalog, &plan).await?;
    assert_eq!(report.versions_removed, 2);
    let left: Vec<u64> = catalog.versions(t).await?.iter().map(|v| v.version).collect();
    assert_eq!(left, [3]);
    let mut deleted: Vec<String> =
        s.faults.take_requests().into_iter().filter(|r| r.op == Op::Delete).map(|r| r.path).collect();
    deleted.sort();
    // Lance manifest 1 stays: cell-only rounds 2 and 3 read it (O-D1).
    assert_eq!(deleted, ["tables/1/data/c22.lance"], "c20 stays: c21 hits it");
    let y = crate::sql::query(&store, &catalog, "SELECT y FROM t ORDER BY _pos").await?;
    assert_eq!(y[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().values(), &[10, 20]);
    Ok(())
}
