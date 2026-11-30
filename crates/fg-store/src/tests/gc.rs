use super::*;
use crate::blobs::PackWriter;
use crate::catalog::RoundRecord;
use crate::cellrun_io::{Ref, write, write_with_refs};
use crate::commit::{commit, commit_with};
use crate::tables::{Change, write_fragment};
use arrow_array::{ArrayRef, FixedSizeBinaryArray, Int64Array, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field};
use fg_model::formats::{CellRun, Span, blob_at};
use fg_model::ids::{Key, Pos, RowAddr};
use fg_testkit::{Op, TempStore};
use std::sync::Arc;

fn run(op: u8, values: Vec<i64>) -> CellRun {
    let (n, fragment, column, op_key) = (values.len() as u32, FileId(16), "y".into(), Key([op; 16]));
    let keys = (0..n).map(|i| Key([op + i as u8 * 16; 16])).collect();
    let (offsets, values) = ((0..n).collect(), Arc::new(Int64Array::from(values)));
    CellRun { fragment, column, op_key, offsets, keys, failed: vec![], values }
}

/// The catalog under test: Postgres when `FG_TEST_PG` names a server, else SQLite.
async fn catalog(s: &TempStore) -> Result<Catalog> {
    let Ok(url) = std::env::var("FG_TEST_PG") else {
        return Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await;
    };
    use sqlx::Connection;
    let name = format!("fg_gc_{}", std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap().as_nanos());
    let mut admin = sqlx::PgConnection::connect(&url).await.ctx("pg")?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&mut admin)
        .await
        .ctx("pg")?;
    Catalog::connect(&format!("{}/{name}", url.rsplit_once('/').unwrap().0)).await
}

#[tokio::test]
async fn sweep_keeps_what_kept_versions_name() -> Result<()> {
    let s = TempStore::default();
    let (store, catalog) = (Store::new(Arc::new(s.faults.clone()), &s.url)?, catalog(&s).await?);
    let t = catalog.create_table("t").await?;
    // Packs 1 and 2 hold blobs that rows a (by location) and b (by hash) name; pack 3 nothing kept.
    let (mut packs, mut pack_rows) = (vec![], vec![]);
    for i in 1..=3u8 {
        let mut w = PackWriter::new(FileId(i.into()));
        w.push(Key([i; 16]), bytes::Bytes::from(vec![i; 10]));
        let p = w.finish(&store).await?;
        let (size, tail_start, tail_end) = (p.size, p.tail.start, p.tail.end);
        pack_rows.push(Pack { id: p.id, table_id: Some(t), size, tail_start, tail_end, version: 1 });
        packs.push(p);
    }
    let fields =
        vec![Field::new("hash", DataType::Utf8, true), Field::new("at", DataType::FixedSizeBinary(16), true)];
    let at = [Some(blob_at(Span { pack: FileId(1), off: 0, len: 10 })), None, None];
    let at = FixedSizeBinaryArray::try_from_sparse_iter_with_size(at.into_iter(), 16)?;
    let hash = StringArray::from(vec!["01".repeat(32), "02".repeat(32), "c".repeat(64)]);
    let f: ArrayRef =
        Arc::new(StructArray::try_new(fields.into(), vec![Arc::new(hash), Arc::new(at)], None)?);
    let ids: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&[Pos(vec![1]), Pos(vec![2]), Pos(vec![3])]));
    let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos), ("f", f)])?;
    let change = |files, deletes| [Change { table: t, files, deletes, job: None }];
    let first = change(vec![write_fragment(&store, t, FileId(16), &rows).await?], vec![]);
    commit_with(&store, &catalog, &first, RoundRecord { packs: pack_rows, ..Default::default() }).await?;
    catalog.set_recipe(t, "y", Key([1; 16]), &Default::default()).await?;
    // Run 20 holds values that run 21 (same op key) hits; run 22 is referenced by nothing.
    let (source, lone) = (
        write(&store, t, FileId(20), &run(1, vec![10, 20, 30])).await?,
        write(&store, t, FileId(22), &run(2, vec![5])).await?,
    );
    commit(&store, &catalog, &change(vec![source, lone], vec![])).await?;
    let at = |row| Ref { table: t, file: FileId(20), row };
    let hits = write_with_refs(&store, t, FileId(21), &run(1, vec![0, 0]), &[(0, at(0)), (1, at(1))]).await?;
    commit(&store, &catalog, &change(vec![hits], vec![])).await?;
    on!(catalog, p => sqlx::query("UPDATE files SET retired = 3 WHERE id IN (20, 22)").execute(p).await.map(drop)).ctx("catalog")?;
    // Versions 4 and 5 delete c, then b: Lance 2's deletion file is superseded by Lance 3's.
    let row = |o| vec![RowAddr::new(FileId(16), o)];
    commit(&store, &catalog, &change(vec![], row(2))).await?;
    commit(&store, &catalog, &change(vec![], row(1))).await?;
    // Table u only appends: its old version goes without files (no empty `IN ()` on Postgres).
    let u = catalog.create_table("u").await?;
    for id in [30, 31] {
        let f = write_fragment(&store, u, FileId(id), &rows.project(&[0, 1])?).await?;
        commit(&store, &catalog, &[Change { table: u, files: vec![f], deletes: vec![], job: None }]).await?;
    }
    let versions = catalog.versions(t).await?;
    let keep_all = GcPlan { before: 0, ..Default::default() };
    assert!(removable(t, &versions, &keep_all).is_empty(), "all inside the retention window");
    let reading = GcPlan { before: i64::MAX as u64, reading: vec![(t, 2)], ..Default::default() };
    assert_eq!(removable(t, &versions, &reading), [1, 3, 4], "the head and read versions stay");
    s.faults.take_requests();
    let report = sweep(&store, &catalog, &GcPlan { before: i64::MAX as u64, ..Default::default() }).await?;
    assert_eq!((report.versions_removed, report.blobs_removed), (5, 1));
    let left: Vec<u64> = catalog.versions(t).await?.iter().map(|v| v.version).collect();
    assert_eq!(left, [5]);
    let deleted = s.faults.take_requests().into_iter().filter(|r| r.op == Op::Delete).map(|r| r.path);
    let mut deleted: Vec<String> = deleted.collect();
    deleted.sort();
    let manifest = |t: u8, v: u64| format!("tables/{t}/_versions/{}.manifest", u64::MAX - v);
    assert_eq!(deleted[0], "blobs/p3.pack", "packs 1 and 2 are named by location and by hash");
    assert!(deleted[1].starts_with("tables/1/_deletions/16-"), "Lance 2's deletion file: {deleted:?}");
    assert_eq!(
        deleted[2..],
        [manifest(1, 2), manifest(1, 1), "tables/1/data/c22.lance".into(), manifest(2, 1)],
        "c20 stays: c21 hits it"
    );
    let y = crate::sql::query(&store, &catalog, "SELECT y FROM t ORDER BY _pos").await?;
    assert_eq!(y[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().values(), &[10]);
    Ok(())
}
