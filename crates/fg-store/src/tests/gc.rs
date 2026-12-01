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
use fg_model::wire::PackFile;
use fg_testkit::{Op, TempStore};
use std::sync::Arc;

fn run(op: u8, values: Vec<i64>) -> CellRun {
    let (n, fragment, column, op_key) = (values.len() as u32, FileId(16), "y".into(), Key([op; 16]));
    let keys = (0..n).map(|i| Key([op + i as u8 * 16; 16])).collect();
    let (offsets, values) = ((0..n).collect(), Arc::new(Int64Array::from(values)));
    CellRun {
        fragment,
        column,
        op_key,
        recipe: Default::default(),
        offsets,
        keys,
        failed: vec![],
        values,
        value_meta: Default::default(),
    }
}

/// The catalog under test: Postgres when `FG_TEST_PG` names a server, else SQLite.
/// The DeleteObjects calls since the last take, and the keys they name.
fn deletes(s: &TempStore) -> (usize, Vec<String>) {
    let calls: Vec<_> = s.faults.take_requests().into_iter().filter(|r| r.op == Op::Delete).collect();
    (calls.len(), calls.iter().flat_map(|r| r.keys().map(String::from)).collect())
}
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
    let (utf8, at) = (DataType::Utf8, DataType::FixedSizeBinary(16));
    let fields = vec![
        Field::new("hash", utf8.clone(), true),
        Field::new("name", utf8, true),
        Field::new("at", at, true),
    ];
    let at = [Some(blob_at(Span { pack: FileId(1), off: 0, len: 10 })), None, None];
    let at = FixedSizeBinaryArray::try_from_sparse_iter_with_size(at.into_iter(), 16)?;
    let hash = StringArray::from(vec!["01".repeat(32), "02".repeat(32), "c".repeat(64)]);
    let name: ArrayRef = Arc::new(StringArray::from(vec!["a.bin"; 3]));
    let f: ArrayRef =
        Arc::new(StructArray::try_new(fields.into(), vec![Arc::new(hash), name, Arc::new(at)], None)?);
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
    assert!(removable(t, &versions, &keep_all, false).is_empty(), "all inside the retention window");
    let reading = GcPlan { before: i64::MAX as u64, reading: vec![(t, 2)], ..Default::default() };
    assert_eq!(removable(t, &versions, &reading, false), [1, 3, 4], "the head and read versions stay");
    assert_eq!(removable(t, &versions, &reading, true), [1, 3, 4, 5], "a dropped table keeps no head");
    s.faults.take_requests();
    let plan = GcPlan { before: i64::MAX as u64, ..Default::default() };
    let report = sweep(&store, &catalog, &plan).await?;
    assert_eq!((report.versions_removed, report.blobs_removed), (5, 0), "pack 3 is only marked");
    let left: Vec<u64> = catalog.versions(t).await?.iter().map(|v| v.version).collect();
    assert_eq!(left, [5]);
    let (calls, mut deleted) = deletes(&s);
    assert_eq!(calls, 1, "one DeleteObjects call for every key");
    deleted.sort();
    let manifest = |t: u8, v: u64| format!("tables/{t}/_versions/{}.manifest", u64::MAX - v);
    // Lance 2's small deletion vector is inline in its manifest: no file to delete.
    assert_eq!(
        deleted[..],
        [manifest(1, 2), manifest(1, 1), "tables/1/data/c22.lance".into(), manifest(2, 1)],
        "c20 stays: c21 hits it"
    );
    let y = crate::sql::query(&store, &catalog, "SELECT y FROM t ORDER BY _pos").await?;
    assert_eq!(y[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().values(), &[10]);
    assert_eq!(sweep(&store, &catalog, &plan).await?.blobs_removed, 1, "marked a sweep ago, still unnamed");
    assert_eq!(deletes(&s).1, ["blobs/p3.pack"], "packs 1 and 2 are named by location and by hash");
    Ok(())
}

#[tokio::test]
async fn a_sweep_deletes_the_deletion_files_only_removed_versions_name() -> Result<()> {
    let s = TempStore::default();
    let (store, catalog) = (Store::new(Arc::new(s.faults.clone()), &s.url)?, catalog(&s).await?);
    let t = catalog.create_table("t").await?;
    let n = 640_000;
    let ids: ArrayRef = Arc::new(StringArray::from_iter_values((0..n).map(|i| format!("k{i}"))));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&(0..n).map(|i| Pos(vec![i])).collect::<Vec<_>>()));
    let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos)])?;
    let change = |files, deletes| [Change { table: t, files, deletes, job: None }];
    let first = change(vec![write_fragment(&store, t, FileId(16), &rows).await?], vec![]);
    commit(&store, &catalog, &first).await?;
    // Every 8th row: a vector past 64 KiB, so Lance 2 names a file; Lance 3 names another.
    let at = |o: std::ops::Range<u32>, k: usize| -> Vec<RowAddr> {
        o.step_by(k).map(|o| RowAddr::new(FileId(16), o)).collect()
    };
    commit(&store, &catalog, &change(vec![], at(0..n as u32, 8))).await?;
    commit(&store, &catalog, &change(vec![], at(1..2, 1))).await?;
    s.faults.take_requests();
    sweep(&store, &catalog, &GcPlan { before: i64::MAX as u64, ..Default::default() }).await?;
    let (_, deleted) = deletes(&s);
    let files: Vec<&String> = deleted.iter().filter(|k| k.contains("/_deletions/")).collect();
    assert_eq!(files.len(), 1, "Lance 2's deletion file goes, Lance 3's stays: {deleted:?}");
    Ok(())
}

async fn pack(store: &Store, id: u64) -> Result<(PackFile, Pack)> {
    let mut w = PackWriter::new(FileId(id));
    w.push(Key([9; 16]), bytes::Bytes::from_static(b"blob"));
    let p = w.finish(store).await?;
    let (size, tail_start, tail_end) = (p.size, p.tail.start, p.tail.end);
    Ok((p.clone(), Pack { id: p.id, table_id: None, size, tail_start, tail_end, version: 1 }))
}

#[tokio::test]
async fn a_pack_reused_during_a_sweep_survives_it() -> Result<()> {
    let s = TempStore::default();
    let (store, catalog) = (Store::new(Arc::new(s.faults.clone()), &s.url)?, catalog(&s).await?);
    let (first, row) = pack(&store, 1).await?;
    let packs = |row: &Pack| RoundRecord { packs: vec![row.clone()], ..Default::default() };
    commit_with(&store, &catalog, &[], packs(&row)).await?;
    // A writer finds its blob in pack 1 and pins the pack in its round; a sweep runs in between.
    let span = crate::blobs::locate(&store, &[crate::blobs::run(&first)], &[Key([9; 16])]).await?[0].unwrap();
    let plan = GcPlan { before: i64::MAX as u64, ..Default::default() };
    sweep(&store, &catalog, &plan).await?;
    let span = match commit_with(&store, &catalog, &[], packs(&row)).await {
        Ok(()) => span,
        // The pack is retired: the writer uploads the blob again.
        Err(fg_model::Error::Transient(_)) => {
            let (again, row) = pack(&store, 2).await?;
            commit_with(&store, &catalog, &[], packs(&row)).await?;
            crate::blobs::locate(&store, &[crate::blobs::run(&again)], &[Key([9; 16])]).await?[0].unwrap()
        }
        Err(e) => return Err(e),
    };
    sweep(&store, &catalog, &plan).await?;
    assert_eq!(&crate::blobs::read(&store, span, 0..4).await?[..], b"blob", "the committed blob reads");
    assert_eq!(store.head(&crate::blobs::pack_path(FileId(1))).await?, None, "pack 1 goes later");
    Ok(())
}

#[test]
fn gc_eligibility_table() {
    use fg_model::record::Time;
    use fg_model::record::VersionKind;
    let t = TableId(1);
    let v = |version: u64, job: Option<u64>, at: i64| Version {
        table_id: t,
        version,
        job: job.map(JobId),
        committed: Time(at),
        rows: 0,
        lance: 0,
        kind: VersionKind::Job,
        round: None,
    };
    // Versions 1..=5 committed at 10, 20, ... 50; version 2 by job 7.
    let versions: Vec<Version> = (1..=5).map(|i| v(i, (i == 2).then_some(7), i as i64 * 10)).collect();
    let plan = |before: u64, pinned: Vec<u64>, reading: Vec<u64>| GcPlan {
        before,
        pinned: pinned.into_iter().map(JobId).collect(),
        reading: reading.into_iter().map(|r| (t, r)).collect(),
        ..Default::default()
    };
    let cases: [(&str, GcPlan, &[u64]); 6] = [
        ("retention keeps versions at or after `before`", plan(30, vec![], vec![]), &[1, 2]),
        ("a pinned job's versions stay", plan(30, vec![7], vec![]), &[1]),
        ("versions a running job, cursor or open lease reads stay", plan(30, vec![], vec![1]), &[2]),
        ("the latest stays even past retention", plan(100, vec![], vec![]), &[1, 2, 3, 4]),
        ("FG_RETENTION=0 or a target table: no age window", plan(51, vec![], vec![4]), &[1, 2, 3]),
        (
            "another table's readers do not count",
            GcPlan { reading: vec![(TableId(2), 1)], ..plan(30, vec![], vec![]) },
            &[1, 2],
        ),
    ];
    for (what, plan, want) in cases {
        assert_eq!(removable(t, &versions, &plan, false), want, "{what}");
    }
}
