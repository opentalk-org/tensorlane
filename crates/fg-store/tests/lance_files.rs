//! Risk 1 (core-model §8): Lance keeps our fragment ids and file tails; a round lands whole.
use arrow_array::{ArrayRef, Int64Array, ListArray, RecordBatch, StringArray};
use arrow_array::{cast::AsArray, types::Int64Type};
use fg_model::{formats::CellRun, ids::FileId, ids::Key, ids::TableId};
use fg_store::tables::{self, Change, FileRef};
use fg_store::{catalog::Catalog, cellrun_io, keymap, objstore::Store, sql};
use fg_testkit::{Action, Op, TempStore, eventually};
use futures::TryStreamExt;
use std::{sync::Arc, time::Duration};
struct Env {
    s: TempStore,
    store: Store,
    catalog: Catalog,
}
impl Env {
    async fn new() -> (Env, TableId) {
        let s = TempStore::default();
        let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
        let path = s.dir.path().join("catalog.sqlite");
        let catalog = Catalog::open(path.to_str().unwrap()).await.unwrap();
        let t = catalog.create_table("t").await.unwrap();
        (Env { s, store, catalog }, t)
    }
    async fn fragment(&self, t: TableId, id: u64, block: i64, ids: &[&str]) -> FileRef {
        let pos = (0..ids.len() as i64).map(|i| Some(vec![Some(block), Some(i)]));
        let pos: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(pos));
        let ids: ArrayRef = Arc::new(StringArray::from(ids.to_vec()));
        let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos)]);
        let write = tables::write_fragment(&self.store, t, FileId(id), &rows.unwrap());
        write.await.unwrap()
    }
    async fn commit(&self, round: Vec<(TableId, Vec<FileRef>)>) -> fg_model::Result<()> {
        let round =
            round.into_iter().map(|(table, files)| Change { table, files, deletes: vec![], job: None });
        tables::commit(&self.store, &self.catalog, &round.collect::<Vec<_>>()).await
    }
    async fn query(&self, q: &str) -> Vec<String> {
        text(&sql::query(&self.store, &self.catalog, q).await.unwrap())
    }
    async fn heads(&self, a: TableId, b: TableId) -> (Option<u64>, Option<u64>) {
        let a = self.catalog.head(a).await.unwrap();
        (a, self.catalog.head(b).await.unwrap())
    }
    async fn lance(&self, t: TableId) -> (Vec<u64>, u64) {
        let uri = format!("{}/{}", self.s.url, self.store.table_path(t));
        let ds = lance::Dataset::open(&uri).await.unwrap();
        let ids = ds.get_fragments().iter().map(|f| f.id() as u64).collect();
        (ids, ds.latest_version_id().await.unwrap())
    }
}
fn text(batches: &[RecordBatch]) -> Vec<String> {
    let col = batches.iter().flat_map(|b| b.column(0).as_string::<i32>().iter());
    col.map(|v| v.unwrap_or("-").to_owned()).collect()
}
#[tokio::test]
async fn assigned_fragment_ids_survive_commit() -> fg_model::Result<()> {
    let (e, t) = Env::new().await;
    let a = e.fragment(t, 16, 1, &["a"]).await;
    let b = e.fragment(t, 1023, 2, &["b"]).await;
    e.commit(vec![(t, vec![a, b])]).await?;
    let (ids, version) = e.lance(t).await;
    assert_eq!(ids, [16, 1023]);
    assert_eq!(e.catalog.head(t).await?, Some(version));
    Ok(())
}
#[tokio::test]
async fn ids_commit_out_of_numeric_order() -> fg_model::Result<()> {
    let (e, t) = Env::new().await;
    let late = e.fragment(t, 9, 2, &["c", "d"]).await;
    let (early, tail) = (e.fragment(t, 5, 1, &["a", "b"]).await, late.tail.clone());
    e.commit(vec![(t, vec![late])]).await?;
    let first = e.catalog.head(t).await?.unwrap();
    e.commit(vec![(t, vec![early])]).await?;
    e.s.faults.take_requests();
    let at_first: Vec<RecordBatch> =
        tables::scan_after(&e.store, t, first, None, &["_id"]).await?.try_collect().await?;
    assert_eq!(text(&at_first), ["c", "d"]);
    let opened = e.s.faults.take_requests().into_iter().filter(|r| r.path.contains("_versions")).count();
    assert_eq!(opened, 0, "the head before the last commit is still in memory");
    assert_eq!(e.lance(t).await.0, [5, 9], "Lance lists fragments by id");
    let scan = tables::scan(&e.store, &e.catalog, t).await?;
    let batches: Vec<RecordBatch> = scan.try_collect().await?;
    assert_eq!(text(&batches), ["a", "b", "c", "d"], "`_id` comes first");
    e.s.faults.take_requests();
    assert_eq!(e.query("SELECT _id FROM t WHERE _id IN ('a', 'zz')").await, ["a"]);
    for r in e.s.faults.take_requests().into_iter().filter(|r| r.path.ends_with("f9.lance")) {
        assert!(tail.start <= r.range.start && r.range.end <= tail.end, "f9: its `_id` run only: {r:?}");
    }
    Ok(())
}
#[tokio::test]
async fn index_runs_answer_eq_and_in() -> fg_model::Result<()> {
    let (e, t) = Env::new().await;
    let rows = |id: u64, ids: &[&str], x: Vec<i64>, index: &[String]| {
        let pos = (0..ids.len() as i64).map(|i| Some(vec![Some(id as i64), Some(i)]));
        let pos: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(pos));
        let (ids, x): (ArrayRef, ArrayRef) =
            (Arc::new(StringArray::from(ids.to_vec())), Arc::new(Int64Array::from(x)));
        let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos), ("x", x)]).unwrap();
        tables::write_indexed(&e.store, t, FileId(id), &rows, (index, &[]))
    };
    let indexed = rows(16, &["a", "b", "c", "d"], vec![5, 7, 5, 9], &["x".into()]).await?;
    let plain = rows(17, &["e", "f"], vec![5, 6], &[]).await?; // written before `index=`: scanned whole
    let run = indexed.extra[0].range.clone();
    e.commit(vec![(t, vec![indexed, plain])]).await?;
    e.s.faults.take_requests();
    assert_eq!(e.query("SELECT _id FROM t WHERE x = 5 ORDER BY _pos").await, ["a", "c", "e"]);
    let probed = e.s.faults.take_requests().into_iter().filter(|r| r.path.ends_with("f16.lance"));
    assert!(probed.into_iter().any(|r| run.start <= r.range.start && r.range.end <= run.end), "f16's run");
    assert_eq!(e.query("SELECT _id FROM t WHERE x IN (7, 9, 8) ORDER BY _pos").await, ["b", "d"]);
    assert_eq!(e.query("SELECT _id FROM t WHERE x > 5 AND 9 >= x ORDER BY _pos").await, ["b", "d", "f"]);
    Ok(())
}
#[tokio::test]
async fn tail_run_reads_by_range() -> fg_model::Result<()> {
    let (e, t) = Env::new().await;
    let data = e.fragment(t, 16, 1, &["a", "b", "c"]).await;
    let (op_key, keys) = (Key([9; 16]), vec![Key([1; 16]), Key([2; 16]), Key([3; 16])]);
    let run = CellRun {
        fragment: FileId(16),
        column: "y".into(),
        op_key,
        recipe: Default::default(),
        offsets: vec![0, 1, 2],
        keys: keys.clone(),
        failed: vec![],
        values: Arc::new(Int64Array::from(vec![10, 20, 30])),
        value_meta: Default::default(),
    };
    let cells = cellrun_io::write(&e.store, t, FileId(17), &run).await?;
    e.catalog.set_recipe(t, "y", op_key, &Default::default()).await?;
    e.commit(vec![(t, vec![data, cells.clone()])]).await?;
    e.s.faults.take_requests();
    let hits = keymap::probe(&e.store, &[&cells], &[keys[1], Key([0; 16])]).await?;
    let hit = hits[0].expect("a key in the run hits");
    assert_eq!((hit.file, hit.row, hit.n), (FileId(17), 1, 1));
    assert_eq!(hits[1], None);
    let reads = e.s.faults.take_requests();
    assert!(!reads.is_empty(), "a cold probe reads the tail");
    for r in reads {
        let inside = cells.tail.start <= r.range.start && r.range.end <= cells.tail.end;
        let get = r.op == Op::Get && r.path == cells.path.as_ref();
        assert!(get && inside, "{r:?}");
    }
    let q = "SELECT CAST(y AS VARCHAR) FROM t ORDER BY _pos";
    assert_eq!(e.query(q).await, ["10", "20", "30"], "Lance reads the file");
    Ok(())
}
#[tokio::test]
async fn round_is_invisible_until_every_put_lands() -> fg_model::Result<()> {
    let (e, a) = Env::new().await;
    let b = e.catalog.create_table("b").await?;
    let oa = e.fragment(a, 16, 1, &["old"]).await;
    let ob = e.fragment(b, 18, 1, &["old"]).await;
    e.commit(vec![(a, vec![oa]), (b, vec![ob])]).await?;
    let q = "SELECT _id FROM t UNION ALL SELECT _id FROM b ORDER BY _id";
    let before = e.heads(a, b).await;
    let fa = e.fragment(a, 17, 2, &["new"]).await;
    let fb = e.fragment(b, 19, 2, &["new"]).await;
    let manifests = format!("{}/_versions", e.store.table_path(b));
    e.s.faults.inject(Op::Put, &manifests, Action::Block);
    // Manifests are written in parallel: a's may land while b's is blocked; it must not show.
    let check = async {
        eventually(Duration::from_secs(10), async || e.s.faults.blocked() > 0).await;
        assert_eq!(e.heads(a, b).await, before);
        assert_eq!(e.query(q).await, ["old", "old"]);
        e.s.faults.clear(&manifests);
    };
    tokio::join!(e.commit(vec![(a, vec![fa]), (b, vec![fb])]), check).0?;
    assert_eq!(e.query(q).await, ["new", "new", "old", "old"]);
    Ok(())
}
