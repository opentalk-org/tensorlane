//! `follow=True` views: notices become feed events in commit order.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, cast::AsArray};
use fg_embed::{Config, Embed};
use fg_link::Fault;
use fg_logic::ir::GraphSpec;
use fg_model::{rpc::RunOptions, rpc::Submit, wire::Reply, wire::Rpc};
use fg_store::{catalog::Catalog, objstore::Store};
use fg_testkit::{TempStore, eventually};
use std::{sync::Arc, time::Duration};

const DEADLINE: Duration = Duration::from_secs(30);

async fn open() -> (TempStore, Embed) {
    let s = TempStore::default();
    let cat = Catalog::open(s.dir.path().join("catalog.sqlite").to_str().unwrap()).await.unwrap();
    let mut config = Config::new(Store::new(Arc::new(s.faults.clone()), &s.url).unwrap(), cat);
    config.commit_interval = Duration::from_millis(50);
    (s, Embed::open(config).await.unwrap())
}

fn rows(r: &[(&str, i64)]) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from_iter_values(r.iter().map(|r| r.0)));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(r.iter().map(|r| r.1)));
    RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()
}

async fn texts(p: &Embed, q: &str) -> Vec<String> {
    let col = |b: &RecordBatch| -> Vec<String> {
        b.column(0).as_string::<i32>().iter().map(|v| v.unwrap_or("-").into()).collect()
    };
    p.sql(q).await.unwrap_or_default().iter().flat_map(col).collect()
}

async fn follow(p: &Embed, sql: &str) {
    let mut g = GraphSpec::default();
    g.view("v", sql);
    let options = RunOptions { follow: true, ..Default::default() };
    let submit = Submit { ir: g.encode(), options, ..Default::default() };
    assert!(matches!(p.rpc(Rpc::Run(Box::new(submit)), vec![]).await.unwrap().0, Reply::Job(_)));
}

#[tokio::test]
async fn notices_reach_the_follower_in_commit_order() {
    if !fg_testkit::mvp(4) {
        return;
    }
    let (_s, p) = open().await;
    p.define("t", rows(&[("a", 1), ("b", 2)])).await.unwrap();
    follow(&p, "SELECT _id, x * 10 AS y FROM t").await;
    let y = "SELECT CAST(y AS VARCHAR) FROM v ORDER BY _id";
    eventually(DEADLINE, async || texts(&p, y).await == ["10", "20"]).await;
    // Both notices reach the node together, the later one possibly first.
    p.links().inject("notice", Fault::Delay(Duration::from_millis(300)));
    p.update("t", "a", rows(&[("a", 5)])).await.unwrap();
    p.update("t", "a", rows(&[("a", 7)])).await.unwrap();
    p.links().clear("notice");
    eventually(DEADLINE, async || texts(&p, y).await == ["70", "20"]).await;
}

#[tokio::test]
async fn follow_turns_commits_into_void_events() {
    if !fg_testkit::mvp(4) {
        return;
    }
    let (_s, p) = open().await;
    p.define("t", rows(&[("a", 1), ("b", 1), ("c", 2)])).await.unwrap();
    follow(&p, "SELECT CAST(x AS VARCHAR) AS _id, count(*) AS n FROM t GROUP BY x").await;
    let n = "SELECT concat(_id, ':', CAST(n AS VARCHAR)) FROM v ORDER BY _id";
    eventually(DEADLINE, async || texts(&p, n).await == ["1:2", "2:1"]).await;
    let delete = Rpc::Delete { table: "t".into(), ids: vec!["a".into(), "c".into()] };
    p.rpc(delete, vec![]).await.unwrap();
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        eprintln!(
            "DBG {:?} {:?} {:?}",
            texts(&p, n).await,
            texts(&p, "SELECT CAST(\"version\" AS VARCHAR) FROM fg.versions WHERE table_name = 'v'").await,
            texts(&p, "SELECT concat(_id, CAST(n AS VARCHAR)) FROM v").await
        );
    }
    eventually(DEADLINE, async || texts(&p, n).await == ["1:1"]).await;
}
