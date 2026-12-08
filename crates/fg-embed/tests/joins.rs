//! Joins in views: a fixed side probed through a node-local spill run, and two live sides.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, cast::AsArray};
use fg_coordinator::Catalog;
use fg_embed::{Config, Embed};
use fg_link::Fault;
use fg_logic::ir::GraphSpec;
use fg_model::{record::JobState, rpc::Rpc};
use fg_store::objstore::Store;
use fg_testkit::{TempStore, eventually};
use std::{sync::Arc, time::Duration};

const DEADLINE: Duration = Duration::from_secs(30);

async fn open() -> (TempStore, Embed) {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let cat = Catalog::open(s.dir.path().join("catalog.sqlite").to_str().unwrap()).await.unwrap();
    let mut config = Config::new(store, cat);
    config.commit_interval = Duration::from_millis(50);
    (s, Embed::open(config).await.unwrap())
}

fn rows(ids: impl Iterator<Item = String>, xs: impl Iterator<Item = i64>) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from_iter_values(ids));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(xs));
    RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()
}

/// Lists table `table` as written by `source`, as `p.table(table, source)` does: the writer's rank
/// is fixed at its definition.
async fn write(p: &Embed, g: &mut GraphSpec, table: &str, source: &str) {
    let (table, source) = (table.to_string(), source.to_string());
    let define = Rpc::DefineWriter {
        table: table.clone(),
        source: source.clone(),
        column: None,
        options: Default::default(),
        ir: GraphSpec::default().encode(),
    };
    p.rpc(define, vec![]).await.unwrap();
    g.write(&table, &source);
}

async fn texts(p: &Embed, q: &str) -> Vec<String> {
    let batches = p.sql(q).await.unwrap();
    let col = |b: &RecordBatch| -> Vec<String> {
        b.column(0).as_string::<i32>().iter().map(|v| v.unwrap_or("-").into()).collect()
    };
    batches.iter().flat_map(col).collect()
}

#[tokio::test]
async fn fixed_side_join_spills_to_a_node_run() {
    if !fg_testkit::mvp(3) {
        return;
    }
    let (_s, p) = open().await;
    // 200k fixed rows: more than a view's in-memory build side, so the node spills them.
    let n = 200_000;
    p.define("names", rows((0..n).map(|i| format!("k{i}")), 0..n)).await.unwrap();
    p.define("src", rows((0..1000).map(|i| format!("e{i}")), (0..1000).map(|i| i * 197 % n))).await.unwrap();
    let mut g = GraphSpec::default();
    write(&p, &mut g, "events", "src").await;
    let sql = "SELECT e._id, n.x AS name FROM events e JOIN names n ON n._id = concat('k', e.x)";
    g.view("joined", sql);
    let job = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&job).await.unwrap(), JobState::Succeeded);
    let got = "SELECT concat(_id, ':', CAST(name AS VARCHAR)) FROM joined ORDER BY _pos";
    // A table writer's copy qualifies `_id` by its source (`src/e0`).
    let want = "SELECT concat('src/', e._id, ':', CAST(n.x AS VARCHAR)) FROM src e \
                JOIN names n ON n._id = concat('k', e.x) ORDER BY e._pos";
    let got = texts(&p, got).await;
    assert_eq!(got.len(), 1000);
    assert_eq!(got, texts(&p, want).await);
}

#[tokio::test]
async fn live_join_waits_for_both_sides() {
    if !fg_testkit::mvp(3) {
        return;
    }
    let (s, p) = open().await;
    p.define("a", rows(["1", "2", "3", "4"].map(String::from).into_iter(), 1..5)).await.unwrap();
    p.define("b", rows(["4", "2", "9"].map(String::from).into_iter(), 10..13)).await.unwrap();
    let mut g = GraphSpec::default();
    write(&p, &mut g, "l", "a").await;
    write(&p, &mut g, "r", "b").await;
    // A writer qualifies its rows' ids with its source (`a/2`): the sides match on the source id.
    let on = "split_part(l._id, '/', 2) = split_part(r._id, '/', 2)";
    g.view("j", &format!("SELECT l._id, l.x + r.x AS s FROM l JOIN r ON {on}"));
    // While r's rows cannot commit, no row of j can either: an l row alone is never emitted. Parts
    // go out on `publish/<gen>/<table id>`: hold them all, then only r's.
    let cat = Catalog::open(s.dir.path().join("catalog.sqlite").to_str().unwrap()).await.unwrap();
    let r = cat.table_id("r").await.unwrap().unwrap().0; // fg.tables names no table id
    let links = p.links();
    links.inject("publish/", Fault::Hold);
    let job = p.run(&g).await.unwrap();
    let of_r = |links: &fg_link::Faults| {
        links.held_on("publish/").into_iter().find(|s| s.ends_with(&format!("/{r}")))
    };
    eventually(DEADLINE, async || of_r(&links).is_some()).await;
    let held = of_r(&links).unwrap();
    links.inject(&held, Fault::Hold);
    links.clear("publish/");
    eventually(DEADLINE, async || texts(&p, "SELECT CAST(count(*) AS VARCHAR) FROM l").await == ["4"]).await;
    assert_eq!(texts(&p, "SELECT CAST(count(*) AS VARCHAR) FROM j").await, ["0"]);
    links.clear(&held);
    let state = tokio::time::timeout(DEADLINE, p.wait(&job)).await.expect("the join ends once r commits");
    assert_eq!(state.unwrap(), JobState::Succeeded);
    // Matched rows only, in the order of l.
    let got = texts(&p, "SELECT concat(_id, '=', CAST(s AS VARCHAR)) FROM j ORDER BY _pos").await;
    assert_eq!(got, ["a/2=13", "a/4=14"]);
}
