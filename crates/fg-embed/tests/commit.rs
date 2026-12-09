//! Commit rounds through the whole local stack, with `stamp` served by this binary as a worker.

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_array::{cast::AsArray, types::Int64Type};
use fg_coordinator::Catalog;
use fg_embed::{Config, Embed};
use fg_link::{Fault, Link};
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::{ids::Key, record::JobState, wire::Mark, wire::Msg};
use fg_node::Launcher;
use fg_store::objstore::Store;
use fg_testkit::{Op, Request, TempStore, eventually};
use std::{sync::Arc, time::Duration, time::SystemTime};

const DEADLINE: Duration = Duration::from_secs(10);
const ROUND: Duration = Duration::from_millis(50);
const HOUR: Duration = Duration::from_secs(3600);

/// Serves `stamp` (the time each row is computed) and exits, when re-executed as a worker.
async fn worker() {
    let path = std::env::var(fg_link::WORKER_ENV);
    let Ok(path) = path else { return };
    let link = Link::dial(path.as_ref()).await.unwrap();
    while let Some(stream) = link.accept().await {
        tokio::spawn(async move {
            // K2: one call per stream, ended by `Mark::End`.
            if let Ok(Some(Msg::Call(call))) = stream.recv().await {
                if call.entry == "ticks" {
                    // An endless source: a row `i` every 20 ms until the stream closes.
                    for i in 0.. {
                        let i: ArrayRef = Arc::new(Int64Array::from_iter_values([i]));
                        let body = RecordBatch::try_from_iter([("i", i)]).unwrap();
                        let tick = Msg::Yield(fg_model::wire::Yield { row: 0, read: vec![], body });
                        if stream.send(tick).await.is_err() {
                            return;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
                if call.entry == "two" {
                    let xs = call.args.column_by_name("x").unwrap().as_primitive::<Int64Type>().clone();
                    let child = |r: usize, i| xs.is_valid(r).then(|| xs.value(r) + i);
                    for (row, r) in (0..call.args.num_rows()).map(|r| (r as u32, r)) {
                        for i in 0..2 {
                            let x: ArrayRef = Arc::new(Int64Array::from(vec![child(r, i)]));
                            let body = RecordBatch::try_from_iter([("x", x)]).unwrap();
                            let child = Msg::Yield(fg_model::wire::Yield { row, read: vec![], body });
                            stream.send(child).await.unwrap();
                        }
                    }
                    stream.send(Msg::Mark(Mark::End)).await.unwrap();
                    return;
                }
                let now = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_nanos() as i64;
                let y = (0..call.args.num_rows() as i64).map(|i| now + i);
                let y: ArrayRef = Arc::new(Int64Array::from_iter_values(y));
                let y = RecordBatch::try_from_iter([("y", y)]).unwrap();
                stream.send(Msg::Batch(y)).await.unwrap();
                stream.send(Msg::Mark(Mark::End)).await.unwrap();
            }
        });
    }
    std::process::exit(0);
}
struct Env {
    s: TempStore,
    cat: Catalog,
    _store: Store,
    p: Embed,
}
/// A local project whose `rust-test` workers re-execute `test`.
async fn open(test: &str, commit_interval: Duration) -> Env {
    worker().await;
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let path = s.dir.path().join("catalog.sqlite");
    let cat = Catalog::open(path.to_str().unwrap()).await.unwrap();
    let mut config = Config::new(store.clone(), cat.clone());
    let exe = std::env::current_exe().unwrap().display().to_string();
    let argv = vec![exe, "--exact".into(), test.into(), "--nocapture".into()];
    let lang = "rust-test".to_owned();
    config.launchers = vec![Launcher { lang, argv }];
    config.commit_interval = commit_interval;
    let p = Embed::open(config).await.unwrap();
    Env { s, cat, _store: store, p }
}
/// A graph with column `y = stamp(x)` on `table`.
fn stamp(table: &str) -> GraphSpec {
    let mut g = GraphSpec::default();
    let op = OpSpec::new("stamp", Key([5; 16]), "rust-test", "stamp");
    g.column(table, "y", &op, &["x"]);
    g
}
fn rows(rows: &[(&str, i64)]) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0)));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1)));
    RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()
}
impl Env {
    /// Runs `g` with `follow=True`.
    async fn follow(&self, g: &GraphSpec) {
        use fg_model::{rpc::RunOptions, rpc::Submit, wire::Rpc};
        let options = RunOptions { follow: true, ..Default::default() };
        let submit = Submit { ir: g.encode(), options, ..Default::default() };
        self.p.rpc(Rpc::Run(Box::new(submit)), vec![]).await.unwrap();
    }
    async fn define(&self, table: &str, r: &[(&str, i64)]) {
        self.p.define(table, rows(r)).await.unwrap();
    }
    async fn sql(&self, q: &str) -> Vec<String> {
        let mut out = vec![];
        for b in self.p.sql(q).await.unwrap() {
            let col = b.column(0).as_string::<i32>();
            out.extend(col.iter().map(|v| v.unwrap_or("-").to_owned()));
        }
        out
    }
    async fn get(&self, table: &str, column: &str) -> Vec<Option<i64>> {
        let values = self.p.get(table, column).await.unwrap();
        values.as_primitive::<Int64Type>().iter().collect()
    }
    async fn try_sql(&self, q: &str) -> Vec<String> {
        let Ok(bs) = self.p.sql(q).await else { return vec![] };
        bs.iter()
            .flat_map(|b| {
                b.column(0).as_string::<i32>().iter().map(|v| v.unwrap_or("-").to_owned()).collect::<Vec<_>>()
            })
            .collect()
    }
    async fn dir(&self, table: &str) -> String {
        let _t = self.cat.table_id(table).await.unwrap().unwrap();
        "edges/".to_owned()
    }
}

#[tokio::test]
async fn multi_table_round_commits_together() {
    let e = open("multi_table_round_commits_together", HOUR).await;
    e.define("t", &[("a", 1), ("b", 2)]).await;
    let (mut g, views, links) = (GraphSpec::default(), ["v1", "v2", "v3"], e.p.links());
    views.iter().for_each(|v| g.view(v, "SELECT _id, x FROM t"));
    links.inject("publish/", Fault::Hold);
    let job = e.p.run(&g).await.unwrap();
    eventually(DEADLINE, async || links.held("publish/") == 3).await;
    links.clear("publish/");
    let count =
        |c: &str| format!("SELECT CAST(count(DISTINCT {c}) AS VARCHAR) FROM fg.versions WHERE job = '{job}'");
    let all_or_none = eventually(DEADLINE, async || {
        let seen = e.sql(&count("table_name")).await;
        assert!(seen == ["0"] || seen == ["3"], "{seen:?}");
        seen == ["3"]
    });
    let (state, ()) = tokio::join!(e.p.wait(&job), all_or_none);
    assert_eq!(state.unwrap(), JobState::Succeeded);
    assert_eq!(e.sql(&count("committed")).await, ["1"], "one round");
    let dirs = futures::future::join_all(views.map(|v| e.dir(v))).await;
    // The node writes data files; the coordinator writes manifests and deletions, reading no data.
    for r in e.s.faults.take_requests() {
        let file = dirs.iter().find_map(|d| r.path.strip_prefix(d));
        let Some(file) = file else { continue };
        let dir = file.split('/').next().unwrap();
        let read_data = r.op == Op::Get && dir == "data" && !r.range.is_empty();
        assert!(!read_data, "{r:?}");
        let put_ok = ["data", "_versions", "_deletions"].contains(&dir);
        assert!(r.op != Op::Put || put_ok, "{r:?}");
    }
}

#[tokio::test]
async fn stale_inflight_cell_after_update_is_never_visible() {
    let e = open("stale_inflight_cell_after_update_is_never_visible", ROUND).await;
    e.define("t", &[("a", 1), ("b", 2), ("c", 3)]).await;
    let g = stamp("t");
    e.p.links().inject("publish/", Fault::Hold);
    let job = e.p.run(&g).await.unwrap();
    eventually(DEADLINE, async || e.p.links().held("publish/") > 0).await;
    // b's cell is computed for x = 2 and lands after b was re-inserted with x = 5.
    e.p.update("t", "b", rows(&[("b", 5)])).await.unwrap();
    e.p.links().clear("publish/");
    assert_eq!(e.p.wait(&job).await.unwrap(), JobState::Succeeded);
    // The run selects the column t.y, not t, so the edit is not live (execution.md:17): b stays
    // empty until the next run, and the cell computed for x = 2 never shows.
    let y = e.get("t", "y").await;
    assert!(y[0].is_some() && y[1].is_none() && y[2].is_some(), "{y:?}");
}

#[tokio::test]
async fn hit_reads_its_value_from_another_tables_file() {
    let e = open("hit_reads_its_value_from_another_tables_file", ROUND).await;
    for t in ["a", "b"] {
        e.define(t, &[("r", 1), ("s", 2)]).await;
    }
    let first = e.p.run(&stamp("a")).await.unwrap();
    assert_eq!(e.p.wait(&first).await.unwrap(), JobState::Succeeded);
    let a = e.dir("a").await;
    e.s.faults.take_requests();
    let second = e.p.run(&stamp("b")).await.unwrap();
    assert_eq!(e.p.wait(&second).await.unwrap(), JobState::Succeeded);
    let reads = e.s.faults.take_requests();
    // `stamp` never returns a value twice, so equal values are hits.
    assert_eq!(e.get("b", "y").await, e.get("a", "y").await);
    let from_a = |r: &Request| r.op == Op::Get && r.path.starts_with(&a);
    assert!(reads.iter().any(from_a), "{reads:?}");
}

#[tokio::test]
async fn late_round_orders_by_position() {
    let e = open("late_round_orders_by_position", ROUND).await;
    e.define("a", &[("1", 1), ("2", 2)]).await;
    e.define("b", &[("3", 3), ("4", 4)]).await;
    let (mut from_a, mut from_b, links) = (GraphSpec::default(), GraphSpec::default(), e.p.links());
    for source in ["a", "b"] {
        let define = fg_model::rpc::Rpc::DefineWriter {
            table: "merged".into(),
            source: source.into(),
            column: None,
            options: Default::default(),
            ir: GraphSpec::default().encode(),
        };
        e.p.rpc(define, vec![]).await.unwrap();
    }
    from_a.write("merged", "a");
    from_b.write("merged", "b");
    // a's rows rank first, but its part (`publish/<gen>/<table>`) is held until b's commits.
    links.inject("publish/", Fault::Hold);
    let first = e.p.run(&from_a).await.unwrap();
    eventually(DEADLINE, async || links.held("publish/") > 0).await;
    let held = links.held_on("publish/").remove(0);
    links.inject(&held, Fault::Hold);
    links.clear("publish/");
    let second = e.p.run(&from_b).await.unwrap();
    assert_eq!(e.p.wait(&second).await.unwrap(), JobState::Succeeded);
    assert_eq!(e.sql("SELECT CAST(count(*) AS VARCHAR) FROM merged").await, ["2"]);
    links.clear(&held);
    assert_eq!(e.p.wait(&first).await.unwrap(), JobState::Succeeded);
    assert_eq!(e.get("merged", "x").await, [1, 2, 3, 4].map(Some));
}

#[tokio::test]
async fn a_stale_writers_int_part_commits_as_float_after_another_writer_widens() {
    let e = open("a_stale_writers_int_part_commits_as_float_after_another_writer_widens", ROUND).await;
    e.define("a", &[("1", 1), ("2", 2)]).await;
    let floats: ArrayRef = Arc::new(arrow_array::Float64Array::from(vec![3.5, 4.5]));
    let ids: ArrayRef = Arc::new(StringArray::from(vec!["3", "4"]));
    e.p.define("b", RecordBatch::try_from_iter([("_id", ids), ("x", floats)]).unwrap()).await.unwrap();
    let (mut from_a, mut from_b, links) = (GraphSpec::default(), GraphSpec::default(), e.p.links());
    for source in ["a", "b"] {
        let (table, source, ir) = ("merged".into(), source.into(), GraphSpec::default().encode());
        let define =
            fg_model::rpc::Rpc::DefineWriter { table, source, column: None, options: Default::default(), ir };
        e.p.rpc(define, vec![]).await.unwrap();
    }
    from_a.write("merged", "a");
    from_b.write("merged", "b");
    // a's lease starts on an empty table and writes ints; its part is held until b's floats commit.
    links.inject("publish/", Fault::Hold);
    let first = e.p.run(&from_a).await.unwrap();
    eventually(DEADLINE, async || links.held("publish/") > 0).await;
    let held = links.held_on("publish/").remove(0);
    links.inject(&held, Fault::Hold);
    links.clear("publish/");
    let second = e.p.run(&from_b).await.unwrap();
    assert_eq!(e.p.wait(&second).await.unwrap(), JobState::Succeeded);
    links.clear(&held);
    let state = e.p.wait(&first).await.unwrap();
    assert_eq!(state, JobState::Succeeded, "{:?}", e.sql("SELECT message FROM fg.errors").await);
    let xs = e.sql("SELECT CAST(x AS VARCHAR) FROM merged ORDER BY _pos").await;
    assert_eq!(xs, ["1.0", "2.0", "3.5", "4.5"], "a's ints were cast up and sent again");
}

#[tokio::test]
async fn a_follow_join_over_a_column_takes_appended_rows() {
    use fg_model::{rpc::RunOptions, rpc::Submit, wire::Rpc};
    let e = open("a_follow_join_over_a_column_takes_appended_rows", ROUND).await;
    e.define("t", &[("a", 1)]).await;
    e.define("u", &[("a", 10)]).await;
    let mut g = stamp("t");
    g.view("v", "SELECT t._id, t.y + u.x AS z FROM t JOIN u ON u._id = t._id");
    let options = RunOptions { follow: true, ..Default::default() };
    let submit = Submit { ir: g.encode(), options, ..Default::default() };
    e.p.rpc(Rpc::Run(Box::new(submit)), vec![]).await.unwrap();
    let n = async || e.sql("SELECT CAST(count(z) AS VARCHAR) FROM v").await;
    eventually(DEADLINE, async || n().await == ["1"]).await;
    for table in ["t", "u"] {
        e.p.rpc(Rpc::Append { table: table.into() }, vec![rows(&[("b", 5)])]).await.unwrap();
    }
    eventually(DEADLINE, async || n().await == ["2"]).await;
    let failed = e.sql("SELECT CAST(count(*) AS VARCHAR) FROM fg.errors").await;
    assert_eq!(failed, ["0"], "the join takes the appended row with its cell");
}

#[tokio::test]
async fn a_follow_view_over_a_column_drops_a_deleted_row() {
    use fg_model::{rpc::RunOptions, rpc::Submit, wire::Rpc};
    let e = open("a_follow_view_over_a_column_drops_a_deleted_row", ROUND).await;
    e.define("t", &[("a", 1), ("b", 2)]).await;
    let mut g = stamp("t");
    g.view("v", "SELECT _id, y FROM t");
    let options = RunOptions { follow: true, ..Default::default() };
    let submit = Submit { ir: g.encode(), options, ..Default::default() };
    e.p.rpc(Rpc::Run(Box::new(submit)), vec![]).await.unwrap();
    let ids = async || e.sql("SELECT _id FROM v WHERE y IS NOT NULL ORDER BY _id").await;
    eventually(DEADLINE, async || ids().await == ["a", "b"]).await;
    e.p.rpc(Rpc::Delete { table: "t".into(), ids: vec!["a".into()] }, vec![]).await.unwrap();
    let gone = async || ids().await == ["b"] || !e.sql("SELECT message FROM fg.errors").await.is_empty();
    eventually(DEADLINE, gone).await;
    assert_eq!(e.sql("SELECT message FROM fg.errors").await, Vec::<String>::new());
    assert_eq!(ids().await, ["b"]);
    // An update is a delete (−1 from the watch) and an insert (+1 over the edge): one b row stays.
    let y = async || e.sql("SELECT CAST(y AS VARCHAR) FROM v").await;
    let before = y().await;
    e.p.update("t", "b", rows(&[("b", 7)])).await.unwrap();
    eventually(DEADLINE, async || y().await.len() == 1 && y().await != before).await;
    assert_eq!(e.sql("SELECT _id FROM v").await, ["b"]);
}

#[tokio::test]
async fn a_follow_view_over_fg_calls_started_before_any_call_takes_them() {
    use fg_model::{rpc::RunOptions, rpc::Submit, wire::Rpc};
    let e = open("a_follow_view_over_fg_calls_started_before_any_call_takes_them", ROUND).await;
    e.define("t", &[("a", 1)]).await;
    let mut g = GraphSpec::default();
    g.view("seen", "SELECT id AS _id, op FROM fg.calls");
    let options = RunOptions { follow: true, ..Default::default() };
    let submit = Submit { ir: g.encode(), options, ..Default::default() };
    e.p.rpc(Rpc::Run(Box::new(submit)), vec![]).await.unwrap();
    let job = e.p.run(&stamp("t")).await.unwrap();
    assert_eq!(e.p.wait(&job).await.unwrap(), JobState::Succeeded);
    let calls = e.sql("SELECT CAST(count(*) AS VARCHAR) FROM fg.calls").await;
    let seen = async || e.sql("SELECT CAST(count(*) AS VARCHAR) FROM seen").await;
    let done = async || seen().await == calls || !e.sql("SELECT message FROM fg.errors").await.is_empty();
    eventually(DEADLINE, done).await;
    assert_eq!(e.sql("SELECT message FROM fg.errors").await, Vec::<String>::new());
    assert_eq!(seen().await, calls);
}

#[tokio::test]
async fn a_follow_column_over_an_endless_source_computes_each_tick() {
    let e = open("a_follow_column_over_an_endless_source_computes_each_tick", ROUND).await;
    let mut g = ticks();
    g.column("ticks", "y", &OpSpec::new("stamp", Key([5; 16]), "rust-test", "stamp"), &["i"]);
    e.follow(&g).await;
    let errors = async || e.sql("SELECT message FROM fg.errors").await;
    let y = async || e.try_sql("SELECT CAST(count(y) AS VARCHAR) FROM ticks").await;
    eventually(DEADLINE, async || {
        y().await.first().is_some_and(|n| n.parse::<u32>().unwrap() >= 10) || !errors().await.is_empty()
    })
    .await;
    assert_eq!(errors().await, Vec::<String>::new());
    let twice = "SELECT CAST(count(*) - count(DISTINCT _id) AS VARCHAR) FROM ticks";
    assert_eq!(e.sql(twice).await, ["0"], "each tick once");
}

#[tokio::test]
async fn a_follow_group_by_over_an_endless_source_counts_its_ticks() {
    let e = open("a_follow_group_by_over_an_endless_source_counts_its_ticks", ROUND).await;
    let mut g = ticks();
    g.view("agg", "SELECT CAST(i % 2 AS VARCHAR) AS _id, count(*) AS n FROM ticks GROUP BY i % 2");
    e.follow(&g).await;
    let errors = async || e.sql("SELECT message FROM fg.errors").await;
    let n = async || e.try_sql("SELECT CAST(coalesce(sum(n), 0) AS VARCHAR) FROM agg").await;
    let counted = async || n().await.first().is_some_and(|n| n.parse::<u32>().unwrap() >= 4);
    eventually(DEADLINE, async || counted().await || !errors().await.is_empty()).await;
    assert_eq!(errors().await, Vec::<String>::new());
}

/// `ticks = ticks()`: an endless source (the worker's `ticks`).
fn ticks() -> GraphSpec {
    use fg_logic::ir::{Name, Node, Target};
    let mut g = GraphSpec::default();
    let op = OpSpec::new("ticks", Key([6; 16]), "rust-test", "ticks");
    let (params, constants, id_field) = (Default::default(), Key::default(), String::new());
    let ticks = Node::Rows { op, params, constants, over: None, id_field, by: None };
    g.nodes.insert(Name::Rows("ticks".into()), ticks);
    g.targets.insert(Target::Table("ticks".into()));
    g
}

/// `out = two(over.column)`: a 1→N op over a column of `over`, children `x`, `x + 1` (null for null).
fn two(g: &mut GraphSpec, out: &str, over: &str, column: &str) {
    use fg_logic::ir::{Name, Node, Param, Target};
    let op = OpSpec::new("two", Key([7; 16]), "rust-test", "two");
    let params = [("x".to_owned(), Param::Column { column: column.into(), fields: vec![] })].into();
    let (constants, id_field, over) = (Key::default(), String::new(), Some(over.into()));
    g.nodes.insert(Name::Rows(out.into()), Node::Rows { op, params, constants, over, id_field, by: None });
    g.targets.insert(Target::Table(out.into()));
}

#[tokio::test]
async fn a_1_to_n_op_over_a_column_of_rows_made_in_the_same_job_runs() {
    let e = open("a_1_to_n_op_over_a_column_of_rows_made_in_the_same_job_runs", ROUND).await;
    e.define("t", &[("a", 1)]).await;
    let mut g = stamp("v");
    two(&mut g, "v", "t", "x");
    two(&mut g, "w", "v", "y");
    let job = e.p.run(&g).await.unwrap();
    assert_eq!(e.p.wait(&job).await.unwrap(), JobState::Succeeded);
    assert_eq!(e.sql("SELECT CAST(count(*) AS VARCHAR) FROM w").await, ["4"], "w reads y as it is computed");
    e.p.rpc(fg_model::wire::Rpc::Append { table: "t".into() }, vec![rows(&[("b", 2)])]).await.unwrap();
    let job = e.p.run(&g).await.unwrap();
    assert_eq!(e.p.wait(&job).await.unwrap(), JobState::Succeeded, "a rerun takes the new row's branch");
    assert_eq!(e.sql("SELECT CAST(count(*) AS VARCHAR) FROM w").await, ["8"]);
    let nulls = "SELECT CAST(count(*) AS VARCHAR) FROM w WHERE x IS NULL";
    assert_eq!(e.sql(nulls).await, ["0"], "b's child x = 2 hits a's cell: w reads its value");
    let calls = "SELECT CAST(sum(rows_in) AS VARCHAR) FROM fg.calls WHERE op = 'two' AND status <> 'cached'";
    let calls = format!("{calls} AND job = '{job}'");
    assert_eq!(e.sql(&calls).await, ["3"], "only b and its two children are called: a's branch is reused");
}
