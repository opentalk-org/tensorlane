//! Stateful calls as link chains through the whole local stack, with stream ops served by this
//! binary as a `rust-test` worker.
use arrow_array::{ArrayRef, Int64Array, LargeBinaryArray, RecordBatch, StringArray};
use arrow_array::{cast::AsArray, types::Int64Type};
use fg_coordinator::Catalog;
use fg_embed::{Config, Embed};
use fg_link::{Link, Stream};
use fg_logic::ir::{GraphSpec, Name, Node, OpSpec, Param, Target};
use fg_model::rpc::{Reply, Rpc, RunOptions, Submit};
use fg_model::wire::{Checkpoint, Input, Mark, Msg, Pass, Return, Yield};
use fg_model::{ids::Key, record::JobState};
use fg_node::Launcher;
use fg_store::objstore::Store;
use fg_testkit::{TempStore, eventually};
use std::{collections::BTreeMap, sync::Arc, time::Duration, time::SystemTime};
const DEADLINE: Duration = Duration::from_secs(20);
/// The file `dies` writes as it exits, so the restarted call goes on.
const DIED: &str = "FG_TEST_DIED";
fn now() -> i64 {
    SystemTime::UNIX_EPOCH.elapsed().unwrap().as_nanos() as i64
}
fn batch(cols: Vec<(&str, ArrayRef)>) -> RecordBatch {
    RecordBatch::try_from_iter(cols).unwrap()
}
fn ints(v: impl IntoIterator<Item = i64>) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(v))
}
/// `count`/`sum` read stream `xs` row by row, yield `y = 10x` stamped with the time `t`, and
/// checkpoint after every 2 rows (each reporting the rows it read): `count` keeps only the rows read, `sum` also their sum.
/// `children` yields `x` children `c = 100x + i` (endless for x < 0).
async fn serve(s: Stream, call: Box<fg_model::wire::Call>) {
    let resume = call.args.column_by_name("__fg_resume").map(|c| c.as_binary::<i64>().value(0).to_vec());
    let state = resume.unwrap_or(vec![0; 16]);
    let int = |b: &[u8]| i64::from_le_bytes(b.try_into().unwrap());
    let (mut n, mut sum) = (int(&state[..8]), int(&state[8..16]));
    let send = |m: Msg| async { s.send(m).await.is_ok() };
    if call.entry == "children" {
        // One parent per row of the call (a call may carry several), each yielding `x` children.
        let xs = call.args.column_by_name("x").unwrap().as_primitive::<Int64Type>().values().to_vec();
        for (row, x) in xs.into_iter().enumerate() {
            let child = |i| batch(vec![("c", ints([100 * x + i])), ("t", ints([now()]))]);
            let (mut i, row) = (0, row as u32);
            while (x < 0 || i < x) && send(Msg::Yield(Yield { row, read: vec![], body: child(i) })).await {
                i += 1;
            }
        }
    } else if call.entry == "dies" {
        // Python's `running` with resume unset, as its worker sends it: user-keyed dicts and, every
        // 2 rows, a `Seen` record; yields of one type are held together and go when the type
        // changes (so a `Seen` goes once row 3 is read). It exits at row 4 once.
        s.send(Msg::Pass(Pass { param: "xs".into() })).await.unwrap();
        let (mut read, mut held, mut kind) = (0u64, vec![], false);
        while let Ok(Some(Msg::Input(Input { end, body, .. }))) = s.recv().await {
            let xs = body.column_by_name("x").map(|c| c.as_primitive::<Int64Type>().values().to_vec());
            for x in xs.unwrap_or_default() {
                let died = std::env::var(DIED).unwrap();
                if x == 4 && !std::path::Path::new(&died).exists() {
                    std::fs::write(&died, "x").unwrap();
                    std::process::exit(9);
                }
                read += 1;
                for (seen, v) in
                    [(false, x)].into_iter().chain((read % 2 == 0).then_some((true, read as i64)))
                {
                    if !held.is_empty() && kind != seen {
                        send(Msg::Yield(Yield { row: 0, read: vec![read], body: python(kind, &held) })).await;
                        held.clear();
                    }
                    (kind, _) = (seen, held.push(v));
                }
            }
            if end {
                break;
            }
        }
        send(Msg::Yield(Yield { row: 0, read: vec![read], body: python(kind, &held) })).await;
        send(Msg::Return(Return {
            row: 0,
            read: vec![read],
            body: batch(vec![("value", ints([read as i64]))]),
        }))
        .await;
    } else {
        s.send(Msg::Pass(Pass { param: "xs".into() })).await.unwrap();
        let mut read = 0;
        while let Ok(Some(Msg::Input(Input { end, body, .. }))) = s.recv().await {
            let xs = body.column_by_name("x").map(|c| c.as_primitive::<Int64Type>().values().to_vec());
            for x in xs.unwrap_or_default() {
                (n, sum, read) = (n + 1, sum + x, read + 1);
                let body = batch(vec![("y", ints([10 * x])), ("t", ints([now()]))]);
                send(Msg::Yield(Yield { row: 0, read: vec![read], body })).await;
                if n % 2 == 0 {
                    let state = [n.to_le_bytes(), if call.entry == "sum" { sum } else { 0 }.to_le_bytes()];
                    let state: ArrayRef = Arc::new(LargeBinaryArray::from_vec(vec![&state.concat()[..]]));
                    let body = batch(vec![("state", state)]);
                    send(Msg::Checkpoint(Checkpoint { row: 0, read: vec![read], body })).await;
                }
            }
            if end {
                break;
            }
        }
        send(Msg::Return(Return { row: 0, read: vec![read], body: batch(vec![("value", ints([n]))]) })).await;
    }
    send(Msg::Mark(Mark::End)).await;
}
/// The yields a Python worker holds of one type: dicts `{id: y<x>, y: 10x}`, or `Seen` records `{n}`.
fn python(seen: bool, vs: &[i64]) -> RecordBatch {
    let (body, kind) = match seen {
        true => (batch(vec![("n", ints(vs.iter().copied()))]), "record:tests:Seen"),
        false => {
            let id: ArrayRef = Arc::new(StringArray::from_iter_values(vs.iter().map(|x| format!("y{x}"))));
            (batch(vec![("id", id), ("y", ints(vs.iter().map(|x| 10 * x)))]), "dict")
        }
    };
    let schema = body.schema().as_ref().clone().with_metadata([("fg.type".into(), kind.into())].into());
    body.with_schema(Arc::new(schema)).unwrap()
}
async fn worker() {
    let Ok(path) = std::env::var(fg_link::WORKER_ENV) else { return };
    let link = Link::dial(path.as_ref()).await.unwrap();
    while let Some(s) = link.accept().await {
        tokio::spawn(async move {
            if let Ok(Some(Msg::Call(call))) = s.recv().await {
                serve(s, call).await;
            }
        });
    }
    std::process::exit(0);
}
struct Env {
    _s: TempStore,
    p: Embed,
}
async fn open(test: &str) -> Env {
    worker().await;
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let cat = Catalog::open(s.dir.path().join("catalog.sqlite").to_str().unwrap()).await.unwrap();
    let mut config = Config::new(store, cat);
    let exe = std::env::current_exe().unwrap().display().to_string();
    let argv = vec![exe, "--exact".into(), test.into(), "--nocapture".into()];
    config.launchers = vec![Launcher { lang: "rust-test".into(), argv }];
    config.commit_interval = Duration::from_millis(50);
    Env { p: Embed::open(config).await.unwrap(), _s: s }
}
/// `out = entry(...)`: a stream call over `t` (`over: None`), or a 1→N call per row of `t`.
fn rows(g: &mut GraphSpec, out: &str, entry: &str) {
    let op = OpSpec::new(entry, Key([entry.len() as u8; 16]), "rust-test", entry);
    let (param, over) = match entry {
        "children" => (("x", Param::Column { column: "x".into(), fields: vec![] }), Some("t".into())),
        _ => (("xs", Param::Stream { table: "t".into(), column: None, fields: vec![] }), None),
    };
    let params = BTreeMap::from([(param.0.to_owned(), param.1)]);
    let (constants, id_field, by) = (Key::default(), String::new(), None);
    g.nodes.insert(Name::Rows(out.into()), Node::Rows { op, params, constants, over, id_field, by });
    g.targets.insert(Target::Table(out.into()));
}
fn table(r: &[(&str, i64)]) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from_iter_values(r.iter().map(|r| r.0)));
    batch(vec![("_id", id), ("x", ints(r.iter().map(|r| r.1)))])
}
impl Env {
    /// Each row of `q`'s first column as text.
    async fn sql(&self, q: &str) -> Vec<String> {
        let mut out = vec![];
        for b in self.p.sql(q).await.unwrap() {
            out.extend(b.column(0).as_string::<i32>().iter().map(|v| v.unwrap_or("-").to_owned()));
        }
        out
    }
    async fn run(&self, g: &GraphSpec, refresh: &[&str]) {
        let refresh = refresh.iter().map(|r| r.to_string()).collect();
        let options = RunOptions { refresh, ..RunOptions::default() };
        let submit = Submit { ir: g.encode(), options, ..Submit::default() };
        let (Reply::Job(job), _) = self.p.rpc(Rpc::Run(Box::new(submit)), vec![]).await.unwrap() else {
            panic!("run answers a job")
        };
        let state = tokio::time::timeout(DEADLINE, self.p.wait(&job)).await.map(Result::unwrap);
        assert_eq!(state, Ok(JobState::Succeeded), "{:?}", self.p.rpc(Rpc::Status { job }, vec![]).await);
    }
    /// `pos|id|y|t` per row of `o`, in table order (`t`: when it was yielded; stamps are not in SQL).
    async fn chain_rows(&self) -> Vec<[String; 4]> {
        let q = "SELECT concat_ws('|', array_to_string(_pos, '.'), _id, y, t) \
                 FROM o ORDER BY _pos";
        let split = |r: String| r.split('|').map(str::to_owned).collect::<Vec<_>>().try_into().unwrap();
        self.sql(q).await.into_iter().map(split).collect()
    }
}
/// Which of the rows (by index) changed field `f` between two snapshots of `o`.
fn changed(a: &[[String; 4]], b: &[[String; 4]], f: usize) -> Vec<usize> {
    assert_eq!(a.len(), b.len());
    (0..a.len()).filter(|&i| a[i][f] != b[i][f]).collect()
}
const SIX: [(&str, i64); 6] = [("a", 1), ("b", 2), ("c", 3), ("d", 4), ("e", 5), ("f", 6)];
/// Runs `entry` over SIX, edits `d` (read by link 1), reruns, and returns both snapshots.
async fn edit_d(e: &Env, entry: &str) -> (Vec<[String; 4]>, Vec<[String; 4]>) {
    e.p.define("t", table(&SIX)).await.unwrap();
    let mut g = GraphSpec::default();
    rows(&mut g, "o", entry);
    e.run(&g, &[]).await;
    let before = e.chain_rows().await;
    e.p.update("t", "d", table(&[("d", 40)])).await.unwrap();
    e.run(&g, &[]).await;
    let after = e.chain_rows().await;
    let y: Vec<_> = after.iter().map(|r| r[2].as_str()).collect();
    assert_eq!(y, ["10", "20", "30", "400", "50", "60"], "the output equals a fresh run");
    (before, after)
}
#[tokio::test]
async fn restart_voids_after_the_restart_link_then_appends() {
    let e = open("restart_voids_after_the_restart_link_then_appends").await;
    let (before, after) = edit_d(&e, "sum").await;
    // Link 0 (a, b) hits; link 1 restarts from link 0's state, and link 2 follows a new state.
    assert_eq!(changed(&before, &after, 3), [2, 3, 4, 5], "computed again");
    let pos = |r: &[String; 4]| r[0].split('.').map(|p| p.parse().unwrap()).collect::<Vec<i64>>();
    for (old, new) in before.iter().zip(&after) {
        let (old, new) = (pos(old), pos(new));
        assert_eq!((old.len(), old[0]), (3, new[0]), "[block, k, i] under the chain's block");
        assert_eq!(old[1..], new[1..], "a recomputed link takes its old place");
    }
    let distinct = "SELECT CAST(count(DISTINCT _pos) AS VARCHAR) FROM o";
    assert_eq!(e.sql(distinct).await, ["6"], "the replaced rows are voided");
}
#[tokio::test]
async fn early_cutoff_keeps_later_links_and_their_rows() {
    let e = open("early_cutoff_keeps_later_links_and_their_rows").await;
    let (before, after) = edit_d(&e, "count").await;
    // Link 1 recomputes to the same state digest (2 more rows read), so link 2 hits again.
    assert_eq!(changed(&before, &after, 3), [2, 3], "only link 1 ran again");
    assert_eq!(changed(&before, &after, 2), [3], "later links keep their rows; only d's y changed");
}
#[tokio::test]
async fn parent_call_key_change_aborts_expansion_only_then() {
    let e = open("parent_call_key_change_aborts_expansion_only_then").await;
    let t = |x: i64, label: &str| {
        let label: ArrayRef = Arc::new(StringArray::from(vec![label]));
        let id: ArrayRef = Arc::new(StringArray::from(vec!["p"]));
        batch(vec![("_id", id), ("x", ints([x])), ("label", label)])
    };
    e.p.define("t", t(-1, "first")).await.unwrap();
    let mut g = GraphSpec::default();
    rows(&mut g, "o", "children");
    g.targets.insert(Target::Table("t".into())); // a listed editable input is live (execution.md)
    let job = e.p.run(&g).await.unwrap();
    let count = "SELECT CAST(count(*) AS VARCHAR) FROM o";
    let n = async || e.sql(count).await[0].parse::<u64>().unwrap();
    eventually(DEADLINE, async || n().await > 0).await;
    e.p.update("t", "p", t(-1, "relabelled")).await.unwrap();
    let (seen, mut last) = (n().await, 0);
    eventually(DEADLINE, async || {
        let now = n().await; // a restart would void the children sent so far
        assert!(now >= last, "the relabel (same call key) restarted the parent: {now} < {last}");
        last = now;
        now > 2 * seen
    })
    .await;
    e.p.update("t", "p", t(3, "relabelled")).await.unwrap();
    let state = tokio::time::timeout(DEADLINE, e.p.wait(&job)).await.map(Result::unwrap);
    assert_eq!(state, Ok(JobState::Succeeded), "x = 3 ends the endless parent; o has {} rows", n().await);
    let children = e.sql("SELECT CAST(c AS VARCHAR) FROM o ORDER BY _pos").await;
    assert_eq!(children, ["300", "301", "302"], "unsent chunks dropped, sent ones voided");
}
#[tokio::test]
async fn refresh_voids_are_deletes_and_cascade() {
    let e = open("refresh_voids_are_deletes_and_cascade").await;
    e.p.define("t", table(&[("a", 2), ("b", 1)])).await.unwrap();
    let mut g = GraphSpec::default();
    rows(&mut g, "o", "children");
    g.view("v", "SELECT _id, c, t FROM o");
    e.run(&g, &[]).await;
    let first = e.sql("SELECT CAST(max(t) AS VARCHAR) FROM v").await;
    e.run(&g, &["children"]).await;
    for table in ["o", "v"] {
        let q = format!("SELECT concat_ws('|', c, t > {}) FROM {table} ORDER BY _pos", first[0]);
        assert_eq!(e.sql(&q).await, ["200|true", "201|true", "100|true"], "{table}");
    }
}
#[tokio::test]
async fn set_view_needs_no_commit_wait() {
    let e = open("set_view_needs_no_commit_wait").await;
    e.p.define("t", table(&SIX)).await.unwrap();
    let mut g = GraphSpec::default();
    rows(&mut g, "o", "sum");
    // A stored view selects `_id` (contract sql.md), an aggregate's too.
    g.view(
        "v",
        "SELECT 'all' AS _id, CAST(count(*) AS VARCHAR) || '|' || CAST(sum(y) AS VARCHAR) AS n FROM o",
    );
    e.run(&g, &[]).await;
    assert_eq!(e.sql("SELECT n FROM v").await, ["6|210"]);
}
#[tokio::test]
async fn a_lease_writing_more_files_than_its_first_id_block_commits() {
    // 40 yields and 20 checkpoint packs need 60 file ids; the first block holds 16 (M4 hang).
    let e = open("a_lease_writing_more_files_than_its_first_id_block_commits").await;
    let names: Vec<String> = (0..40).map(|i| format!("r{i:02}")).collect();
    let t: Vec<(&str, i64)> = names.iter().zip(1..).map(|(n, x)| (n.as_str(), x)).collect();
    e.p.define("t", table(&t)).await.unwrap();
    let mut g = GraphSpec::default();
    rows(&mut g, "o", "count");
    e.run(&g, &[]).await;
    assert_eq!(e.sql("SELECT CAST(count(*) AS VARCHAR) FROM o").await, ["40"]);
}
#[tokio::test]
async fn a_worker_killed_mid_call_restarts_and_rewrites_its_rows() {
    // The rows a, b, c the killed call committed are the restarted call's to rewrite, not duplicates.
    let e = open("a_worker_killed_mid_call_restarts_and_rewrites_its_rows").await;
    unsafe { std::env::set_var(DIED, e._s.dir.path().join("died")) }; // the workers inherit it
    e.p.define("t", table(&SIX)).await.unwrap();
    // Slow manifest PUTs keep each round in flight, so the next round builds on it (`pipeline`):
    // on the one whose part holds the old `Seen` row and its void, the rewrite was "written twice".
    for t in 1..=32 {
        let (put, slow) = (fg_testkit::Op::Put, fg_testkit::Action::Delay(Duration::from_millis(100)));
        e._s.faults.inject(put, &format!("tables/{t}/_versions"), slow);
    }
    // As Python's `p.table("o", op(...))`: the call's rows in its hidden table, keyed by `id`, copied into `o`.
    let mut g = GraphSpec::default();
    rows(&mut g, "_dies", "dies");
    let Some(Node::Rows { id_field, .. }) = g.nodes.get_mut(&Name::Rows("_dies".into())) else {
        unreachable!()
    };
    *id_field = "id".into();
    g.write("o", "_dies");
    e.run(&g, &[]).await;
    let q = "SELECT concat_ws(':', CAST(y AS VARCHAR), CAST(n AS VARCHAR)) FROM o ORDER BY _pos";
    let rows = ["10", "20", "2", "30", "40", "4", "50", "60", "6"]; // each Seen record after its rows
    assert_eq!(e.sql(q).await, rows);
    assert!(e._s.dir.path().join("died").exists(), "the first call died");
}
