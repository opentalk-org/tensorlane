//! Store requests, catalog transactions and Link messages of the `.local` rows of
//! docs/requests.md, warm, from its fixture: `t` holds 100 rows in one fragment; `y = f(x)` is a
//! stored 1→1 op with `max_items=1`. Each row is exactly its target.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_coordinator::Catalog;
use fg_embed::{Config, Embed};
use fg_link::{Fault, Link};
use fg_logic::ir::{BatchSpec, GraphSpec, OpSpec};
use fg_model::{ids::Key, wire::Mark, wire::Msg, wire::Rpc};
use fg_store::objstore::Store;
use fg_testkit::{Action, Counts, Op, TempStore, eventually, transactions};
use std::{sync::Arc, time::Duration};

/// Serves `y = x` and exits, when re-executed as a worker.
async fn worker() {
    let Ok(path) = std::env::var(fg_link::WORKER_ENV) else { return };
    let link = Link::dial(path.as_ref()).await.unwrap();
    while let Some(s) = link.accept().await {
        tokio::spawn(async move {
            while let Ok(Some(Msg::Call(call))) = s.recv().await {
                let y = RecordBatch::try_from_iter([("y", call.args.column(0).clone())]).unwrap();
                s.send(Msg::Batch(y)).await.unwrap();
                s.send(Msg::Mark(Mark::End)).await.unwrap();
            }
        });
    }
    std::process::exit(0);
}
fn rows(ids: std::ops::Range<i64>) -> Vec<RecordBatch> {
    let id: ArrayRef = Arc::new(StringArray::from_iter_values(ids.clone().map(|i| format!("k{i}"))));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(ids));
    vec![RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()]
}
/// `y = f(x)` on `t` (and `z = g(y)` for a chain), or 3 views of `t`.
fn graph(shape: &str) -> GraphSpec {
    let (mut g, mut f) = (GraphSpec::default(), OpSpec::new("f", Key([1; 16]), "rust-test", "f"));
    f.exec.batch = Some(BatchSpec { max_items: 1, max_cost: None, cost: None, max_wait_ms: 0 });
    match shape {
        "views" => ["v1", "v2", "v3"].iter().for_each(|v| g.view(v, "SELECT _id, x FROM t")),
        _ => g.column("t", "y", &f, &["x"]),
    }
    if shape == "chain" {
        g.column("t", "z", &OpSpec { name: "g".into(), op_key: Key([2; 16]), ..f }, &["y"]);
    }
    g
}
/// Requests and transactions so far (`M` 0), each request since the last take, and Link messages
/// (Lease, Part, Ack, Notice, Fence) by kind.
type Tally = (Counts, [u64; 5], Vec<String>);
fn state(s: &TempStore, db: &std::path::Path, p: &Embed) -> Tally {
    let (m, r) =
        (["Lease", "Part", "Ack", "Notice", "Fence"].map(|k| p.links().sent(k)), s.faults.take_requests());
    let seen = r.iter().map(|r| format!("{:?} {} {:?}", r.op, r.path, r.range)).collect();
    (Counts { tx: transactions(db), ..Counts::of(&r) }, m, seen)
}
const ROWS: &str = "open table.create edit.append edit.update edit.delete table.sync table.same run.submit
    run.cold run.first run.warm run.1pct run.chain job.wait job.progress sql.small sql.id get round.multi";
/// The rows that act before `y` is computed.
const BEFORE_Y: &str = "open table.create run.submit run.cold run.first run.chain round.multi";

#[tokio::test]
async fn local_requests_match_requests_md() {
    worker().await;
    let exe = std::env::current_exe().unwrap().display().to_string();
    // The worker is this test binary: its harness banner is not the fixture's, so it goes nowhere,
    // or `fg.logs` would hold it.
    let quiet = format!("exec {exe} --exact local_requests_match_requests_md --nocapture >/dev/null 2>&1");
    let argv = vec!["/bin/sh".into(), "-c".into(), quiet];
    let (deadline, data, mut over) = (Duration::from_secs(10), "tables/1/data/", vec![]);
    for row in ROWS.split_whitespace() {
        let (s, append) = (
            TempStore::default(),
            Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
        );
        let db = s.dir.path().join("catalog.sqlite");
        let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
        let mut config = Config::new(store, Catalog::open(db.to_str().unwrap()).await.unwrap());
        config.launchers = vec![fg_node::Launcher { lang: "rust-test".into(), argv: argv.clone() }];
        config.commit_interval = Duration::from_secs(3600);
        let (tx, p, y) = (transactions(&db), Embed::open(config).await.unwrap(), graph("y"));
        let run = async |g| p.wait(&p.run(g).await.unwrap()).await.unwrap();
        let rpc = async |r, b| drop(p.rpc(r, b).await.unwrap());
        // `open` is what `fg.project` does: `Embed::open`, `Open` (the root's claim), and the
        // in-process node's hello (its `fg.nodes` row).
        rpc(Rpc::Open { project: "p".into(), store: None }, vec![]).await;
        eventually(deadline, async || transactions(&db) > tx).await;
        let mut opened = state(&s, &db, &p);
        opened.0.tx -= tx;
        let define =
            |table: &str| Rpc::Append { source_id: table.into(), options: Default::default(), replace: true };
        if row != "open" {
            rpc(define("t"), rows(0..100)).await;
        }
        let job = if BEFORE_Y.contains(row) { None } else { Some(p.run(&y).await.unwrap()) };
        if let Some(job) = job {
            p.wait(&job).await.unwrap();
        }
        if row == "run.1pct" {
            rpc(append.clone(), rows(100..101)).await;
        }
        let (mut before, mut after) = (state(&s, &db, &p), None);
        match row {
            "open" => (before, after) = ((Counts::default(), before.1, vec![]), Some(opened)),
            "table.create" => rpc(define("u"), rows(0..100)).await,
            "edit.append" => rpc(append, rows(100..101)).await,
            "edit.update" => rpc(Rpc::Update { source_id: "t".into(), id: "k5".into() }, rows(5..6)).await,
            "edit.delete" => rpc(Rpc::Delete { source_id: "t".into(), ids: vec!["k5".into()] }, vec![]).await,
            "table.sync" => rpc(define("t"), rows(1..101)).await,
            "table.same" => rpc(define("t"), rows(0..100)).await,
            "run.submit" => {
                // The node's data reads block: what is counted is the submit and its lease.
                s.faults.inject(Op::Get, data, Action::Block);
                let job = p.run(&y).await.unwrap();
                eventually(deadline, async || p.links().sent("Lease") > before.1[0]).await;
                after = Some(state(&s, &db, &p));
                s.faults.clear(data);
                p.wait(&job).await.unwrap();
            }
            "run.chain" => drop(run(&graph("chain")).await),
            "job.wait" => drop(p.wait(&job.unwrap()).await.unwrap()),
            "job.progress" => rpc(Rpc::Progress { job: job.unwrap() }, vec![]).await,
            "sql.small" => drop(p.sql("SELECT x, y FROM t").await.unwrap()),
            "sql.id" => drop(p.sql("SELECT y FROM t WHERE _id = 'k5'").await.unwrap()),
            "get" => drop(p.get("t", "y").await.unwrap()),
            "round.multi" => {
                // The round alone: counted from the moment its 3 parts (counted when sent) are held.
                p.links().inject("publish/", Fault::Hold);
                let job = p.run(&graph("views")).await.unwrap();
                eventually(deadline, async || p.links().held("publish/") == 3).await;
                before = state(&s, &db, &p);
                p.links().clear("publish/");
                p.wait(&job).await.unwrap();
            }
            _ => drop(run(&y).await),
        }
        let (got, m, seen) = after.unwrap_or_else(|| state(&s, &db, &p));
        let kinds: Vec<u64> = m.iter().zip(before.1).map(|(a, b)| a - b).collect();
        // Requests are since the last take, transactions since the start.
        let got = Counts { tx: got.tx - before.0.tx, m: kinds.iter().sum::<u64>() as u32, ..got };
        over.extend(got.off(&format!("{row}.local"), &[&[format!("M {kinds:?}")], &seen[..]].concat()));
    }
    assert!(over.is_empty(), "rows off their requests.md target:\n{}", over.join("\n"));
}
