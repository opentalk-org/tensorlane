//! Object-store requests, catalog transactions and Link messages of each `.local` row of
//! docs/requests.md, warm, against its fixture: `t` holds 100 rows in one fragment, and
//! `y = f(x)` is a stored 1→1 op with `max_items=1`.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_embed::{Config, Embed};
use fg_link::{Fault, Link};
use fg_logic::ir::{BatchSpec, GraphSpec, OpSpec};
use fg_model::{ids::Key, record::JobState, wire::Mark, wire::Msg, wire::Rpc};
use fg_store::{catalog::Catalog, objstore::Store};
use fg_testkit::{Action, Counts, Op, TempStore, cases, eventually};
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
fn rows(ids: std::ops::Range<i64>) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from_iter_values(ids.clone().map(|i| format!("k{i}"))));
    RecordBatch::try_from_iter([("_id", id), ("x", Arc::new(Int64Array::from_iter_values(ids)) as ArrayRef)])
        .unwrap()
}
/// `y = f(x)` on `t`, and `z = g(y)` for a chain.
fn graph(chain: bool) -> GraphSpec {
    let (mut g, mut f) = (GraphSpec::default(), OpSpec::new("f", Key([1; 16]), "rust-test", "f"));
    f.exec.batch = Some(BatchSpec { max_items: 1, max_cost: None, cost: None, max_wait_ms: 0 });
    g.column("t", "y", &f, &["x"]);
    if chain {
        g.column("t", "z", &OpSpec { name: "g".into(), op_key: Key([2; 16]), ..f }, &["y"]);
    }
    g
}
async fn run(p: &Embed, g: &GraphSpec) {
    let job = p.run(g).await.unwrap();
    assert_eq!(p.wait(&job).await.unwrap(), JobState::Succeeded);
}
/// Link messages of the kinds requests.md counts as `M`.
fn messages(p: &Embed) -> u32 {
    ["Lease", "Part", "Ack", "Notice", "Fence"].iter().map(|k| p.links().sent(k) as u32).sum()
}
/// Write transactions committed to the SQLite catalog at `db`: the commit frames of its WAL
/// (frame header: page, db size after a commit or 0, salts that match the WAL header's).
fn transactions(db: &std::path::Path) -> u32 {
    let wal = std::fs::read(db.with_extension("sqlite-wal")).unwrap_or_default();
    let be = |b: &[u8]| u32::from_be_bytes(b.try_into().unwrap());
    let Some(head) = wal.get(..32) else { return 0 };
    let frame = 24 + be(&head[8..12]) as usize;
    let frames = wal[32..].chunks_exact(frame).take_while(|f| f[8..16] == head[16..24]);
    frames.filter(|f| be(&f[4..8]) != 0).count() as u32
}
/// Row `id`'s target requests and transactions, and its `M`.
fn target(id: &str) -> (Counts, u32) {
    let row =
        include_str!("../../../docs/requests.md").lines().find(|l| l.starts_with(&format!("| `{id}` |")));
    let m = row.unwrap().split('|').nth(4).unwrap().split_whitespace().find_map(|w| w.strip_prefix('M'));
    (Counts::target(id), m.map_or(0, |m| m.parse().unwrap()))
}

#[tokio::test]
async fn local_requests_match_requests_md() {
    worker().await;
    let exe = std::env::current_exe().unwrap().display().to_string();
    let argv = vec![exe, "--exact".into(), "local_requests_match_requests_md".into(), "--nocapture".into()];
    let (deadline, mut failed) = (Duration::from_secs(10), vec![]);
    // Each case: its row, whether `y` is computed before it acts, and its action.
    cases!(for (id, computed, act) in {
        "open" => ("open.local", false, "open"), "create" => ("table.create.local", false, "create"),
        "append" => ("edit.append.local", true, "append"), "update" => ("edit.update.local", true, "update"),
        "delete" => ("edit.delete.local", true, "delete"), "sync" => ("table.sync.local", true, "sync"),
        "same" => ("table.same.local", true, "same"), "submit" => ("run.submit.local", false, "submit"),
        "cold" => ("run.cold.local", false, "run"), "first" => ("run.first.local", false, "run"),
        "warm" => ("run.warm.local", true, "run"), "1pct" => ("run.1pct.local", true, "1pct"),
        "chain" => ("run.chain.local", false, "chain"), "wait" => ("job.wait.local", true, "wait"),
        "progress" => ("job.progress.local", true, "progress"), "sql" => ("sql.small.local", true, "sql"),
        "id" => ("sql.id.local", true, "id"), "get" => ("get.local", true, "get"),
        "multi" => ("round.multi.local", false, "multi"),
    } {
        let s = TempStore::default();
        let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
        let db = s.dir.path().join("catalog.sqlite");
        let cat = Catalog::open(db.to_str().unwrap()).await.unwrap();
        let mut config = Config::new(store.clone(), cat.clone());
        config.launchers = vec![fg_node::Launcher { lang: "rust-test".into(), argv: argv.clone() }];
        config.commit_interval = Duration::from_secs(3600);
        let p = Embed::open(config).await.unwrap();
        let mut job = None;
        if act != "open" {
            p.define("t", rows(0..100)).await.unwrap();
        }
        if computed {
            job = Some(p.run(&graph(false)).await.unwrap());
            assert_eq!(p.wait(&job.unwrap()).await.unwrap(), JobState::Succeeded);
        }
        if act == "1pct" {
            p.rpc(Rpc::Append { table: "t".into() }, vec![rows(100..101)]).await.unwrap();
        }
        let (mut tx, mut m, mut log) = (transactions(&db), messages(&p), s.faults.take_requests());
        log.clear();
        let (mut got_tx, mut got_m) = (0, 0);
        match act {
            "open" => (tx, m) = (0, 0),
            "create" => p.define("u", rows(0..100)).await.unwrap(),
            "append" => drop(p.rpc(Rpc::Append { table: "t".into() }, vec![rows(100..101)]).await.unwrap()),
            "update" => p.update("t", "k5", rows(5..6)).await.unwrap(),
            "delete" => drop(p.rpc(Rpc::Delete { table: "t".into(), ids: vec!["k5".into()] }, vec![]).await.unwrap()),
            "sync" => p.define("t", rows(1..101)).await.unwrap(),
            "same" => p.define("t", rows(0..100)).await.unwrap(),
            "submit" => {
                // Data reads block, so what is counted is the submit and its lease.
                let t = cat.table_id("t").await.unwrap().unwrap();
                s.faults.inject(Op::Get, &format!("{}/data/", store.table_path(t)), Action::Block);
                job = Some(p.run(&graph(false)).await.unwrap());
                eventually(deadline, async || p.links().sent("Lease") > 0).await;
                log.extend(s.faults.take_requests());
                (got_tx, got_m) = (transactions(&db) - tx, messages(&p) - m);
                s.faults.clear(&format!("{}/data/", store.table_path(t)));
                assert_eq!(p.wait(&job.unwrap()).await.unwrap(), JobState::Succeeded);
            }
            "run" | "1pct" => run(&p, &graph(false)).await,
            "chain" => run(&p, &graph(true)).await,
            "wait" => drop(p.wait(&job.unwrap()).await.unwrap()),
            "progress" => drop(p.rpc(Rpc::Progress { job: job.unwrap() }, vec![]).await.unwrap()),
            "sql" => drop(p.sql("SELECT x, y FROM t").await.unwrap()),
            "id" => drop(p.sql("SELECT y FROM t WHERE _id = 'k5'").await.unwrap()),
            "get" => drop(p.get("t", "y").await.unwrap()),
            _ => {
                // Only the round: counted from the moment the 3 parts (counted on send) are held.
                let mut g = GraphSpec::default();
                ["v1", "v2", "v3"].iter().for_each(|v| g.view(v, "SELECT _id, x FROM t"));
                p.links().inject("publish/", Fault::Hold);
                let job = p.run(&g).await.unwrap();
                eventually(deadline, async || p.links().held("publish/") == 3).await;
                (tx, m, log) = (transactions(&db), messages(&p) - 3, s.faults.take_requests());
                p.links().clear("publish/");
                assert_eq!(p.wait(&job).await.unwrap(), JobState::Succeeded);
            }
        }
        if act != "submit" {
            log.extend(s.faults.take_requests());
            (got_tx, got_m) = (transactions(&db) - tx, messages(&p) - m);
        }
        let got = (Counts { tx: got_tx, ..Counts::of(&log) }, got_m);
        if got != target(id) {
            let paths: Vec<_> = log.iter().map(|r| format!("{:?} {}", r.op, r.path)).collect();
            failed.push(format!("{id}: {got:?} != {:?}\n    {}", target(id), paths.join("\n    ")));
        }
    });
    assert!(failed.is_empty(), "rows off their requests.md target:\n{}", failed.join("\n"));
}
