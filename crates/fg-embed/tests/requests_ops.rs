//! Store requests, catalog transactions and Link messages of the maintenance `.local` rows of
//! docs/requests.md (`restore`, `gc`, `compact`), from its fixture: `t` holds 100 rows in one
//! fragment; `y = f(x)` is a stored 1→1 op with `max_items=1`. `restore` is a fresh host's (`fg
//! server`): the store lease ‖ the newest snapshot, then `recover` into an empty catalog, with one
//! round (`y`) newer than the snapshot. `gc` collects `t`'s 10 old versions (10 deletes made
//! them). `compact` merges 8 fragments, each with its `y` run: 7 computed, then an update moves a
//! row and its cell to the 8th. Each row is exactly its target.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_coordinator::Catalog;
use fg_embed::{Config, Embed};
use fg_link::{Fault, Link};
use fg_logic::ir::{BatchSpec, GraphSpec, OpSpec};
use fg_model::{ids::Key, record::JobState, wire::Mark, wire::Msg, wire::Reply, wire::Rpc};
use fg_store::{commit::StoreCatalog, lease, objstore::Store};
use fg_testkit::{Counts, TempStore, eventually, transactions};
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
fn y() -> GraphSpec {
    let (mut g, mut f) = (GraphSpec::default(), OpSpec::new("f", Key([1; 16]), "rust-test", "f"));
    f.exec.batch = Some(BatchSpec { max_items: 1, max_cost: None, cost: None, max_wait_ms: 0 });
    g.column("t", "y", &f, &["x"]);
    g
}
/// Requests and transactions so far (`M` 0), each request since the last take, and Link messages
/// (Lease, Part, Ack, Notice, Fence) by kind; none with no `Embed` open.
type Tally = (Counts, [u64; 5], Vec<String>);
fn state(s: &TempStore, db: &std::path::Path, p: Option<&Embed>) -> Tally {
    let m = p.map_or([0; 5], |p| ["Lease", "Part", "Ack", "Notice", "Fence"].map(|k| p.links().sent(k)));
    let r = s.faults.take_requests();
    let seen = r.iter().map(|r| format!("{:?} {} {:?}", r.op, r.path, r.range)).collect();
    (Counts { tx: transactions(db), ..Counts::of(&r) }, m, seen)
}
const ROWS: &str = "restore gc compact";

#[tokio::test]
async fn ops_requests_match_requests_md() {
    worker().await;
    if !fg_testkit::mvp(5) {
        return;
    }
    let exe = std::env::current_exe().unwrap().display().to_string();
    let quiet = format!("exec {exe} --exact ops_requests_match_requests_md --nocapture >/dev/null 2>&1");
    let (deadline, mut over) = (Duration::from_secs(30), vec![]);
    for row in ROWS.split_whitespace() {
        let s = TempStore::default();
        let db = s.dir.path().join("catalog.sqlite");
        let store = || Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
        let mut config = Config::new(store(), Catalog::open(db.to_str().unwrap()).await.unwrap());
        let argv = vec!["/bin/sh".into(), "-c".into(), quiet.clone()];
        config.launchers = vec![fg_node::Launcher { lang: "rust-test".into(), argv }];
        config.commit_interval = Duration::from_secs(3600);
        let p = Embed::open(config).await.unwrap();
        let rpc = async |r, b| p.rpc(r, b).await.unwrap().0;
        let run = async || {
            let job = p.run(&y()).await.unwrap();
            assert_eq!(p.wait(&job).await.unwrap(), JobState::Succeeded);
        };
        rpc(Rpc::Append { source_id: "t".into(), options: Default::default(), replace: true }, rows(0..100))
            .await;
        let (before, after) = match row {
            "restore" => {
                let cat = Catalog::open(db.to_str().unwrap()).await.unwrap();
                cat.ve().snapshot_sqlite(&store()).await.unwrap();
                run().await; // the round after the snapshot: `t`'s cell run and a `fg.calls` fragment
                drop(p);
                s.faults.take_requests();
                let (fresh, store) = (TempStore::default(), store());
                let to = fresh.dir.path().join("catalog.sqlite");
                let holder = lease::Holder { id: "fresh".into(), addr: String::new(), clock: lease::wall() };
                let (held, ok) = futures::join!(
                    lease::acquire(&store, holder, false),
                    StoreCatalog::restore_sqlite(&store, &to)
                );
                let (_held, _) = (held.unwrap(), ok.unwrap());
                let restored = Catalog::open(to.to_str().unwrap()).await.unwrap();
                assert!(restored.table_id("t").await.unwrap().is_some(), "the snapshot's table is back");
                ((Counts::default(), [0; 5], vec![]), state(&s, &to, None))
            }
            "gc" => {
                for i in 0..10 {
                    rpc(Rpc::Delete { source_id: "t".into(), ids: vec![format!("k{i}")] }, vec![]).await;
                }
                let before = state(&s, &db, Some(&p));
                let gc = rpc(Rpc::Gc { target: Some("t".into()) }, vec![]).await;
                assert!(matches!(&gc, Reply::Gc(_)), "{gc:?}");
                (before, state(&s, &db, Some(&p)))
            }
            _ => {
                for i in 0..7 {
                    rpc(
                        Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
                        rows(100 + i..101 + i),
                    )
                    .await;
                }
                run().await; // 7 one-row fragments (the define's 100 rows are another size tier): under 8
                p.links().inject("lease/", Fault::Hold);
                rpc(Rpc::Update { source_id: "t".into(), id: "k5".into() }, rows(5..6)).await;
                // Counted from its lease, held: its Lease is counted as it is sent.
                eventually(deadline, async || p.links().held("lease/") == 1).await;
                let mut before = state(&s, &db, Some(&p));
                before.1[0] -= 1;
                p.links().clear("lease/");
                eventually(deadline, async || p.links().sent("Ack") > before.1[2]).await;
                (before, state(&s, &db, Some(&p)))
            }
        };
        let (got, m, seen) = after;
        let kinds: Vec<u64> = m.iter().zip(before.1).map(|(a, b)| a - b).collect();
        // Requests are since the last take, transactions since the start.
        let got = Counts { tx: got.tx - before.0.tx, m: kinds.iter().sum::<u64>() as u32, ..got };
        over.extend(got.off(&format!("{row}.local"), &[&[format!("M {kinds:?}")], &seen[..]].concat()));
    }
    assert!(over.is_empty(), "rows off their requests.md target:\n{}", over.join("\n"));
}
