//! Store requests, catalog transactions and Link messages of the live `.local` rows of
//! docs/requests.md (`follow.*`, `actor.*`), warm, from its fixture: `t` holds 100 rows in one
//! fragment; `y = f(x)` is a stored 1→1 op with `max_items=1`, run `follow=True` (with 5 views of
//! `t.y` for `follow.views5`); actor `a` answers each call, and its method `ckpt` checkpoints. A
//! follow lease commits at the interval, so the `follow` rows use a short one. Each row is exactly
//! its target.

use arrow_array::{ArrayRef, Int64Array, LargeBinaryArray, RecordBatch, StringArray};
use arrow_array::{cast::AsArray, types::Int64Type};
use fg_coordinator::Catalog;
use fg_embed::{Config, Embed};
use fg_link::Link;
use fg_logic::ir::{BatchSpec, GraphSpec, Name, Node, OpSpec};
use fg_model::ids::Key;
use fg_model::rpc::{RunOptions, Submit};
use fg_model::wire::{ActorCall, CallStats, Checkpoint, Mark, Msg, Reply, Return, Rpc};
use fg_store::objstore::Store;
use fg_testkit::{Counts, TempStore, eventually, transactions};
use std::{sync::Arc, time::Duration};

/// Serves `y = x` and actor `a` (each reply is its argument), and exits, when re-executed as a
/// worker.
async fn worker() {
    let Ok(path) = std::env::var(fg_link::WORKER_ENV) else { return };
    let link = Link::dial(path.as_ref()).await.unwrap();
    while let Some(s) = link.accept().await {
        tokio::spawn(async move {
            let send = async |m: Msg| s.send(m).await.unwrap();
            while let Ok(Some(m)) = s.recv().await {
                match m {
                    Msg::Call(call) => {
                        let y = RecordBatch::try_from_iter([("y", call.args.column(0).clone())]).unwrap();
                        send(Msg::Batch(y)).await;
                        send(Msg::Mark(Mark::End)).await;
                    }
                    Msg::ActorCall(ActorCall { method, body, .. }) => {
                        let value = RecordBatch::try_from_iter([("value", body.column(0).clone())]).unwrap();
                        send(Msg::Return(Return { row: 0, read: vec![], body: value })).await;
                        if method == "ckpt" {
                            let state: ArrayRef = Arc::new(LargeBinaryArray::from_vec(vec![&b"s"[..]]));
                            let body = RecordBatch::try_from_iter([("state", state)]).unwrap();
                            send(Msg::Checkpoint(Checkpoint { row: 0, read: vec![], body })).await;
                        }
                        send(Msg::Stats(CallStats::default())).await;
                    }
                    _ => {} // the `Init` an actor stream starts with
                }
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
/// `y = f(x)` on `t` and `views` views of `t.y`, submitted `follow=True`.
fn follow(views: usize) -> Rpc {
    let (mut g, mut f) = (GraphSpec::default(), OpSpec::new("f", Key([1; 16]), "rust-test", "f"));
    f.exec.batch = Some(BatchSpec { max_items: 1, max_cost: None, cost: None, max_wait_ms: 0 });
    g.column("t", "y", &f, &["x"]);
    (0..views).for_each(|i| g.view(&format!("v{i}"), &format!("SELECT _id, y + {i} AS w FROM t")));
    let options = RunOptions { follow: true, ..Default::default() };
    Rpc::Run(Box::new(Submit { ir: g.encode(), options, ..Default::default() }))
}
/// Opens actor `a`, an instance of op `acc`.
fn actor() -> Rpc {
    let (mut g, op) = (GraphSpec::default(), OpSpec::new("acc", Key([3; 16]), "rust-test", "acc"));
    let node = Node::Actor { op, params: Default::default(), constants: Key::default() };
    g.nodes.insert(Name::Actor("a".into()), node);
    Rpc::ActorOpen { name: "a".into(), ir: g.encode(), idle_s: None, bundle: None, workers: vec![] }
}
/// The one integer `q` answers, or -1 while it fails (a view not made yet).
async fn n(p: &Embed, q: &str) -> i64 {
    let got = p.sql(q).await.ok();
    got.and_then(|b| Some(b.first()?.column(0).as_primitive::<Int64Type>().value(0))).unwrap_or(-1)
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
/// The catalog tables and indexes each write transaction from the `from`th on wrote: the WAL's
/// pages of each, named by `dbstat`.
async fn written(db: &std::path::Path, from: u32) -> Vec<String> {
    use sqlx::Connection;
    let url = format!("sqlite://{}?mode=ro", db.display());
    let mut c = sqlx::SqliteConnection::connect(&url).await.unwrap();
    let q = sqlx::query_as::<_, (String, i64)>("SELECT name, pageno FROM dbstat");
    let pages = q.fetch_all(&mut c).await.unwrap_or_default();
    let name = |p: u32| pages.iter().find(|r| r.1 == p as i64).map_or(format!("page {p}"), |r| r.0.clone());
    let txs = fg_testkit::transaction_pages(db).into_iter().enumerate().skip(from as usize);
    txs.map(|(i, ps)| {
        let names: std::collections::BTreeSet<String> = ps.into_iter().map(name).collect();
        format!("tx {i}: {}", names.into_iter().collect::<Vec<_>>().join(" "))
    })
    .collect()
}
const ROWS: &str = "follow.append follow.views5 actor.call actor.ckpt";

#[tokio::test]
async fn live_requests_match_requests_md() {
    worker().await;
    if !fg_testkit::mvp(4) {
        return;
    }
    let exe = std::env::current_exe().unwrap().display().to_string();
    let quiet = format!("exec {exe} --exact live_requests_match_requests_md --nocapture >/dev/null 2>&1");
    let (deadline, mut over) = (Duration::from_secs(30), vec![]);
    for row in ROWS.split_whitespace() {
        let s = TempStore::default();
        let db = s.dir.path().join("catalog.sqlite");
        let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
        let cat = Catalog::open(db.to_str().unwrap()).await.unwrap();
        let mut config = Config::new(store, cat.clone());
        let argv = vec!["/bin/sh".into(), "-c".into(), quiet.clone()];
        config.launchers = vec![fg_node::Launcher { lang: "rust-test".into(), argv }];
        let live = row.starts_with("follow");
        config.commit_interval = Duration::from_millis(if live { 100 } else { 3_600_000 });
        let p = Embed::open(config).await.unwrap();
        let rpc = async |r, b| p.rpc(r, b).await.unwrap().0;
        let (before, after) = if live {
            rpc(
                Rpc::Append { source_id: "t".into(), options: Default::default(), replace: true },
                rows(0..99),
            )
            .await;
            let views = if row == "follow.views5" { 5 } else { 0 };
            rpc(follow(views), vec![]).await;
            // Warm: every row of `t.y` and of each view is committed, plus one warm-up append so
            // the node's commit-log cache is caught up before the measured append.
            let mut counts = vec!["SELECT CAST(count(y) AS BIGINT) FROM t".to_string()];
            counts.extend((0..views).map(|i| format!("SELECT CAST(count(w) AS BIGINT) FROM v{i}")));
            let wait_n = async |want: i64| {
                eventually(deadline, async || {
                    for q in &counts {
                        if n(&p, q).await != want {
                            return false;
                        }
                    }
                    true
                })
                .await;
            };
            wait_n(99).await;
            rpc(
                Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
                rows(99..100),
            )
            .await;
            wait_n(100).await;
            // The views' heads, read from the shared catalog: no store request and no write.
            let heads = async || {
                let mut heads = vec![];
                for i in 0..views {
                    let v = cat.table_id(&format!("v{i}")).await.unwrap().expect("a view");
                    heads.push(cat.head(v).await.unwrap());
                }
                heads
            };
            let was = heads().await;
            let from = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap().as_micros() as i64;
            let before = state(&s, &db, &p);
            rpc(
                Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
                rows(100..101),
            )
            .await;
            // Its round's Ack comes after the round's catalog transaction and notices; the views'
            // rows may commit in a round of their own.
            eventually(deadline, async || p.links().sent("Ack") > before.1[2]).await;
            eventually(deadline, async || heads().await.iter().zip(&was).all(|(now, was)| now > was)).await;
            let mut after = state(&s, &db, &p);
            // What the catalog wrote since the append, to name each transaction on a mismatch.
            for t in cat.tables().await.unwrap() {
                for v in cat.versions(t.id).await.unwrap().into_iter().filter(|v| v.committed.0 >= from) {
                    after.2.push(format!("version {}@{} r{:?} {:?}", t.name, v.version, v.round, v.kind));
                }
            }
            after.2.extend(written(&db, before.0.tx).await);
            // The window holds all the append's work: no row is still to be computed or rewritten.
            for q in &counts {
                assert_eq!(n(&p, q).await, 101, "{row}: {q} right after the window");
            }
            (before, after)
        } else {
            let Reply::Actor(routes) = rpc(actor(), vec![]).await else { panic!("ActorOpen answers routes") };
            let link = Link::dial(routes[0].addr.as_ref()).await.unwrap();
            let a = link.open(&format!("actor/a/0/{}", routes[0].ticket)).await.unwrap();
            let x: ArrayRef = Arc::new(Int64Array::from(vec![1]));
            let call = async |seq: u64, method: &str| {
                let body = RecordBatch::try_from_iter([("x", x.clone())]).unwrap();
                a.send(Msg::ActorCall(ActorCall { seq, method: method.into(), body })).await.unwrap();
                assert!(matches!(a.recv().await, Ok(Some(Msg::Return(_)))), "{row}: call {seq} returns");
            };
            call(0, "call").await; // warm: the actor's process runs
            let before = state(&s, &db, &p);
            call(1, if row == "actor.ckpt" { "ckpt" } else { "call" }).await;
            (before, state(&s, &db, &p))
        };
        let (got, m, seen) = after;
        let kinds: Vec<u64> = m.iter().zip(before.1).map(|(a, b)| a - b).collect();
        // Requests are since the last take, transactions since the start.
        let got = Counts { tx: got.tx - before.0.tx, m: kinds.iter().sum::<u64>() as u32, ..got };
        over.extend(got.off(&format!("{row}.local"), &[&[format!("M {kinds:?}")], &seen[..]].concat()));
    }
    assert!(over.is_empty(), "rows off their requests.md target:\n{}", over.join("\n"));
}
