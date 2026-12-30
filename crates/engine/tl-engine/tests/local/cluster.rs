//! Nodes over one store. Units, receipts, commits and cancellations cross a real mesh on loopback, and a server
//! can leave the code of projects to its workers.
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tl_core::{Error, Result};
use tl_engine::{ActorOutcome, ActorTurn, Engine, RetryRequest, RunSubmission, UnitExecutor, UnitRequest};
use tl_graph::{OpKind, OpNode};
use tl_mesh::Mesh;
use tl_refs::RefKeys;
use tl_types::{Emitted, PackReceipt, PeerInfo, RunStatus, WorkUnit};

use crate::nodes::{Node, node, pair, single};
use crate::rig::{appears, caller, compile, soon, submission, target};
use crate::worker::Worker;

const SOURCE: &str = "external numbers: { x: int }\nlet a = slow(numbers.x)\nlet b = inc(a.value)\n";
/// Enough rows for several units.
const ROWS: i64 = 40_000;

#[tokio::test(flavor = "multi_thread")]
async fn work_of_a_lost_peer_moves_to_the_others() {
    let (a, b) = pair().await;
    let source = compile(&a.rig.engine, SOURCE);
    // Each node owns a run. Its commit goes through the node that serves the branch.
    soon(a.rig.run(&source)).await;
    a.rig.append(&target(&source, "numbers"), 0..ROWS).await;
    assert_eq!(soon(b.rig.run(&source)).await.status, RunStatus::Succeeded);
    let sum = "SELECT sum(value) FROM \"a.tlane:b\"";
    assert_eq!(a.rig.ints(sum).await, [(1..=ROWS).sum::<i64>()]);
    assert_eq!(soon(a.rig.run(&source)).await.dispatched_units, 0);
    let workers = "SELECT id FROM workers ORDER BY id";
    assert_eq!(a.rig.texts(workers).await, ["a", "b"]);

    // Enough new rows for both of them.
    a.rig.append(&target(&source, "numbers"), 0..ROWS).await;
    let mut stuck = b.rig.calls.hang("slow");
    let run = async { a.rig.run(&source).await };
    let crash = async {
        stuck.recv().await.unwrap();
        // The calls that hang never return, but the next ones would.
        b.rig.calls.release("slow");
        a.rig.engine.handle_peer_crash("b").await.unwrap()
    };
    let (outcome, requeued) = soon(futures_util::future::join(run, crash)).await;
    assert!(!requeued.is_empty() && requeued.iter().all(|unit| unit.attempt > 1), "{requeued:?}");
    assert_eq!(outcome.status, RunStatus::Succeeded);
    assert_eq!(a.rig.ints(sum).await, [2 * (1..=ROWS).sum::<i64>()]);
}

#[tokio::test(flavor = "multi_thread")]
async fn any_node_can_cancel_a_run_and_only_its_owner_can_send_units() {
    let (a, b) = pair().await;
    let source = compile(&a.rig.engine, SOURCE);
    soon(a.rig.run(&source)).await;
    a.rig.append(&target(&source, "numbers"), [1]).await;
    let mut stuck = [a.rig.calls.hang("slow"), b.rig.calls.hang("slow")];
    let detached = RunSubmission { detach: true, ..submission(None) };
    let run = a.rig.engine.run(detached, &source).await.unwrap();
    let [first, second] = &mut stuck;
    soon(async {
        tokio::select! { _ = first.recv() => {}, _ = second.recv() => {} }
    })
    .await;

    let unit = WorkUnit {
        run_id: run.run_id.clone(),
        stage: "0".into(),
        node: target(&source, "a").node,
        partition: 0,
        attempt: 1,
        unit_key: Default::default(),
        persist: tl_graph::PersistMode::Stored,
        inputs: Vec::new(),
        selected_parents: None,
        prefer_peers: Vec::new(),
    };
    let refused = b.rig.engine.peer_service().unwrap().dispatch("b", unit).await;
    assert!(matches!(refused, Err(Error::PermissionDenied(_))), "{refused:?}");

    assert!(b.rig.engine.cancel(&caller(), &run.run_id).await.unwrap());
    appears(&a.rig, &RefKeys::failed(&run.run_id)).await;
    assert_eq!(a.rig.ints("SELECT count(*) FROM \"a.tlane:b\"").await, [0]);
}

const MIXED: &str =
    "external numbers: { x: int }\nlet a = slow(numbers.x)\nlet v = sql`SELECT x FROM ${numbers}`\n";

/// A server that keeps the code of projects out.
struct Secluded(Arc<Worker>);

#[async_trait]
impl UnitExecutor for Secluded {
    async fn execute(&self, request: UnitRequest) -> Result<PackReceipt> {
        assert!(self.accepts(&request.operation), "{} ran on the server", request.operation.id);
        self.0.execute(request).await
    }
    fn accepts(&self, op: &OpNode) -> bool {
        !matches!(op.kind, OpKind::Compute { .. })
    }
    async fn invoke_actor(&self, turn: ActorTurn) -> Result<ActorOutcome> {
        self.0.invoke_actor(turn).await
    }
    async fn cancel_run(&self, run_id: &str) -> u64 {
        self.0.cancel_run(run_id).await
    }
}

/// Say what `node` offers, until `at` has heard it.
async fn offer(node: &Node, cpu_millis: u32, at: &Node) {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    let info = PeerInfo { cpu_millis, heartbeat_ms: now.as_millis() as u64, ..node.info.clone() };
    node.mesh.heartbeat(&info).await.unwrap();
    let heard = |peer: &PeerInfo| peer.peer_id == info.peer_id && peer.cpu_millis == cpu_millis;
    soon(async {
        while !at.mesh.peers().await.unwrap().iter().any(heard) {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_secluded_server_leaves_compute_to_workers_and_refuses_it_without_any() {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let authority = crate::nodes::Authority::new();
    let server = node(&dir, &authority, "a", |worker| Arc::new(Secluded(worker))).await;
    offer(&server, 0, &server).await;
    let source = compile(&server.rig.engine, MIXED);
    let view = RunSubmission { targets: vec![target(&source, "v")], ..submission(None) };
    // SQL is no code of a project.
    let ran = soon(server.rig.engine.run(view, &source)).await.unwrap();
    assert_eq!(ran.status, RunStatus::Succeeded);
    server.rig.append(&target(&source, "numbers"), 0..3).await;
    let refused = soon(server.rig.run(&source)).await;
    assert_eq!(refused.status, RunStatus::Partial, "the rows are kept, the calls are refused");

    let worker = node(&dir, &authority, "b", |worker| worker).await;
    offer(&worker, 8000, &server).await;
    let compute = || soon(server.rig.run(&source));
    assert_eq!(compute().await.status, RunStatus::Succeeded);
    assert_eq!(server.rig.ints("SELECT value FROM \"a.tlane:a\"").await, [0, 1, 2]);
    // One that drains is no worker any more.
    offer(&worker, 0, &server).await;
    server.rig.append(&target(&source, "numbers"), 3..4).await;
    assert_eq!(compute().await.status, RunStatus::Partial);
}

static WATCHED: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Tells whose runs it works for.
struct Watchful(Arc<Worker>);

#[async_trait]
impl UnitExecutor for Watchful {
    async fn execute(&self, request: UnitRequest) -> Result<PackReceipt> {
        self.0.execute(request).await
    }
    fn own_run(&self, _: &str, owner: &str) {
        WATCHED.lock().unwrap().push(format!("own {owner}"));
    }
    fn finish_run(&self, _: &str) {
        WATCHED.lock().unwrap().push("finish".into());
    }
    async fn invoke_actor(&self, turn: ActorTurn) -> Result<ActorOutcome> {
        self.0.invoke_actor(turn).await
    }
    async fn cancel_run(&self, run_id: &str) -> u64 {
        self.0.cancel_run(run_id).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_knows_whose_units_it_runs_until_the_last_is_done() {
    let node = single(|worker| Arc::new(Watchful(worker))).await;
    let source = compile(&node.rig.engine, "external numbers: { x: int }\nlet a = slow(numbers.x)\n");
    assert_eq!(soon(node.rig.run(&source)).await.status, RunStatus::Succeeded);
    let seen = WATCHED.lock().unwrap().clone();
    assert!(seen.contains(&"own a".to_owned()), "{seen:?}");
    let count = |word: &str| seen.iter().filter(|said| said.starts_with(word)).count();
    assert!(count("finish") >= 1 && count("finish") <= count("own"), "{seen:?}");
    assert_eq!(seen.last().map(String::as_str), Some("finish"));
}

/// What the calls of `Forgetful` had to repeat.
static REPEATED: Mutex<Vec<Emitted>> = Mutex::new(Vec::new());

fn left() -> Emitted {
    Emitted { positions: [("pos:0".to_owned(), (2, false))].into(), ..Emitted::default() }
}

/// How it fails.
static FAILURE: Mutex<Error> = Mutex::new(Error::PlanStale);

/// Fails the first call of each run in the middle of its iterator, unless an earlier run did.
struct Forgetful(Arc<Worker>);

#[async_trait]
impl UnitExecutor for Forgetful {
    async fn execute(&self, request: UnitRequest) -> Result<PackReceipt> {
        if let Some(evidence) = &request.evidence {
            let mut known = evidence.lock().unwrap();
            REPEATED.lock().unwrap().push(known.clone());
            if *known == Emitted::default() {
                *known = left();
                return Err(FAILURE.lock().unwrap().clone());
            }
        }
        self.0.execute(request).await
    }
    async fn invoke_actor(&self, turn: ActorTurn) -> Result<ActorOutcome> {
        self.0.invoke_actor(turn).await
    }
    async fn cancel_run(&self, run_id: &str) -> u64 {
        self.0.cancel_run(run_id).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retry_knows_what_an_iterator_call_on_another_peer_did() {
    // The function failed, or its process.
    let text = || "lost the connection".to_owned();
    for error in [Error::Call(text()), Error::Runtime(text())] {
        REPEATED.lock().unwrap().clear();
        *FAILURE.lock().unwrap() = error;
        an_iterator_fails_on_another_peer().await;
    }
}

async fn an_iterator_fails_on_another_peer() {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let authority = crate::nodes::Authority::new();
    let server = node(&dir, &authority, "a", |worker| Arc::new(Secluded(worker))).await;
    offer(&server, 0, &server).await;
    let worker = node(&dir, &authority, "b", |worker| Arc::new(Forgetful(worker))).await;
    offer(&worker, 8000, &server).await;
    let source = "let numbers = [1, 2, 3]\nlet sum = total(numbers.value group all)\n";
    let source = compile(&server.rig.engine, source);
    let failed = soon(server.rig.run(&source)).await;
    assert_eq!(failed.status, RunStatus::Failed);
    let messages = server.rig.texts("SELECT message FROM errors").await;
    assert!(messages.len() == 1 && messages[0].contains("lost the connection"), "{messages:?}");
    let retry = RetryRequest {
        caller: caller(),
        branch: "main".into(),
        run_id: failed.run_id,
        only_errors: true,
        filter: None,
        new_run: None,
        secrets: Default::default(),
    };
    let retried = soon(server.rig.engine.retry(retry, &source)).await.unwrap();
    assert_eq!(retried.status, RunStatus::Succeeded);
    assert_eq!(*REPEATED.lock().unwrap(), [Emitted::default(), left()]);
    assert_eq!(server.rig.ints("SELECT value FROM \"a.tlane:sum\"").await, [6]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_peers_still_passes_rows_on_in_memory() {
    let node = single(|worker| worker).await;
    let source = compile(
        &node.rig.engine,
        "external numbers: { x: int }\ntemp let a = double(numbers.x)\nstore let b = inc(a.value)\n",
    );
    soon(node.rig.run(&source)).await;
    node.rig.append(&target(&source, "numbers"), [1, 2]).await;
    node.rig.calls.chains();
    assert_eq!(soon(node.rig.run(&source)).await.status, RunStatus::Succeeded);
    let chains = node.rig.calls.chains();
    assert_eq!((chains.len(), chains[0].len()), (1, 2));
}
