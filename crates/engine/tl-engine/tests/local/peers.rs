//! What a run owner accepts from the peers that work for it, and what peers accept from each other.
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};

use async_trait::async_trait;
use tl_core::{Error, Result, runtime};
use tl_engine::{ActorOutcome, ActorTurn, Engine, RunSubmission, UnitExecutor, UnitRequest};
use tl_mesh::{BatchCommitRequest, BatchCommitResult, OwnerConfig};
use tl_refs::RefKeys;
use tl_tables::Tables;
use tl_types::{PackReceipt, ReadSet, RunStatus, WorkUnit};

use crate::nodes::{Node, pair, single};
use crate::rig::{appears, caller, compile, soon, submission, target};
use crate::worker::Worker;

const SOURCE: &str = "external numbers: { x: int }\nlet a = slow(numbers.x)\n";

/// A worker that keeps its rows to itself.
struct Forgetful(Arc<Worker>);

#[async_trait]
impl UnitExecutor for Forgetful {
    async fn execute(&self, request: UnitRequest) -> Result<PackReceipt> {
        Ok(PackReceipt { durable: false, ..self.0.execute(request).await? })
    }
    async fn invoke_actor(&self, turn: ActorTurn) -> Result<ActorOutcome> {
        self.0.invoke_actor(turn).await
    }
    async fn cancel_run(&self, run_id: &str) -> u64 {
        self.0.cancel_run(run_id).await
    }
}

async fn with_rows(node: &Node, rows: i64) -> tl_graph::Compilation {
    let source = compile(&node.rig.engine, SOURCE);
    soon(node.rig.run(&source)).await;
    node.rig.append(&target(&source, "numbers"), 0..rows).await;
    node.rig.calls.take("slow");
    source
}

#[tokio::test(flavor = "multi_thread")]
async fn a_unit_that_a_worker_could_not_run_is_tried_again() {
    let node = single(|worker| worker).await;
    let source = with_rows(&node, 1).await;
    let head = node.rig.head().await;
    let tries = Arc::new(AtomicU32::new(0));
    // How often the machine fails before it recovers.
    let failing = |times: u32| {
        tries.store(0, SeqCst);
        let count = tries.clone();
        node.rig.calls.set("slow", move |x| match count.fetch_add(1, SeqCst) {
            tried if tried < times => Err(runtime("the machine is out of memory")),
            _ => Ok(vec![x]),
        });
    };
    failing(u32::MAX);
    assert_eq!(soon(node.rig.run(&source)).await.status, RunStatus::Failed);
    assert_eq!(tries.load(SeqCst), OwnerConfig::default().max_attempts);
    assert_eq!(node.rig.head().await, head);

    failing(2);
    assert_eq!(soon(node.rig.run(&source)).await.status, RunStatus::Succeeded);
    assert_eq!(tries.load(SeqCst), 3);
    assert_eq!(node.rig.ints("SELECT value FROM \"a.tlane:a\"").await, [0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_result_that_is_not_stored_does_not_count() {
    let node = single(|worker| Arc::new(Forgetful(worker))).await;
    let source = compile(&node.rig.engine, SOURCE);
    // Not even one without rows.
    let run = soon(node.rig.submit(&source, None)).await;
    assert!(!matches!(run.as_ref().map(|run| run.status), Ok(RunStatus::Succeeded)), "{run:?}");
    assert_eq!(node.rig.head().await, None);
}

fn unit(run_id: &str, source: &tl_graph::Compilation) -> WorkUnit {
    WorkUnit {
        run_id: run_id.into(),
        stage: "0".into(),
        node: target(source, "a").node,
        partition: 0,
        attempt: 1,
        unit_key: Default::default(),
        persist: tl_graph::PersistMode::Stored,
        inputs: Vec::new(),
        selected_parents: None,
        prefer_peers: Vec::new(),
    }
}

fn is_denied<T>(result: &Result<T>) -> bool {
    matches!(result, Err(Error::PermissionDenied(_)))
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_owner_of_a_run_speaks_for_it() {
    let (a, b) = pair().await;
    let source = with_rows(&a, 1).await;
    let mut stuck = [a.rig.calls.hang("slow"), b.rig.calls.hang("slow")];
    let detached = RunSubmission { detach: true, ..submission(None) };
    let run = a.rig.engine.run(detached, &source).await.unwrap().run_id;
    let [first, second] = &mut stuck;
    soon(async {
        tokio::select! { _ = first.recv() => {}, _ = second.recv() => {} }
    })
    .await;

    let door = b.rig.engine.peer_service().unwrap();
    assert!(is_denied(&door.cancel("c", &run).await));
    assert!(is_denied(&door.dispatch("c", unit(&run, &source)).await));

    let head = a.rig.head().await.unwrap();
    let mut commit = a.rig.engine.stores().tables().read_commit(0, &head).await.unwrap().unwrap();
    commit.parent = Some(head.clone());
    commit.git.run_id.clone_from(&run);
    let request = |branch: &str, run_id: &str| {
        let read_set =
            ReadSet { branch: branch.into(), expected_head: Some(head.clone()), ..ReadSet::default() };
        BatchCommitRequest { branch: branch.into(), run_id: run_id.into(), commit: commit.clone(), read_set }
    };
    let publish = |from: &str, branch: &str, request| {
        let (from, branch) = (from.to_owned(), branch.to_owned());
        let door = &door;
        async move { door.publish(&branch, vec![(from, request)]).await.remove(0).unwrap() }
    };
    for refused in [
        publish("b", "main", request("main", &run)).await,
        publish("a", "other", request("other", &run)).await,
        publish("a", "main", request("other", &run)).await,
        publish("a", "main", request("main", "another run")).await,
    ] {
        assert!(matches!(refused, BatchCommitResult::Conflicted { .. }), "{refused:?}");
    }
    assert_eq!(a.rig.head().await, Some(head.clone()));
    // One that nobody may publish does not hold up the others of its batch.
    let batch = vec![("b".to_owned(), request("main", &run)), ("a".to_owned(), request("main", &run))];
    let results: Vec<_> = door.publish("main", batch).await.into_iter().map(Result::unwrap).collect();
    let [BatchCommitResult::Conflicted { .. }, BatchCommitResult::Accepted(_)] = &results[..] else {
        panic!("{results:?}")
    };

    // While the run goes on its owner is trusted. That ends with the run.
    door.dispatch("a", unit(&run, &source)).await.unwrap();
    let own = a.rig.engine.peer_service().unwrap();
    let both = soon(futures_util::future::join(own.cancel("b", &run), own.cancel("b", &run))).await;
    let stopped: BTreeSet<_> = [both.0.unwrap(), both.1.unwrap()].into();
    assert_eq!(stopped, [false, true].into(), "only one of them stopped it");
    appears(&a.rig, &RefKeys::failed(&run)).await;
    let refs = a.rig.engine.stores().refs();
    soon(async { while refs.get(&RefKeys::run(&run)).await.unwrap().body.is_some() {} }).await;
    door.cancel("a", &run).await.unwrap();
    assert!(is_denied(&door.dispatch("a", unit(&run, &source)).await));
    let late = publish("a", "main", request("main", &run)).await;
    assert!(matches!(late, BatchCommitResult::Conflicted { .. }), "{late:?}");
    assert!(!a.rig.engine.cancel(&caller(), &run).await.unwrap());
}
