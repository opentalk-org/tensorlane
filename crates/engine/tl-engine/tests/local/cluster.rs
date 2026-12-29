//! Two nodes over one store. Units, receipts, commits and cancellations cross a real mesh on loopback.
use tl_core::Error;
use tl_engine::{Engine, RunSubmission};
use tl_refs::RefKeys;
use tl_types::{RunStatus, WorkUnit};

use crate::nodes::pair;
use crate::rig::{appears, caller, compile, soon, submission, target};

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
