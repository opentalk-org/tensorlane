//! Stages that not every node can run.
use std::sync::Arc;
use std::time::Duration;

use tempfile::TempDir;
use tl_engine::RetryRequest;
use tl_graph::Compilation;
use tl_mesh::{Mesh, OwnerConfig};
use tl_types::{PeerInfo, RunStatus};

use crate::nodes::{Authority, Node, node, node_with, single};
use crate::rig::{caller, compile, soon, target};

const SPLIT: &str = "external numbers: { x: int }\nlet a = slow(numbers.x)\nlet b = inc(numbers.x)\n\
                     let c = picky(numbers.x)\ntune slow, picky { gpus = 1 }\n";

/// Say that `node` also has a GPU, until `at` has heard it.
async fn with_gpu(node: &Node, at: &Node) {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    let info = PeerInfo { gpu_millis: 1000, heartbeat_ms: now.as_millis() as u64, ..node.info.clone() };
    node.mesh.heartbeat(&info).await.unwrap();
    let heard = |peer: &PeerInfo| peer.peer_id == info.peer_id && peer.gpu_millis == 1000;
    soon(async {
        while !at.mesh.peers().await.unwrap().iter().any(heard) {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

/// A node without a GPU that soon notices when a run does nothing.
async fn impatient() -> (Arc<TempDir>, Authority, Node) {
    let (dir, authority) = (Arc::new(tempfile::tempdir().unwrap()), Authority::new());
    let config = OwnerConfig { stall_timeout: Duration::from_millis(300), ..OwnerConfig::default() };
    let node = node_with(&dir, &authority, "a", |worker| worker, config).await;
    node.beat().await;
    (dir, authority, node)
}

/// A run of which every call failed, and what it takes to try them again.
async fn failed(node: &Node, source: &Compilation) -> RetryRequest {
    soon(node.rig.run(source)).await;
    node.rig.append(&target(source, "numbers"), 0..3).await;
    for name in ["slow", "inc", "picky"] {
        node.rig.calls.set(name, |_| Err(tl_core::Error::Call("no".into())));
    }
    let run_id = soon(node.rig.run(source)).await.run_id;
    for name in ["slow", "inc", "picky"] {
        node.rig.calls.set(name, |x| Ok(vec![x]));
        node.rig.calls.take(name);
    }
    RetryRequest {
        caller: caller(),
        branch: "main".into(),
        run_id,
        only_errors: false,
        filter: None,
        new_run: None,
        secrets: Default::default(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stage_that_waits_for_a_gpu_leaves_the_only_worker_of_the_run_to_others() {
    let (dir, authority) = (Arc::new(tempfile::tempdir().unwrap()), Authority::new());
    let a = node(&dir, &authority, "a", |worker| worker).await;
    with_gpu(&a, &a).await;
    let source = compile(&a.rig.engine, SPLIT);
    let retry = failed(&a, &source).await;
    // The GPU is gone.
    a.beat().await;
    let run = a.rig.engine.retry_with(retry, Some(1), &source);
    let late = async {
        while a.rig.calls.take("inc").is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!((a.rig.calls.take("slow"), a.rig.calls.take("picky")), (vec![], vec![]));
        let late = node(&dir, &authority, "late", |worker| worker).await;
        with_gpu(&late, &a).await;
        late
    };
    let (done, late) = soon(futures_util::future::join(run, late)).await;
    assert_eq!(done.unwrap().status, RunStatus::Succeeded);
    assert_eq!((late.rig.calls.take("slow"), late.rig.calls.take("picky")), (vec![0, 1, 2], vec![0, 1, 2]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stage_that_no_worker_can_ever_run_says_what_it_needs() {
    let (_dir, _authority, a) = impatient().await;
    let source = compile(
        &a.rig.engine,
        "external numbers: { x: int }\nlet a = slow(numbers.x)\nlet b = inc(numbers.x)\n\
                                         tune slow { gpus = 1, vram = 16GB, disk = 1GB }\n",
    );
    soon(a.rig.run(&source)).await;
    a.rig.append(&target(&source, "numbers"), 0..3).await;
    let run = soon(a.rig.run(&source)).await;
    assert_eq!(run.status, RunStatus::Partial, "the other stage is done");
    let errors = a.rig.texts("SELECT message FROM errors").await;
    let told = |part: &str| errors.iter().any(|error| error.contains(part));
    assert!(told("no live worker has what") && told("gpus = 1, vram = "), "{errors:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_profile_that_no_worker_has_keeps_nobody_from_working() {
    let node = single(|worker| worker).await;
    let source = compile(
        &node.rig.engine,
        "external numbers: { x: int }\nlet a = slow(numbers.x)\ntune slow { profile = \"cpu\" }\n",
    );
    soon(node.rig.run(&source)).await;
    node.rig.append(&target(&source, "numbers"), 0..3).await;
    assert_eq!(soon(node.rig.run(&source)).await.status, RunStatus::Succeeded);
    assert_eq!(node.rig.calls.take("slow"), [0, 1, 2]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_that_comes_too_late_gets_nothing_of_a_stage_that_was_given_up() {
    let (dir, authority, a) = impatient().await;
    let source = compile(&a.rig.engine, SPLIT);
    soon(a.rig.run(&source)).await;
    a.rig.append(&target(&source, "numbers"), [1]).await;
    // The other stage keeps the run going.
    let (go, gone) = std::sync::mpsc::channel::<()>();
    let gone = std::sync::Mutex::new(gone);
    a.rig.calls.set("inc", move |x| {
        gone.lock().unwrap().recv_timeout(Duration::from_secs(30)).map_err(tl_core::runtime)?;
        Ok(vec![x + 1])
    });
    let late = async {
        // Much longer than it takes to give up.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let late = node(&dir, &authority, "late", |worker| worker).await;
        with_gpu(&late, &a).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        go.send(()).unwrap();
        late
    };
    let (run, late) = soon(futures_util::future::join(a.rig.run(&source), late)).await;
    assert_eq!(run.status, RunStatus::Partial);
    assert_eq!((late.rig.calls.take("slow"), late.rig.calls.take("picky")), (vec![], vec![]));
}
