//! Runs that somebody cancels, and runs that lose touch with their store.
use std::sync::Arc;
use std::time::{Duration, Instant};

use tl_core::{Error, Set};
use tl_engine::Engine;
use tl_refs::RefKeys;
use tl_run::{Caller, GitRun, Scope};
use tl_tables::{Tables, decode_cbor};
use tl_types::{RunRecord, RunStatus};

use crate::faults::{Fault, FaultyRefs, Verb};
use crate::rig::{Rig, caller, compile, soon, submission, target};
use crate::worker::Calls;

const SOURCE: &str = "external numbers: { x: int }\nlet a = double(numbers.x)\nlet b = slow(a.value)\n";
const BEAT: Duration = Duration::from_millis(20);
/// Heartbeats after which a run is certainly given up.
const TOO_MANY: u32 = 8;

/// A caller for some branches only.
fn on_branches(names: &[&str]) -> Caller {
    let branches: Set<String> = names.iter().map(|name| (*name).to_owned()).collect();
    let scope = Scope { branches: Some(branches), ..(*Scope::everything()).clone() };
    Caller { scope: Arc::new(scope), ..caller() }
}

fn named(run_id: &str) -> tl_engine::RunSubmission {
    tl_engine::RunSubmission {
        git: GitRun { run_id: run_id.into(), ..GitRun::default() },
        ..submission(None)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_without_heartbeats_never_publishes() {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let refs = FaultyRefs::new(dir.path());
    let rig = Rig::over(dir, Calls::usual(), refs.clone(), |builder| builder.heartbeat(BEAT));
    let source = compile(&rig.engine, SOURCE);
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1]).await;
    let head = rig.head().await;
    // The call outlives the time after which a run is given up.
    rig.calls.set("slow", |x| {
        let begun = Instant::now();
        while begun.elapsed() < BEAT * TOO_MANY {
            std::thread::yield_now();
        }
        Ok(vec![x])
    });
    let mut registered = false;
    refs.rule(move |verb, key| {
        let entry = verb == Verb::Swap && key.starts_with("refs/runs/");
        if entry && std::mem::replace(&mut registered, true) { Fault::Refuse } else { Fault::None }
    });
    let error = soon(rig.submit(&source, None)).await.unwrap_err();
    assert!(error.to_string().contains("out of touch"), "{error}");
    assert_eq!(rig.head().await, head, "its packs may have been collected");
}

#[tokio::test(flavor = "multi_thread")]
async fn another_process_can_cancel_a_run_by_its_entry() {
    let rig = Rig::with(|builder| builder.heartbeat(BEAT));
    let source = compile(&rig.engine, SOURCE);
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1]).await;
    let head = rig.head().await;
    let mut started = rig.calls.hang("slow");
    let run = rig.engine.run(named("job"), &source);
    let other = Rig::reopen(rig.dir.clone(), Calls::usual(), |builder| builder);
    let cancel = async {
        started.recv().await.unwrap();
        crate::rig::appears(&other, &RefKeys::run("job")).await;
        assert!(other.engine.cancel(&caller(), "job").await.unwrap());
    };
    let (outcome, ()) = soon(futures_util::future::join(run, cancel)).await;
    assert_eq!(outcome.unwrap().status, RunStatus::Cancelled);
    assert_eq!(rig.head().await, head);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_can_cancel_short_runs_of_its_own_branches_only() {
    let rig = Rig::new();
    let source = compile(&rig.engine, "external numbers: { x: int }\nlet b = slow(numbers.x)\n");
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1]).await;
    let mut started = rig.calls.hang("slow");
    let run = rig.engine.run(named("job"), &source);
    let cancel = async {
        started.recv().await.unwrap();
        let entry = rig.engine.stores().refs().get(&RefKeys::run("job")).await.unwrap();
        assert!(entry.body.is_none(), "a run of one stage has no entry before its first heartbeat");
        let refused = rig.engine.cancel(&on_branches(&["dev"]), "job").await;
        assert!(matches!(refused, Err(Error::PermissionDenied(_))), "{refused:?}");
        assert!(rig.engine.cancel(&on_branches(&["main"]), "job").await.unwrap());
    };
    let (outcome, ()) = soon(futures_util::future::join(run, cancel)).await;
    assert_eq!(outcome.unwrap().status, RunStatus::Cancelled);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_entry_of_a_run_names_its_finished_stages() {
    let rig = Rig::with(|builder| builder.heartbeat(BEAT));
    let source = compile(&rig.engine, SOURCE);
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1]).await;
    let mut started = rig.calls.hang("slow");
    let run = rig.engine.run(named("job"), &source);
    let watch = async {
        started.recv().await.unwrap();
        let partial = loop {
            let entry = rig.engine.stores().refs().get(&RefKeys::run("job")).await.unwrap().body;
            let entry = entry.map(|body| decode_cbor::<RunRecord>(&body).unwrap());
            if let Some(partial) = entry.and_then(|entry| entry.partial_commit) {
                break partial;
            }
            tokio::task::yield_now().await;
        };
        let tables = rig.engine.stores().tables();
        let commit = tables.read_commit(0, &partial).await.unwrap().unwrap();
        assert_eq!(commit.tables[&target(&source, "a")].rows, 1);
        assert!(rig.engine.cancel(&caller(), "job").await.unwrap());
    };
    soon(futures_util::future::join(run, watch)).await.0.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_that_never_started_leaves_no_entry() {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let refs = FaultyRefs::new(dir.path());
    let rig = Rig::over(dir, Calls::usual(), refs.clone(), |builder| builder);
    let source = compile(&rig.engine, SOURCE);
    // The entry is written, but this process never learns it.
    refs.rule(
        |verb, key| {
            if verb == Verb::Swap && key.starts_with("refs/runs/") { Fault::Lose } else { Fault::None }
        },
    );
    assert!(rig.engine.run(named("job"), &source).await.is_err());
    refs.rule(|_, _| Fault::None);
    // Its name is free again.
    assert_eq!(soon(rig.engine.run(named("job"), &source)).await.unwrap().status, RunStatus::Succeeded);
    assert_eq!(refs_left(&rig).await, 0);
}

async fn refs_left(rig: &Rig) -> usize {
    rig.engine.stores().refs().list("refs/runs/", None, 10).await.unwrap().len()
}
