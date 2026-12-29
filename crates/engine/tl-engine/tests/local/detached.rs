//! Runs that nobody waits for.
use std::sync::Arc;

use tl_api::RunState;
use tl_engine::{Engine, RunSubmission};
use tl_refs::{RefKeys, Refs};
use tl_run::{Caller, GcPolicy, Once};
use tl_tables::decode_cbor;
use tl_types::{FailedRunRecord, GcMode, RunStatus};

use crate::faults::{Fault, FaultyRefs, Verb};
use crate::rig::{Rig, appears, caller, compile, soon, submission, target};
use crate::worker::Calls;

const SOURCE: &str = "external numbers: { x: int }
let a = double(numbers.x)
let b = slow(a.value)
";

#[tokio::test(flavor = "multi_thread")]
async fn a_detached_run_can_be_watched_and_cancelled() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1, 2]).await;
    let head = rig.head().await;
    let mut started = rig.calls.hang("slow");
    let submit = || RunSubmission { detach: true, ..submission(None) };
    let run = rig.engine.run(submit(), &source).await.unwrap();
    assert_eq!((run.status, &run.commit), (RunStatus::Active, &None));
    soon(started.recv()).await.unwrap();
    let state = format!("SELECT status FROM jobs WHERE id = '{}'", run.run_id);
    assert_eq!(rig.texts(&state).await, ["active"]);

    assert!(rig.engine.cancel(&caller(), &run.run_id).await.unwrap());
    assert!(!rig.engine.cancel(&caller(), &run.run_id).await.unwrap(), "it is stopping already");
    let record: FailedRunRecord = decode_cbor(&appears(&rig, &RefKeys::failed(&run.run_id)).await).unwrap();
    assert_eq!(rig.head().await, head);
    let partial = rig.engine.stores().tables();
    let partial = tl_tables::Tables::read_commit(&partial, 0, &record.partial_commit).await.unwrap().unwrap();
    assert!(partial.tables.contains_key(&target(&source, "a")), "finished work outlives the cancellation");
    assert!(!rig.engine.cancel(&caller(), &run.run_id).await.unwrap(), "it is over");

    rig.calls.release("slow");
    let run = rig.engine.run(submit(), &source).await.unwrap();
    let done = format!("SELECT count(*) FROM jobs WHERE id = '{}' AND status = 'succeeded'", run.run_id);
    soon(async {
        while rig.ints(&done).await != [1] {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:b\" ORDER BY _pos").await, [2, 4]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_detached_run_that_breaks_is_listed_as_failed() {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let refs = FaultyRefs::new(dir.path());
    let rig = Rig::over(dir, Calls::usual(), refs.clone(), |builder| builder);
    let source = compile(&rig.engine, SOURCE);
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1]).await;
    let head = rig.head().await;
    // It can neither publish nor say so at first.
    let mut told = false;
    refs.rule(move |verb, key| {
        let first = |told: &mut bool| !std::mem::replace(told, true);
        let lost = key.starts_with("refs/heads/") || key.starts_with("refs/failed/") && first(&mut told);
        if verb == Verb::Swap && lost { Fault::Refuse } else { Fault::None }
    });
    let run = RunSubmission { detach: true, ..submission(None) };
    let run = rig.engine.run(run, &source).await.unwrap().run_id;
    let record: FailedRunRecord = decode_cbor(&appears(&rig, &RefKeys::failed(&run)).await).unwrap();
    assert_eq!((&record.run_id, record.branch.as_str()), (&run, "main"));
    assert_eq!(rig.texts(&format!("SELECT status FROM jobs WHERE id = '{run}'")).await, ["failed"]);
    refs.rule(|_, _| Fault::None);
    assert_eq!(rig.head().await, head);
    // Collection and the next run go on as usual.
    rig.engine.gc(&caller(), GcMode::Full, true, &GcPolicy::default()).await.unwrap();
    assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_detached_run_without_work_is_over_at_once() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    let first = rig.run(&source).await;
    let again = RunSubmission { detach: true, ..submission(None) };
    let again = rig.engine.run(again, &source).await.unwrap();
    assert_eq!((again.status, again.commit), (RunStatus::Succeeded, first.commit));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_without_a_record_is_unknown_and_never_a_success() {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let refs = FaultyRefs::new(dir.path());
    let rig = Rig::over(dir, Calls::usual(), refs.clone(), |builder| builder);
    let source = compile(&rig.engine, SOURCE);
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1]).await;
    let mut started = rig.calls.hang("slow");
    let run = rig.engine.run(RunSubmission { detach: true, ..submission(None) }, &source).await.unwrap();
    soon(started.recv()).await.unwrap();
    let (by, id) = (caller(), run.run_id.as_str());
    let other = Rig::reopen(rig.dir.clone(), Calls::usual(), |builder| builder);
    let status = async |rig: &Rig, id: &str| {
        rig.engine.run_info(&by, "main", Some(id)).await.unwrap().map(|run| run.status)
    };
    assert_eq!(status(&rig, id).await, Some(RunStatus::Active));
    assert_eq!(status(&other, id).await, Some(RunStatus::Active), "any replica knows it");
    assert_eq!(other.engine.active_runs(&by).await.unwrap().len(), 1);
    assert_eq!(status(&other, "0123").await, None);

    assert!(other.engine.cancel(&by, id).await.unwrap());
    soon(async { while status(&other, id).await == Some(RunStatus::Cancelling) {} }).await;
    let ended = other.engine.run_info(&by, "main", Some(id)).await.unwrap().unwrap();
    assert_eq!((ended.status, ended.info.progress.state), (RunStatus::Cancelled, RunState::Cancelled));
    // Its record gets lost. The branch has a version, but not one of this run.
    let failed = refs.get(&RefKeys::failed(id)).await.unwrap();
    assert!(refs.cas(&RefKeys::failed(id), failed.token.as_ref(), None).await.unwrap());
    assert!(rig.head().await.is_some());
    assert_eq!(status(&rig, id).await, None);
    assert_eq!(status(&other, id).await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_run_starts_once_on_every_replica_and_after_a_restart() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    let named = |key: &str, body: &str| {
        let once = Some(Once::new("tester", key, "Run", body.as_bytes()));
        RunSubmission { caller: Caller { once, ..caller() }, detach: true, ..submission(None) }
    };
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1]).await;
    let mut started = rig.calls.hang("slow");
    let first = rig.engine.run(named("k", "a"), &source).await.unwrap();
    soon(started.recv()).await.unwrap();
    let other = Rig::reopen(rig.dir.clone(), Calls::usual(), |builder| builder);
    let again = other.engine.run(named("k", "a"), &source).await.unwrap();
    assert_eq!((&again.run_id, again.status), (&first.run_id, RunStatus::Active));
    assert!(other.engine.run(named("k", "b"), &source).await.is_err(), "the key means another request");
    assert_eq!(other.calls.take("slow"), [0; 0]);
    assert!(rig.engine.cancel(&caller(), &first.run_id).await.unwrap());
    appears(&rig, &RefKeys::failed(&first.run_id)).await;
    let repeat = async || other.engine.run(named("k", "a"), &source).await.unwrap();
    soon(async { while repeat().await.status == RunStatus::Active {} }).await;
    let again = repeat().await;
    assert_eq!((again.run_id, again.status), (first.run_id, RunStatus::Cancelled));

    // One that has nothing to do ends with a version of another run, and has only its record.
    let made = other.run(&source).await;
    let idle = other.engine.run(named("idle", ""), &source).await.unwrap();
    assert_eq!((idle.status, &idle.commit), (RunStatus::Succeeded, &made.commit));
    other.append(&target(&source, "numbers"), [2]).await;
    let again = other.engine.run(named("idle", ""), &source).await.unwrap();
    assert_eq!((&again.run_id, &again.commit), (&idle.run_id, &made.commit));
    let info = other.engine.run_info(&caller(), "main", Some(&idle.run_id)).await.unwrap().unwrap();
    assert_eq!(info.info.progress.state, RunState::Succeeded(made.commit.unwrap()));
}
