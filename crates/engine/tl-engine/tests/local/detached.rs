//! Runs that nobody waits for.
use std::sync::Arc;

use tl_engine::{Engine, RunSubmission};
use tl_refs::RefKeys;
use tl_run::GcPolicy;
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
