//! Runs while they go on, and what is left of them.
use std::sync::Arc;

use futures_util::StreamExt;
use tl_api::{OpState, RunState};
use tl_core::Error;
use tl_engine::{Engine, LocalEngine, RunSubmission};
use tl_refs::{RefKeys, Refs};
use tl_run::GitRun;
use tl_tables::{Tables, decode_cbor};
use tl_types::{FailedRunRecord, RunStatus};

use super::{SOURCE, filled};
use crate::faults::{Fault, FaultyRefs, Verb};
use crate::nodes::pair;
use crate::rig::{Rig, caller, compile, soon, submission, target};
use crate::worker::Calls;

#[tokio::test(flavor = "multi_thread")]
async fn a_run_tells_what_it_is_doing_and_how_it_ends() {
    let rig = Rig::new();
    let source = filled(&rig, [1, 2, 3]).await;
    let mut started = rig.calls.hang("slow");
    let detached = RunSubmission { detach: true, ..submission(None) };
    let run = rig.engine.run(detached, &source).await.unwrap().run_id;
    soon(started.recv()).await.unwrap();
    let info = rig.engine.run_info(&caller(), "main", Some(&run)).await.unwrap().unwrap().info;
    let live = info.live.unwrap();
    assert!(!info.plan_hash.is_empty());
    assert_eq!((info.leases, info.workers["local"], info.progress.completed_rows), (2, 1, 3));
    assert_eq!((live.completed_stages, live.pending_stages, live.commits), (1, 1, 1));
    let state = |table| &live.ops[&target(&source, table).node.0];
    assert_eq!((state("a").state, state("a").rows_sealed), (OpState::Done, 3));
    assert_eq!((state("b").state, state("b").calls), (OpState::Running, 1));
    assert!(live.rows_per_s_5m > 0.0 && !live.stalled);

    let stranger = tl_run::Caller::unlimited("x", tl_run::StoreId("other".into()));
    assert!(rig.engine.subscribe_run(&stranger, "main", &run).await.is_err());
    assert!(rig.engine.subscribe_run(&caller(), "other", &run).await.unwrap().is_none());
    let mut events = rig.engine.subscribe_run(&caller(), "main", &run).await.unwrap().unwrap();
    assert_eq!(events.next().await.unwrap().unwrap().status, RunStatus::Active);
    rig.engine.cancel(&caller(), &run).await.unwrap();
    let states: Vec<_> = soon(events.collect::<Vec<_>>()).await;
    let last = states.into_iter().next_back().unwrap().unwrap();
    assert_eq!(last.status, RunStatus::Cancelled);
    assert_eq!(last.info.plan_hash, info.plan_hash);
}

#[tokio::test(flavor = "multi_thread")]
async fn followers_see_a_run_through_to_its_version() {
    let rig = Rig::new();
    let source = filled(&rig, 0..10_000).await;
    let detached = RunSubmission { detach: true, ..submission(None) };
    let run = rig.engine.run(detached, &source).await.unwrap().run_id;
    let events = rig.engine.subscribe_run(&caller(), "main", &run).await.unwrap().unwrap();
    let last = soon(events.collect::<Vec<_>>()).await.pop().unwrap().unwrap().info;
    assert!(matches!(last.progress.state, RunState::Succeeded(_)), "{last:?}");
    // Two stages of three units, with every row once in each.
    assert_eq!((last.leases, last.progress.completed_rows), (6, 20_000));
    assert!(last.live.is_none() && !last.plan_hash.is_empty() && last.failed_node.is_none());
    // Followed again, it only says how it ended.
    let again = rig.engine.subscribe_run(&caller(), "main", &run).await.unwrap().unwrap();
    assert_eq!(soon(again.collect::<Vec<_>>()).await.len(), 1);
    assert!(rig.engine.subscribe_run(&caller(), "main", "unknown").await.unwrap().is_none());
    assert!(rig.engine.subscribe_run(&caller(), "main", "../heads/main").await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn followers_see_a_run_that_is_about_to_stop() {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let refs = FaultyRefs::new(dir.path());
    let rig = Rig::over(dir, Calls::usual(), refs.clone(), |builder| builder);
    let source = filled(&rig, [1]).await;
    let mut started = rig.calls.hang("slow");
    let detached = RunSubmission { detach: true, ..submission(None) };
    let run = rig.engine.run(detached, &source).await.unwrap().run_id;
    soon(started.recv()).await.unwrap();
    // The run cannot record its end before the followers know.
    let (told, wait) = std::sync::mpsc::channel::<()>();
    refs.rule(move |verb, key| {
        if verb == Verb::Swap && key.starts_with(RefKeys::failures()) {
            // Once the sender is gone, everything goes through.
            let _ = tokio::task::block_in_place(|| wait.recv());
        }
        Fault::None
    });
    let mut events = rig.engine.subscribe_run(&caller(), "main", &run).await.unwrap().unwrap();
    assert_eq!(events.next().await.unwrap().unwrap().status, RunStatus::Active);
    let engine = rig.engine.clone();
    let cancelled = tokio::spawn({
        let run = run.clone();
        async move { engine.cancel(&caller(), &run).await }
    });
    let mut seen = Vec::new();
    while !seen.contains(&RunStatus::Cancelling) {
        seen.push(soon(events.next()).await.expect("it ended before").unwrap().status);
    }
    drop(told);
    let rest = soon(events.collect::<Vec<_>>()).await;
    let rest: Vec<_> = rest.into_iter().map(|state| state.unwrap().status).collect();
    assert_eq!(rest.iter().filter(|status| **status == RunStatus::Cancelled).count(), 1, "{rest:?}");
    assert_eq!(rest.last(), Some(&RunStatus::Cancelled));
    assert!(soon(cancelled).await.unwrap().unwrap());
}

/// The states that a follower sees of a run, up to its end.
async fn followed(engine: &LocalEngine, run: &str) -> Vec<RunStatus> {
    let events = engine.subscribe_run(&caller(), "main", run).await.unwrap().unwrap();
    soon(events.collect::<Vec<_>>()).await.into_iter().map(|state| state.unwrap().status).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn followers_see_the_end_of_a_run_that_could_not_start() {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let refs = FaultyRefs::new(dir.path());
    let rig = Rig::over(dir, Calls::usual(), refs.clone(), |builder| builder);
    let source = filled(&rig, [1]).await;
    let id = "a".repeat(32);
    let (reached, mut arrived) = tokio::sync::mpsc::unbounded_channel();
    let (go, wait) = std::sync::mpsc::channel::<()>();
    let record = RefKeys::run(&id);
    refs.rule(move |verb, key| {
        if verb != Verb::Swap || key != record {
            return Fault::None;
        }
        reached.send(()).unwrap();
        let _ = tokio::task::block_in_place(|| wait.recv());
        Fault::Refuse
    });
    let (engine, git) = (rig.engine.clone(), GitRun { run_id: id.clone(), ..GitRun::default() });
    let run =
        tokio::spawn(async move { engine.run(RunSubmission { git, ..submission(None) }, &source).await });
    soon(arrived.recv()).await.unwrap();
    let mut events = rig.engine.subscribe_run(&caller(), "main", &id).await.unwrap().unwrap();
    assert_eq!(events.next().await.unwrap().unwrap().status, RunStatus::Active);
    drop(go);
    assert!(soon(run).await.unwrap().is_err());
    let rest: Vec<_> = soon(events.collect::<Vec<_>>()).await;
    let rest: Vec<_> = rest.into_iter().map(|state| state.unwrap().status).collect();
    assert_eq!(rest, [RunStatus::Failed]);
}

#[tokio::test(flavor = "multi_thread")]
async fn followers_see_the_end_of_a_run_that_panicked() {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let refs = FaultyRefs::new(dir.path());
    let rig = Rig::over(dir, Calls::usual(), refs.clone(), |builder| builder);
    let source = filled(&rig, [1]).await;
    let (go, wait) = std::sync::mpsc::channel::<()>();
    let mut first = true;
    refs.rule(move |verb, key| {
        if verb == Verb::Swap && key == RefKeys::head("main") && std::mem::take(&mut first) {
            let _ = tokio::task::block_in_place(|| wait.recv());
            panic!("this test takes the run down");
        }
        Fault::None
    });
    let detached = RunSubmission { detach: true, ..submission(None) };
    let run = rig.engine.run(detached, &source).await.unwrap().run_id;
    let (seen, ()) = tokio::join!(followed(&rig.engine, &run), async { drop(go) });
    let (end, before) = seen.split_last().unwrap();
    assert_eq!(*end, RunStatus::Failed);
    assert!(before.iter().all(|status| *status == RunStatus::Active), "{seen:?}");
    let record = refs.get(&RefKeys::failed(&run)).await.unwrap().body.expect("it was recorded before");
    let record: FailedRunRecord = decode_cbor(&record).unwrap();
    let left = rig.engine.stores().tables().read_commit(0, &record.partial_commit).await.unwrap().unwrap();
    assert!(left.tables.is_empty(), "the run did not say so itself");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_ends_once_for_everybody_who_joins_while_it_does() {
    let rig = Rig::new();
    let source = filled(&rig, [0]).await;
    for round in 1..=20 {
        rig.append(&target(&source, "numbers"), [round]).await;
        let detached = RunSubmission { detach: true, ..submission(None) };
        let run = rig.engine.run(detached, &source).await.unwrap().run_id;
        let follow = || {
            let (engine, run) = (rig.engine.clone(), run.clone());
            tokio::spawn(async move {
                // Join again and again until the run is over, so that some join in its last moment.
                loop {
                    let events = engine.subscribe_run(&caller(), "main", &run).await.unwrap().unwrap();
                    let mut events = events.map(|state| state.unwrap().info.progress.state.terminal());
                    if events.next().await.unwrap() {
                        assert_eq!(events.count().await, 0, "it ended twice");
                        return;
                    }
                    let rest: Vec<_> = events.take(2).collect().await;
                    let end = rest.iter().position(|ended| *ended);
                    assert!(end.is_none_or(|end| end + 1 == rest.len()), "{rest:?}");
                }
            })
        };
        for follower in (0..8).map(|_| follow()).collect::<Vec<_>>() {
            soon(follower).await.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stages_of_a_cluster_count_only_their_own_units() {
    let (a, b) = pair().await;
    // Both operations run at once, for the same owner.
    let text = "external numbers: { x: int }\nstore let a = slow(numbers.x)\nstore let b = inc(numbers.x)\n";
    let source = compile(&a.rig.engine, text);
    soon(a.rig.run(&source)).await;
    a.rig.append(&target(&source, "numbers"), 0..40_000).await;
    let run = soon(b.rig.run(&source)).await;
    assert_eq!(run.status, RunStatus::Succeeded);
    let entry = b.rig.engine.log(&caller(), "main", 1).await.unwrap().remove(0);
    let calls = b.rig.ints(&format!("SELECT count(*) FROM calls WHERE job = '{}'", run.run_id)).await[0];
    assert_eq!((entry.completed_rows, i64::try_from(entry.leases).unwrap()), (80_000, calls));
    assert_eq!(b.rig.ints("SELECT count(*) FROM calls WHERE worker NOT IN ('a', 'b')").await, [0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_run_names_its_operation_and_worker() {
    let rig = Rig::new();
    let source = filled(&rig, [1, 2]).await;
    rig.calls.set("slow", |_| Err(Error::Call("no".into())));
    let run = rig.run(&source).await;
    let info = rig.engine.run_info(&caller(), "main", Some(&run.run_id)).await.unwrap().unwrap().info;
    assert_eq!(info.failed_node.as_deref(), Some("a.tlane:b"));
    assert!(!info.plan_hash.is_empty());
    assert_eq!((info.progress.failed_rows, info.cached), (2, 1), "only the source was there");
    let failure = &info.failures["a.tlane:b"][0];
    assert_eq!(failure.worker.as_deref(), Some("local"));
}

#[tokio::test(flavor = "multi_thread")]
async fn calls_say_what_they_took() {
    let rig = Rig::new();
    let source = filled(&rig, 1..=100).await;
    rig.run(&source).await;
    let measured = "SELECT count(*) FROM calls WHERE worker_s > 0 AND wait_s >= 0 AND blob_s >= 0 \
                    AND transfer_s > 0 AND bytes_in > 0 AND bytes_out > 0 AND rows_cached = 0 AND rows_in = 100";
    assert_eq!(rig.ints(measured).await, [2]);
    // These calls run in no process of their own, and nobody could say how much memory they need.
    assert_eq!(rig.ints("SELECT count(peak_ram_bytes) + count(peak_vram_bytes) FROM calls").await, [0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_process_says_how_much_memory_it_needed() {
    if !crate::worker::has_python() {
        return;
    }
    let rig = Rig::new();
    rig.refuse("");
    let source = compile(&rig.engine, "let numbers = [1, 2]\nlet a = strict(numbers.value)\n");
    assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
    // A Python interpreter alone has more than this.
    let large = "SELECT count(*) FROM calls WHERE op = 'a.tlane:a' AND peak_ram_bytes > 4000000";
    assert_eq!(rig.ints(large).await, [1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn peers_report_what_their_units_took() {
    let (a, b) = pair().await;
    let source = compile(&a.rig.engine, SOURCE);
    soon(a.rig.run(&source)).await;
    a.rig.append(&target(&source, "numbers"), 0..40_000).await;
    let run = soon(b.rig.run(&source)).await;
    assert_eq!(run.status, RunStatus::Succeeded);
    let job = format!("FROM calls WHERE job = '{}'", run.run_id);
    let all = a.rig.ints(&format!("SELECT count(*) {job}")).await;
    let measured = format!("{job} AND worker_s > 0 AND wait_s >= 0 AND bytes_in > 0");
    assert_eq!(a.rig.ints(&format!("SELECT count(*) {measured}")).await, all);
    assert!(all[0] >= 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn every_iteration_of_a_loop_leaves_a_point() {
    let rig = Rig::new();
    let source = compile(
        &rig.engine,
        "let start = [5]
let (current, state) = loop(max_iters = 6) until current.value >= 20 {
  let state = [...start, ...next_val]
  let current = total(state.value group all)
  let next_val = double(current.value)
  return (current, state)
}
",
    );
    let run = rig.run(&source).await;
    let points = rig.calls.loop_points();
    let rounds: Vec<_> = points.iter().map(|point| (point.iteration, point.metrics["stopped"])).collect();
    assert_eq!(rounds, [(1, 0.0), (2, 0.0), (3, 1.0)]);
    for point in &points {
        assert_eq!((point.branch.as_str(), &point.run_id), ("main", &run.run_id));
        assert!(point.op.starts_with("a.tlane:") && point.metrics["calls"] >= 1.0, "{point:?}");
    }
}
