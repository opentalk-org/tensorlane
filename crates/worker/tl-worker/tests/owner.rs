//! A lost owner stops its own run, all of it and nothing else.
mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use support::{Fixture, Stuck, by_row, compute, config, fixture, soon, table, target, unit, write};
use tl_core::Result;
use tl_graph::{ComputeShape, PersistMode, Runtime};
use tl_types::PackReceipt;
use tl_worker::{LocalWorker, Operator, OwnerPulse, Worker, WorkerConfig};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

/// A stage that never ends, and one that does.
async fn stages(fixture: &Fixture) -> mpsc::UnboundedReceiver<()> {
    let root = write(&fixture.store, 0..4).await;
    let (started, starts) = mpsc::unbounded_channel();
    for name in ["stuck", "quick"] {
        let (root, started) = (root.clone(), started.clone());
        fixture.stages.add(name, move || {
            let mut spec = by_row(compute(name, "numbers", ComputeShape::Map1To1, Runtime::Rust), 4);
            spec.inputs.insert(target("numbers"), table(&root, 0..4));
            spec.operator = match name {
                "stuck" => Some(Operator::Local(Arc::new(Stuck(started.clone())))),
                _ => support::Numbers::new(|x| Ok(vec![x])).operator(),
            };
            spec
        });
    }
    starts
}

type Running = JoinSet<Result<PackReceipt>>;

async fn start(
    worker: &Arc<LocalWorker>,
    starts: &mut mpsc::UnboundedReceiver<()>,
    runs: &[&str],
) -> Running {
    let mut running = JoinSet::new();
    for run in runs {
        let (worker, unit) = (worker.clone(), unit(run, "stuck", PersistMode::Ephemeral));
        running.spawn(async move { worker.execute_unit(unit).await });
        soon(starts.recv()).await.unwrap();
    }
    running
}

#[tokio::test]
async fn one_run_stops_and_the_other_goes_on() {
    let fixture = fixture(config());
    let mut starts = stages(&fixture).await;
    let worker = fixture.worker.clone();
    let mut lost = start(&worker, &mut starts, &["lost", "lost"]).await;
    let mut kept = start(&worker, &mut starts, &["kept"]).await;
    assert_eq!(worker.metrics().active_units, 3);
    assert_eq!(worker.admission().available().cpu_millis, 1000);

    assert_eq!(soon(worker.on_owner_heartbeat_lost("lost")).await.unwrap(), 2);
    // Everything is free as soon as the call returns.
    assert_eq!(worker.metrics().active_units, 1);
    assert_eq!(worker.admission().available().cpu_millis, 3000);
    while let Some(ended) = soon(lost.join_next()).await {
        assert!(ended.unwrap().unwrap_err().to_string().contains("lost its owner"));
    }
    assert!(kept.try_join_next().is_none(), "the other run goes on");
    assert_eq!(worker.on_owner_heartbeat_lost("lost").await.unwrap(), 0);

    // A new owner may send the same run again.
    let again = soon(worker.execute_unit(unit("lost", "quick", PersistMode::Stored))).await.unwrap();
    assert_eq!(again.rows, 4);
    assert_eq!(soon(worker.cancel_run("kept")).await, 1);
    assert!(soon(kept.join_next()).await.unwrap().unwrap().is_err());
    assert_eq!(worker.admission().available(), config().budget);
}

#[tokio::test]
async fn units_that_wait_for_resources_stop_too() {
    let budget = tl_worker::AdmissionBudget { cpu_millis: 1000, ..support::budget() };
    let fixture = fixture(WorkerConfig { budget, ..config() });
    let mut starts = stages(&fixture).await;
    let worker = fixture.worker.clone();
    let _running = start(&worker, &mut starts, &["busy"]).await;
    let waiting = tokio::spawn({
        let worker = worker.clone();
        async move { worker.execute_unit(unit("waits", "quick", PersistMode::Stored)).await }
    });
    support::until("the unit arrives", || worker.metrics().active_units == 2).await;
    assert!(!worker.admit(&tl_worker::AdmissionBudget { cpu_millis: 1, ..Default::default() }));
    assert_eq!(soon(worker.cancel_run("waits")).await, 1);
    assert!(soon(waiting).await.unwrap().is_err());
    assert_eq!(soon(worker.cancel_run("busy")).await, 1);
}

/// A mesh without connections: only explicit signs of life count.
struct Unconnected;
impl OwnerPulse for Unconnected {
    fn silent_for(&self, _: &str) -> Option<Duration> {
        None
    }
}

#[tokio::test]
async fn silence_stops_a_run_by_itself() {
    let limit = 400;
    let fixture = fixture(WorkerConfig { owner_heartbeat_timeout_ms: limit, ..config() });
    let mut starts = stages(&fixture).await;
    let worker = fixture.worker.clone();
    worker.watch_owners(Arc::new(Unconnected));
    for (run, owner) in [("silent", "far"), ("alive", "near"), ("own", "local")] {
        worker.own_run(run, owner.into());
    }
    let mut silent = start(&worker, &mut starts, &["silent"]).await;
    let mut alive = start(&worker, &mut starts, &["alive"]).await;
    let mut own = start(&worker, &mut starts, &["own"]).await;
    let begin = Instant::now();
    let ended = loop {
        worker.owner_alive("alive");
        match tokio::time::timeout(Duration::from_millis(20), silent.join_next()).await {
            Ok(ended) => break ended,
            Err(_) => assert!(begin.elapsed() < support::LIMIT, "the watcher never stopped the run"),
        }
    };
    assert!(ended.unwrap().unwrap().is_err());
    assert!(alive.try_join_next().is_none() && own.try_join_next().is_none());
    support::until("the release", || worker.metrics().active_units == 2).await;
    worker.cancel_run("alive").await;
    worker.cancel_run("own").await;
}

#[tokio::test]
async fn a_late_report_does_not_stop_a_run_with_a_living_owner() {
    let limit = 60_000;
    let fixture = fixture(WorkerConfig { owner_heartbeat_timeout_ms: limit, ..config() });
    let mut starts = stages(&fixture).await;
    let worker = fixture.worker.clone();
    worker.watch_owners(Arc::new(Unconnected));
    worker.own_run("run", "gone".into());
    let mut running = start(&worker, &mut starts, &["run"]).await;
    // Another peer took the run over before the news about the first one arrived.
    worker.own_run("run", "next".into());
    assert_eq!(soon(worker.on_owner_heartbeat_lost("run")).await.unwrap(), 0);
    worker.owner_alive("run");
    assert_eq!(soon(worker.on_owner_heartbeat_lost("run")).await.unwrap(), 0);
    assert!(running.try_join_next().is_none());
    assert_eq!(worker.metrics().active_units, 1);
    assert_eq!(soon(worker.cancel_run("run")).await, 1);
}

#[tokio::test]
async fn a_drained_worker_turns_away_what_waits_and_ends_what_runs() {
    let fixture = fixture(config());
    let mut starts = stages(&fixture).await;
    let worker = fixture.worker.clone();
    worker.scale(1);
    let mut busy = start(&worker, &mut starts, &["busy"]).await;
    let waits = |run: &'static str| {
        let worker = worker.clone();
        tokio::spawn(async move { worker.execute_unit(unit(run, "quick", PersistMode::Stored)).await })
    };
    let (cancelled, refused) = (waits("cancelled"), waits("refused"));
    support::until("both wait at the gate", || worker.metrics().active_units == 3).await;
    // A run is known before it has a place, so nothing of it is left behind.
    assert_eq!(soon(worker.cancel_run("cancelled")).await, 1);
    assert!(soon(cancelled).await.unwrap().is_err());

    let drained = tokio::spawn({
        let worker = worker.clone();
        async move { worker.drain().await }
    });
    assert!(matches!(soon(refused).await.unwrap(), Err(tl_core::Error::RateLimited(_))));
    assert!(!worker.is_open() && !drained.is_finished(), "the running unit may end");
    soon(worker.stop()).await;
    soon(drained).await.unwrap();
    assert!(soon(busy.join_next()).await.unwrap().unwrap().is_err());
}
