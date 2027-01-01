//! Processes that stall, die or grow, and what the host still promises then.
use std::time::Instant;

use tl_core::Map;
use tl_graph::{Arg, Delivery, OpKind, OpNode, Runtime};
use tl_types::WorkUnit;
use tl_worker::{AdmissionBudget, FrameMode, ProcessConfig, Secret, SubprocessOp, Worker, WorkerConfig};

use crate::peer;
use crate::support::{Fixture, LIMIT, budget, config, fixture, soon};
use crate::{MIB, children, launch, op, process, stage};

/// A unit over `rows` numbers in a raw peer with this behaviour.
async fn peer_stage(fixture: &Fixture, op: OpNode, rows: i64, mode: &str) -> WorkUnit {
    let process = process(op.clone(), |config| {
        config.launch.env = peer::env(mode);
        config.frames = FrameMode::Inline;
    });
    stage(fixture, op, rows, process).await
}

async fn times_out(mode: &str, rows: i64) {
    let fixture = fixture(config());
    let mut slow = op("twice");
    slow.hints.insert("timeout".into(), "0.4".into());
    let unit = peer_stage(&fixture, slow, rows, mode).await;
    let begin = Instant::now();
    let error = soon(fixture.worker.execute_unit(unit)).await.unwrap_err();
    assert!(error.to_string().contains("timed out"), "{error}");
    assert!(begin.elapsed() < LIMIT / 3, "{:?}", begin.elapsed());
    assert_eq!(children(), [""; 0], "killed and reaped");
    assert_eq!(fixture.worker.admission().available(), config().budget);
}

pub async fn a_stall_inside_the_terminal_record_times_out() {
    times_out("stall", 1).await;
}

pub async fn a_worker_that_dies_at_its_start_tells_why() {
    let fixture = fixture(config());
    let mut confidential = op("secret");
    let OpKind::Compute { call, .. } = &mut confidential.kind else { unreachable!() };
    call.args.insert("pos:1".into(), Arg::Secret("key".into()));
    for (op, shown) in [(op("twice"), true), (confidential, false)] {
        let process = process(op.clone(), |config| {
            config.launch.env = peer::env("broken");
            config.logs = true;
            config.secrets = Map::from([("key".to_owned(), Secret::new("hunter2"))]);
        });
        let unit = stage(&fixture, op, 1, process).await;
        let error = soon(fixture.worker.execute_unit(unit)).await.unwrap_err().to_string();
        assert_eq!(error.contains("No module named 'probe' ([secret])"), shown, "{error}");
        assert_eq!(error.contains("secret failed"), !shown, "{error}");
        assert!(!error.contains("hunter2"), "{error}");
        assert_eq!(children(), [""; 0]);
    }
}

pub async fn a_worker_without_logs_tells_nothing_that_it_wrote() {
    let fixture = fixture(config());
    // `TL_WORKER_LOGS=nosecrets` turns the logs of an operation with secrets off.
    let process = process(op("twice"), |config| {
        config.launch.env = peer::env("broken");
        config.secrets = Map::from([("key".to_owned(), Secret::new("hunter2"))]);
    });
    let unit = stage(&fixture, op("twice"), 1, process).await;
    let error = soon(fixture.worker.execute_unit(unit)).await.unwrap_err().to_string();
    for written in ["ModuleNotFoundError", "probe", "it wrote", "hunter2", "[secret]"] {
        assert!(!error.contains(written), "{error}");
    }
    assert_eq!(children(), [""; 0]);
}

pub async fn a_worker_that_never_reads_its_input_times_out() {
    let fixture = fixture(config());
    // Without a limit on the operation, the call gets all rows at once, which no socket buffers.
    let process = process(op("twice"), |config| {
        config.launch.env = peer::env("deaf");
        config.frames = FrameMode::Inline;
        config.timeout = Some(std::time::Duration::from_millis(400));
    });
    let input = arrow_array::RecordBatch::try_from_iter([("pos:0", crate::ints(0..500_000))]).unwrap();
    let unit = crate::unit("", "twice", tl_graph::PersistMode::Ephemeral);
    let error = soon(tl_worker::OpProcess::invoke(&*process, &unit, input)).await.unwrap_err();
    assert!(error.to_string().contains("timed out"), "{error}");
    assert_eq!(children(), [""; 0]);
    drop(fixture);
}

pub async fn memory_is_watched_before_the_first_answer() {
    let fixture = fixture(config());
    let process = process(op("twice"), |config| {
        config.launch.env = peer::env("greedy");
        config.memory_bytes = 64 * MIB;
    });
    let unit = stage(&fixture, op("twice"), 1, process).await;
    let error = soon(fixture.worker.execute_unit(unit)).await.unwrap_err();
    assert!(error.to_string().contains("out of memory"), "{error}");
    assert_eq!(children(), [""; 0]);
}

pub async fn a_worker_that_starts_without_memory_gets_smaller_calls() {
    let fixture = fixture(config());
    let dir = tempfile::tempdir().unwrap();
    let process = process(op("twice"), |config| {
        config.launch.env = peer::env("starved");
        config.launch.env.insert(peer::SIGNAL.into(), dir.path().join("signal").display().to_string());
        config.frames = FrameMode::Inline;
        config.logs = true;
    });
    // The operation has a single attempt.
    let unit = stage(&fixture, op("twice"), 6, process).await;
    let receipt = soon(fixture.worker.execute_unit(unit)).await.unwrap();
    assert_eq!(fixture.read(&receipt).await, [1; 6]);
    assert_eq!(fixture.worker.metrics().call_errors, 1);
}

pub async fn a_process_without_memory_is_refused() {
    let config = ProcessConfig {
        launch: launch(),
        operation: std::sync::Arc::new(op("twice")),
        secrets: tl_core::Map::new(),
        memory_bytes: 0,
        scratch_bytes: 0,
        timeout: None,
        frames: FrameMode::default(),
        logs: false,
    };
    assert!(SubprocessOp::new(config).is_err());
}

pub async fn a_dead_warm_process_is_replaced_without_a_retry() {
    let fixture = fixture(config());
    let unit = peer_stage(&fixture, op("pid"), 1, "once").await;
    let mut pids = Vec::new();
    for _ in 0..3 {
        // The operation has a single attempt.
        let receipt = soon(fixture.worker.execute_unit(unit.clone())).await.unwrap();
        pids.extend(fixture.read(&receipt).await);
    }
    pids.dedup();
    assert_eq!(pids.len(), 3, "each process serves one call");
    assert_eq!(fixture.worker.metrics().call_errors, 0);
}

fn concurrent(name: &str) -> OpNode {
    let mut op = op(name);
    let OpKind::Compute { runtime, .. } = &mut op.kind else { unreachable!() };
    *runtime = Runtime::Python;
    op.hints.insert("concurrency".into(), "4".into());
    op
}

pub async fn concurrent_rows_are_delivered_as_they_finish_and_retried_alone() {
    for limit in ["retries", "timeout"] {
        let fixture = fixture(config());
        let mut op = concurrent("twice");
        op.hints.insert("retries".into(), if limit == "retries" { "2" } else { "1" }.into());
        op.hints.insert("timeout".into(), "20".into());
        let unit = peer_stage(&fixture, op, 6, "ready").await;
        let report = soon(fixture.worker.run_unit(unit)).await.unwrap();
        if limit == "retries" {
            assert_eq!(fixture.read(&report.receipt).await, [0, 1, 102, 3, 4, 5]);
            assert_eq!(report.failures, []);
        } else {
            assert_eq!(fixture.read(&report.receipt).await, [0, 1, 3, 4, 5]);
            assert_eq!(report.failures, [(2, "not yet".into())]);
        }
    }
}

pub async fn vectors_run_side_by_side_until_one_fails_without_a_name() {
    for (mode, serial) in [("hints", 0), ("unnamed", 1)] {
        let fixture = fixture(config());
        let mut op = concurrent("twice");
        op.hints.insert("batch".into(), "2".into());
        let OpKind::Compute { call, .. } = &mut op.kind else { unreachable!() };
        for arg in call.args.values_mut() {
            if let Arg::Input { delivery, .. } = arg {
                *delivery = Delivery::Batch;
            }
        }
        let unit = peer_stage(&fixture, op, 6, mode).await;
        let receipt = soon(fixture.worker.execute_unit(unit)).await.unwrap();
        assert_eq!(fixture.read(&receipt).await, [serial; 6], "{mode}");
    }
}

pub async fn replicas_share_the_calls_and_keep_their_order() {
    let fixture = fixture(config());
    for name in ["pid", "twice"] {
        let mut op = op(name);
        op.hints.insert("replicas".into(), "2".into());
        let process = process(op.clone(), |config| config.memory_bytes = 128 * MIB);
        let unit = stage(&fixture, op, 6000, process).await;
        let receipt = soon(fixture.worker.execute_unit(unit)).await.unwrap();
        let values = fixture.read(&receipt).await;
        if name == "twice" {
            assert_eq!(values, (0..6000).map(|x| 2 * x).collect::<Vec<_>>());
        } else {
            let processes: std::collections::BTreeSet<_> = values.into_iter().collect();
            assert_eq!(processes.len(), 2, "each replica is a process of its own");
        }
    }
    assert_eq!(fixture.worker.metrics().call_errors, 0);
}

pub async fn an_interrupted_replica_is_not_used_again() {
    let fixture = fixture(config());
    let mut op = op("repeat");
    op.hints.insert("replicas".into(), "2".into());
    let dir = tempfile::tempdir().unwrap();
    let process = process(op.clone(), |config| {
        config.launch.env = peer::env("halves");
        config.launch.env.insert(peer::SIGNAL.into(), dir.path().join("signal").display().to_string());
        config.frames = FrameMode::Inline;
        config.memory_bytes = 128 * MIB;
    });
    let unit = stage(&fixture, op, 6, process).await;
    // One replica fails while the other one is in the middle of its call.
    let report = soon(fixture.worker.run_unit(unit.clone())).await.unwrap();
    let done = report.receipt.parent_offsets.iter().filter(|offset| offset.completed).count();
    assert!((1..3).contains(&done), "{:?}", report.receipt.parent_offsets);
    assert_eq!(report.failures.len(), 1);
    assert!(report.failures[0].1.contains("the second half failed"), "{:?}", report.failures);
    assert_eq!(children(), [""; 0], "a process that still answers a call must not wait for the next unit");

    let receipt = soon(fixture.worker.execute_unit(unit)).await.unwrap();
    assert_eq!(fixture.read(&receipt).await, (0..6).collect::<Vec<_>>());
    assert_eq!(children().len(), 1, "a complete unit leaves its process");
}

pub async fn idle_processes_count_and_make_room() {
    let node = AdmissionBudget { ram_bytes: 600 * MIB, ..budget() };
    let fixture = fixture(WorkerConfig { budget: node, ..config() });
    let first = stage(&fixture, op("pid"), 1, process(op("pid"), |_| {})).await;
    let receipt = soon(fixture.worker.execute_unit(first)).await.unwrap();
    let idle = fixture.read(&receipt).await[0].to_string();
    assert_eq!(children(), [idle.as_str()]);
    let free = fixture.worker.admission().available().ram_bytes;
    assert!(free < node.ram_bytes, "an idle process keeps its memory reserved");
    assert!(fixture.worker.admit(&node), "but it gives way");

    // Both processes would exceed the memory of the node.
    let whole = AdmissionBudget { ram_bytes: node.ram_bytes, ..Default::default() };
    let guard = soon(fixture.worker.admission().admit(&whole)).await.unwrap();
    assert_eq!(children(), [""; 0], "the idle process is gone before its memory is given away");
    drop(guard);
    let next = stage(&fixture, op("twice"), 3, process(op("twice"), |_| {})).await;
    assert_eq!(soon(fixture.worker.execute_unit(next)).await.unwrap().rows, 3);
    assert_eq!(children().len(), 1);
}
