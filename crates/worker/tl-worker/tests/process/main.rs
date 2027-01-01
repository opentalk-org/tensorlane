//! Units in real worker processes. The binary is also the worker: `rs-worker` serves the operators below when
//! a test starts it again, so both ends of the protocol are the ones that ship.
mod blobs;
mod faults;
mod operators;
mod peer;
mod ports;
#[path = "../support/mod.rs"]
mod support;

use std::sync::Arc;

use arrow_array::RecordBatch;
use support::{
    Fixture, by_row, compute, config, fixture, ints, soon, table, target, unit, until, values, write,
};
use tl_core::{Error, Map};
use tl_graph::{Arg, ComputeShape, OpKind, OpNode, PersistMode, Runtime};
use tl_types::WorkUnit;
use tl_worker::{FrameMode, Launch, OpProcess, Operator, ProcessConfig, Secret, SubprocessOp, Worker};

const MIB: u64 = 1 << 20;

fn launch() -> Launch {
    Launch::rust(std::env::current_exe().unwrap(), std::env::temp_dir())
}

fn process(op: OpNode, change: impl FnOnce(&mut ProcessConfig)) -> Arc<SubprocessOp> {
    let mut config = ProcessConfig {
        launch: launch(),
        operation: Arc::new(op),
        secrets: Map::new(),
        memory_bytes: 512 * MIB,
        scratch_bytes: 4 << 30,
        timeout: Some(support::LIMIT),
        frames: FrameMode::default(),
        logs: false,
    };
    change(&mut config);
    Arc::new(SubprocessOp::new(config).unwrap())
}

fn op(name: &str) -> OpNode {
    let shape = if name == "repeat" { ComputeShape::Expand1ToN } else { ComputeShape::Map1To1 };
    compute(name, "numbers", shape, Runtime::Rust)
}

/// A stage over the numbers `0..rows` in `process`.
async fn stage(fixture: &Fixture, op: OpNode, rows: i64, process: Arc<SubprocessOp>) -> WorkUnit {
    let root = write(&fixture.store, 0..rows).await;
    let name = op.id.0.clone();
    fixture.stages.add(&name, move || {
        let mut spec = by_row(op.clone(), rows as u64);
        spec.inputs.insert(target("numbers"), table(&root, 0..rows as u64));
        spec.operator = Some(Operator::Process(process.clone()));
        spec
    });
    unit("run", &name, PersistMode::Stored)
}

/// Processes that this one started and that are not reaped, zombies included, apart from other tests'.
fn children() -> Vec<String> {
    #[cfg(target_os = "linux")]
    {
        let mut found = Vec::new();
        for task in std::fs::read_dir("/proc/self/task").unwrap().flatten() {
            let children = std::fs::read_to_string(task.path().join("children")).unwrap_or_default();
            found.extend(children.split_whitespace().map(str::to_owned));
        }
        found
    }
    #[cfg(not(target_os = "linux"))]
    {
        let pid = std::process::id().to_string();
        let out = std::process::Command::new("pgrep").args(["-P", &pid]).output();
        match out {
            Ok(out) if out.status.success() => {
                String::from_utf8_lossy(&out.stdout).split_whitespace().map(str::to_owned).collect()
            }
            _ => Vec::new(),
        }
    }
}

async fn round_trips() {
    #[cfg(target_os = "linux")]
    let modes = [FrameMode::Memfd, FrameMode::Inline];
    #[cfg(not(target_os = "linux"))]
    let modes = [FrameMode::Inline];
    for frames in modes {
        let fixture = fixture(config());
        let process = process(op("twice"), |config| config.frames = frames);
        // Several frames in both directions.
        let unit = stage(&fixture, op("twice"), 5000, process.clone()).await;
        let receipt = soon(fixture.worker.execute_unit(unit)).await.unwrap();
        assert_eq!(fixture.read(&receipt).await, (0..5000).map(|x| 2 * x).collect::<Vec<_>>());

        // The same operator without any stage.
        let input = RecordBatch::try_from_iter([("pos:0", ints([5, 6]))]).unwrap();
        let output = soon(process.invoke(&support::unit("", "twice", PersistMode::Ephemeral), input)).await;
        assert_eq!(values(&[output.unwrap()]), [10, 12]);
    }
}

async fn an_idle_process_serves_the_next_unit() {
    let fixture = fixture(config());
    let process = process(op("pid"), |_| {});
    let unit = stage(&fixture, op("pid"), 3, process.clone()).await;
    let first = soon(fixture.worker.execute_unit(unit.clone())).await.unwrap();
    let second = soon(fixture.worker.execute_unit(unit)).await.unwrap();
    let pids = fixture.read(&first).await;
    assert_eq!(pids, fixture.read(&second).await);
    assert_ne!(pids[0], i64::from(std::process::id()));
    assert_eq!(children(), [pids[0].to_string()]);
    fixture.stages.add("pid", || unreachable!());
    drop(process);
    until("the idle process is reaped", || children().is_empty()).await;
}

async fn failed_rows_are_named_and_retried_alone() {
    let fixture = fixture(config());
    let unit = stage(&fixture, op("odd"), 6, process(op("odd"), |_| {})).await;
    let report = soon(fixture.worker.run_unit(unit.clone())).await.unwrap();
    assert_eq!(fixture.read(&report.receipt).await, [1, 3, 5]);
    let done: Vec<_> = report.receipt.parent_offsets.iter().map(|offset| offset.completed).collect();
    assert_eq!(done, [false, true, false, true, false, true]);
    let failed: Vec<_> = report.failures.iter().map(|(row, text)| (*row, text.as_str())).collect();
    assert_eq!(failed, [(0, "0 is even"), (2, "2 is even"), (4, "4 is even")]);

    let retry = WorkUnit { selected_parents: Some(vec![2, 5]), attempt: 2, ..unit };
    let report = soon(fixture.worker.run_unit(retry)).await.unwrap();
    assert_eq!(fixture.read(&report.receipt).await, [5]);
    assert_eq!(report.failures, [(2, "2 is even".into())]);
}

async fn an_expansion_keeps_what_came_before_a_failure() {
    let fixture = fixture(config());
    let unit = stage(&fixture, op("repeat"), 6, process(op("repeat"), |_| {})).await;
    let report = soon(fixture.worker.run_unit(unit)).await.unwrap();
    let offsets = &report.receipt.parent_offsets;
    assert_eq!(offsets.len(), 6);
    // Row 2 is the last with output. Only the end of the call would prove that nothing more follows.
    assert!(offsets.iter().all(|offset| offset.completed == (offset.parent_row < 2)), "{offsets:?}");
    assert_eq!(report.receipt.rows, offsets.iter().map(|offset| offset.child_len).sum::<u64>());
    assert_eq!(report.failures, [(2, "three is too much".into())]);
}

async fn unsealed_files_are_refused() {
    if !cfg!(target_os = "linux") {
        return;
    }
    let fixture = fixture(config());
    let process = process(op("twice"), |config| config.launch.env = peer::env("unsealed"));
    let unit = stage(&fixture, op("twice"), 2, process).await;
    let error = soon(fixture.worker.execute_unit(unit)).await.unwrap_err();
    assert!(error.to_string().contains("seal"), "{error}");
    assert_eq!(children(), [""; 0]);
}

async fn a_timeout_kills_the_process() {
    let fixture = fixture(config());
    let mut slow = op("sleep");
    slow.hints.insert("timeout".into(), "0.3".into());
    let unit = stage(&fixture, slow.clone(), 1, process(slow, |_| {})).await;
    let error = soon(fixture.worker.execute_unit(unit)).await.unwrap_err();
    assert!(error.to_string().contains("timed out"), "{error}");
    // Reaped before the call returns, so not even a zombie is left.
    assert_eq!(children(), [""; 0]);
    assert_eq!(fixture.worker.admission().available(), config().budget);
}

async fn a_lost_owner_kills_the_process() {
    let fixture = fixture(config());
    let unit = stage(&fixture, op("sleep"), 1, process(op("sleep"), |_| {})).await;
    let worker = fixture.worker.clone();
    let running = tokio::spawn(async move { worker.execute_unit(unit).await });
    until("the process starts", || !children().is_empty()).await;
    assert_eq!(soon(fixture.worker.on_owner_heartbeat_lost("run")).await.unwrap(), 1);
    // Killed and reaped before that returned, and so is everything that it held.
    assert_eq!(children(), [""; 0]);
    assert_eq!(fixture.worker.admission().available(), config().budget);
    assert!(soon(running).await.unwrap().is_err());
    assert_eq!(fixture.worker.admission().available(), config().budget);
}

async fn memory_errors_are_told_apart() {
    // The worker says so for one row, which no smaller call can help. The other rows survive.
    let fixture = fixture(config());
    let unit = stage(&fixture, op("greedy"), 2, process(op("greedy"), |_| {})).await;
    let report = soon(fixture.worker.run_unit(unit)).await.unwrap();
    assert_eq!(fixture.read(&report.receipt).await, [0]);
    assert!(report.failures[0].1.contains("out of memory"), "{:?}", report.failures);

    // The process grows past its reservation.
    let unit =
        stage(&fixture, op("grow"), 1, process(op("grow"), |config| config.memory_bytes = 64 * MIB)).await;
    let error = soon(fixture.worker.execute_unit(unit)).await.unwrap_err();
    assert!(matches!(&error, Error::Call(text) if text.contains("out of memory")), "{error:?}");
    until("the workers are reaped", || children().len() <= 1).await;
}

async fn secrets_never_leave_the_socket() {
    let fixture = fixture(config());
    let mut op = op("secret");
    let OpKind::Compute { call, .. } = &mut op.kind else { unreachable!() };
    call.args.insert("pos:1".into(), Arg::Secret("key".into()));
    let secrets = Map::from([("key".to_owned(), Secret::new("hunter2"))]);
    let process = process(op.clone(), |config| config.secrets = secrets);
    let unit = stage(&fixture, op, 1, process).await;
    let error = soon(fixture.worker.execute_unit(unit)).await.unwrap_err();
    assert!(error.to_string().contains("secret failed") && !format!("{error:?}").contains("hunter2"));
}

macro_rules! run {
    ($runtime:ident, $filter:ident, [$($test:path),+ $(,)?]) => {
        $(if $filter(stringify!($test)) {
            println!("test {} ...", stringify!($test));
            $runtime.block_on($test());
        })+
    };
}

/// One test after the other, because they look for processes that others left behind.
fn main() {
    if std::env::args().nth(1).is_some_and(|arg| arg == "--session") {
        let served = match std::env::var(peer::MODE) {
            Ok(mode) => peer::serve(&mode),
            Err(_) => rs_worker::serve("ops", operators::operators),
        };
        if let Err(error) = &served {
            eprintln!("worker error: {error}");
        }
        std::process::exit(i32::from(served.is_err()));
    }
    let names: Vec<_> = std::env::args().skip(1).filter(|arg| !arg.starts_with('-')).collect();
    let chosen = |name: &str| names.is_empty() || names.iter().any(|part| name.contains(part.as_str()));
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
    run!(
        runtime,
        chosen,
        [
            round_trips,
            an_idle_process_serves_the_next_unit,
            failed_rows_are_named_and_retried_alone,
            an_expansion_keeps_what_came_before_a_failure,
            unsealed_files_are_refused,
            a_timeout_kills_the_process,
            a_lost_owner_kills_the_process,
            memory_errors_are_told_apart,
            secrets_never_leave_the_socket,
            faults::a_stall_inside_the_terminal_record_times_out,
            faults::a_worker_that_dies_at_its_start_tells_why,
            faults::a_worker_without_logs_tells_nothing_that_it_wrote,
            faults::a_worker_that_never_reads_its_input_times_out,
            faults::memory_is_watched_before_the_first_answer,
            faults::a_worker_that_starts_without_memory_gets_smaller_calls,
            faults::a_process_without_memory_is_refused,
            faults::a_dead_warm_process_is_replaced_without_a_retry,
            faults::concurrent_rows_are_delivered_as_they_finish_and_retried_alone,
            faults::vectors_run_side_by_side_until_one_fails_without_a_name,
            faults::replicas_share_the_calls_and_keep_their_order,
            faults::an_interrupted_replica_is_not_used_again,
            faults::idle_processes_count_and_make_room,
            ports::a_tuple_with_gaps_and_a_selection,
            ports::a_tuple_expansion_counts_each_port,
            ports::a_union_keeps_the_order_of_its_routes,
            ports::replicas_of_a_union_tell_their_gaps_in_order,
            blobs::a_worker_reads_mounts_and_writes_blobs,
            blobs::foreign_blobs_are_refused,
            blobs::temporary_blobs_become_durable_with_the_stage_that_stores_them,
        ]
    );
    println!("test result: ok.");
}
