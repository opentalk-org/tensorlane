//! The worker of the Python SDK, from the environment in `sdks/python/`: calls, actor stages and actor methods.
mod support;

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, FixedSizeBinaryArray, RecordBatch, StringArray};
use support::{Fixture, by_row, compute, config, fixture, soon, table, target, unit, work, write};
use tempfile::TempDir;
use tl_core::Map;
use tl_graph::{
    Arg, ComputeShape, Field, InputOrder, InvocationScope, OpKind, OpNode, PersistMode, Runtime, TypeSpec,
};
use tl_tables::{BlobRefs, BlobValue, WriteContext, WriteRequest};
use tl_types::{Journal, WorkKind, WorkVolume};
use tl_worker::{
    FrameMode, Launch, OpProcess, Operator, ProcessConfig, Secret, StageSpec, SubprocessOp, UnitReport,
    Worker,
};

const OPS: &str = r#"
import os
from pathlib import Path

class Counter:
    def __init__(self, start):
        self.total = start
    def __call__(self, x):
        if x == 90:
            raise ValueError("ninety")
        self.total += x
        return self.total
    def add(self, x):
        return self(x)
    def count(self, n):
        for i in range(n):
            yield i
    def state_dict(self):
        return {"total": self.total}
    def load_state_dict(self, state):
        self.total = state["total"]

class Vault(Counter):
    def __init__(self, start, key):
        super().__init__(start)
        self.key = key
    def state_dict(self):
        return {"total": self.total, "key": self.key}
    def load_state_dict(self, state):
        self.total, self.key = state["total"], state["key"]

def shout(x):
    return x.upper()

seen = {}
def flaky(x):
    seen[x] = seen.get(x, 0) + 1
    if x % 4 == 2 and seen[x] == 1:
        raise ValueError("not yet")
    return x + 1000 * seen[x]

def again(xs):
    total = sum(xs)
    # Each attempt has a process of its own.
    tried = Path(__file__).with_name("tried")
    if not tried.exists():
        tried.touch()
        raise ValueError("not yet")
    return total

def first(xs):
    return next(iter(xs))

def edit(blob: Path) -> Path:
    with blob.open("rb") as source:
        start = source.read(3)
    whole = Path(blob).read_bytes()
    out = Path(os.environ["TMPDIR"]) / "out"
    out.write_bytes(start + b"|" + whole)
    return out
"#;

const PYTHON: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../sdks/python/.venv/bin/python");

/// A directory with the operations, or nothing where the environment does not exist.
fn source() -> Option<TempDir> {
    if !std::path::Path::new(PYTHON).exists() {
        println!("skipped: there is no {PYTHON}");
        return None;
    }
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("ops.py"), OPS).unwrap();
    Some(dir)
}

fn operation(symbol: &str) -> OpNode {
    let mut op = compute(symbol, "numbers", ComputeShape::Map1To1, Runtime::Python);
    let OpKind::Compute { call, .. } = &mut op.kind else { unreachable!() };
    call.file = "ops.py".into();
    match symbol {
        "Counter" | "Vault" => {
            call.constructor.insert("pos:0".into(), Arg::Literal("10".into()));
            if symbol == "Vault" {
                call.constructor.insert("pos:1".into(), Arg::Secret("key".into()));
            }
            op.actors = vec!["counter".into()];
        }
        "shout" => drop(op.outputs.insert(String::new(), vec![Field::new("value", TypeSpec::Str)])),
        "edit" => drop(op.outputs.insert(String::new(), vec![Field::new("value", TypeSpec::Blob)])),
        _ => {}
    }
    op
}

fn python(op: OpNode, dir: &TempDir) -> SubprocessOp {
    python_with(op, dir, Map::new())
}

fn python_with(op: OpNode, dir: &TempDir, secrets: Map<String, Secret>) -> SubprocessOp {
    SubprocessOp::new(ProcessConfig {
        launch: Launch::python(PYTHON, dir.path()),
        operation: Arc::new(op),
        secrets,
        memory_bytes: 512 << 20,
        scratch_bytes: 4 << 30,
        timeout: Some(support::LIMIT),
        frames: FrameMode::default(),
        logs: false,
    })
    .unwrap()
}

#[tokio::test]
async fn a_function_maps_a_batch() {
    let Some(dir) = source() else { return };
    let text: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
    let input = RecordBatch::try_from_iter([("pos:0", text)]).unwrap();
    for frames in [FrameMode::default(), FrameMode::Inline] {
        let shout = SubprocessOp::new(ProcessConfig {
            launch: Launch::python(PYTHON, dir.path()),
            operation: Arc::new(operation("shout")),
            secrets: Map::new(),
            memory_bytes: 512 << 20,
            scratch_bytes: 4 << 30,
            timeout: Some(support::LIMIT),
            frames,
            logs: false,
        })
        .unwrap();
        let output =
            soon(shout.invoke(&unit("", "shout", PersistMode::Ephemeral), input.clone())).await.unwrap();
        assert_eq!(output.column(0).as_string::<i32>().iter().flatten().collect::<Vec<_>>(), ["A", "B"]);
    }
}

#[tokio::test]
async fn an_actor_stage_returns_its_states() {
    let Some(dir) = source() else { return };
    let fixture = fixture(config());
    let root = write(&fixture.store, 0..100).await;
    let process = Arc::new(python(operation("Counter"), &dir));
    // Two units, the second from the state that the first one left.
    let cases = [
        (1..4, None, Some(vec![11, 13, 16])),
        (4..6, Some(br#"{"total":16}"#.to_vec()), Some(vec![20, 25])),
        (88..92, None, None),
    ];
    for (rows, state, expected) in cases {
        let (root, process) = (root.clone(), process.clone());
        fixture.stages.add("Counter", move || {
            let mut spec = by_row(operation("Counter"), rows.end - rows.start);
            spec.inputs.insert(target("numbers"), table(&root, rows.clone()));
            spec.operator = Some(Operator::Process(process.clone()));
            spec.actor_state.clone_from(&state);
            spec
        });
        let unit = unit("run", "Counter", PersistMode::Stored);
        let Some(expected) = expected else {
            let error = soon(fixture.worker.run_unit(unit)).await.unwrap_err();
            assert!(error.to_string().contains("ninety"), "{error}");
            continue;
        };
        let report = soon(fixture.worker.run_unit(unit.clone())).await.unwrap();
        let journal = String::from_utf8(report.journal.unwrap()).unwrap();
        let totals: Vec<_> = journal.lines().map(|line| line.replace(' ', "")).collect();
        let values = fixture.read(&report.receipt).await;
        assert_eq!(values.len() + 1, totals.len(), "one state before the unit and one after each call");
        for (value, state) in values.iter().zip(&totals[1..]) {
            assert_eq!(*state, format!("{{\"total\":{value}}}"));
        }
        assert_eq!(values, expected);
        // The receipt itself carries the states to the owner of the run.
        let receipt = soon(fixture.worker.execute_unit(unit)).await.unwrap();
        assert_eq!(receipt.details.journal, Some(Journal::Inline(journal.into_bytes())));
    }
}

#[tokio::test]
async fn methods_continue_from_a_stored_state() {
    let Some(dir) = source() else { return };
    let counter = python(operation("Counter"), &dir);
    let call = |state, method, payload| counter.invoke_actor("counter", state, method, payload);
    let (state, reply) = soon(call(None, "add", b"[[5], {}]")).await.unwrap();
    assert_eq!(reply, b"15");
    // The next call starts from the stored state, in another process.
    let (_, reply) = soon(call(Some(&state), "add", br#"[[], {"x": 1}]"#)).await.unwrap();
    assert_eq!(reply, b"16");
    let (_, reply) = soon(call(Some(&state), "count", b"[[3], {}]")).await.unwrap();
    assert_eq!(reply, b"[0,1,2]");
    assert!(soon(call(Some(&state), "missing", b"[[], {}]")).await.is_err());
}

/// Run `op` over the numbers `rows` of a table, with an actor in `state`.
async fn run(
    fixture: &Fixture,
    op: OpNode,
    process: Arc<SubprocessOp>,
    rows: std::ops::Range<u64>,
    state: Option<Vec<u8>>,
) -> tl_core::Result<UnitReport> {
    let root = write(&fixture.store, 0..100).await;
    let name = op.id.0.clone();
    fixture.stages.add(&name, move || {
        let mut spec = by_row(op.clone(), rows.end - rows.start);
        spec.inputs.insert(target("numbers"), table(&root, rows.clone()));
        spec.operator = Some(Operator::Process(process.clone()));
        spec.actor_state.clone_from(&state);
        spec
    });
    soon(fixture.worker.run_unit(unit("run", &name, PersistMode::Stored))).await
}

#[tokio::test]
async fn concurrent_rows_keep_their_results_when_others_are_retried() {
    let Some(dir) = source() else { return };
    let fixture = fixture(config());
    let mut op = operation("flaky");
    for (hint, value) in [("concurrency", "4"), ("retries", "2"), ("timeout", "20")] {
        op.hints.insert(hint.into(), value.into());
    }
    let process = Arc::new(python(op.clone(), &dir));
    let report = run(&fixture, op, process, 0..12, None).await.unwrap();
    assert_eq!(report.failures, []);
    // Only the rows that failed were called twice.
    let expected: Vec<_> = (0..12).map(|x| x + if x % 4 == 2 { 2000 } else { 1000 }).collect();
    assert_eq!(fixture.read(&report.receipt).await, expected);
}

/// `op` over groups of the numbers `0..8`, with `change` made to its stage.
async fn groups(
    fixture: &Fixture,
    op: OpNode,
    dir: &TempDir,
    change: fn(&mut StageSpec),
) -> tl_core::Result<UnitReport> {
    let root = write(&fixture.store, 0..8).await;
    let process = Arc::new(python(op.clone(), dir));
    let name = op.id.0.clone();
    fixture.stages.add(&name, move || {
        let mut spec = StageSpec::new(Arc::new(op.clone()), work(&op, WorkKind::Bucketed, 8), "main");
        spec.inputs.insert(target("numbers"), table(&root, 0..8));
        spec.operator = Some(Operator::Process(process.clone()));
        change(&mut spec);
        spec
    });
    soon(fixture.worker.run_unit(unit("run", &name, PersistMode::Stored))).await
}

#[tokio::test]
async fn groups_see_their_rows_in_the_order_of_delivery() {
    let Some(dir) = source() else { return };
    let fixture = fixture(config());
    let mut op = compute("first", "numbers", ComputeShape::Reduce, Runtime::Python);
    let OpKind::Compute { call, .. } = &mut op.kind else { unreachable!() };
    call.file = "ops.py".into();
    call.order = InputOrder::Ready;
    call.scope = InvocationScope::Window { keys: 0, count: 4 };
    let order =
        |spec: &mut StageSpec| drop(spec.delivery.insert("group:0".into(), vec![6, 1, 7, 3, 0, 2, 4, 5]));
    let report = groups(&fixture, op.clone(), &dir, order).await.unwrap();
    assert_eq!(fixture.read(&report.receipt).await, [1, 6]);
    let short = |spec: &mut StageSpec| drop(spec.delivery.insert("group:0".into(), vec![0, 1]));
    let error = groups(&fixture, op, &dir, short).await.unwrap_err();
    assert!(error.to_string().contains("delivery order"), "{error}");
}

#[tokio::test]
async fn a_call_that_read_its_iterator_is_repeated_with_the_same_rows() {
    let Some(dir) = source() else { return };
    let fixture = fixture(config());
    let mut op = compute("again", "numbers", ComputeShape::Reduce, Runtime::Python);
    let OpKind::Compute { call, .. } = &mut op.kind else { unreachable!() };
    call.file = "ops.py".into();
    let error = groups(&fixture, op.clone(), &dir, |_| ()).await.unwrap_err();
    assert!(error.to_string().contains("not yet"), "{error}");
    std::fs::remove_file(dir.path().join("tried")).unwrap();
    op.hints.insert("retries".into(), "2".into());
    let report = groups(&fixture, op, &dir, |_| ()).await.unwrap();
    assert_eq!(fixture.read(&report.receipt).await, [28]);
}

#[tokio::test]
async fn an_iterator_reports_how_far_it_was_read() {
    let Some(dir) = source() else { return };
    let fixture = fixture(config());
    let mut op = compute("first", "numbers", ComputeShape::Reduce, Runtime::Python);
    let OpKind::Compute { call, .. } = &mut op.kind else { unreachable!() };
    call.file = "ops.py".into();
    let live = |spec: &mut StageSpec| spec.work.volume = WorkVolume::Dynamic { blocked_by: Vec::new() };
    let report = groups(&fixture, op, &dir, live).await.unwrap();
    assert_eq!(fixture.read(&report.receipt).await, [0]);
    let consumed = report.consumed.unwrap();
    assert_eq!(consumed.into_iter().collect::<Vec<_>>(), [("pos:0".to_owned(), (1, false))]);
}

#[tokio::test]
async fn a_path_opens_blobs_and_returns_new_ones() {
    let Some(dir) = source() else { return };
    let fixture = fixture(config());
    let body: Vec<u8> = (0..100_000_u32).map(|i| (i % 251) as u8).collect();
    let stored = fixture.store.tables.write_blob_value("main", body.clone().into()).await.unwrap();
    let BlobValue::Stored { descriptor, key, extent } = stored else { panic!("not an inline blob") };
    let column = FixedSizeBinaryArray::try_from_iter(std::iter::once(descriptor)).unwrap();
    let schema = vec![Field::new("value", TypeSpec::Blob)];
    let request = WriteRequest {
        scope: "main".into(),
        schema: schema.clone(),
        persist: PersistMode::Stored,
        batches: vec![RecordBatch::try_from_iter([("value", Arc::new(column) as ArrayRef)]).unwrap()],
    };
    let blobs = [(0, BlobRefs::from([(key, extent)]))].into();
    let context = WriteContext { blobs, ..Default::default() };
    let root = fixture.store.tables.write_table_with(request, &context).await.unwrap();
    let process = Arc::new(python(operation("edit"), &dir));
    let outputs = Map::from([(String::new(), schema.clone())]);
    fixture.stages.add("edit", move || {
        let mut spec = by_row(operation("edit"), 1);
        let mut input = table(&root, 0..1);
        input.schema.clone_from(&schema);
        spec.inputs.insert(target("numbers"), input);
        spec.operator = Some(Operator::Process(process.clone()));
        spec
    });
    let report = soon(fixture.worker.run_unit(unit("run", "edit", PersistMode::Stored))).await.unwrap();
    let pages = tl_worker::read_receipt(&fixture.store.storage, &report.receipt, &outputs).await.unwrap();
    let written = pages[""][0].column(0).as_fixed_size_binary().value(0).to_vec();
    let expected = [&body[..3], b"|", &body].concat();
    assert_eq!(written[..32], tl_core::raw_hash(&expected));
    assert!(report.blobs.len() == 1 && report.blobs.keys().all(|key| key.blake3 == written[..32]));
}

#[tokio::test]
async fn states_with_secrets_leave_the_worker_encrypted() {
    let Some(dir) = source() else { return };
    let fixture = fixture(config());
    let op = operation("Vault");
    let secret = |key: Option<u8>| {
        let secret = Secret::new("hunter2");
        let secret = key.map_or(secret.clone(), |key| secret.with_checkpoint_key([key; 32]));
        Arc::new(python_with(op.clone(), &dir, [("key".to_owned(), secret)].into()))
    };
    let report = run(&fixture, op.clone(), secret(Some(1)), 1..3, None).await.unwrap();
    assert_eq!(fixture.read(&report.receipt).await, [11, 13]);
    let journal = report.journal.unwrap();
    let states: Vec<_> = journal.split(|byte| *byte == b'\n').collect();
    assert_eq!(states.len(), 3);
    for state in &states {
        assert!(state.starts_with(b"tl-actor-v1:"));
        assert!(!state.windows(7).any(|part| part == b"hunter2" || part == b"\"total\""));
    }
    // The next unit continues from it with the same key, and with no other.
    let last = || Some(states[2].to_vec());
    let next = run(&fixture, op.clone(), secret(Some(1)), 3..5, last()).await.unwrap();
    assert_eq!(fixture.read(&next.receipt).await, [16, 20]);
    let error = run(&fixture, op.clone(), secret(Some(2)), 3..5, last()).await.unwrap_err();
    assert!(error.to_string().contains("authenticated"), "{error}");
    let error = run(&fixture, op.clone(), secret(None), 1..3, None).await.unwrap_err();
    assert!(error.to_string().contains("checkpoint key"), "{error}");
}
