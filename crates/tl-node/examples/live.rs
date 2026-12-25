//! Run with an isolated, noneditable TL_TEST_WORKER_PYTHON on Linux.
#[path = "../../tl-job/tests/assignment/mod.rs"]
mod assignment;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions};
use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tl_core::{Map, Result, Set};
use tl_exec::{Emission, Invocation, Output, WorkerCall};
use tl_graph::{Arg, ComputeShape, Delivery, InvocationScope, OpKind, OpNode, OutputDelivery, lineage};
use tl_job::{JobAssignment, JobTask};
use tl_node::ProcessWorker;
use tl_repo::{Capture, GitRepository, Repository, RunHistory};
use tl_run::GitRevision;
use tl_source::Vfs;
use tl_work::{UnitKey, WorkKind};
use tokio::sync::watch;
use tokio::time::timeout;

struct Project {
    client: TempDir,
    scratch: TempDir,
    repo: GitRepository,
    job: JobAssignment,
    tx: watch::Sender<bool>,
}

const OPS: &str = r#"
from pathlib import Path
import os

def twice(x: int) -> int:
    return x*x+3*x+11

def vector(xs:list[int])->list[int]:
    return [twice(x) for x in xs]

def emit():
    yield 11
    yield 12

def empty():
    yield from ()

def failure():
    yield from range(1024)
    raise RuntimeError('failed after prefix')

def crash():
    yield from range(1024)
    os._exit(17)

def wait():
    yield from range(1024)
    import signal
    signal.pause()
"#;

impl Project {
    fn new(symbol: &str, source: bool) -> Self {
        let client = TempDir::new().unwrap();
        let scratch = TempDir::new().unwrap();
        assert!(Command::new("git").args(["init", "-q"]).arg(client.path()).status().unwrap().success());
        let forbidden = client.path().join("marker");
        let probe = format!(
            r#"
assert 'TL_SECRET_FAKE' not in os.environ
assert 'PYTHONPATH' not in os.environ
def denied(action):
    try:
        action()
    except PermissionError:
        return
    raise AssertionError("unconfined worker")
denied(lambda: Path({forbidden:?}).read_bytes())
denied(lambda: Path(__file__).write_bytes(b"change"))
assert Path("ops/_types.py").read_text()=="assigned\n"
"#
        );
        fs::write(client.path().join("ops.py"), format!("{OPS}{probe}")).unwrap();
        fs::create_dir(client.path().join("ops")).unwrap();
        fs::write(client.path().join("ops/_types.py"), "assigned\n").unwrap();
        let mut repo = GitRepository::open(client.path()).unwrap();
        let tree = repo.working_tree(&Map::new()).unwrap();
        let run = repo
            .capture(
                &tree,
                Capture { run: "run-19".into(), message: "worker test".into(), deps_overridden: false },
            )
            .unwrap();
        fs::write(&forbidden, "never read this").unwrap();
        fs::write(client.path().join("ops/_types.py"), "not assigned\n").unwrap();
        fs::write(client.path().join("ops.py"), "raise Exception('checkout modified')").unwrap();
        let mut job = assignment::assignment(ComputeShape::Expand1ToN);
        job.git_sha = GitRevision::parse(&run.git_sha).unwrap();
        job.resources.disk_bytes = 1 << 20;
        let JobTask::Execute(work) = &mut job.task else { unreachable!() };
        work.operation = assignment::branch::numbers::compute(ComputeShape::Map1To1);
        let op = &mut work.operation;
        let OpKind::Compute { shape, call, .. } = &mut op.kind else { unreachable!() };
        call.symbol = symbol.into();
        if source {
            *shape = ComputeShape::Source;
            call.args.clear();
            call.output = OutputDelivery::Iterator;
            call.scope = InvocationScope::Once;
            op.inputs.clear();
            work.inputs.clear();
            work.stage.work = WorkKind::Source;
            work.units = Set::from([UnitKey::Global]);
        } else if symbol == "vector" {
            let Arg::Input { delivery, .. } = call.args.get_mut("pos:0").unwrap() else { unreachable!() };
            *delivery = Delivery::Batch;
            op.hints.insert("batch".into(), "2".into());
        }
        op.op_hash = format!("{symbol}-op");
        op.id = lineage(&op.op_hash, &op.inputs);
        work.stage.canonical_op_hash = op.op_hash.clone();
        work.stage.node_id = op.id.clone();
        work.stage.lineage_hash = op.id.0.clone();
        job.validate().unwrap();
        Self { client, scratch, repo, job, tx: watch::channel(false).0 }
    }

    fn worker(&self) -> Result<ProcessWorker<'_>> {
        ProcessWorker::assigned(
            &self.job,
            self.repo.at_commit(&self.job.git_sha, &Map::new())?,
            std::env::var_os("TL_TEST_WORKER_PYTHON").map(PathBuf::from),
            self.scratch.path().to_owned(),
            self.tx.subscribe(),
        )
    }

    fn invocation(&self, values: &[i64]) -> Invocation<'_> {
        let JobTask::Execute(work) = &self.job.task else { unreachable!() };
        bind(&work.operation, values)
    }
}

fn bind<'a>(op: &'a OpNode, values: &[i64]) -> Invocation<'a> {
    Invocation::bind(op, None, batches(op, values)).unwrap()
}

fn batches(op: &OpNode, values: &[i64]) -> Map<String, RecordBatch> {
    op.inputs
        .iter()
        .map(|(slot, reference)| {
            let batch = if reference.column.is_some() {
                let array: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
                RecordBatch::try_from_iter([(slot.as_str(), array)]).unwrap()
            } else {
                RecordBatch::try_new_with_options(
                    Arc::new(arrow_schema::Schema::empty()),
                    vec![],
                    &RecordBatchOptions::new().with_row_count(Some(values.len())),
                )
                .unwrap()
            };
            (slot.clone(), batch)
        })
        .collect()
}

#[derive(Default)]
struct Values(Vec<i64>);

impl Output for Values {
    async fn emit(&mut self, item: Emission) -> Result<()> {
        assert_eq!(item.parent, None);
        assert_eq!(item.port, None);
        assert_eq!(item.batch.num_columns(), 1);
        let field = item.batch.schema_ref().field(0);
        assert_eq!(field.name(), "value");
        assert!(!field.is_nullable());
        self.0
            .extend_from_slice(item.batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values());
        Ok(())
    }
}

async fn staged_map_scalar_vector_and_zero() {
    for symbol in ["twice", "vector"] {
        let p = Project::new(symbol, false);
        let mut worker = p.worker().unwrap();
        assert_eq!(fs::read_dir(p.scratch.path()).unwrap().count(), 0);
        let mut values = Values::default();
        for input in [&[11i64, 1, 3][..], &[][..]] {
            p.invocation(input).invoke(&mut worker, &mut values).await.unwrap();
            assert_eq!(values.0, [165, 15, 29]);
            assert_eq!(fs::read_dir(p.scratch.path()).unwrap().count(), 1);
        }
        assert!(!worker.cancelled());
        drop(worker);
        assert_eq!(fs::read_dir(p.scratch.path()).unwrap().count(), 0);
    }
}

async fn source_zero_or_two() {
    for (symbol, expected) in [("empty", vec![]), ("emit", vec![11, 12])] {
        let p = Project::new(symbol, true);
        let mut values = Values::default();
        p.invocation(&[]).invoke(&mut p.worker().unwrap(), &mut values).await.unwrap();
        assert_eq!(values.0, expected);
    }
}

async fn failed_and_crashed_sources_never_complete() {
    for symbol in ["failure", "crash"] {
        let p = Project::new(symbol, true);
        let mut values = Values::default();
        let mut worker = p.worker().unwrap();
        let error = p.invocation(&[]).invoke(&mut worker, &mut values).await.unwrap_err();
        if symbol == "failure" {
            assert!(error.to_string().contains("failed after prefix"), "{error}");
        }
        assert_eq!(values.0, (0..1024).collect::<Vec<i64>>());
        assert!(worker.cancelled());
        assert!(p.invocation(&[]).invoke(&mut worker, &mut values).await.is_err());
        assert_eq!(values.0.len(), 1024);
    }
}

async fn stale_and_foreign_work_never_starts() {
    let p = Project::new("twice", false);
    let mut invalid = p.job.clone();
    invalid.lease.authorization.clear();
    let mut mismatch = p.job.clone();
    mismatch.git_sha = GitRevision::parse(&"1".repeat(40)).unwrap();
    for job in [&invalid, &mismatch] {
        let vfs = p.repo.at_commit(&p.job.git_sha, &Map::new()).unwrap();
        assert!(
            ProcessWorker::assigned(job, vfs, Some(PathBuf::new()), PathBuf::new(), p.tx.subscribe())
                .is_err()
        );
    }
    let mut worker = p.worker().unwrap();
    let copy = p.job.clone();
    let JobTask::Execute(work) = &copy.task else { unreachable!() };
    let mut values = Values::default();
    let error = bind(&work.operation, &[11]).invoke(&mut worker, &mut values).await.unwrap_err();
    assert!(error.to_string().contains("differs from its lease"), "{error}");
    let mut second = p.worker().unwrap();
    p.tx.send_replace(true);
    assert!(p.invocation(&[11]).invoke(&mut second, &mut values).await.is_err());
    assert!(p.worker().is_err());
    assert_eq!(fs::read_dir(p.scratch.path()).unwrap().count(), 0);
    assert!(values.0.is_empty());
}

async fn stage_rejects_oversize_and_cleans_up() {
    let mut p = Project::new("twice", false);
    p.job.resources.disk_bytes = 1;
    let vfs = p.repo.at_commit(&p.job.git_sha, &Map::new()).unwrap();
    let mut copied = vec![];
    assert!(vfs.copy_file("ops.py", 1, &mut copied).is_err());
    assert!(copied.is_empty());
    assert!(vfs.read("ops.py").unwrap().starts_with(OPS.as_bytes()));
    let mut values = Values::default();
    let error = p.invocation(&[11]).invoke(&mut p.worker().unwrap(), &mut values).await.unwrap_err();
    assert!(error.to_string().contains("exceeds staging capacity"), "{error}");
    assert!(values.0.is_empty());
    assert_eq!(fs::read_dir(p.scratch.path()).unwrap().count(), 0);
    assert!(p.client.path().join("marker").is_file());
}

async fn cancellation_interrupts_a_stalled_consumer() {
    struct Stall(watch::Sender<bool>);
    impl Output for Stall {
        async fn emit(&mut self, item: Emission) -> Result<()> {
            assert_eq!(item.batch.num_rows(), 1);
            assert_eq!(item.batch.column(0).as_ref(), &Int64Array::from(vec![0]));
            self.0.send_replace(true);
            std::future::pending().await
        }
    }
    let p = Project::new("wait", true);
    let mut worker = p.worker().unwrap();
    let (tx, mut rx) = watch::channel(false);
    let stop = async {
        rx.changed().await.unwrap();
        p.tx.send_replace(true);
    };
    let mut sink = Stall(tx);
    let result = timeout(Duration::from_secs(8), async {
        tokio::join!(p.invocation(&[]).invoke(&mut worker, &mut sink), stop)
    })
    .await
    .unwrap();
    assert!(result.0.unwrap_err().to_string().contains("revoked"));
    assert!(worker.cancelled());
    drop(worker);
    assert_eq!(fs::read_dir(p.scratch.path()).unwrap().count(), 0);
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    staged_map_scalar_vector_and_zero().await;
    source_zero_or_two().await;
    failed_and_crashed_sources_never_complete().await;
    stale_and_foreign_work_never_starts().await;
    stage_rejects_oversize_and_cleans_up().await;
    cancellation_interrupts_a_stalled_consumer().await;
    driver_over_real_source_and_vector_map().await;
    println!("Passed 6 Python worker process cases and 1 driver chain");
}

struct SingleBatch(Option<RecordBatch>);

impl futures_core::Stream for SingleBatch {
    type Item = Result<RecordBatch>;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::task::Poll::Ready(self.0.take().map(Ok))
    }
}

struct Inputs(Map<String, RecordBatch>);

impl tl_exec::Streams for Inputs {
    type Input = SingleBatch;
    fn delivery_order(&self, _: &tl_work::UnitKey, _: &str, _: usize) -> Result<Option<Vec<u32>>> {
        Ok(None)
    }
    async fn input(&self, read: tl_exec::Read<'_>) -> Result<SingleBatch> {
        let tl_exec::Read::Unit { slot, .. } = read else { panic!() };
        Ok(SingleBatch(Some(self.0[slot].clone())))
    }

    async fn literal(&self, _: tl_work::Destination) -> Result<tl_work::PortReceipt> {
        panic!("unexpected literal assignment")
    }
    async fn persist(
        &self,
        _: tl_work::Destination,
        _: impl futures_core::Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<tl_work::PortReceipt> {
        panic!()
    }
}

async fn run(project: &Project, input: &[i64]) -> Result<(u64, Vec<i64>)> {
    let JobTask::Execute(work) = &project.job.task else { panic!() };
    let task = tl_exec::Task {
        operation: &work.operation,
        stage: &work.stage,
        units: &work.units,
        execution: &work.execution,
        dependencies: &work.dependencies,
        attempt: project.job.lease.generation,
    };
    let inputs = Inputs(batches(&work.operation, input));
    let mut sink = Values::default();
    let mut worker = project.worker()?;
    let scopes = tl_exec::execute(task, &inputs, &mut worker, &mut sink).await?;
    Ok((scopes, sink.0))
}

async fn driver_over_real_source_and_vector_map() {
    let (scopes, rows) = run(&Project::new("emit", true), &[]).await.unwrap();
    assert_eq!(scopes, 1);
    assert_eq!(rows, [11, 12]);
    let (scopes, mapped) = run(&Project::new("vector", false), &rows).await.unwrap();
    assert_eq!(scopes, 2);
    assert_eq!(mapped, [165, 191]);
    assert!(
        run(&Project::new("failure", true), &[])
            .await
            .unwrap_err()
            .to_string()
            .contains("failed after prefix")
    );
}
