//! Exercise the binding with a borrowed operation and an actual Arrow batch.
#[path = "../../tl-job/tests/assignment/mod.rs"]
mod assignment;
mod support;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use assignment::assignment;
use futures_core::{Stream, stream::BoxStream};
use std::sync::Arc;
use support::{Calls, ready};
use tl_core::{Map, Result};
use tl_exec::{Driver, Emission, Invocation, Output, Progress, Read, Report, Streams, Task, WorkerCall};
use tl_graph::{ComputeShape, PersistMode, Schema, SqlSpec};
use tl_job::{Execution, JobAssignment, JobTask, Lease};
use tl_node::{WorkerPool, WorkerProfile};
use tl_run::{ArtifactId, GitRevision};
use tl_work::{BucketKey, CheckpointRef, Destination, PortReceipt, TelemetrySnapshot, UnitReceipt};

struct Pool<'a>(&'a JobAssignment, Calls);
struct Session {
    calls: Calls,
    log: Map<BucketKey, CheckpointRef>,
}
impl WorkerPool for Pool<'_> {
    type Session = Session;
    async fn acquire(
        &self,
        lease: &Lease,
        revision: &GitRevision,
        profile: WorkerProfile,
    ) -> Result<Session> {
        self.1.record("acquire");
        assert_eq!(lease, &self.0.lease);
        assert_eq!(revision, &self.0.git_sha);
        let JobTask::Execute(work) = &self.0.task else { panic!() };
        assert_eq!(profile.op_hash, work.operation.op_hash);
        assert_eq!(lease.worker.0, "node-a");
        assert_eq!(profile.abi, "linux-x64");
        Ok(Session { calls: self.1.clone(), log: Map::new() })
    }
    async fn scale(&self, _: WorkerProfile, _: u32) -> Result<()> {
        panic!("no scaling requested")
    }
    async fn drain(&self, _: WorkerProfile) -> Result<()> {
        panic!("no drain requested")
    }
}

impl WorkerCall for Session {
    async fn call(
        &mut self,
        input: Invocation<'_>,
        output: &mut tl_exec::CheckedOutput<'_, impl Output>,
    ) -> Result<()> {
        self.calls.record("call");
        assert_eq!(input.call().file, "ops.py");
        let pages = input.into_batches();
        assert_eq!(pages["row"].num_rows(), 2);
        let batch = RecordBatch::try_from_iter([("value", pages["pos:0"].column(0).clone())]).unwrap();
        let empty = batch.slice(0, 0);
        output.emit(Emission { group: None, port: None, parent: Some(0), batch }).await?;
        output.emit(Emission { group: None, port: None, parent: Some(1), batch: empty }).await
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn cancelled(&self) -> bool {
        false
    }
    fn actor_log(&self) -> &Map<BucketKey, CheckpointRef> {
        &self.log
    }
}

struct Echo<'a> {
    expected: &'a Execution,
    attempt: u64,
    calls: Calls,
}

impl Streams for Echo<'_> {
    type Input = BoxStream<'static, Result<RecordBatch>>;
    fn delivery_order(&self, _: &tl_work::UnitKey, _: &str, _: usize) -> Result<Option<Vec<u32>>> {
        Ok(None)
    }
    async fn input(&self, _: Read<'_>) -> Result<Self::Input> {
        panic!("the batch was supplied in memory")
    }
    async fn literal(&self, _: tl_work::Destination) -> Result<tl_work::PortReceipt> {
        panic!("unexpected literal assignment")
    }
    async fn persist(
        &self,
        _: Destination,
        _: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<PortReceipt> {
        panic!("no persistence requested")
    }
}

struct Sink<'a>(&'a Echo<'a>);
impl Output for Sink<'_> {
    async fn emit(&mut self, item: Emission) -> Result<()> {
        assert!(item.port.is_none());
        if item.parent == Some(1) {
            assert_eq!(item.batch.num_rows(), 0);
            self.0.calls.record("empty");
            return Ok(());
        }
        assert_eq!(item.batch.num_rows(), 2);
        assert_eq!(item.batch.num_columns(), 1);
        assert_eq!(item.batch.schema().field(0).name(), "value");
        assert_eq!(item.batch.column(0).as_ref(), &Int64Array::from(vec![1, 2]));
        assert_eq!(item.parent, Some(0));
        self.0.calls.record("emit");
        Ok(())
    }
}

impl Driver for Echo<'_> {
    async fn execute<B, W: WorkerCall>(
        &self,
        task: Task<'_>,
        _: impl Fn(&SqlSpec, Vec<(Schema, Self::Input)>) -> Result<B> + Send + Sync,
        worker: impl Future<Output = Result<W>> + Send,
        progress: &mut impl Progress,
    ) -> Result<Report>
    where
        B: Stream<Item = Result<RecordBatch>> + Send,
    {
        let mut worker = worker.await?;
        self.calls.record("execute");
        assert_eq!(task.execution, self.expected.execution);
        assert_eq!(task.dependencies, self.expected.dependencies);
        assert_eq!(task.attempt, self.attempt);
        assert!(std::ptr::eq(task.operation, &self.expected.operation));
        assert!(std::ptr::eq(task.stage, &self.expected.stage));
        assert!(std::ptr::eq(task.units, &self.expected.units));
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let batch = RecordBatch::try_from_iter([("pos:0", values)]).unwrap();
        let invocation = Invocation::bind(
            task.operation,
            None,
            Map::from([("row".into(), batch.project(&[]).unwrap()), ("pos:0".into(), batch)]),
        )?;
        invocation.invoke(&mut worker, &mut Sink(self)).await?;
        progress.persistence(task.operation.persist).await?;
        Ok(Report {
            metrics: TelemetrySnapshot { rows: 2, ..Default::default() },
            failed_rows: 0,
            segments_root: None,
        })
    }
}

impl Progress for Calls {
    async fn committed(&mut self, _: UnitReceipt) -> Result<()> {
        panic!("unexpected receipt")
    }
    async fn skipped(&mut self, _: ArtifactId) -> Result<()> {
        panic!("unexpected skip")
    }
    async fn persistence(&mut self, _: PersistMode) -> Result<()> {
        self.record("persistence");
        Ok(())
    }
    async fn checkpoint(&mut self, _: BucketKey, _: CheckpointRef) -> Result<()> {
        panic!("unexpected checkpoint")
    }
}

#[test]
fn validates_before_acquiring_a_worker_or_passing_borrowed_work() -> Result<()> {
    let sql = tl_sql::DataFusion::new(1 << 20, 1)?;
    let job = assignment(ComputeShape::Expand1ToN);
    let mut invalid = job.clone();
    let JobTask::Execute(bad) = &mut invalid.task else { panic!() };
    bad.inputs.clear();

    let mut calls = Calls::default();
    let mut other = job.clone();
    other.lease.generation += 1;
    other.git_sha = GitRevision::parse(&"b".repeat(40))?;
    let JobTask::Execute(second) = &mut other.task else { panic!() };
    second.operation.op_hash = "replacement".into();
    for assignment in [&job, &other] {
        let JobTask::Execute(work) = &assignment.task else { panic!() };
        let pool = Pool(assignment, calls.clone());
        let driver = Echo { expected: work, attempt: assignment.lease.generation, calls: calls.clone() };
        let mut run = |assignment| {
            ready(tl_node::execute_compute(assignment, "linux-x64".into(), &pool, &driver, &sql, &mut calls))
        };
        assert!(run(&invalid).is_err());
        let report = run(assignment)?;
        assert_eq!(report.metrics.rows, 2);
        calls.expect(&["acquire", "execute", "call", "emit", "empty", "persistence"]);
    }
    Ok(())
}
