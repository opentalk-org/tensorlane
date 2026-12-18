//! Exercise the binding with a borrowed operation and an actual Arrow batch.
use super::{Calls, assignment, ready, streams::Identity};
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use futures_core::{Stream, stream::BoxStream};
use std::sync::Arc;
use tl_core::{Map, Result};
use tl_exec::{Driver, Emission, Invocation, Output, Progress, Read, Report, Streams, Task, WorkerCall};
use tl_graph::{ComputeShape, PersistMode, Schema, SqlSpec};
use tl_job::{Execution, JobAssignment, JobTask, Lease};
use tl_node::{WorkerPool, WorkerProfile};
use tl_run::ArtifactId;
use tl_work::{BucketKey, CheckpointRef, Destination, PortReceipt, TelemetrySnapshot, UnitReceipt};

struct Pool<'a>(&'a JobAssignment, Calls);
struct Session {
    calls: Calls,
    log: Map<BucketKey, CheckpointRef>,
}
impl WorkerPool for Pool<'_> {
    type Session = Session;
    async fn acquire(&self, lease: &Lease, profile: WorkerProfile) -> Result<Session> {
        self.1.record("acquire");
        assert_eq!(lease, &self.0.lease);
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
    async fn call(&mut self, input: Invocation<'_>, output: &mut impl Output) -> Result<()> {
        self.calls.record("call");
        assert_eq!(input.call.file, "ops.py");
        let batch = input.batches.into_values().next().unwrap();
        output.emit(Emission { port: None, parent: None, batch }).await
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
    async fn input(&self, _: Read<'_>) -> Result<Self::Input> {
        panic!("the batch was supplied in memory")
    }
    async fn emit(&self, item: Emission) -> Result<()> {
        assert_eq!(item.batch.num_rows(), 2);
        self.calls.record("emit");
        Ok(())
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
        self.0.emit(item).await
    }
}

impl Driver for Echo<'_> {
    async fn execute<B>(
        &self,
        task: Task<'_>,
        _: impl Fn(&SqlSpec, Vec<(Schema, Self::Input)>) -> Result<B> + Send + Sync,
        worker: &mut impl WorkerCall,
        progress: &mut impl Progress,
    ) -> Result<Report>
    where
        B: Stream<Item = Result<RecordBatch>> + Send,
    {
        self.calls.record("execute");
        assert_eq!(task.execution, self.expected.execution);
        assert_eq!(task.dependencies, self.expected.dependencies);
        assert_eq!(task.attempt, self.attempt);
        assert!(std::ptr::eq(task.operation, &self.expected.operation));
        assert!(std::ptr::eq(task.stage, &self.expected.stage));
        assert!(std::ptr::eq(task.units, &self.expected.units));
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let batch = RecordBatch::try_from_iter([("value", values)]).unwrap();
        let invocation = Invocation::bind(
            task.operation,
            None,
            task.operation.inputs.keys().map(|k| (k.clone(), batch.clone())).collect(),
        )?;
        worker.call(invocation, &mut Sink(self)).await?;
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
    let job = assignment(ComputeShape::Expand1ToN);
    let mut invalid = job.clone();
    let JobTask::Execute(bad) = &mut invalid.task else { panic!() };
    bad.inputs.clear();

    let mut calls = Calls::default();
    let mut other = job.clone();
    other.lease.generation += 1;
    let JobTask::Execute(second) = &mut other.task else { panic!() };
    second.operation.op_hash = "replacement".into();
    for assignment in [&job, &other] {
        let JobTask::Execute(work) = &assignment.task else { panic!() };
        let pool = Pool(assignment, calls.clone());
        let driver = Echo { expected: work, attempt: assignment.lease.generation, calls: calls.clone() };
        let mut run = |assignment| {
            ready(tl_cli::execute_compute(
                assignment,
                "linux-x64".into(),
                &pool,
                &driver,
                &Identity,
                &mut calls,
            ))
        };
        assert!(run(&invalid).is_err());
        let report = run(assignment)?;
        assert_eq!(report.metrics.rows, 2);
        calls.expect(&["acquire", "execute", "call", "emit", "persistence"]);
    }
    Ok(())
}
