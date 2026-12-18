//! Only the outer lease can acquire a session, write checkpoints or produce
//! a receipt. Each inner leaf borrows its operation from that exact graph.
use super::{Bound, ProcessWorker};
use arrow_array::RecordBatch;
use futures::stream;
use std::sync::Arc;
use tl_core::{Error, Map, Result, invalid};
use tl_exec::{Iteration, LoopBody, LoopDriver, Progress, Report, Task};
use tl_job::JobAssignment;
use tl_repo::GitVfs;
use tl_store::AssignedStreams;
use tl_work::PortReceipt;
use tokio::sync::watch;

struct Host<'a, A> {
    job: &'a JobAssignment,
    source: Arc<GitVfs>,
    cancel: watch::Receiver<bool>,
    graph: Iteration<'a>,
    access: &'a A,
    ports: Option<Map<String, PortReceipt>>,
    completed: u32,
    sql: Option<tl_sql::DataFusion>,
}

impl<A: AssignedStreams> LoopBody for Host<'_, A> {
    type Snapshot = Map<String, RecordBatch>;
    type Predicate = stream::Iter<std::option::IntoIter<Result<RecordBatch>>>;
    async fn evaluate(
        &mut self,
        _task: Task<'_>,
        _iteration: u32,
        previous: Option<&Self::Snapshot>,
    ) -> Result<(Self::Snapshot, Self::Predicate)> {
        let worker = |op| ProcessWorker::feedback(self.job, op, self.source.clone(), self.cancel.clone());
        let (snapshot, stop) = self
            .graph
            .evaluate(
                previous,
                worker,
                |op| self.access.loop_literal(&op.id),
                |spec, tables| {
                    if self.sql.is_none() {
                        self.sql = Some(super::engine(self.job)?);
                    }
                    super::query(self.sql.as_ref().ok_or(Error::PlanStale)?, spec, tables)
                },
            )
            .await?;
        Ok((snapshot, stream::iter(stop.map(Ok))))
    }
    async fn seal(
        &mut self,
        _task: Task<'_>,
        iteration: u32,
        snapshot: &Self::Snapshot,
        stop: bool,
    ) -> Result<()> {
        self.ports = self.access.seal_iteration(iteration, snapshot, stop).await?;
        self.completed = iteration;
        Ok(())
    }
    fn cancelled(&self) -> bool {
        self.cancel.has_changed().is_err() || *self.cancel.borrow()
    }
}

pub(super) async fn execute<S: Sync>(
    task: Task<'_>,
    inputs: &Bound<'_, S>,
    job: &JobAssignment,
    source: Arc<GitVfs>,
    cancel: watch::Receiver<bool>,
    progress: &mut impl Progress,
) -> Result<Report>
where
    tl_store::JobAccess<S>: AssignedStreams,
{
    let unit = task.units.first().ok_or_else(|| invalid("missing loop assignment"))?;
    let access = inputs.access;
    let mut driver = LoopDriver::new(task)?;
    if let Some((completed, previous)) = access.loop_snapshot().await? {
        driver.resume(completed, previous)?;
    }
    let graph = Iteration::prepare(task, inputs, access.fields()?, |driver, source, limit| {
        access.capture_positions(driver, source, limit)
    })
    .await?;
    let mut host = Host { job, source, cancel, graph, access, ports: None, completed: 0, sql: None };
    driver.run(&mut host).await?;
    let coverage = access.coverage(u64::from(host.completed))?;
    task.complete(unit.clone(), host.ports.ok_or(Error::PlanStale)?, coverage, progress).await
}
