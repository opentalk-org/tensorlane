//! Run a single admitted lease with its own immutable checkout and scoped I/O.
//! The data path is direct. Only terminal metadata crosses back to the owner.
mod events;
mod feedback;
mod outputs;
mod refresh;
#[cfg(test)]
mod tests;

use crate::ProcessWorker;
use arrow_array::{Array, BinaryArray, LargeBinaryArray, LargeStringArray, RecordBatch, StringArray};
use events::Events;
use futures::{
    Stream, TryStreamExt,
    stream::{self, BoxStream},
};
use std::{path::PathBuf, pin::Pin, sync::Arc, time::Instant};
use tl_core::{Map, Result, invalid, runtime};
use tl_exec::{Driver, Emission, Output, Progress, Read, Report, Streams, Task, WorkerCall};
use tl_graph::{ComputeShape, InputSpec, OpKind, Schema, SqlSpec, TargetPort};
use tl_job::{JobAssignment, JobEvent, JobTask};
use tl_repo::GitVfs;
use tl_sql::View;
use tl_store::{ArtifactWriter, AssignedStreams, JobAccess};
use tl_work::{Destination, PortReceipt};
use tokio::sync::{mpsc, watch};

struct Bound<'a, S> {
    access: &'a JobAccess<S>,
}

impl<S: Sync> Streams for Bound<'_, S>
where
    JobAccess<S>: AssignedStreams,
{
    type Input = BoxStream<'static, Result<RecordBatch>>;
    async fn input(&self, read: Read<'_>) -> Result<Self::Input> {
        let Read::Unit { slot, unit } = read else { return Err(invalid("unassigned checkpoint")) };
        self.access.input(slot, unit)
    }
    async fn literal(&self, destination: Destination) -> Result<PortReceipt> {
        self.access.literal(destination).await
    }
    async fn persist(
        &self,
        destination: Destination,
        batches: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<PortReceipt> {
        self.access.persist(destination, batches).await
    }
}

struct Sink(mpsc::Sender<Option<RecordBatch>>);
impl Output for Sink {
    async fn emit(&mut self, item: Emission) -> Result<()> {
        self.0.send(Some(item.batch)).await.map_err(|_| runtime("output stream closed"))
    }
}
impl Sink {
    async fn finish(self) -> Result<()> {
        self.0.send(None).await.map_err(|_| runtime("output stream closed"))
    }
}

// A producer error or disconnect is never a successful EOF. Supply
// the declared schema for a verified zero-frame terminal only.
fn pipe(schema: &Schema) -> (Sink, impl Stream<Item = Result<RecordBatch>> + Send + '_) {
    let (output, rx) = mpsc::channel(1);
    let frames = stream::try_unfold((Some(rx), false), move |(receiver, seen)| async move {
        let Some(mut rx) = receiver else { return Ok(None) };
        match rx.recv().await.ok_or_else(|| runtime("producer lost before terminal"))? {
            Some(batch) => Ok(Some((batch, (Some(rx), true)))),
            None if seen => Ok(None),
            None => {
                let fields = tl_exec::worker_fields(schema)?;
                let empty = RecordBatch::new_empty(Arc::new(arrow_schema::Schema::new(fields)));
                Ok(Some((empty, (None, true))))
            }
        }
    });
    (Sink(output), frames)
}

// A price sample needs exact cell bytes, not retained Arrow buffer
// capacity. Unknown encodings cannot make a row eligible for a drop.
fn row_bytes(batch: &RecordBatch) -> u64 {
    batch
        .columns()
        .iter()
        .filter(|a| a.is_valid(0))
        .map(|column| {
            let a = column.as_any();
            if let Some(s) = a.downcast_ref::<StringArray>() {
                s.value(0).len() as u64
            } else if let Some(s) = a.downcast_ref::<LargeStringArray>() {
                s.value(0).len() as u64
            } else if let Some(s) = a.downcast_ref::<BinaryArray>() {
                s.value(0).len() as u64
            } else if let Some(s) = a.downcast_ref::<LargeBinaryArray>() {
                s.value(0).len() as u64
            } else {
                0
            }
        })
        .sum()
}

impl<S: Sync> Driver for Bound<'_, S>
where
    JobAccess<S>: AssignedStreams,
{
    async fn execute<B, W: WorkerCall>(
        &self,
        task: Task<'_>,
        view: impl Fn(&SqlSpec, Vec<(Schema, Self::Input)>) -> Result<B> + Send + Sync,
        worker: impl Future<Output = Result<W>> + Send,
        progress: &mut impl Progress,
    ) -> Result<Report>
    where
        B: Stream<Item = Result<RecordBatch>> + Send,
    {
        let unit = task
            .units
            .first()
            .filter(|_| task.units.len() == 1)
            .ok_or_else(|| invalid("expected one assigned range"))?
            .clone();
        let op = task.operation;
        if op.outputs.len() > 1
            || matches!(
                op.kind,
                OpKind::Compute {
                    shape: ComputeShape::Expand1ToN | ComputeShape::ManyToMany | ComputeShape::Reduce,
                    ..
                }
            )
        {
            let (mut sink, frames) = outputs::pipe(op)?;
            let compute = async {
                let scopes = tl_exec::execute(task, self, &mut worker.await?, &mut sink).await?;
                sink.finish(scopes).await?;
                Ok(scopes)
            };
            let (scopes, ports) =
                tokio::try_join!(compute, self.access.persist_outputs(unit.clone(), frames))?;
            return task.complete(unit, ports, self.access.coverage(scopes)?, progress).await;
        }
        let mut bytes = 0;
        let (scopes, port) = if matches!(op.kind, OpKind::Input(InputSpec::Inline(_))) {
            let receipt = tl_exec::literal(task, self).await?;
            (receipt.rows, receipt)
        } else {
            let destination =
                Destination { output: TargetPort { node: op.id.clone(), port: None }, unit: unit.clone() };
            let schema = op.outputs.get("").ok_or_else(|| invalid("missing output schema"))?;
            let (mut sink, frames) = pipe(schema);
            let frames = frames.inspect_ok(|frame| {
                if op.persist != tl_graph::PersistMode::Stored && frame.num_rows() == 1 {
                    bytes = row_bytes(frame);
                }
            });
            let compute = async {
                let scopes = match &op.kind {
                    OpKind::Sql(_) | OpKind::Union => {
                        tl_exec::relational(task, self, &self.access.fields()?, view, &mut sink).await?
                    }
                    OpKind::Compute { .. }
                        if matches!(
                            (&task.stage.work, &task.stage.volume),
                            (
                                tl_work::WorkKind::Selected,
                                tl_work::WorkVolume::Exact { rows_upper_bound: 0, .. }
                            )
                        ) =>
                    {
                        0
                    }
                    OpKind::Compute { .. } => {
                        let mut worker = worker.await?;
                        let scopes = tl_exec::execute(task, self, &mut worker, &mut sink).await?;
                        if !op.actors.is_empty() {
                            let journal = worker.finish_actor().await?;
                            self.access.actor_states(scopes, journal).await?;
                        }
                        scopes
                    }
                    _ => return Err(invalid("unexpected assignment for streamed execution")),
                };
                sink.finish().await?;
                Ok(scopes)
            };
            tokio::try_join!(compute, self.persist(destination, frames))?
        };
        let coverage = self.access.coverage(scopes)?;
        let mut report = task.complete(unit, Map::from([(String::new(), port)]), coverage, progress).await?;
        if report.metrics.rows == 1 {
            report.metrics.bytes = bytes;
        }
        Ok(report)
    }
}

fn engine(job: &JobAssignment) -> Result<tl_sql::DataFusion> {
    // A feedback body also retains its captures, previous snapshot and current
    // iteration. These share the lease with the SQL operator memory pool.
    let feedback =
        matches!(&job.task,JobTask::Execute(work) if matches!(work.operation.kind,OpKind::Loop{..}));
    let ram = usize::try_from(job.resources.ram_bytes / if feedback { 4 } else { 2 }).map_err(runtime)?;
    let width = usize::try_from(job.resources.cpu_millis / 1000).map_err(runtime)?;
    tl_sql::DataFusion::new(ram, width)
}

fn query(
    sql: &tl_sql::DataFusion,
    spec: &SqlSpec,
    tables: Vec<(Schema, BoxStream<'static, Result<RecordBatch>>)>,
) -> Result<tl_sql::Batches> {
    if spec.filtered() { sql.filtered(spec, tables) } else { sql.view(spec, tables) }
}

pub fn launch<S: Send + Sync + 'static>(
    job: Arc<JobAssignment>,
    source: Arc<GitVfs>,
    mut access: JobAccess<S>,
    cancelled: watch::Receiver<bool>,
    events: mpsc::Sender<JobEvent>,
) -> Pin<Box<dyn Future<Output = Result<()>> + Send>>
where
    JobAccess<S>: AssignedStreams,
{
    Box::pin(async move {
        let start = Instant::now();
        let JobTask::Execute(work) = &job.task else { return Err(invalid("expected a compute lease")) };
        // ProcessWorker::leased validates compute on acquisition.
        if !matches!(work.operation.kind, OpKind::Compute { .. }) {
            job.validate()?;
        }
        let mut task = crate::task(work, &job.lease);
        let mut progress = Events::new(&job.lease, cancelled.clone(), events);
        let mut report = if matches!(task.operation.kind, OpKind::Loop { .. }) {
            let driver = Bound { access: &access };
            feedback::execute(task, &driver, &job, source, cancelled, &mut progress).await?
        } else {
            let lease = &job;
            let acquire = |access| async move {
                let python = std::env::var_os("TL_WORKER_PYTHON").map(PathBuf::from);
                ProcessWorker::leased(lease, source, python, std::env::temp_dir(), cancelled, access).await
            };
            let selected;
            let worker = if let tl_work::MaskSpec::PushdownSql(actions) = &work.stage.mask {
                let checked = acquire(&access).await?;
                selected = refresh::resolve(&mut access, task, actions, engine(&job)?).await?;
                task.stage = &selected;
                futures::future::Either::Left(std::future::ready(Ok(checked)))
            } else {
                futures::future::Either::Right(acquire(&access))
            };
            let driver = Bound { access: &access };
            driver
                .execute(task, |spec, tables| query(&engine(&job)?, spec, tables), worker, &mut progress)
                .await?
        };
        report.metrics.worker_s = start.elapsed().as_secs_f64();
        progress.finish(report).await
    })
}
