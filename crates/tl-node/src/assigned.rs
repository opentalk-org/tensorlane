//! Run a single admitted lease with its own immutable checkout and scoped I/O.
//! The data path is direct. Only terminal metadata crosses back to the owner.
pub(crate) mod activity;
mod events;
mod files;
pub use files::external_version;
pub(crate) mod hosted;
mod lag;
mod outputs;
mod recovery;
mod refresh;
#[cfg(test)]
mod tests;
mod values;

use crate::ProcessWorker;
use arrow_array::RecordBatch;
use events::Events;
use futures::{
    Stream, TryStreamExt,
    stream::{self, BoxStream},
};
use std::{
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};
use tl_core::{Map, Result, invalid, runtime};
use tl_exec::{Driver, Emission, Output, Progress, Read, Report, Streams, Task, WorkerCall};
use tl_graph::{ComputeShape, InputSpec, OpKind, Schema, SqlSpec, TargetPort};
use tl_job::{JobAssignment, JobEvent, JobTask};
use tl_pack::AssignedStreams;
use tl_repo::GitVfs;
use tl_sql::View;
use tl_work::{Destination, PortReceipt};
use tokio::sync::{mpsc, watch};

/// The job's assigned streams bound to its local scratch budget and inputs.
struct Bound<'a, A> {
    access: &'a A,
    disk: u64,
    file: Option<files::Input>,
    value_index: Option<values::Cache>,
}

impl<A: AssignedStreams + Sync> Streams for Bound<'_, A> {
    fn value_index(&self) -> Option<&dyn tl_exec::ValueIndex> {
        self.value_index.as_ref().map(|c| c as &dyn tl_exec::ValueIndex)
    }
    fn spool(&self, domains: usize) -> Result<Box<dyn tl_exec::Lag>> {
        Ok(lag::queue(domains, self.disk))
    }
    fn join(&self) -> Option<tl_exec::Join> {
        let pool = self.access.worker_blobs().scratch();
        Some(Arc::new(move |pages| pool.join(pages)))
    }
    type Input = BoxStream<'static, Result<RecordBatch>>;
    fn delivery_order(&self, unit: &tl_work::UnitKey, domain: &str, rows: usize) -> Result<Option<Vec<u32>>> {
        self.access.delivery_order(unit, domain, rows)
    }
    async fn input(&self, read: Read<'_>) -> Result<Self::Input> {
        let Read::Unit { slot, unit } = read else { return Err(invalid("unassigned checkpoint")) };
        self.access.input(slot, unit).map(activity::input)
    }
    async fn literal(&self, destination: Destination) -> Result<PortReceipt> {
        self.access.literal(destination).await
    }
    async fn persist(
        &self,
        destination: Destination,
        batches: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<PortReceipt> {
        let schema = self.file.as_ref().map(|file| &file.schema);
        self.access.persist(destination, self.access.worker_blobs().promoting(batches, schema)).await
    }
}

struct Sink(mpsc::Sender<Option<RecordBatch>>, u64);
impl Output for Sink {
    fn reused(&mut self, rows: u64) {
        self.1 += rows;
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        crate::host_values(&item.batch)?;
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
    (Sink(output, 0), frames)
}

impl<A: AssignedStreams + Sync> Bound<'_, A> {
    async fn compute(
        &self,
        task: Task<'_>,
        mut worker: impl WorkerCall,
        sink: &mut impl Output,
    ) -> Result<u64> {
        let scopes = recovery::execute(task, self, &mut worker, sink).await?;
        // Each turn can finish successfully even if the worker fails on
        // shutdown. Keep the output stream provisional through that check.
        match (task.operation.actors.is_empty(), worker.close().await?) {
            (true, None) => {}
            (false, Some(journal)) => self.access.actor_states(scopes, journal).await?,
            _ => return Err(invalid("worker journal differs from its lease")),
        }
        Ok(scopes)
    }
}

impl<A: AssignedStreams + Sync> Driver for Bound<'_, A> {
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
        // Value reuse steps aside for a completion-ordered sink (tl-exec values).
        let ready = self.access.completion_order();
        // Like a hosted worker, follow the granted writer: a refreshed
        // singleton reduction patches its sole row in one dense table.
        if ready || self.access.has_bundle() {
            let (mut sink, frames) = outputs::pipe(op, ready)?;
            let compute = async {
                let scopes = self.compute(task, worker.await?, &mut sink).await?;
                let cached = sink.reused;
                sink.finish(scopes).await?;
                Ok((scopes, cached))
            };
            let ((scopes, cached), ports) =
                tokio::try_join!(compute, self.access.persist_outputs(unit.clone(), frames))?;
            let mut report = task.complete(unit, ports, self.access.coverage(scopes)?, progress).await?;
            report.metrics.rows_cached = cached;
            return Ok(report);
        }
        let (scopes, port, bytes, cached) = dense(
            task,
            self,
            self.file.as_ref(),
            || self.access.fields(),
            view,
            |mut sink| async move {
                let scopes = self.compute(task, worker.await?, &mut sink).await?;
                Ok((sink, scopes))
            },
        )
        .await?;
        let coverage = self.access.coverage(scopes)?;
        if self.access.was_auto_dropped() {
            progress.persistence(tl_graph::PersistMode::Ephemeral).await?;
        }
        let mut report = task.complete(unit, Map::from([(String::new(), port)]), coverage, progress).await?;
        report.metrics.bytes = bytes.saturating_add(self.access.own_blob_bytes());
        report.metrics.rows_cached = cached;
        Ok(report)
    }
}

// A joined worker and an embedded worker use the same producer, bounded
// handoff and terminal discipline. Only the scoped I/O and worker binding vary.
type Frames = BoxStream<'static, Result<RecordBatch>>;
async fn dense<B, F>(
    task: Task<'_>,
    streams: &impl Streams<Input = Frames>,
    file: Option<&files::Input>,
    fields: impl FnOnce() -> Result<Map<tl_graph::SlotKey, tl_graph::Field>> + Send,
    view: impl Fn(&SqlSpec, Vec<(Schema, Frames)>) -> Result<B> + Send + Sync,
    call: impl FnOnce(Sink) -> F + Send,
) -> Result<(u64, PortReceipt, u64, u64)>
where
    B: Stream<Item = Result<RecordBatch>> + Send,
    F: Future<Output = Result<(Sink, u64)>> + Send,
{
    let op = task.operation;
    let mut bytes = 0;
    let mut cached = 0;
    let (scopes, port) = if matches!(op.kind, OpKind::Input(InputSpec::Inline(_))) {
        let receipt = tl_exec::literal(task, streams).await?;
        (receipt.rows, receipt)
    } else {
        let destination = Destination {
            output: TargetPort { node: op.id.clone(), port: None },
            unit: task.units.first().unwrap().clone(),
        };
        let schema = op.outputs.get("").ok_or_else(|| invalid("missing output schema"))?;
        let (mut sink, frames) = pipe(schema);
        let frames = frames.inspect_ok(|frame| {
            bytes += activity::output(frame);
        });
        let compute = async {
            let scopes = match &op.kind {
                OpKind::Input(InputSpec::External { format, uri }) => {
                    let input = file.ok_or_else(|| invalid("missing file assignment"))?;
                    input.read(task, format, uri, &sink).await?
                }
                // A loop reaches a worker only as one iteration's stop decision.
                OpKind::Sql(_) | OpKind::Union | OpKind::Loop { .. } => {
                    tl_exec::relational(task, streams, &fields()?, view, &mut sink).await?
                }
                OpKind::Compute { .. } if refresh::unselected(task) => u64::from(op.one_row_scope()),
                OpKind::Compute { .. } => {
                    let (returned, n) = call(sink).await?;
                    sink = returned;
                    n
                }
                _ => return Err(invalid("unexpected assignment for streamed execution")),
            };
            cached = sink.1;
            sink.finish().await?;
            Ok(scopes)
        };
        tokio::try_join!(compute, streams.persist(destination, frames))?
    };
    Ok((scopes, port, bytes, cached))
}

fn engine(
    job: &JobAssignment,
    reuse: Option<(&Arc<AtomicU64>, Option<tl_sql::PartitionCache>)>,
) -> Result<tl_sql::DataFusion> {
    let ram = usize::try_from(job.resources.ram_bytes / 2).map_err(runtime)?;
    let width = job.resources.threads();
    let sql = tl_sql::DataFusion::with_spill(ram, width, job.resources.disk_bytes)?;
    if let JobTask::Execute(work) = &job.task
        && !work.stage.provenance.is_empty()
    {
        return Ok(sql.with_provenance(work.stage.provenance.clone()));
    }
    if let JobTask::Execute(work) = &job.task
        && let Some((reused, disk)) = reuse
        && work.stage.sql_partitions
        && matches!(work.stage.mask, tl_work::MaskSpec::None)
    {
        let scope = tl_core::digest(
            "sql-worker-scope-v1",
            [&job.lease.store.0, &job.lease.authorization, &work.operation.id.0, &work.operation.op_hash],
        );
        return Ok(sql.with_key_partitions(scope, reused.clone(), disk));
    }
    Ok(sql)
}

fn query<'a>(
    sql: &tl_sql::DataFusion,
    spec: &SqlSpec,
    tables: Vec<(Schema, Frames)>,
    blobs: Option<tl_pack::WorkerBlobs<'a>>,
) -> Result<BoxStream<'a, Result<RecordBatch>>> {
    let tables = tables
        .into_iter()
        .map(|(fields, stream)| Ok((tl_sql::InputSchema::from(fields).streamed()?, stream)))
        .collect::<Result<Vec<_>>>()?;
    let batches = if spec.filtered() { sql.filtered(spec, tables) } else { sql.view(spec, tables) }?;
    Ok(Box::pin(stream::try_unfold((batches, blobs), |(mut batches, mut blobs)| async move {
        let Some(page) = batches.try_next().await? else { return Ok(None) };
        let page = match &mut blobs {
            Some(writer) => writer.with_pack(|pack| tl_sql::Batches::worker_page(page, pack)).await?,
            None => tl_sql::Batches::worker_page(page, &mut |_| Err(invalid("missing SQL blob grant")))?,
        };
        Ok(Some((page, (batches, blobs))))
    })))
}

pub fn launch<A: AssignedStreams + Send + Sync + 'static>(
    job: Arc<JobAssignment>,
    source: Arc<GitVfs>,
    access: &mut A,
    cancelled: watch::Receiver<bool>,
    events: mpsc::Sender<JobEvent>,
) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
    Box::pin(crate::process::limits::enforce(job.resources.clone(), async move {
        let start = Instant::now();
        let JobTask::Execute(work) = &job.task else { return Err(invalid("expected a compute lease")) };
        activity::register(&job.lease.run)?;
        access.set_wait_clock(Arc::new(activity::wait_ns));
        // ProcessWorker::replicas validates compute on acquisition.
        if !matches!(work.operation.kind, OpKind::Compute { .. })
            || matches!(work.stage.mask, tl_work::MaskSpec::PushdownSql(_))
        {
            job.validate()?;
        }
        let selected;
        let mut task = crate::task(work, &job.lease);
        let mut progress = Events::new(&job.lease, cancelled.clone(), events);
        let file = matches!(task.operation.kind, OpKind::Input(InputSpec::External { .. }))
            .then(|| files::Input::bind(&job, &source, &cancelled, true))
            .transpose()?;
        if let tl_work::MaskSpec::PushdownSql(actions) = &work.stage.mask {
            selected = refresh::resolve(access, task, actions, engine(&job, None)?).await?;
            task.stage = &selected;
        }
        let python = std::env::var_os("TL_WORKER_PYTHON").map(PathBuf::from);
        let access = &*access;
        let worker = ProcessWorker::replicas(&job, source, python, std::env::temp_dir(), cancelled, access);
        let value_index = values::Cache::bind(&work.stage, &job.lease, || access.value_index());
        let driver = Bound { access, file, disk: job.resources.disk_bytes, value_index };
        let reused = work.stage.sql_partitions.then(|| Arc::new(AtomicU64::default()));
        let execution = driver.execute(
            task,
            |spec, tables| {
                query(
                    &engine(&job, reused.as_ref().map(|hits| (hits, access.partition_cache())))?,
                    spec,
                    tables,
                    Some(access.worker_blobs()),
                )
            },
            worker,
            &mut progress,
        );
        let (result, logs) = crate::process::logs::capture(task.operation, execution).await;
        let mut report = match result {
            Err(error) if !logs.is_empty() => {
                access.record_failure_logs(logs)?;
                return Err(error);
            }
            result => result?,
        };
        report.metrics.logs = logs;
        driver.flush_values().await;
        report.metrics.rows_cached += reused.map_or(0, |r| r.load(Ordering::Relaxed));
        report.metrics.activity = activity::snapshot(task.operation);
        report.metrics.worker_s = start.elapsed().as_secs_f64();
        progress.finish(report).await
    }))
}
