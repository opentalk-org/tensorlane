//! Preserve successful values only after a worker explicitly accounts for
//! every failed position. A disconnect or bad frame never creates a checkpoint.
use super::*;
use arrow_select::{concat::concat_batches, interleave::interleave_record_batch};
use tl_core::Error;
use tl_pack::{RETAINED_BYTES, RETAINED_ROWS};
use tl_work::{IteratorPositions, MaskSpec};

mod iterator;
mod merge;

const MIN_CAPTURE_BYTES: usize = 32 << 20;
const DEFAULT_CAPTURE_BYTES: usize = 128 << 20;

struct Capture<'a, O> {
    forward: &'a mut O,
    /// Adds the rows of an earlier attempt to what a retry forwards.
    merge: Option<merge::Merge>,
    /// Nothing is published: an earlier block of the same edit failed.
    held: bool,
    missing: Vec<(u32, String)>,
    consumed: Option<Option<IteratorPositions>>,
    prior: Option<RecordBatch>,
    parent_offsets: Vec<u32>,
    bytes: usize,
    rows: usize,
    max_bytes: usize,
    max_rows: usize,
    parts: Vec<RecordBatch>,
}

impl<O: Output> Output for Capture<'_, O> {
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        self.consumed.is_none().then_some(&mut self.missing)
    }
    fn retains(&mut self, bytes: usize) -> bool {
        if self.missing().is_none() || self.bytes.saturating_add(bytes) <= self.max_bytes {
            return self.missing().is_some();
        }
        self.bytes = self.max_bytes.saturating_add(1);
        self.parts.clear();
        false
    }
    fn consumed(&mut self) -> Option<&mut Option<IteratorPositions>> {
        self.consumed.as_mut()
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        if let Some(prior) = self.prior.take() {
            let count = prior.num_rows().min(item.batch.num_rows());
            if prior.slice(0, count).columns() != item.batch.slice(0, count).columns() {
                return Err(runtime("worker replay changed an emitted prefix"));
            }
            if prior.num_rows() > count {
                self.prior = Some(prior.slice(count, prior.num_rows() - count));
            }
        }
        self.bytes = self.bytes.saturating_add(item.batch.get_array_memory_size());
        self.rows = self.rows.saturating_add(item.batch.num_rows());
        if let Some(parent) = item.parent
            && parent <= 4096
        {
            // CheckedOutput normalized the offsets. Empty parents count too.
            self.parent_offsets.resize(parent as usize + 1, 0);
            self.parent_offsets[parent as usize] = u32::try_from(self.rows).unwrap_or(u32::MAX);
        }
        if self.bytes > self.max_bytes || self.rows > self.max_rows {
            self.parts.clear();
        } else if item.batch.num_rows() != 0 {
            self.parts.push(item.batch.clone())
        }
        if self.held {
            return Ok(());
        }
        let Some(merge) = &mut self.merge else { return self.forward.emit(item).await };
        // Past a failed row the positions differ, and nothing is published.
        if !self.missing.is_empty() || item.batch.num_rows() == 0 {
            return Ok(());
        }
        let Some(batch) = merge.push(&item.batch)? else { return Ok(()) };
        self.forward.emit(Emission { batch, port: None, parent: None, group: None }).await
    }
}

pub(super) fn iterator(task: Task<'_>) -> bool {
    use tl_graph::{InvocationScope, OutputDelivery, Runtime};
    let op = task.operation;
    let OpKind::Compute { runtime: Runtime::Python, shape, call } = &op.kind else { return false };
    let supported = match (shape, call.scope) {
        (ComputeShape::Expand1ToN, InvocationScope::Row) => {
            matches!(call.output, OutputDelivery::Iterator | OutputDelivery::List)
        }
        (
            ComputeShape::Source | ComputeShape::ManyToMany,
            InvocationScope::Once | InvocationScope::Global,
        ) => call.output == OutputDelivery::Iterator,
        _ => false,
    };
    supported
        && matches!(task.stage.mask, MaskSpec::None)
        && op.outputs.len() == 1
        && op.actors.is_empty()
        && op.secret_names().is_empty()
        && !op.outputs.values().flatten().any(|f| f.ty.holds_descriptors())
}

pub(super) fn eligible(task: Task<'_>) -> bool {
    let op = task.operation;
    matches!(&op.kind, OpKind::Compute { shape: ComputeShape::Map1To1, .. })
        && op.projection_slot() == Some("row")
        && op.outputs.len() == 1
        && op.actors.is_empty()
        && op.secret_names().is_empty()
        && match &task.stage.mask {
            MaskSpec::None => true,
            MaskSpec::Changes(changes) => changes.len() == 1,
            _ => false,
        }
        && !op.outputs.values().flatten().any(|f| f.ty.holds_descriptors())
}

// A retry reads the archived inputs with the original grant. Project just the
// failed ordinals, then scatter their new outputs among the retained values.
pub(super) trait Recovery: Streams {
    fn recovery_size(&self) -> Option<usize>;
    fn holds_rows(&self) -> bool;
    fn live_recovery(&self) -> bool;
    fn closed_iterator(&self) -> bool;
    fn resuming(&self) -> bool;
    fn capture_budget(&self) -> usize {
        DEFAULT_CAPTURE_BYTES
    }
    fn resume_rows(&self) -> impl Future<Output = Result<Option<tl_pack::Replay>>> + Send;
    fn save_rows(
        &self,
        coverage: tl_pack::Retained,
        batch: RecordBatch,
    ) -> impl Future<Output = Result<()>> + Send;
}

impl<A: AssignedStreams + Sync> Recovery for Bound<'_, A> {
    fn recovery_size(&self) -> Option<usize> {
        self.access.recovery_size()
    }
    fn holds_rows(&self) -> bool {
        self.access.holds_rows()
    }
    fn live_recovery(&self) -> bool {
        self.access.live_recovery()
    }
    fn closed_iterator(&self) -> bool {
        self.access.closed_iterator()
    }
    fn resuming(&self) -> bool {
        self.access.resuming_rows()
    }
    fn capture_budget(&self) -> usize {
        if self.disk == 0 {
            return DEFAULT_CAPTURE_BYTES;
        }
        usize::try_from((self.disk / 4).clamp(MIN_CAPTURE_BYTES as u64, RETAINED_BYTES as u64))
            .unwrap_or(RETAINED_BYTES)
    }
    async fn resume_rows(&self) -> Result<Option<tl_pack::Replay>> {
        self.access.resume_rows().await
    }
    async fn save_rows(&self, coverage: tl_pack::Retained, batch: RecordBatch) -> Result<()> {
        self.access.save_rows(coverage, batch).await
    }
}

pub(super) async fn execute(
    task: Task<'_>,
    driver: &impl Recovery,
    worker: &mut impl WorkerCall,
    sink: &mut impl Output,
) -> Result<u64> {
    // An aligned parent fixes the row count up front. A live parent closes
    // later; its capture is bounded by rows and bytes until then.
    let recovery = driver.recovery_size().map(Some).or_else(|| driver.live_recovery().then_some(None));
    if let Some(count) = recovery.filter(|_| eligible(task)) {
        recover(driver, task, count, worker, sink).await
    } else if iterator(task) && driver.closed_iterator() {
        iterator::replay_iterator(driver, task, worker, sink).await
    } else if driver.resuming() {
        match driver.resume_rows().await? {
            Some(tl_pack::Replay::Scopes(Some(earlier))) => {
                let port =
                    |port: tl_pack::EarlierPages| tl_exec::EarlierPort { pages: port.pages, ends: port.ends };
                let ports = earlier.ports.into_iter().map(|(name, pages)| (name, port(pages))).collect();
                let earlier = tl_exec::Earlier { ports, inputs: earlier.inputs };
                tl_exec::replay_groups(task, driver, worker, sink, earlier).await
            }
            Some(tl_pack::Replay::Scopes(None)) => tl_exec::execute(task, driver, worker, sink).await,
            _ => Err(Error::PlanStale),
        }
    } else {
        tl_exec::execute(task, driver, worker, sink).await
    }
}

async fn recover(
    driver: &impl Recovery,
    task: Task<'_>,
    count: Option<usize>,
    worker: &mut impl WorkerCall,
    sink: &mut impl Output,
) -> Result<u64> {
    let mut saved = driver.resume_rows().await?;
    let merge = match &saved {
        Some(tl_pack::Replay::Sparse { selected, prior, omitted }) => {
            Some(merge::Merge::new(prior.clone(), selected.clone(), !omitted.is_empty()))
        }
        _ => None,
    };
    let mut captured = Capture {
        forward: &mut *sink,
        merge,
        held: driver.holds_rows(),
        consumed: None,
        prior: None,
        parent_offsets: Vec::new(),
        missing: Vec::new(),
        parts: Vec::new(),
        bytes: 0,
        rows: 0,
        max_bytes: driver.capture_budget(),
        max_rows: RETAINED_ROWS,
    };
    let mut executed = 0;
    let result = if let Some(replay) = &mut saved {
        let tl_pack::Replay::Sparse { selected, omitted, .. } = replay else { return Err(Error::PlanStale) };
        if let tl_work::RowFilter::Map(spec) = &task.stage.row_filter {
            if !omitted.is_empty() || selected.iter().ne(spec.failures.keys()) {
                return Err(Error::PlanStale);
            }
            let predicate = tl_sql::RetryPredicate::bind(spec)?;
            let mut matched = Vec::new();
            let mut select = |pos: &[u32], names: &[String], pages: &[RecordBatch]| {
                let keep = predicate.select(&task.operation.id.0, pos, names, pages)?;
                for (&i, &ok) in pos.iter().zip(&keep) {
                    if ok {
                        matched.push(i);
                    } else {
                        omitted.push((i, spec.failures[&i].1.clone()));
                    }
                }
                Ok(keep)
            };
            let result =
                tl_exec::retry_rows(task, driver, selected, worker, &mut captured, Some(&mut select)).await;
            *selected = matched;
            result
        } else if selected.is_empty() {
            Ok(())
        } else {
            tl_exec::retry_rows(task, driver, selected, worker, &mut captured, None).await
        }
    } else {
        tl_exec::execute(task, driver, worker, &mut captured).await.map(|scopes| executed = scopes)
    };
    let mut failure = match result {
        Err(Error::Call(detail)) if !captured.missing.is_empty() => Some(detail),
        other => {
            other?;
            None
        }
    };
    if failure.is_none() && captured.held {
        failure = Some("an earlier block of this edit failed".into());
    }
    if failure.is_none() && saved.is_none() {
        return Ok(count.map_or(executed, |count| count as u64));
    }
    let merge = captured.merge.take();
    if let Some(tl_pack::Replay::Sparse { omitted, .. }) = &saved {
        failure = failure.or_else(|| omitted.first().map(|(_, message)| message.clone()));
        if failure.is_none() {
            // Every new row has passed on, after the kept ones before it.
            let count = count.ok_or(Error::PlanStale)?;
            if let Some(batch) = merge.ok_or(Error::PlanStale)?.finish(count)? {
                sink.emit(Emission { batch, port: None, parent: None, group: None }).await?;
            }
            return Ok(count as u64);
        }
    }
    // Past the capture budget the successes were not kept: the failure stays
    // whole, and an earlier attempt keeps its checkpoint.
    let overflowed = captured.rows > captured.max_rows || captured.bytes > captured.max_bytes;
    let detail = failure.ok_or(Error::PlanStale)?;
    if worker.close().await?.is_some() {
        return Err(Error::PlanStale);
    }
    if overflowed {
        return Err(Error::Call(detail));
    }
    let mut missing = captured.missing;
    let batch = match captured.parts.len() {
        0 => None,
        1 => captured.parts.pop(),
        _ => Some(concat_batches(&captured.parts[0].schema(), &captured.parts).map_err(runtime)?),
    };
    let batch = if let Some(tl_pack::Replay::Sparse { selected: positions, prior, omitted }) = saved {
        // A retry reads a sealed parent, so it is always aligned.
        let count = count.ok_or(Error::PlanStale)?;
        if batch.as_ref().map_or(0, RecordBatch::num_rows) + missing.len() != positions.len() {
            return Err(Error::PlanStale);
        }
        for (index, _) in &mut missing {
            *index = *positions.get(*index as usize).ok_or(Error::PlanStale)?;
        }
        missing.extend(omitted);
        missing.sort_unstable();
        if let (Some(prior), Some(fresh)) = (&prior, &batch) {
            let mut order = Vec::with_capacity(count);
            let mut next = [0, 0];
            for pos in 0..count as u32 {
                if missing.binary_search_by_key(&pos, |&(i, _)| i).is_ok() {
                    continue;
                }
                let source = usize::from(positions.binary_search(&pos).is_ok());
                order.push((source, next[source]));
                next[source] += 1;
            }
            Some(interleave_record_batch(&[prior, fresh], &order).map_err(runtime)?)
        } else {
            prior.or(batch)
        }
    } else {
        batch
    };
    // The rows outside an edit stay valid, so it is worth keeping even if
    // every selected row failed.
    let selection = !matches!(task.stage.mask, MaskSpec::None);
    if batch.is_none() && !selection && count.is_some_and(|count| missing.len() != count) {
        return Err(Error::Call(detail));
    }
    let batch = match batch {
        Some(batch) => batch,
        None => RecordBatch::new_empty(Arc::new(arrow_schema::Schema::new(tl_exec::worker_fields(
            &task.operation.outputs[""],
        )?))),
    };
    match driver.save_rows(tl_pack::Retained::Sparse(missing), batch).await {
        // A live parent sealed beyond the bounds cannot index retained rows.
        Err(Error::PlanStale) if count.is_none() => {}
        saved => saved?,
    }
    Err(Error::Call(detail))
}
