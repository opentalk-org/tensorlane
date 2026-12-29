//! Dynamic results can be larger than their keys. First uses of new values
//! are in worker order. Release them immediately and spool only frames with
//! a later alias that cannot yet be emitted.
use super::{
    Cells, Emission, Error, KEY_BYTES, Output, RecordBatch, Result, UInt32Array, helpers, runtime,
    take_record_batch,
};
use crate::Lag;
use std::collections::VecDeque;

type Row = (usize, usize);
const OLD: usize = usize::MAX;
pub(super) struct Scatter<'a, O> {
    output: &'a mut O,
    prior: Option<RecordBatch>,
    order: VecDeque<Row>,
    index: Vec<Row>,
    /// Undelivered uses of each fresh row, then of each frame that has it.
    uses: Vec<usize>,
    frames: Vec<usize>,
    lag: Box<dyn Lag>,
    keep: Option<Cells>,
    remaining: usize,
    /// What the worker emitted, for an output that keeps the successes of a
    /// failed call. Workers skip failed rows and name them only at the end, so
    /// until then the row of an emission after a hit or an alias is unknown.
    held: Option<Vec<RecordBatch>>,
    held_bytes: usize,
    received: usize,
}

impl<'a, O: Output> Scatter<'a, O> {
    pub(super) fn new(
        output: &'a mut O,
        prior: Option<RecordBatch>,
        order: Vec<Row>,
        lag: Box<dyn Lag>,
        fill: bool,
    ) -> Self {
        let held = output.missing().map(|_| Vec::new());
        let uses = uses(&order);
        Self {
            uses,
            frames: Vec::new(),
            held,
            held_bytes: 0,
            received: 0,
            output,
            prior,
            order: order.into(),
            index: Vec::new(),
            lag,
            keep: fill.then(Cells::default),
            remaining: KEY_BYTES,
        }
    }
    fn resolve(&self, (source, row): Row) -> Option<Row> {
        if source == 0 { self.index.get(row).copied() } else { Some((OLD, row)) }
    }
    fn needed(&self, id: usize) -> bool {
        self.frames.get(id).is_some_and(|&uses| uses > 0)
    }
    async fn deliver(&mut self, batch: RecordBatch) -> Result<()> {
        if let Some(keep) = &mut self.keep {
            if let Some(left) = self.remaining.checked_sub(batch.get_array_memory_size()) {
                self.remaining = left;
                keep.batches.push(batch.clone());
            } else {
                self.keep = None;
            }
        }
        self.output.emit(Emission { batch, group: None, port: None, parent: None }).await
    }
    async fn drain(&mut self, incoming: Option<RecordBatch>) -> Result<()> {
        let fresh = self.frames.len();
        if let Some(batch) = &incoming {
            let rows = self.index.len()..self.index.len() + batch.num_rows();
            let uses = self.uses.get(rows).ok_or(Error::PlanStale)?.iter().sum();
            self.index.extend((0..batch.num_rows()).map(|i| (fresh, i)));
            self.frames.push(uses);
        }
        while let Some((id, _)) = self.order.front().and_then(|&r| self.resolve(r)) {
            let frame = if id == OLD {
                self.prior.clone()
            } else if id == fresh {
                incoming.clone()
            } else {
                self.lag.pop(id).await?
            }
            .ok_or(Error::PlanStale)?;
            let mut rows = Vec::new();
            while let Some((slot, i)) = self.order.front().and_then(|&r| self.resolve(r)) {
                if slot != id {
                    break;
                }
                self.order.pop_front();
                if let Some(uses) = self.frames.get_mut(id) {
                    *uses -= 1;
                }
                rows.push(i as u32);
            }
            if rows.windows(2).all(|p| p[0] + 1 == p[1]) {
                self.deliver(frame.slice(rows[0] as usize, rows.len())).await?;
            } else {
                // In the worst case every alias duplicates the largest row.
                let width = (KEY_BYTES / frame.get_array_memory_size().max(1)).max(1);
                for part in rows.chunks(width) {
                    let batch = if let [i] = part {
                        frame.slice(*i as usize, 1)
                    } else {
                        take_record_batch(&frame, &UInt32Array::from(part.to_vec())).map_err(runtime)?
                    };
                    self.deliver(batch).await?;
                }
            }
            if id != OLD && id != fresh && self.needed(id) {
                self.lag.push(id, frame).await?;
            }
        }
        if let Some(batch) = incoming
            && self.needed(fresh)
        {
            self.lag.push(fresh, batch).await?;
        }
        Ok(())
    }
    async fn release(&mut self) -> Result<()> {
        for batch in self.held.take().into_iter().flatten() {
            self.drain(Some(batch)).await?;
        }
        Ok(())
    }
    /// Whether the successes of a failed call can still be placed. Once the
    /// output refused to retain them they are out, and the call fails whole.
    fn recovers(&self) -> bool {
        self.held.is_some()
    }
    /// Splice what is left, without the `failed` ones of `calls` rows.
    pub(super) async fn finish(
        mut self,
        calls: usize,
        failed: &helpers::Failed,
    ) -> Result<Option<RecordBatch>> {
        if self.received + failed.len() != calls {
            return Err(Error::PlanStale);
        }
        if !failed.is_empty() {
            let order = helpers::successes(self.order.make_contiguous(), calls, failed);
            self.uses = uses(&order);
            self.order = order.into();
        }
        self.release().await?;
        self.drain(None).await?;
        if !self.order.is_empty() {
            return Err(Error::PlanStale);
        }
        self.keep.map(Cells::finish).transpose()
    }
}
/// How often the order names each fresh row.
fn uses(order: &[Row]) -> Vec<usize> {
    let mut uses = Vec::new();
    for &(_, row) in order.iter().filter(|(source, _)| *source == 0) {
        if uses.len() <= row {
            uses.resize(row + 1, 0);
        }
        uses[row] += 1;
    }
    uses
}

impl<O: Output> Output for Scatter<'_, O> {
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        self.output.missing()
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        self.received += item.batch.num_rows();
        let Some(held) = &mut self.held else { return self.drain(Some(item.batch)).await };
        self.held_bytes = self.held_bytes.saturating_add(item.batch.get_array_memory_size());
        held.push(item.batch);
        if self.output.retains(self.held_bytes) { Ok(()) } else { self.release().await }
    }
}

/// A variable-width page with at least one hit: its order, misses and reuse.
pub(super) struct Splice {
    pub(super) prior: Option<RecordBatch>,
    pub(super) order: Vec<Row>,
    pub(super) misses: Vec<u32>,
    pub(super) miss_uids: Vec<usize>,
    pub(super) reused: usize,
}

impl super::Reuse {
    /// Call only the misses and splice them with hits in input order.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn splice(
        &mut self,
        binding: &std::sync::Arc<super::Binding<'_>>,
        batches: super::Slots,
        worker: &mut impl crate::WorkerCall,
        output: &mut impl Output,
        inputs: &impl crate::Streams,
        page: super::stream::Page<'_>,
        plan: Splice,
    ) -> Result<(usize, usize, Option<Error>)> {
        let super::stream::Page { keys, rows, offset, fill, op_key } = page;
        let Splice { prior, order, misses, miss_uids, reused } = plan;
        // A hit or an in-page alias exists, so the order splices it.
        let mut scatter = Scatter::new(output, prior, order.clone(), inputs.spool(1)?, fill);
        let calls = misses.len();
        let prev_gaps = scatter.missing().map_or(0, |m| m.len());
        let err = if misses.is_empty() {
            None
        } else {
            let selected = if calls == rows {
                batches
            } else {
                super::gather(batches, &self.shared, UInt32Array::from(misses))?
            };
            let base = self.base + offset as u64;
            let sink = &mut super::legs::join(&self.legs, &mut scatter);
            let e = binding.projected(selected).invoke_at(worker, sink, base).await.map(|_| ()).err();
            if e.is_none() {
                self.cost.record(calls, worker.compute_sample());
            }
            e
        };
        if let Some(error) = err {
            let gaps = scatter.missing().map(|m| m.split_off(prev_gaps)).unwrap_or_default();
            if !gaps.is_empty() && scatter.recovers() {
                let failed = gaps.into_iter().map(|(call, message)| (call as usize, message)).collect();
                scatter.finish(calls, &failed).await?;
                if let Some(gaps) = output.missing() {
                    gaps.extend(helpers::gap_rows(&order, &failed, offset)?);
                }
            }
            return Ok((rows, reused, Some(error)));
        }
        if let Some(kept) = scatter.finish(calls, &helpers::Failed::new()).await? {
            let key = op_key.as_deref();
            helpers::store_batch(self, &keys.unique, &keys.first, &miss_uids, &kept, false, key, inputs)
                .await?;
        }
        Ok((rows, reused, None))
    }
}
