//! Value reuse for scoped calls (expansions and routed alternatives): one
//! index entry per parent key holds the bundle of all its emitted frames.
//!
//! Only missed parents are called, in ascending input order, and their frames
//! are forwarded at once. Before a fresh parent opens, every earlier row that
//! is a hit or an in-page alias is replayed, so the sink sees input order.
//! A parent is complete when the next one opens or the call succeeds; the
//! page records bundles only after the whole call succeeded.
use super::{
    Binding, Output, Reuse, Slots, Streams, WorkerCall,
    bundle::{Frame, Ports},
    gather, helpers,
    stream::Page,
};
use crate::{Emission, Lag};
use arrow_array::{RecordBatch, UInt32Array};
use std::sync::Arc;
use tl_core::{Error, Result};
use tl_graph::PortId;

/// Bundles above this are recomputed instead of indexed: tl-store drops
/// results over 1 MiB, and it bounds the in-memory copy per parent.
const BUNDLE_BYTES: usize = 1 << 20;

/// The page's split from `Reuse::page`: `order[row]` is `(1, hit)` or
/// `(0, miss)`, and a miss whose first row differs from `row` is an alias.
pub(super) struct Plan {
    pub(super) hits: Vec<RecordBatch>,
    pub(super) order: Vec<(usize, usize)>,
    pub(super) misses: Vec<u32>,
}

/// A fresh parent's frames: kept for its fill and aliases, spilled when an
/// alias still needs a bundle above the cap, or dropped.
enum Held {
    Kept(Vec<Frame>, usize),
    Spilled(Vec<(Option<PortId>, usize)>),
    Dropped,
}

struct Bundler<'a, O, S> {
    output: &'a mut O,
    inputs: &'a S,
    base: u64,
    plan: &'a Plan,
    hits: Vec<Vec<Frame>>,
    copies: Vec<Held>,
    aliases: Vec<usize>,
    keep: bool,
    spool: Option<(Box<dyn Lag>, usize)>,
    open: Option<usize>,
    next: usize,
    /// Child rows replayed from hits and aliases: the reused output rows.
    replayed: usize,
}

impl<O: Output, S: Streams> Bundler<'_, O, S> {
    async fn replay(&mut self, row: usize, frame: Frame) -> Result<()> {
        self.replayed += frame.1.num_rows();
        self.send(row, frame).await
    }

    async fn send(&mut self, row: usize, (port, batch): Frame) -> Result<()> {
        let parent = Some(self.base + row as u64);
        self.output.emit(Emission { group: None, parent, port, batch }).await
    }

    /// Replay every hit and alias row before `end`. A fresh row there means
    /// the worker skipped a parent, which the checked output already rejects.
    async fn flush(&mut self, end: usize) -> Result<()> {
        while self.next < end {
            let row = self.next;
            self.next += 1;
            match self.plan.order[row] {
                (1, hit) => {
                    for frame in self.hits[hit].clone() {
                        self.replay(row, frame).await?;
                    }
                }
                (_, miss) if self.plan.misses[miss] as usize != row => self.alias(row, miss).await?,
                _ => return Err(Error::PlanStale),
            }
        }
        Ok(())
    }

    async fn alias(&mut self, row: usize, miss: usize) -> Result<()> {
        self.aliases[miss] -= 1;
        let last = self.aliases[miss] == 0;
        match &self.copies[miss] {
            Held::Kept(frames, _) => {
                for frame in frames.clone() {
                    self.replay(row, frame).await?;
                }
                if last && !self.keep {
                    self.copies[miss] = Held::Dropped;
                }
            }
            Held::Spilled(slots) => {
                let (spool, _) = self.spool.as_mut().ok_or(Error::PlanStale)?;
                let mut frames = Vec::with_capacity(slots.len());
                for (port, slot) in slots.clone() {
                    let batch = spool.pop(slot).await?.ok_or(Error::PlanStale)?;
                    if !last {
                        spool.push(slot, batch.clone()).await?;
                    }
                    frames.push((port, batch));
                }
                for frame in frames {
                    self.replay(row, frame).await?;
                }
            }
            Held::Dropped => return Err(Error::PlanStale),
        }
        Ok(())
    }

    async fn retain(&mut self, miss: usize, frame: &Frame) -> Result<()> {
        if let Held::Kept(frames, bytes) = &mut self.copies[miss] {
            *bytes += frame.1.get_array_memory_size();
            frames.push(frame.clone());
            if *bytes <= BUNDLE_BYTES {
                return Ok(());
            }
            let frames = std::mem::take(frames);
            self.copies[miss] = Held::Dropped;
            if self.aliases[miss] > 0 {
                // Only an in-page alias still needs it: spill, never recompute.
                let mut slots = Vec::with_capacity(frames.len());
                for (port, batch) in frames {
                    slots.push((port, self.spill(batch).await?));
                }
                self.copies[miss] = Held::Spilled(slots);
            }
        } else if matches!(self.copies[miss], Held::Spilled(_)) {
            let slot = self.spill(frame.1.clone()).await?;
            let Held::Spilled(slots) = &mut self.copies[miss] else { unreachable!() };
            slots.push((frame.0.clone(), slot));
        }
        Ok(())
    }

    async fn spill(&mut self, batch: RecordBatch) -> Result<usize> {
        if self.spool.is_none() {
            self.spool = Some((self.inputs.spool(1)?, 0));
        }
        let (spool, next) = self.spool.as_mut().ok_or(Error::PlanStale)?;
        let slot = *next;
        *next += 1;
        spool.push(slot, batch).await?;
        Ok(slot)
    }
}

impl<O: Output, S: Streams> Output for Bundler<'_, O, S> {
    fn consumed(&mut self) -> Option<&mut Option<tl_work::IteratorPositions>> {
        self.output.consumed()
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        // The checked output numbers parents of the gathered call from zero.
        let miss = usize::try_from(item.parent.ok_or(Error::PlanStale)?).map_err(|_| Error::PlanStale)?;
        let row = *self.plan.misses.get(miss).ok_or(Error::PlanStale)? as usize;
        if self.open != Some(miss) {
            self.flush(row).await?;
            self.open = Some(miss);
            self.next = row + 1;
        }
        let frame = (item.port, item.batch);
        self.retain(miss, &frame).await?;
        self.send(row, frame).await
    }
}

impl Reuse {
    /// A stale or foreign index value is a miss, never an error.
    pub(super) fn drop_invalid_bundles(&self, hits: &mut [Option<RecordBatch>]) {
        if let Some(ports) = &self.ports {
            for hit in hits.iter_mut().filter(|hit| hit.as_ref().is_some_and(|b| ports.decode(b).is_none())) {
                *hit = None;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn expand(
        &mut self,
        binding: &Arc<Binding<'_>>,
        batches: Slots,
        worker: &mut impl WorkerCall,
        output: &mut impl Output,
        inputs: &impl Streams,
        page: Page<'_>,
        plan: Plan,
    ) -> Result<(usize, usize, Option<Error>)> {
        let ports: &Ports = self.ports.as_ref().ok_or(Error::PlanStale)?;
        let Page { keys, rows, offset, fill, op_key } = page;
        let hits =
            plan.hits.iter().map(|b| ports.decode(b).ok_or(Error::PlanStale)).collect::<Result<_>>()?;
        let mut aliases = vec![0; plan.misses.len()];
        for (row, &(source, miss)) in plan.order.iter().enumerate() {
            if source == 0 && plan.misses[miss] as usize != row {
                aliases[miss] += 1;
            }
        }
        let copies =
            aliases.iter().map(|&n| if fill || n > 0 { Held::Kept(Vec::new(), 0) } else { Held::Dropped });
        let mut bundler = Bundler {
            output,
            inputs,
            base: self.base + offset as u64,
            plan: &plan,
            hits,
            copies: copies.collect(),
            aliases,
            keep: fill,
            spool: None,
            open: None,
            next: 0,
            replayed: 0,
        };
        if !plan.misses.is_empty() {
            let called = plan.misses.len();
            let selected = if called == rows {
                batches
            } else {
                gather(batches, &self.shared, UInt32Array::from(plan.misses.clone()))?
            };
            if let Err(error) = binding.projected(selected).invoke_at(worker, &mut bundler, 0).await {
                return Ok((rows, bundler.replayed, Some(error)));
            }
            self.cost.record(called, worker.compute_sample());
        }
        bundler.flush(rows).await?;
        let reused = bundler.replayed;
        if !fill {
            self.cache.clear();
            return Ok((rows, reused, None));
        }
        let mut pairs = Vec::new();
        for (miss, copy) in bundler.copies.iter().enumerate() {
            let row = plan.misses[miss] as usize;
            let uid = keys.rows[row];
            if let Held::Kept(frames, _) = copy
                && keys.first[uid] == row
            {
                pairs.push((keys.unique[uid].clone(), ports.encode(frames)?));
            }
        }
        helpers::record_pairs(self, pairs.into_iter(), op_key.as_deref(), inputs).await;
        Ok((rows, reused, None))
    }
}
