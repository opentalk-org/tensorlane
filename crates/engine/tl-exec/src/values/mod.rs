//! One assignment, one executable and immutable argument types. Key equality
//! uses complete projected argument values. No actor state or identity is
//! stored here. The ordinary assigned writer still seals the complete domain.
use super::{
    Emission, Output, Streams, WorkerCall,
    invocation::{Binding, settle},
};
mod answers;
mod bundle;
mod expand;
mod fixed;
mod flight;
mod helpers;
pub(super) mod index;
mod keys;
pub(crate) use keys::append;
mod legs;
mod scatter;
mod setup;
mod stream;
#[cfg(test)]
mod tests;
use answers::answered;
use arrow_array::{RecordBatch, UInt32Array};
use arrow_select::{concat::concat_batches, interleave::interleave_record_batch, take::take_record_batch};
use helpers::{Cost, LOCAL_THRESHOLD_NS, compute_op_key, gather, merge_sparse, remap_gaps};
use index::LruCache;
use std::{collections::HashMap, sync::Arc};
use tl_core::{Error, Map, Result, Set, runtime};
use tl_types::{ValueMode, ValuePolicy};

type Slots = Map<String, RecordBatch>;
const KEY_BYTES: usize = 1 << 20;
const ROWS: usize = 2048;

pub(super) struct Reuse {
    policy: ValuePolicy,
    op_hash: String,
    /// Marks of the answers to look for, newest first (`tl_types::Answers`).
    answers: Vec<String>,
    /// Index scopes of those answers, none if the shared values have no key.
    scopes: Option<Vec<String>>,
    /// Answers of a partly repeated page, until `commit` stores them.
    computed: HashMap<Box<[u8]>, RecordBatch>,
    cost: Cost,
    shared: Set<String>,
    dynamic: bool,
    limit: usize,
    cache: LruCache,
    /// Hysteresis: pages to run without Auto probes after probes did not pay,
    /// doubling on each further loss so a cold operation stops probing.
    backoff: (usize, usize),
    /// Logical offset of the current input batch within its assignment.
    base: u64,
    /// Process-wide single-flight registry, absent for blob results: a blob
    /// descriptor names another task's pending write until it publishes.
    flights: Option<Arc<flight::Flights>>,
    /// Keys this page leads in `flights`, settled when the page ends.
    claims: Vec<flight::Claim>,
    /// The layout of one value. The values of a scoped call are bundles.
    shape: bundle::Shape,
    /// Output ports of a tuple map, whose values are whole rows.
    legs: Option<Arc<legs::Legs>>,
    /// Whether the remembered cost is above the threshold (inner `None`: no
    /// record); outer `None` until read at the first batch.
    remembered: Option<Option<bool>>,
}

impl Reuse {
    /// Where this call's values are stored: the scope of its newest answers.
    fn effective_op_hash(&mut self, batches: &Slots) -> Result<Option<String>> {
        Ok(self.scopes(batches)?.first().cloned())
    }

    fn scopes(&mut self, batches: &Slots) -> Result<&[String]> {
        if self.scopes.is_none() {
            let mut scopes = Vec::new();
            for mark in &self.answers {
                scopes.extend(compute_op_key(&answered(&self.op_hash, mark), &self.shared, batches)?);
            }
            self.scopes = Some(scopes);
        }
        Ok(self.scopes.as_deref().unwrap_or_default())
    }

    pub(super) async fn run(
        &mut self,
        binding: &Arc<Binding<'_>>,
        batches: Slots,
        worker: &mut impl WorkerCall,
        output: &mut impl Output,
        inputs: &impl Streams,
        base: u64,
    ) -> Result<()> {
        // Decide by the cost earlier jobs measured for this executable, then
        // remember this job's measurement when it changes the decision.
        if self.remembered.is_none()
            && let Some(ext) = inputs.value_index()
        {
            let stored = ext.measured(&self.op_hash).await;
            if let Some(ns) = stored.filter(|_| self.cost.ns == 0) {
                self.cost = Cost::measured_before(ns);
            }
            self.remembered = Some(stored.map(|ns| ns >= LOCAL_THRESHOLD_NS));
        }
        let result = self.run_pages(binding, batches, worker, output, inputs, base).await;
        if let (Some(ext), Some(ns)) = (inputs.value_index(), self.cost.estimate()) {
            let decision = Some(ns >= LOCAL_THRESHOLD_NS);
            if self.remembered != Some(decision) {
                ext.remember(&self.op_hash, ns).await;
                self.remembered = Some(decision);
            }
        }
        result
    }

    async fn run_pages(
        &mut self,
        binding: &Arc<Binding<'_>>,
        batches: Slots,
        worker: &mut impl WorkerCall,
        output: &mut impl Output,
        inputs: &impl Streams,
        base: u64,
    ) -> Result<()> {
        // Workers see each row's logical parent offset, as without reuse.
        self.base = base;
        let limit = self.limit;
        let count = batches["row"].num_rows();
        // A completion-ordered sink receives rows as they finish: never hold
        // them. Only single-port maps recover sparse gaps.
        let several = self.shape.bundles().is_some() || self.legs.is_some();
        if output.completion_order() || several && output.missing().is_some() {
            let repeated = self.repeated(&batches);
            let result = binding.projected(batches).invoke_at(worker, output, base).await.map(|_| ());
            self.commit(repeated, count, inputs).await?;
            return result;
        }
        if !self.enabled(self.policy.probe) && !self.fills() {
            self.cache.clear();
            binding.projected(batches).invoke_at(worker, output, base).await?;
            self.cost.record(count, worker.compute_sample());
            return Ok(());
        }
        let output = &mut legs::split(&self.legs, output);
        let mut start = 0;
        let mut failure = None;
        while start < count {
            if worker.cancelled() {
                return Err(runtime("execution cancelled"));
            }
            let n = limit.min(count - start);
            let page: Slots = batches
                .iter()
                .map(|(slot, b)| {
                    let batch = if self.shared.contains(slot) { b.clone() } else { b.slice(start, n) };
                    (slot.clone(), batch)
                })
                .collect();
            let prev_gaps = output.missing().map_or(0, |m| m.len());
            let repeated = self.repeated(&page);
            let result = self.page(binding, page, worker, output, inputs, start).await;
            self.settle();
            self.commit(repeated, result.as_ref().map_or(n, |(rows, ..)| *rows), inputs).await?;
            let (rows, reused, err) = result?;
            settle(output, err.map_or(Ok(()), Err), prev_gaps, 0, &mut failure)?;
            output.reused(reused as u64);
            start += rows;
        }
        failure.map_or(Ok(()), Err)
    }

    async fn probe_external(
        &mut self,
        unique_keys: &[Box<[u8]>],
        unique_hit: &mut [Option<RecordBatch>],
        batches: &Slots,
        inputs: &impl Streams,
    ) -> Result<Option<Error>> {
        let Some(ext) = inputs.value_index() else {
            for (uid, k) in unique_keys.iter().enumerate() {
                if let Some(batch) = self.cache.get(k) {
                    unique_hit[uid] = Some(batch);
                }
            }
            return Ok(None);
        };
        self.scopes(batches)?;
        let scopes = self.scopes.as_deref().unwrap_or_default();
        helpers::probe_with_index(&mut self.cache, &self.shape, unique_keys, unique_hit, ext, scopes).await
    }

    async fn page(
        &mut self,
        binding: &Arc<Binding<'_>>,
        mut batches: Slots,
        worker: &mut impl WorkerCall,
        output: &mut impl Output,
        inputs: &impl Streams,
        offset: usize,
    ) -> Result<(usize, usize, Option<Error>)> {
        let resting = self.policy.probe == ValueMode::Auto && self.backoff.0 > 0;
        self.backoff.0 = self.backoff.0.saturating_sub(1);
        let probe = self.enabled(self.policy.probe) && !resting;
        let timing = (self.cost.ns != 0).then(|| inputs.clock());
        let count = batches["row"].num_rows();
        let columns: Vec<_> = batches
            .iter()
            .filter(|(name, _)| !self.shared.contains(*name))
            .flat_map(|(_, b)| b.columns())
            .collect();
        let keys = keys::dedup(&columns, count, KEY_BYTES)?;
        let (unique_keys, unique_first, row_to_unique) = (&keys.unique, &keys.first, &keys.rows);
        let rows = row_to_unique.len().max(1);
        if rows != count {
            for (slot, page) in &mut batches {
                if !self.shared.contains(slot) {
                    *page = page.slice(0, rows);
                }
            }
        }
        if row_to_unique.is_empty() {
            let prev_gaps = output.missing().map_or(0, |m| m.len());
            let err = binding
                .projected(batches)
                .invoke_at(worker, &mut legs::join(&self.legs, output), self.base + offset as u64)
                .await
                .map(|_| ())
                .err();
            self.cost.record(rows, worker.compute_sample());
            remap_gaps(output.missing(), prev_gaps, offset)?;
            return Ok((rows, 0, err));
        }
        let mut unique_hit: Vec<Option<RecordBatch>> = vec![None; unique_keys.len()];
        // Time spent following another page's computation is not probe cost.
        let mut waited = std::time::Duration::ZERO;
        if probe {
            if let Some(err) = self.probe_external(unique_keys, &mut unique_hit, &batches, inputs).await?
                && worker.cancelled()
            {
                return Err(err);
            }
            waited = self.follow(unique_keys, &mut unique_hit, &batches, inputs).await?;
        }
        let mut hits: Vec<RecordBatch> = Vec::new();
        let mut unique_slot: Vec<(usize, usize)> = Vec::with_capacity(unique_keys.len());
        let mut misses: Vec<u32> = Vec::new();
        let mut miss_uids: Vec<usize> = Vec::new();
        for (uid, hit) in unique_hit.into_iter().enumerate() {
            if let Some(b) = hit {
                unique_slot.push((1, hits.len()));
                hits.push(b);
            } else {
                unique_slot.push((0, misses.len()));
                misses.push(unique_first[uid] as u32);
                miss_uids.push(uid);
            }
        }
        let mut order: Vec<(usize, usize)> = if probe {
            row_to_unique.iter().map(|&uid| unique_slot[uid]).collect()
        } else {
            misses = (0..rows as u32).collect();
            (0..rows).map(|i| (0, i)).collect()
        };
        // One call per distinct missed value is all that is left of the page.
        let avoided = rows.saturating_sub(misses.len());
        let gain = timing.is_some_and(|start| {
            self.cost.ns as u128 * avoided as u128
                > 2 * inputs.clock().saturating_sub(start + waited).as_nanos()
        });
        if probe && self.policy.probe == ValueMode::Auto {
            self.backoff = if gain { (0, 1) } else { (self.backoff.1, (self.backoff.1 * 2).min(64)) };
        }
        if self.policy.probe == ValueMode::Auto && !gain {
            hits.clear();
            misses = (0..rows as u32).collect();
            order = (0..rows).map(|i| (0, i)).collect();
            miss_uids.clear();
        }
        // Auto fills without probe gains too: the first run of an expensive
        // call has nothing to hit yet.
        let fill = self.fills() || self.policy.fill == ValueMode::Auto && gain;
        let reused = if probe && (self.policy.probe == ValueMode::Force || gain) {
            rows.saturating_sub(misses.len())
        } else {
            0
        };
        let op_key =
            if fill && inputs.value_index().is_some() { self.effective_op_hash(&batches)? } else { None };
        if self.shape.bundles().is_some() {
            let page = stream::Page { keys: &keys, rows, offset, fill, op_key };
            let plan = expand::Plan { hits, order, misses };
            return self.expand(binding, batches, worker, output, inputs, page, plan).await;
        }
        let prior_batch = match hits.len() {
            0 => None,
            1 => hits.pop(),
            _ => Some(concat_batches(&hits[0].schema(), &hits).map_err(runtime)?),
        };
        // Stream only a page that calls every row: an in-page alias is spliced.
        if prior_batch.is_none() && misses.len() == rows {
            let page = stream::Page { keys: &keys, rows, offset, fill, op_key };
            return self.stream(binding, batches, worker, output, inputs, page).await;
        }
        let page = stream::Page { keys: &keys, rows, offset, fill, op_key };
        let plan = scatter::Splice { prior: prior_batch, order, misses, miss_uids, reused };
        if self.dynamic {
            self.splice(binding, batches, worker, output, inputs, page, plan).await
        } else {
            self.fixed(binding, batches, worker, output, inputs, page, plan).await
        }
    }
}

use helpers::Cells;
