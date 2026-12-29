//! Helpers for value reuse: cost hysteresis, eligibility, key hashing for
//! shared constants, compact single-row extraction, and gap remapping.
use super::{KEY_BYTES, Slots, bundle::Shape, keys::append};
use crate::{
    Streams,
    values::index::{LruCache, ValueEntry, ValueIndex, ValueKey},
};
use arrow_array::{RecordBatch, UInt32Array};
use arrow_select::take::take_record_batch;
use futures_util::future::try_join_all;
use tl_core::{Digest, Map, Result, Set, digest, runtime};

pub(super) async fn probe_with_index(
    cache: &mut LruCache,
    shape: &Shape,
    unique_keys: &[Box<[u8]>],
    unique_hit: &mut [Option<RecordBatch>],
    ext: &dyn ValueIndex,
    scopes: &[String],
) -> Result<Option<tl_core::Error>> {
    let mut index_queries: Vec<(usize, ValueKey)> = Vec::new();
    for (uid, k) in unique_keys.iter().enumerate() {
        if let Some(batch) = cache.get(k) {
            unique_hit[uid] = Some(batch);
        } else if !scopes.is_empty() {
            index_queries
                .push((uid, ValueKey { digest: digest("value-key-v1", [k.as_ref()]), key: k.clone() }));
        }
    }
    if index_queries.is_empty() {
        return Ok(None);
    }
    let keys: Vec<ValueKey> = index_queries.iter().map(|(_, vk)| vk.clone()).collect();
    // One round trip, however many marks there are.
    let found = try_join_all(scopes.iter().map(|scope| ext.probe_batch(scope, &keys))).await;
    let found = match found {
        Ok(found) if found.iter().all(|f| f.len() == keys.len()) => found,
        Ok(_) => return Ok(None),
        Err(e) => return Ok(Some(e)),
    };
    for (i, (uid, vk)) in index_queries.iter().enumerate() {
        // An entry without a row is a lost answer, and hides any older one.
        // So does an entry that this output cannot have emitted.
        if let Some(batch) = found.iter().find_map(|f| f[i].as_ref())
            && shape.accepts(batch)
        {
            cache.insert(vk.key.clone(), batch.clone());
            unique_hit[*uid] = Some(batch.clone());
        }
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn store_batch(
    reuse: &mut super::Reuse,
    unique_keys: &[Box<[u8]>],
    unique_first: &[usize],
    miss_uids: &[usize],
    batch: &RecordBatch,
    compact_fresh: bool,
    op_key: Option<&str>,
    inputs: &impl Streams,
) -> Result<()> {
    let mut pairs = Vec::new();
    if compact_fresh {
        for (row, &uid) in miss_uids.iter().enumerate() {
            pairs.push((unique_keys[uid].clone(), compact_row(batch, row)?));
        }
    } else if !miss_uids.is_empty() {
        for &uid in miss_uids {
            pairs.push((unique_keys[uid].clone(), compact_row(batch, unique_first[uid])?));
        }
    } else {
        for (uid, key) in unique_keys.iter().enumerate() {
            pairs.push((key.clone(), compact_row(batch, unique_first[uid])?));
        }
    }
    record_pairs(reuse, pairs.into_iter(), op_key, inputs).await;
    Ok(())
}

// Estimate the actual miss cost, excluding transport. Two successive
// samples must support a decision change. Small pages share one sample.
#[derive(Default)]
pub(super) struct Cost {
    rows: u64,
    elapsed: u64,
    switching: bool,
    pub(super) ns: u64,
    /// Per-row cost an earlier run measured above the threshold (0 if
    /// none), kept when this run's samples are unusable.
    prior: u64,
    /// Every usable sample of this job, for the cost remembered after it.
    total: (u64, u64),
}

/// Probes pay off above this compute per row on one machine, and
/// above ten times as much on another.
pub(super) const LOCAL_THRESHOLD_NS: u64 = 50_000;

impl Cost {
    /// Start from the per-row cost an earlier run measured: automatic reuse
    /// starts enabled only if it was above the threshold.
    pub(super) fn measured_before(ns: u64) -> Self {
        let ns = if ns >= LOCAL_THRESHOLD_NS { ns } else { 0 };
        Self { ns, prior: ns, ..Self::default() }
    }

    /// This job's measured compute per row, over every usable sample. Fewer
    /// than 64 rows still count when that is all the job computed.
    pub(super) fn estimate(&self) -> Option<u64> {
        (self.total.0 > 0).then(|| self.total.1 / self.total.0)
    }

    pub(super) fn record(&mut self, rows: usize, sample: Option<(u64, bool)>) {
        let Some((elapsed, remote)) = sample else {
            *self = Self { ns: self.prior, prior: self.prior, total: self.total, ..Self::default() };
            return;
        };
        self.total = (self.total.0.saturating_add(rows as u64), self.total.1.saturating_add(elapsed));
        self.rows = self.rows.saturating_add(rows as u64);
        self.elapsed = self.elapsed.saturating_add(elapsed);
        if self.rows < 64 {
            return;
        }
        let per_row = self.elapsed / self.rows;
        self.rows = 0;
        self.elapsed = 0;
        let eligible = per_row >= if remote { 10 * LOCAL_THRESHOLD_NS } else { LOCAL_THRESHOLD_NS };
        if eligible == (self.ns != 0) || self.switching {
            self.ns = if eligible { per_row } else { 0 };
            self.switching = false;
        } else {
            self.switching = true;
        }
    }
}

/// The scope of one call's entries in the value index: the executable, the
/// types of its arguments and the values every row shares. Keys hold bare
/// values, and one function may be called on columns of several types.
pub(super) fn compute_op_key(base: &str, shared: &Set<String>, batches: &Slots) -> Result<Option<String>> {
    let mut buf = Vec::new();
    let mut hasher = Digest::new("value-index-op-v2");
    hasher.add(base.as_bytes());
    for (slot, batch) in batches {
        hasher.add(slot.as_bytes());
        for field in batch.schema().fields() {
            hasher.add(super::keys::signature(field).as_bytes());
        }
    }
    for slot in shared {
        let batch = &batches[slot];
        let rows = batch.num_rows();
        hasher.add(slot.as_bytes());
        hasher.add(&(rows as u64).to_le_bytes());
        for row in 0..rows {
            buf.clear();
            for col in batch.columns() {
                if !append(col.as_ref(), row, &mut buf, KEY_BYTES)? {
                    return Ok(None);
                }
            }
            hasher.add(&buf);
        }
    }
    Ok(Some(hasher.finish()))
}

/// A larger result row is recomputed rather than indexed: moving it through
/// the index costs more than a typical recompute, and one row must not flush
/// the LRU.
const MAX_ROW: usize = 1 << 20;

pub(super) async fn record_pairs(
    reuse: &mut super::Reuse,
    pairs: impl Iterator<Item = (Box<[u8]>, RecordBatch)>,
    op_key: Option<&str>,
    inputs: &impl Streams,
) {
    let mut entries = Vec::new();
    for (key, single) in pairs.filter(|(_, single)| single.get_array_memory_size() <= MAX_ROW) {
        reuse.cache.insert(key.clone(), single.clone());
        if reuse.partial() {
            reuse.computed.entry(key).or_insert(single);
        } else if op_key.is_some() {
            entries.push(ValueEntry { digest: digest("value-key-v1", [key.as_ref()]), key, batch: single });
        }
    }
    if let (Some(ext), Some(op_key)) = (inputs.value_index(), op_key)
        && !entries.is_empty()
    {
        let _ = ext.record_batch(op_key, &entries).await;
    }
}

pub(super) fn compact_row(batch: &RecordBatch, row: usize) -> Result<RecordBatch> {
    if batch.num_rows() == 1 && row == 0 {
        return Ok(batch.clone());
    }
    take_record_batch(batch, &UInt32Array::from(vec![row as u32])).map_err(runtime)
}

pub(super) fn remap_gaps(gaps: Option<&mut Vec<(u32, String)>>, prev: usize, offset: usize) -> Result<()> {
    let Some(gaps) = gaps else { return Ok(()) };
    for (pos, _) in &mut gaps[prev..] {
        *pos = u32::try_from(offset + *pos as usize).map_err(runtime)?;
    }
    Ok(())
}

pub(super) fn gather(mut batches: Slots, shared: &Set<String>, rows: UInt32Array) -> Result<Slots> {
    for (name, page) in &mut batches {
        if shared.contains(name) {
            continue;
        }
        *page = if name == "row" {
            page.slice(0, rows.len())
        } else {
            take_record_batch(page, &rows).map_err(runtime)?
        };
    }
    Ok(batches)
}

/// Failed calls by their position among the called rows.
pub(super) type Failed = Map<usize, String>;

/// Every row of a failed value is a gap, not only the row that was called.
pub(super) fn gap_rows(
    order: &[(usize, usize)],
    failed: &Failed,
    offset: usize,
) -> Result<Vec<(u32, String)>> {
    let rows = order.iter().enumerate().filter(|(_, (source, _))| *source == 0);
    rows.filter_map(|(row, (_, call))| Some((row, failed.get(call)?)))
        .map(|(row, message)| Ok((u32::try_from(offset + row).map_err(runtime)?, message.clone())))
        .collect()
}

/// A worker returns only its successful rows: drop the failed ones from
/// `order` and renumber the others by their position in that output.
pub(super) fn successes(order: &[(usize, usize)], calls: usize, failed: &Failed) -> Vec<(usize, usize)> {
    let mut next = 0;
    let slots: Vec<_> = (0..calls)
        .map(|call| {
            let slot = (!failed.contains_key(&call)).then_some(next);
            next += usize::from(slot.is_some());
            slot
        })
        .collect();
    let row = |&(source, i): &(usize, usize)| {
        if source == 0 { slots[i].map(|slot| (0, slot)) } else { Some((source, i)) }
    };
    order.iter().filter_map(row).collect()
}

pub(super) fn merge_sparse(
    fresh_opt: Option<&RecordBatch>,
    prior_opt: Option<&RecordBatch>,
    filtered: &[(usize, usize)],
) -> Result<Option<RecordBatch>> {
    if filtered.is_empty() {
        return Ok(None);
    }
    let take_all = |b: &RecordBatch| {
        let idx = UInt32Array::from_iter_values(filtered.iter().map(|&(_, i)| i as u32));
        take_record_batch(b, &idx).map_err(runtime)
    };
    match (fresh_opt, prior_opt) {
        (Some(fresh), Some(old)) => {
            arrow_select::interleave::interleave_record_batch(&[fresh, old], filtered)
                .map(Some)
                .map_err(runtime)
        }
        (Some(fresh), None) => take_all(fresh).map(Some),
        (None, Some(old)) => take_all(old).map(Some),
        (None, None) => Ok(None),
    }
}

#[derive(Default)]
pub(super) struct Cells {
    pub(super) batches: Vec<RecordBatch>,
    pub(super) gaps: Vec<(u32, String)>,
    accept_gaps: bool,
}

impl crate::Output for Cells {
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        self.accept_gaps.then_some(&mut self.gaps)
    }
    async fn emit(&mut self, item: crate::Emission) -> Result<()> {
        if item.batch.num_rows() > 0 {
            self.batches.push(item.batch);
        }
        Ok(())
    }
}

impl Cells {
    pub(super) fn finish(mut self) -> Result<RecordBatch> {
        match self.batches.len() {
            0 => Err(tl_core::Error::PlanStale),
            1 => Ok(self.batches.pop().unwrap()),
            _ => arrow_select::concat::concat_batches(&self.batches[0].schema(), &self.batches)
                .map_err(runtime),
        }
    }
}

pub(super) fn cells(accept_gaps: bool) -> Cells {
    Cells { batches: Vec::new(), gaps: Vec::new(), accept_gaps }
}
