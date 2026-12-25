//! The owner's side of query grants: what it signs, and the capabilities it
//! keeps. The holder receives only the plain `reads`.
mod aligned;
mod columns;
mod issue;
pub(crate) mod ordered;
pub(crate) mod pages;

use crate::identity;
use arrow_array::RecordBatch;
use futures::stream::BoxStream;
pub(crate) use ordered::split_key_ranges;
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Map, Result, Set, invalid};
use tl_pack::{GrantBlock, InspectionBudget, QueryGrants, ReadGrant};
use tl_storage::ObjectStore;
use tl_work::Scan;

/// Grants with the capabilities of the owner that issued them. Encoding them
/// writes exactly `reads`, and decoding yields no capability: an assignment
/// or a client message can never carry or restore one.
#[derive(Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct IssuedGrants {
    pub reads: QueryGrants,
    /// The exact descriptor columns the issuing owner approved.
    #[serde(skip)]
    pub approved: Set<Hash>,
    /// Whether this embedded store resolves the descriptors it reads.
    #[serde(skip)]
    pub pulling: bool,
    #[serde(skip)]
    partition_root: Option<Hash>,
    #[serde(skip)]
    keys: Map<Hash, usize>,
    /// Sources of one extended table, partitioned in lockstep.
    #[serde(skip)]
    aligned: Vec<Hash>,
}

impl IssuedGrants {
    pub fn new(reads: QueryGrants) -> Self {
        Self { reads, ..Self::default() }
    }

    /// Another store's grants, read by an embedded store that resolves their
    /// descriptors itself.
    pub fn pulled(reads: QueryGrants) -> Self {
        Self { reads, pulling: true, ..Self::default() }
    }

    /// Adds a foreign store's grants under keys private to `prefix`.
    pub fn merge(&mut self, prefix: &str, other: QueryGrants) -> Result<()> {
        if other.budget.is_some()
            || !other.metadata.is_empty()
            || other.range.is_some()
            || other.shuffle.is_some()
            || self.pulling
        {
            return Err(Error::PlanStale);
        }
        let mut other = other.scoped(prefix);
        self.reads.join_pages(&mut other)?;
        for (root, blocks) in other.blocks {
            if self.reads.blocks.insert(root, blocks).is_some() {
                return Err(Error::PlanStale);
            }
        }
        self.reads.windows.extend(other.windows);
        Ok(())
    }

    /// Only a read of descriptor columns that were approved may return them.
    pub fn enable_media(&mut self) -> bool {
        self.reads.media = !self.approved.is_empty();
        self.reads.media
    }

    pub fn scan(&self, scan: Scan<'_>) -> BoxStream<'static, Result<RecordBatch>> {
        self.scan_with(scan, |grant| async move { grant.download().await })
    }

    pub fn scan_with<F: Future<Output = Result<bytes::Bytes>> + Send + 'static>(
        &self,
        scan: Scan<'_>,
        read: impl Fn(ReadGrant) -> F + Clone + Send + 'static,
    ) -> BoxStream<'static, Result<RecordBatch>> {
        self.reads.decode(scan, self.pulling || self.reads.media, read)
    }

    /// The caller proves that each row of this input can be evaluated
    /// independently. A second, fixed-width input may be broadcast. A key
    /// for this input alone means rows meet only by that non-null key, as in
    /// GROUP BY, so only disjoint key intervals may run separately.
    pub fn allow_ranges(&mut self, root: Hash, keys: Map<Hash, usize>) {
        if self.reads.metadata.is_empty() && self.reads.blocks.len() <= 2 && self.reads.budget.is_none() {
            self.partition_root = Some(root);
            self.keys = keys;
        }
    }

    /// Keep disjoint generation-pinned reads for the driving input. Bound
    /// both transfer and decoded build-side memory before duplicating grants.
    pub fn partitions(&self, capacity: usize) -> Option<Vec<QueryGrants>> {
        if !self.reads.pages.is_empty() {
            return None; // Splitting needs every block; paged roots run whole.
        }
        if !self.aligned.is_empty() {
            return self.aligned_parts(capacity);
        }
        let root = self.partition_root.as_ref()?;
        let blocks = self.reads.blocks.get(root)?;
        if self.keys.len() == 1 {
            return split_key_ranges(&self.reads, &self.keys, false, capacity);
        }
        let n = capacity.min(blocks.len());
        let broadcast = self.reads.blocks.iter().find(|(hash, _)| *hash != root);
        let fits = |other: &[GrantBlock], copies: u64, mut remaining: u64| {
            for b in other {
                let row = (b.width as u64).checked_mul(16)?.checked_add(128)?;
                remaining = remaining.checked_sub(row.checked_mul(b.rows as u64)?)?;
                for column in b.columns.values().flatten() {
                    remaining = remaining.checked_sub(column.bytes().checked_mul(copies)?)?;
                }
            }
            Some(())
        };
        // An unknown decoded footprint must never be repeated on each worker.
        if let Some((_, other)) = broadcast
            && (other.len() > 16
                || !other.iter().all(|b| b.fixed)
                || fits(other, n as u64, 16 << 20).is_none())
        {
            // Prefer clustered key intervals across every worker. Otherwise
            // each producer scans exactly one side, then sends its opposite
            // hash bucket directly to the second worker.
            if capacity < 2 || self.keys.len() != 2 {
                return None;
            }
            if let Some(parts) = split_key_ranges(&self.reads, &self.keys, false, capacity) {
                return Some(parts);
            }
            return self
                .reads
                .blocks
                .iter()
                .enumerate()
                .map(|(i, (root, pages))| {
                    // A lower bound for variable widths. The producer meters
                    // the decoded exchange and reports PlanStale above it.
                    fits(pages, 1, 24 << 20)?;
                    let mut part = QueryGrants::new(Map::from([(root.clone(), pages.clone())]));
                    part.shuffle = Some((root.clone(), *self.keys.get(root)?));
                    part.range = Some((i, 2));
                    Some(part)
                })
                .collect();
        }
        if n < 2 {
            return None;
        }
        Some(
            (0..n)
                .map(|i| {
                    let pages = blocks[i * blocks.len() / n..(i + 1) * blocks.len() / n].to_vec();
                    let mut blocks = Map::from([(root.clone(), pages)]);
                    if let Some((right, other)) = broadcast {
                        blocks.insert(right.clone(), other.clone());
                    }
                    let mut part = QueryGrants::new(blocks);
                    part.range = Some((i, n));
                    part
                })
                .collect(),
        )
    }
}

#[cfg(test)]
#[path = "tests/foreign.rs"]
mod foreign;
#[cfg(test)]
#[path = "tests/remote.rs"]
mod tests;
#[cfg(test)]
#[path = "tests/wire.rs"]
mod wire;
