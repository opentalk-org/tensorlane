//! What a store has besides the tables that its source names.
use std::cmp::Reverse;

use serde::Serialize;
use tl_core::{Hash, Result};
use tl_graph::NodeId;

use crate::engine::LocalEngine;

/// Objects of one page of a listing.
const PAGE: usize = 1000;

/// What a result without a name takes, over all of its versions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StorageIntermediate {
    pub node: NodeId,
    /// `None` if no version of the store describes it.
    pub op_hash: Option<Hash>,
    /// The loop, for what it keeps of its iterations besides their own results. Then `node` is the same.
    pub loop_node: Option<NodeId>,
    pub bytes: u64,
}

/// What the unit cache has of an operation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StorageCachedOp {
    /// `None` for entries that do not tell, as those of older engines.
    pub op_hash: Option<Hash>,
    pub bytes: u64,
}

/// The parts of `StorageBreakdown::other_bytes`. What several of them have counts for the first.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct StorageOther {
    /// Results without a name, and those of the iterations of loops.
    pub intermediates_bytes: u64,
    /// Results that the unit cache can give to a run, and its proofs of them.
    pub unit_cache_bytes: u64,
    /// The files of commits, manifests and refs.
    pub metadata_bytes: u64,
    /// What commits know about their runs and results: calls, errors, logs, and proofs that the cache does not have.
    pub telemetry_bytes: u64,
    pub git_bytes: u64,
    /// Objects that nothing refers to and that a collection can delete now.
    pub unused_bytes: u64,
    /// Zero if they cannot be told from those of versions that the policy gives up.
    pub unused_objects: u64,
    /// All that is left: the frames of packs, unused data that is too new to delete, data of versions that are not
    /// listed, shares, actor state, and rows of runs in progress.
    pub overhead_bytes: u64,
    /// `intermediates_bytes` by result, the largest first.
    pub intermediates: Vec<StorageIntermediate>,
    /// `unit_cache_bytes` by operation, the largest first.
    pub unit_cache: Vec<StorageCachedOp>,
}

/// Sizes of the objects of a store.
#[derive(Default)]
pub(super) struct Stored {
    pub total: u64,
    metadata: u64,
    git: u64,
}

/// What a collection would delete besides the versions that the policy gives up.
#[derive(Default)]
pub(super) struct Unused {
    pub bytes: u64,
    pub objects: u64,
}

/// Cut entries where all of them have more than `left`, and leave out empty ones. Returns what they have.
fn fit<T>(entries: &mut Vec<T>, left: &mut u64, bytes: impl Fn(&mut T) -> &mut u64) -> u64 {
    let before = *left;
    for entry in entries.iter_mut() {
        let bytes = bytes(entry);
        *bytes = (*bytes).min(*left);
        *left -= *bytes;
    }
    entries.retain_mut(|entry| *bytes(entry) > 0);
    before - *left
}

impl StorageOther {
    /// Split `other`. The store can change while it is read, so no part gets more than the ones before it left. Unused
    /// commits and manifests are in `stored.metadata` too, so the exact parts come before that.
    pub(super) fn new(
        other: u64,
        mut intermediates: Vec<StorageIntermediate>,
        mut unit_cache: Vec<StorageCachedOp>,
        records: u64,
        stored: &Stored,
        unused: &Unused,
    ) -> Self {
        intermediates.sort_by_key(|entry| Reverse(entry.bytes));
        unit_cache.sort_by_key(|entry| Reverse(entry.bytes));
        let mut left = other;
        let intermediates_bytes = fit(&mut intermediates, &mut left, |entry| &mut entry.bytes);
        let unit_cache_bytes = fit(&mut unit_cache, &mut left, |entry| &mut entry.bytes);
        let mut take = |bytes: u64| {
            let bytes = bytes.min(left);
            left -= bytes;
            bytes
        };
        let (telemetry_bytes, unused_bytes) = (take(records), take(unused.bytes));
        Self {
            intermediates_bytes,
            unit_cache_bytes,
            telemetry_bytes,
            unused_bytes,
            unused_objects: if unused_bytes == 0 { 0 } else { unused.objects },
            metadata_bytes: take(stored.metadata),
            git_bytes: take(stored.git),
            overhead_bytes: left,
            intermediates,
            unit_cache,
        }
    }

    pub fn total(&self) -> u64 {
        let results = [self.intermediates_bytes, self.unit_cache_bytes, self.unused_bytes];
        let rest = [self.metadata_bytes, self.telemetry_bytes, self.git_bytes, self.overhead_bytes];
        results.into_iter().chain(rest).fold(0, u64::saturating_add)
    }
}

impl LocalEngine {
    pub(super) async fn stored_objects(&self) -> Result<Stored> {
        let objects = self.stores().objects();
        let (mut stored, mut after) = (Stored::default(), None::<String>);
        loop {
            let page = objects.list("", after.as_deref(), PAGE).await?;
            for entry in &page {
                stored.total += entry.len;
                match entry.key.split_once('/') {
                    Some(("commits" | "manifests" | "refs", _)) => stored.metadata += entry.len,
                    Some(("git", _)) => stored.git += entry.len,
                    None if entry.key == "store.toml" => stored.metadata += entry.len,
                    _ => {}
                }
            }
            if page.len() < PAGE {
                return Ok(stored);
            }
            after = page.last().map(|entry| entry.key.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_have_no_more_than_what_is_left() {
        let entry = |op: &str, bytes| StorageCachedOp { op_hash: Some(op.into()), bytes };
        let stored = Stored { total: 0, metadata: 5, git: 5 };
        let cached = vec![entry("a", 1), entry("b", 7), entry("none", 0), entry("c", 4)];
        let other = StorageOther::new(10, Vec::new(), cached, 5, &stored, &Unused::default());
        assert_eq!(other.unit_cache, [entry("b", 7), entry("c", 3)]);
        assert_eq!((other.unit_cache_bytes, other.metadata_bytes, other.total()), (10, 0, 10));
    }

    #[test]
    fn unused_data_counts_before_the_metadata_that_it_is_in() {
        let stored = Stored { total: 0, metadata: 9, git: 5 };
        let split = |other| {
            let unused = Unused { bytes: 6, objects: 2 };
            let split = StorageOther::new(other, Vec::new(), Vec::new(), 4, &stored, &unused);
            assert_eq!(split.total(), other);
            (split.telemetry_bytes, split.unused_bytes, split.unused_objects, split.metadata_bytes)
        };
        assert_eq!(split(12), (4, 6, 2, 2));
        assert_eq!(split(5), (4, 1, 2, 0));
        assert_eq!(split(4), (4, 0, 0, 0));
    }
}
