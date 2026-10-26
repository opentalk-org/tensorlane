//! Partitions (design §7): a row belongs to partition hash(root `_id`) mod P, P fixed per
//! project (default 1024, a power of two up to `PART_SPACE`).

use serde::{Deserialize, Serialize};

/// Partition hashes are taken modulo this; a project's partition count divides it.
pub const PART_SPACE: u32 = 1 << 16;

/// The partition hash of a row whose root `_id` is `root`.
pub fn partition_hash(root: &str) -> u32 {
    let h = blake3::hash(root.as_bytes());
    (u64::from_le_bytes(h.as_bytes()[..8].try_into().unwrap()) % PART_SPACE as u64) as u32
}

/// The partition of a row among `count`: hash(root `_id`) mod `count`.
pub fn partition_of(root: &str, count: u32) -> u32 {
    partition_hash(root) % count
}

/// Partitions `lo..hi` of `count`, the unit a node runtime leases.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionRange {
    pub count: u32,
    pub lo: u32,
    pub hi: u32,
}

impl PartitionRange {
    pub fn contains_hash(&self, hash: u32) -> bool {
        let p = hash % self.count;
        self.lo <= p && p < self.hi
    }

    pub fn overlaps(&self, other: &PartitionRange) -> bool {
        self.count == other.count && self.lo < other.hi && other.lo < self.hi
    }

    /// Split `count` partitions into `n` contiguous ranges of near-equal size.
    pub fn split(count: u32, n: u32) -> Vec<PartitionRange> {
        let n = n.clamp(1, count);
        (0..n)
            .map(|i| PartitionRange {
                count,
                lo: (count as u64 * i as u64 / n as u64) as u32,
                hi: (count as u64 * (i as u64 + 1) / n as u64) as u32,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partition_is_the_hash_mod_count_and_ranges_cover_every_partition() {
        let h = partition_hash("row-1");
        assert_eq!(partition_of("row-1", 1024), h % 1024);
        assert!(h < PART_SPACE);
        let parts = PartitionRange::split(1024, 7);
        assert_eq!(parts.first().unwrap().lo, 0);
        assert_eq!(parts.last().unwrap().hi, 1024);
        for w in parts.windows(2) {
            assert_eq!(w[0].hi, w[1].lo);
        }
        for id in 0..5000 {
            let hash = partition_hash(&format!("r{id}"));
            assert_eq!(parts.iter().filter(|r| r.contains_hash(hash)).count(), 1);
        }
    }
}
