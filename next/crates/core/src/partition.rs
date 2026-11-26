//! Partitions (design §7): a split job leases fragments, not rows. A fragment belongs to
//! partition `fragment_class(id)` mod P, P fixed per project (default 1024, a power of two up
//! to `PART_SPACE`), so each lease reads only its own fragments. `partition_of` labels a row
//! by its root `_id` where no fragment is known (a 1→N call's children).

use serde::{Deserialize, Serialize};

/// Partition hashes are taken modulo this; a project's partition count divides it.
pub const PART_SPACE: u32 = 1 << 16;

/// The partition hash of a row whose root `_id` is `root`.
pub fn partition_hash(root: &str) -> u32 {
    let h = blake3::hash(root.as_bytes());
    (u64::from_le_bytes(h.as_bytes()[..8].try_into().unwrap()) % PART_SPACE as u64) as u32
}

/// The class of fragment `id` in `0..PART_SPACE`: a Fibonacci hash, so consecutive ids
/// spread over every lease and a lease has rows all along the table.
pub fn fragment_class(id: u64) -> u32 {
    (id.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 48) as u32
}

/// The partition of a row among `count`: hash(root `_id`) mod `count` (0 when `count == 0`).
pub fn partition_of(root: &str, count: u32) -> u32 {
    if count == 0 {
        return 0;
    }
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
    /// Whether this range leases fragment `id`.
    pub fn contains_fragment(&self, id: u64) -> bool {
        self.contains_hash(fragment_class(id))
    }

    pub fn contains_hash(&self, hash: u32) -> bool {
        if self.count == 0 {
            return false;
        }
        let p = hash % self.count;
        self.lo <= p && p < self.hi
    }

    pub fn overlaps(&self, other: &PartitionRange) -> bool {
        self.count == other.count && self.lo < other.hi && other.lo < self.hi
    }

    /// Split `count` partitions into `n` contiguous ranges of near-equal size.
    pub fn split(count: u32, n: u32) -> Vec<PartitionRange> {
        if count == 0 {
            return Vec::new();
        }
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

    #[test]
    fn fragment_classes_spread_consecutive_ids_over_every_range() {
        let ranges = PartitionRange::split(1024, 8);
        for r in &ranges {
            let n = (0..64u64).filter(|f| r.contains_fragment(*f)).count();
            assert!((2..=14).contains(&n), "{r:?} holds {n} of 64 fragments");
        }
        for f in 0..64u64 {
            assert_eq!(ranges.iter().filter(|r| r.contains_fragment(f)).count(), 1);
        }
    }

    #[test]
    fn zero_count_does_not_panic() {
        assert_eq!(partition_of("row-1", 0), 0);
        let r = PartitionRange {
            count: 0,
            lo: 0,
            hi: 0,
        };
        assert!(!r.contains_hash(42));
        assert!(!r.contains_fragment(7));
        assert!(PartitionRange::split(0, 4).is_empty());
    }
}
