//! 64-way sharded in-RAM S3-FIFO index.
//!
//! The slab ring is the main queue: when the writer reclaims the oldest segment, entries read since the
//! last pass move to the front and the rest leave. The tiers decide admission, so the small probationary
//! queue needs no data and keeps only the keys that were read once.
use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};

const SHARDS: usize = 64;
const MAX_HITS: u8 = 3;

/// Where a piece lies. Valid while the segment still has this generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Slot {
    pub segment: usize,
    pub generation: u64,
    pub offset: u32,
    pub len: u32,
    /// Low 64 bits of the piece's BLAKE3.
    pub tag: u64,
}

#[derive(Clone, Copy)]
pub(super) struct Entry {
    pub slot: Slot,
    pub hits: u8,
    pub pinned: bool,
}

#[derive(Default)]
struct Shard {
    entries: HashMap<u64, Entry>,
    /// Keys read once and when each was noted. A key that is noted again after it left has a newer epoch,
    /// so its old place in `seen_order` cannot remove it.
    seen: HashMap<u64, u64>,
    seen_order: VecDeque<(u64, u64)>,
    epoch: u64,
}

pub(super) struct Index {
    shards: Vec<Mutex<Shard>>,
    /// Keys per shard remembered after one read.
    seen_limit: usize,
}

impl Index {
    /// Remember about as many keys read once as the cache holds.
    pub fn new(capacity: usize) -> Self {
        let shards = (0..SHARDS).map(|_| Mutex::default()).collect();
        Self { shards, seen_limit: capacity.div_ceil(SHARDS).max(16) }
    }

    /// Every critical section leaves the shard valid, so a panic elsewhere cannot corrupt it.
    fn shard(&self, key: u64) -> MutexGuard<'_, Shard> {
        self.shards[key as usize % SHARDS].lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Find a piece of `len` bytes and count the read.
    pub fn lookup(&self, key: u64, len: usize, pin: bool) -> Option<Slot> {
        let mut shard = self.shard(key);
        let entry = shard.entries.get_mut(&key).filter(|entry| entry.slot.len as usize == len)?;
        entry.hits = (entry.hits + 1).min(MAX_HITS);
        entry.pinned |= pin;
        Some(entry.slot)
    }

    /// Find a piece of `len` bytes without counting a read.
    pub fn peek(&self, key: u64, len: usize) -> Option<Slot> {
        self.shard(key).entries.get(&key).map(|entry| entry.slot).filter(|slot| slot.len as usize == len)
    }

    /// Whether `key` was read before. Remembers it if not.
    pub fn read_before(&self, key: u64) -> bool {
        let shard = &mut *self.shard(key);
        if shard.seen.remove(&key).is_some() {
            return true;
        }
        shard.epoch += 1;
        shard.seen.insert(key, shard.epoch);
        shard.seen_order.push_back((key, shard.epoch));
        if shard.seen_order.len() > self.seen_limit
            && let Some((oldest, epoch)) = shard.seen_order.pop_front()
            && shard.seen.get(&oldest) == Some(&epoch)
        {
            shard.seen.remove(&oldest);
        }
        false
    }

    /// Publish a piece whose bytes are completely written.
    pub fn insert(&self, key: u64, entry: Entry) {
        self.shard(key).entries.insert(key, entry);
    }

    /// Add a piece found on disk unless a newer copy is known.
    pub fn restore(&self, key: u64, slot: Slot, pinned: bool) {
        let mut shard = self.shard(key);
        if shard.entries.get(&key).is_none_or(|entry| entry.slot.generation < slot.generation) {
            shard.entries.insert(key, Entry { slot, hits: 0, pinned });
        }
    }

    /// Remove `key` if it still lies in exactly this slot.
    pub fn remove(&self, key: u64, slot: &Slot) -> Option<Entry> {
        let mut shard = self.shard(key);
        if shard.entries.get(&key)?.slot != *slot {
            return None;
        }
        shard.entries.remove(&key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stale_ghost_entry_does_not_forget_a_new_one() {
        let index = Index::new(0); // 16 keys per shard.
        let key = |i: u64| i * 64;
        assert!(!index.read_before(key(0)));
        assert!(index.read_before(key(0)));
        assert!(!index.read_before(key(0)));
        // Pushes out the place of the first note only.
        (1..16).for_each(|i| assert!(!index.read_before(key(i))));
        assert!(index.read_before(key(0)));
        // A key whose own place leaves is forgotten.
        (16..40).for_each(|i| assert!(!index.read_before(key(i))));
        assert!(!index.read_before(key(1)));
    }

    #[test]
    fn removal_needs_the_exact_slot() {
        let index = Index::new(0);
        let slot = Slot { segment: 1, generation: 5, offset: 100, len: 10, tag: 7 };
        index.restore(3, slot, true);
        assert!(index.remove(3, &Slot { offset: 0, ..slot }).is_none());
        assert!(index.remove(3, &Slot { generation: 4, ..slot }).is_none());
        assert!(index.remove(3, &slot).is_some_and(|entry| entry.pinned));
    }
}
