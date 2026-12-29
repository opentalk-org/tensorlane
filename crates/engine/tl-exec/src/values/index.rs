//! Disposable value-reuse cache primitives: a pure Sans-I/O `ValueIndex` trait
//! for cross-run batched lookup/fill and a bounded O(1) in-memory LRU cache.
use arrow_array::RecordBatch;
use futures_util::future::BoxFuture;
use std::collections::HashMap;
use tl_core::{Hash, Result};

pub(super) const DEFAULT_MAX_KEYS: usize = 65_536;
pub(super) const DEFAULT_MAX_BYTES: usize = 16 << 20;

/// Single lookup request against a disposable persistent value index.
#[derive(Clone, Debug)]
pub struct ValueKey {
    /// Domain-separated BLAKE3 digest of the canonical encoded argument key.
    pub digest: Hash,
    /// Full canonical encoded argument key bytes for exact collision-free verification.
    pub key: Box<[u8]>,
}

/// Verified single-row output entry stored in a disposable persistent value index.
#[derive(Clone, Debug)]
pub struct ValueEntry {
    pub digest: Hash,
    pub key: Box<[u8]>,
    pub batch: RecordBatch,
}

/// Optional disposable cross-run value-reuse index (injected via `Streams::value_index`).
/// Implementations must verify exact `key` byte equality on lookup so hash collisions
/// can never produce false hits. Errors are treated as cache misses unless cancelled.
pub trait ValueIndex: Send + Sync {
    /// Probe a batch of canonical keys for `op_hash`.
    /// Returns a Vec of the exact same length as `keys`; `Some(batch)` only when
    /// both `digest` and exact `key` bytes match a stored entry. A batch
    /// without rows is an entry that was lost: older answers are no substitute.
    fn probe_batch<'a>(
        &'a self,
        op_hash: &'a str,
        keys: &'a [ValueKey],
    ) -> BoxFuture<'a, Result<Vec<Option<RecordBatch>>>>;

    /// Record newly computed verified single-row outputs for `op_hash`.
    fn record_batch<'a>(&'a self, op_hash: &'a str, entries: &'a [ValueEntry]) -> BoxFuture<'a, Result<()>>;

    /// Like `record_batch`, but an entry that is not stored is an error.
    fn commit_batch<'a>(&'a self, op_hash: &'a str, entries: &'a [ValueEntry]) -> BoxFuture<'a, Result<()>> {
        self.record_batch(op_hash, entries)
    }

    /// The trust scope (e.g. the store) whose concurrent pages on this node may
    /// share in-flight results. `None` disables node-local single-flight.
    fn flight_scope(&self) -> Option<&str> {
        None
    }

    /// The per-row compute cost last remembered for `op_hash`, in ns.
    fn measured<'a>(&'a self, _op_hash: &'a str) -> BoxFuture<'a, Option<u64>> {
        Box::pin(async { None })
    }

    /// Remember a measured per-row cost for later jobs. Disposable: a lost
    /// write only delays reuse until the call is measured again.
    fn remember<'a>(&'a self, _op_hash: &'a str, _ns: u64) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
}

struct Node {
    key: Box<[u8]>,
    batch: RecordBatch,
    bytes: usize,
    prev: Option<usize>,
    next: Option<usize>,
}

/// Bounded O(1) in-memory LRU cache keyed by exact canonical encoded argument bytes.
/// Charge accounts for both key bytes and the retained single-row Arrow batch bytes.
pub(super) struct LruCache {
    map: HashMap<Box<[u8]>, usize>,
    nodes: Vec<Option<Node>>,
    free: Vec<usize>,
    head: Option<usize>, // MRU
    tail: Option<usize>, // LRU
    used_bytes: usize,
    max_keys: usize,
    max_bytes: usize,
}

impl Default for LruCache {
    fn default() -> Self {
        Self::with_limits(DEFAULT_MAX_KEYS, DEFAULT_MAX_BYTES)
    }
}

impl LruCache {
    pub(super) fn with_limits(max_keys: usize, max_bytes: usize) -> Self {
        Self {
            map: HashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            head: None,
            tail: None,
            used_bytes: 0,
            max_keys,
            max_bytes,
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.map.len()
    }

    pub(super) fn clear(&mut self) {
        self.map.clear();
        self.nodes.clear();
        self.free.clear();
        self.head = None;
        self.tail = None;
        self.used_bytes = 0;
    }

    pub(super) fn get(&mut self, key: &[u8]) -> Option<RecordBatch> {
        let &idx = self.map.get(key)?;
        self.move_to_front(idx);
        self.nodes[idx].as_ref().map(|n| n.batch.clone())
    }

    pub(super) fn insert(&mut self, key: Box<[u8]>, batch: RecordBatch) {
        let charge = key.len().saturating_add(batch.get_array_memory_size()).saturating_add(64);
        if self.max_keys == 0 || charge > self.max_bytes {
            // The older value of this key is no longer its answer.
            self.remove(&key);
            return;
        }
        if let Some(&idx) = self.map.get(key.as_ref()) {
            let old = self.nodes[idx].as_ref().map_or(0, |n| n.bytes);
            self.used_bytes = self.used_bytes.saturating_sub(old).saturating_add(charge);
            if let Some(node) = self.nodes[idx].as_mut() {
                node.batch = batch;
                node.bytes = charge;
            }
            self.move_to_front(idx);
            self.evict_over_budget();
            return;
        }
        while self.map.len() >= self.max_keys || self.used_bytes.saturating_add(charge) > self.max_bytes {
            if !self.evict_lru() {
                break;
            }
        }
        if self.map.len() >= self.max_keys || self.used_bytes.saturating_add(charge) > self.max_bytes {
            return;
        }
        let idx =
            self.alloc_node(Node { key: key.clone(), batch, bytes: charge, prev: None, next: self.head });
        if let Some(old_head) = self.head
            && let Some(node) = self.nodes[old_head].as_mut()
        {
            node.prev = Some(idx);
        }
        self.head = Some(idx);
        if self.tail.is_none() {
            self.tail = Some(idx);
        }
        self.used_bytes = self.used_bytes.saturating_add(charge);
        self.map.insert(key, idx);
    }

    fn alloc_node(&mut self, node: Node) -> usize {
        if let Some(idx) = self.free.pop() {
            self.nodes[idx] = Some(node);
            idx
        } else {
            let idx = self.nodes.len();
            self.nodes.push(Some(node));
            idx
        }
    }

    fn move_to_front(&mut self, idx: usize) {
        if self.head == Some(idx) {
            return;
        }
        let (prev, next) = match self.nodes[idx].as_ref() {
            Some(n) => (n.prev, n.next),
            None => return,
        };
        if let Some(p) = prev
            && let Some(node) = self.nodes[p].as_mut()
        {
            node.next = next;
        }
        if let Some(n) = next
            && let Some(node) = self.nodes[n].as_mut()
        {
            node.prev = prev;
        }
        if self.tail == Some(idx) {
            self.tail = prev;
        }
        if let Some(old_head) = self.head
            && let Some(node) = self.nodes[old_head].as_mut()
        {
            node.prev = Some(idx);
        }
        if let Some(node) = self.nodes[idx].as_mut() {
            node.prev = None;
            node.next = self.head;
        }
        self.head = Some(idx);
    }

    fn evict_over_budget(&mut self) {
        while self.map.len() > self.max_keys || self.used_bytes > self.max_bytes {
            if !self.evict_lru() {
                break;
            }
        }
    }

    fn evict_lru(&mut self) -> bool {
        let Some(node) = self.tail.and_then(|idx| self.nodes[idx].as_ref()) else {
            return false;
        };
        let key = node.key.clone();
        self.remove(&key);
        true
    }

    fn remove(&mut self, key: &[u8]) {
        let Some(idx) = self.map.remove(key) else { return };
        let Some(node) = self.nodes[idx].take() else { return };
        match node.prev.and_then(|prev| self.nodes[prev].as_mut()) {
            Some(prev) => prev.next = node.next,
            None => self.head = node.next,
        }
        match node.next.and_then(|next| self.nodes[next].as_mut()) {
            Some(next) => next.prev = node.prev,
            None => self.tail = node.prev,
        }
        self.used_bytes = self.used_bytes.saturating_sub(node.bytes);
        self.free.push(idx);
    }
}

#[cfg(test)]
mod tests {
    use super::LruCache;
    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use std::sync::Arc;

    fn row(v: i64) -> RecordBatch {
        let col: ArrayRef = Arc::new(Int64Array::from(vec![v]));
        RecordBatch::try_from_iter([("v", col)]).unwrap()
    }

    #[test]
    fn lru_evicts_least_recently_used_entry() {
        let mut cache = LruCache::with_limits(2, 1 << 20);
        cache.insert(Box::from(*b"a"), row(1));
        cache.insert(Box::from(*b"b"), row(2));
        assert!(cache.get(b"a").is_some()); // b is now LRU
        cache.insert(Box::from(*b"c"), row(3));
        assert_eq!(cache.len(), 2);
        assert!(cache.get(b"b").is_none());
        assert!(cache.get(b"a").is_some());
        assert!(cache.get(b"c").is_some());
    }

    #[test]
    fn a_value_too_large_to_keep_drops_the_older_one() {
        let mut cache = LruCache::with_limits(8, 4096);
        for key in [b"a", b"b", b"c"] {
            cache.insert(Box::from(*key), row(1));
        }
        let column: ArrayRef = Arc::new(Int64Array::from(vec![7; 1024]));
        cache.insert(Box::from(*b"b"), RecordBatch::try_from_iter([("v", column)]).unwrap());
        assert!(cache.get(b"b").is_none(), "the earlier answer of this key is stale");
        // The list stays linked on both sides of the removed entry.
        assert!(cache.evict_lru() && cache.get(b"a").is_none() && cache.get(b"c").is_some());
        assert!(cache.evict_lru() && !cache.evict_lru());
        assert_eq!((cache.len(), cache.used_bytes), (0, 0));
    }
}
