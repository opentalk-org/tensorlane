//! Bounded in-process reuse of key-partition outputs. Evicts the least
//! recently used entries instead of dropping the whole index at the bound.
use arrow_array::RecordBatch;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tl_core::{Hash, Map};

/// The index of one engine. Its clones share it, as they share its memory
/// pool. A panic cannot make an entry wrong: each is complete when inserted.
#[derive(Clone)]
pub(crate) struct Index(Arc<Mutex<Lru>>);

impl Default for Index {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Lru::new(super::OUTPUT, 256))))
    }
}

impl Index {
    pub(super) fn lock(&self) -> MutexGuard<'_, Lru> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(super) struct Lru {
    // Hash -> (recency tick, accounted weight, pages).
    entries: Map<Hash, (u64, usize, Vec<RecordBatch>)>,
    order: Map<u64, Hash>,
    tick: u64,
    weight: usize,
    max_weight: usize,
    max_entries: usize,
}

impl Lru {
    pub fn new(max_weight: usize, max_entries: usize) -> Self {
        Self { entries: Map::new(), order: Map::new(), tick: 0, weight: 0, max_weight, max_entries }
    }

    /// Accounted bytes for pages, including fixed per-page bookkeeping.
    pub fn weigh(pages: &[RecordBatch]) -> usize {
        pages.iter().map(|p| p.get_array_memory_size().saturating_add(1024)).fold(0, usize::saturating_add)
    }

    pub fn get(&mut self, key: &Hash) -> Option<Vec<RecordBatch>> {
        let (tick, _, pages) = self.entries.get_mut(key)?;
        self.order.remove(tick);
        self.tick += 1;
        *tick = self.tick;
        self.order.insert(self.tick, key.clone());
        Some(pages.clone())
    }

    /// An entry larger than the whole bound is not retained.
    pub fn insert(&mut self, key: Hash, pages: Vec<RecordBatch>) {
        let weight = Self::weigh(&pages);
        if weight > self.max_weight || self.max_entries == 0 {
            return;
        }
        self.remove(&key);
        while self.weight + weight > self.max_weight || self.entries.len() >= self.max_entries {
            let Some((_, oldest)) = self.order.pop_first() else { break };
            if let Some((_, w, _)) = self.entries.remove(&oldest) {
                self.weight -= w;
            }
        }
        self.tick += 1;
        self.order.insert(self.tick, key.clone());
        self.entries.insert(key, (self.tick, weight, pages));
        self.weight += weight;
    }

    fn remove(&mut self, key: &Hash) {
        if let Some((tick, w, _)) = self.entries.remove(key) {
            self.order.remove(&tick);
            self.weight -= w;
        }
    }

    #[cfg(test)]
    pub fn keys(&self) -> Vec<Hash> {
        self.order.values().cloned().collect()
    }
}
