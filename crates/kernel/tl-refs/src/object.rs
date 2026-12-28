//! Refs as CBOR envelopes under one compare-and-swap on the object store. No server, no coordinator.
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::{Result, runtime};
use tl_objects::{ObjectEntry, Objects, check_prefix};
use tl_types::{CasToken, RefEnvelope};

use crate::{RefListEntry, RefState, Refs, cbor};

/// Ref reads in flight per listing, and the fewest keys it lists at once.
const PARALLEL_READS: usize = 32;
const MAX_PAGE: usize = 1000;
/// Refs whose generation is remembered, which saves a writer the read before its next write.
const MAX_KNOWN: usize = 4096;
const MAX_KV_BYTES: usize = 64 << 20;
/// Approximate memory a cached entry takes besides one copy of its key and value.
const KV_OVERHEAD: usize = 128;

/// Default ref store. `batch_get` and `batch_put` use a bounded in-memory cache of this process: the
/// shared unit cache is a tree under `refs/cache/units` above this crate, and one object per unit would
/// cost a request each. An entry may therefore vanish at any time.
pub struct ObjectRefs {
    objects: Arc<dyn Objects>,
    /// Generation behind the latest token seen per key. A token names one immutable envelope.
    known: Mutex<HashMap<String, (CasToken, u64)>>,
    kv: Mutex<KvCache>,
}

/// First-in first-out cache bounded by the memory of its entries.
#[derive(Default)]
struct KvCache {
    entries: HashMap<String, Bytes>,
    order: VecDeque<String>,
    bytes: usize,
}

impl KvCache {
    fn insert(&mut self, key: &str, value: &Bytes) {
        let size = kv_size(key, value);
        if size > MAX_KV_BYTES {
            if self.remove(key) {
                self.order.retain(|other| other != key);
            }
            return;
        }
        if !self.remove(key) {
            self.order.push_back(key.to_owned());
        }
        // Copied, so that a small value cannot keep a large shared buffer alive.
        self.entries.insert(key.to_owned(), Bytes::copy_from_slice(value));
        self.bytes += size;
        while self.bytes > MAX_KV_BYTES {
            let Some(oldest) = self.order.pop_front() else { break };
            self.remove(&oldest);
        }
    }

    /// Drop the value of `key` but keep its place in `order`.
    fn remove(&mut self, key: &str) -> bool {
        let removed = self.entries.remove(key);
        self.bytes -= removed.as_ref().map_or(0, |value| kv_size(key, value));
        removed.is_some()
    }
}

fn kv_size(key: &str, value: &Bytes) -> usize {
    key.len() + value.len() + KV_OVERHEAD
}

/// Both maps stay valid between statements, so a panicking holder cannot corrupt them.
fn guard<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl ObjectRefs {
    pub fn new(objects: Arc<dyn Objects>) -> Self {
        Self { objects, known: Mutex::default(), kv: Mutex::default() }
    }

    /// Like `cas`, but writes `generation` itself, for example to copy a ref from another backend.
    /// Returns `false` unless it exceeds the current one, so generations never regress.
    pub async fn cas_generation(
        &self,
        key: &str,
        expected: Option<&CasToken>,
        value: Option<Bytes>,
        generation: u64,
    ) -> Result<bool> {
        self.write(key, expected, value, Some(generation)).await
    }

    async fn entry(&self, object: ObjectEntry) -> Result<RefListEntry> {
        let ObjectEntry { key, modified_ms, .. } = object;
        let state = self.get(&key).await?;
        Ok(RefListEntry { key, state, modified_ms })
    }

    fn remember(&self, key: &str, token: &CasToken, generation: u64) {
        let mut known = guard(&self.known);
        if known.len() >= MAX_KNOWN && !known.contains_key(key) {
            known.clear();
        }
        known.insert(key.to_owned(), (token.clone(), generation));
    }

    /// Generation of the version `expected`, or `None` if it is no longer current.
    async fn generation(&self, key: &str, expected: &CasToken) -> Result<Option<u64>> {
        if let Some((token, generation)) = guard(&self.known).get(key)
            && token == expected
        {
            return Ok(Some(*generation));
        }
        let state = self.get(key).await?;
        Ok((state.token.as_ref() == Some(expected)).then_some(state.generation))
    }

    async fn write(
        &self,
        key: &str,
        expected: Option<&CasToken>,
        body: Option<Bytes>,
        explicit: Option<u64>,
    ) -> Result<bool> {
        let current = match expected {
            Some(token) => match self.generation(key, token).await? {
                Some(generation) => generation,
                None => return Ok(false),
            },
            None => 0,
        };
        let next = current.checked_add(1).ok_or_else(|| runtime(format!("{key}: generation overflow")))?;
        let generation = explicit.unwrap_or(next);
        if generation < next {
            return Ok(false);
        }
        // Informational: expiry decisions use the store's own modification time.
        let updated_ms = SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?.as_millis() as u64;
        let data = cbor::encode(&RefEnvelope { generation, body, updated_ms });
        let written = match expected {
            Some(token) => self.objects.put_if_match(key, token, data).await?,
            None => self.objects.put_if_absent(key, data).await?,
        };
        if let Some(token) = &written {
            self.remember(key, token, generation);
        }
        Ok(written.is_some())
    }
}

#[async_trait]
impl Refs for ObjectRefs {
    async fn get(&self, key: &str) -> Result<RefState> {
        let Some((data, token)) = self.objects.get(key).await? else { return Ok(RefState::default()) };
        let envelope = cbor::decode(data).map_err(|e| e.context(key))?;
        self.remember(key, &token, envelope.generation);
        Ok(RefState { body: envelope.body, generation: envelope.generation, token: Some(token) })
    }

    async fn cas(&self, key: &str, expected: Option<&CasToken>, value: Option<Bytes>) -> Result<bool> {
        self.write(key, expected, value, None).await
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>> {
        check_prefix(prefix)?;
        let mut live = Vec::new();
        let mut after = after.map(str::to_owned);
        while live.len() < limit {
            let page = (limit - live.len()).clamp(PARALLEL_READS, MAX_PAGE);
            let entries = self.objects.list(prefix, after.as_deref(), page).await?;
            let last = entries.last().filter(|_| entries.len() == page).map(|entry| entry.key.clone());
            let mut entries = entries.into_iter().peekable();
            // Tombstones only show once read. Read no more refs than are still wanted.
            while live.len() < limit && entries.peek().is_some() {
                let reads = entries.by_ref().take(limit - live.len()).map(|object| self.entry(object));
                let window: Vec<RefListEntry> =
                    stream::iter(reads).buffered(PARALLEL_READS).try_collect().await?;
                live.extend(window.into_iter().filter(|entry| entry.state.body.is_some()));
            }
            if last.is_none() {
                break;
            }
            after = last;
        }
        Ok(live)
    }

    async fn batch_get(&self, keys: &[&str]) -> Result<Vec<Option<Bytes>>> {
        let kv = guard(&self.kv);
        Ok(keys.iter().map(|key| kv.entries.get(*key).cloned()).collect())
    }

    async fn batch_put(&self, entries: &[(&str, Bytes)]) -> Result<()> {
        let mut kv = guard(&self.kv);
        entries.iter().for_each(|(key, value)| kv.insert(key, value));
        Ok(())
    }
}

#[test]
fn the_kv_cache_stays_within_its_budget() {
    let mut kv = KvCache::default();
    let value = Bytes::from(vec![0; 20 << 20]);
    let full = 3 * kv_size("a", &value);
    for key in ["a", "b", "a", "c"] {
        kv.insert(key, &value);
    }
    assert_eq!((kv.bytes, kv.order.len()), (full, 3));
    kv.insert("d", &value);
    assert!(kv.entries.contains_key("d") && !kv.entries.contains_key("a"));
    assert_eq!((kv.bytes, kv.order.len()), (full, 3));
    // A value that can never fit replaces its own stale entry and evicts nothing else.
    let huge = Bytes::from(vec![0; MAX_KV_BYTES]);
    kv.insert("huge", &huge);
    assert_eq!((kv.bytes, kv.entries.len()), (full, 3));
    kv.insert("c", &huge);
    assert!(kv.entries.contains_key("b") && kv.entries.contains_key("d"));
    assert_eq!((kv.bytes, kv.entries.len(), kv.order.len()), (2 * kv_size("a", &value), 2, 2));
    // Empty values still cost memory.
    let mut kv = KvCache::default();
    (0..MAX_KV_BYTES / KV_OVERHEAD).for_each(|i| kv.insert(&i.to_string(), &Bytes::new()));
    assert!(kv.bytes <= MAX_KV_BYTES && kv.entries.len() < MAX_KV_BYTES / KV_OVERHEAD);
}
