//! Warm worker/op retention across continuous micro-batches with idle TTL and
//! preemption, plus authenticated direct-to-storage blob upload grants.
mod grant;
pub use grant::{
    DirectBlobGrant, VerifiedBlob, issue_upload_grant, verify_upload_grant, verify_uploaded_blob,
};

use serde::{Deserialize, Serialize};
use std::{
    any::Any,
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tl_core::{Hash, Map};
use tokio::sync::watch;

/// Pool lookup key matching `WorkerProfile` executable + ABI compatibility.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WarmKey {
    pub op_hash: Hash,
    pub abi: String,
}

impl WarmKey {
    pub fn new(op_hash: impl Into<Hash>, abi: impl Into<String>) -> Self {
        Self { op_hash: op_hash.into(), abi: abi.into() }
    }
}

/// Retention limits and idle eviction window for a `WarmPool`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WarmConfig {
    pub idle_ttl: Duration,
    pub max_entries: usize,
    pub max_per_key: usize,
}

impl Default for WarmConfig {
    fn default() -> Self {
        Self { idle_ttl: Duration::from_secs(300), max_entries: 64, max_per_key: 8 }
    }
}

/// Runtime counters for warm instance reuse, TTL eviction, and preemption.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WarmStats {
    pub retained: usize,
    pub hits: u64,
    pub misses: u64,
    pub evicted_ttl: u64,
    pub preempted: u64,
    pub active_leases: usize,
}

struct IdleEntry<T> {
    value: T,
    last_used: Instant,
}

struct PoolInner<T> {
    buckets: Map<WarmKey, VecDeque<IdleEntry<T>>>,
    stats: WarmStats,
}

/// Generic thread-safe pool retaining warm `op` instances keyed by `(op_hash, abi)`.
pub struct WarmPool<T> {
    config: WarmConfig,
    inner: Mutex<PoolInner<T>>,
}

impl<T> WarmPool<T> {
    pub fn new(config: WarmConfig) -> Self {
        Self { config, inner: Mutex::new(PoolInner { buckets: Map::new(), stats: WarmStats::default() }) }
    }

    pub fn config(&self) -> &WarmConfig {
        &self.config
    }

    pub fn acquire(&self, key: &WarmKey) -> Option<T> {
        self.acquire_at(key, Instant::now())
    }

    pub fn acquire_at(&self, key: &WarmKey, now: Instant) -> Option<T> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Self::evict_locked(&self.config, &mut guard, now);
        let found = guard.buckets.get_mut(key).and_then(VecDeque::pop_back).map(|e| e.value);
        if guard.buckets.get(key).is_some_and(VecDeque::is_empty) {
            guard.buckets.remove(key);
        }
        if found.is_some() {
            guard.stats.hits += 1;
            guard.stats.retained = guard.stats.retained.saturating_sub(1);
        } else {
            guard.stats.misses += 1;
        }
        guard.stats.active_leases += 1;
        found
    }

    /// Return a healthy warm instance to the pool. Returns `false` if dropped
    /// due to zero capacity or expired TTL.
    pub fn release(&self, key: WarmKey, value: T) -> bool {
        self.release_at(key, value, Instant::now())
    }

    pub fn release_at(&self, key: WarmKey, value: T, now: Instant) -> bool {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.stats.active_leases = guard.stats.active_leases.saturating_sub(1);
        Self::evict_locked(&self.config, &mut guard, now);
        if self.config.max_entries == 0 || self.config.max_per_key == 0 || self.config.idle_ttl.is_zero() {
            return false;
        }
        if let Some(bucket) = guard.buckets.get_mut(&key)
            && bucket.len() >= self.config.max_per_key
            && bucket.pop_front().is_some()
        {
            guard.stats.retained = guard.stats.retained.saturating_sub(1);
        }
        while guard.stats.retained >= self.config.max_entries {
            if Self::drop_oldest(&mut guard).is_none() {
                break;
            }
        }
        guard.buckets.entry(key).or_default().push_back(IdleEntry { value, last_used: now });
        guard.stats.retained += 1;
        true
    }

    fn drop_oldest(inner: &mut PoolInner<T>) -> Option<(WarmKey, T)> {
        let oldest_key = inner
            .buckets
            .iter()
            .filter_map(|(k, q)| q.front().map(|e| (e.last_used, k.clone())))
            .min_by_key(|(ts, _)| *ts)
            .map(|(_, k)| k)?;
        let entry = inner.buckets.get_mut(&oldest_key)?.pop_front()?;
        if inner.buckets.get(&oldest_key).is_some_and(VecDeque::is_empty) {
            inner.buckets.remove(&oldest_key);
        }
        inner.stats.retained = inner.stats.retained.saturating_sub(1);
        Some((oldest_key, entry.value))
    }

    fn evict_locked(config: &WarmConfig, inner: &mut PoolInner<T>, now: Instant) -> usize {
        let mut evicted = 0usize;
        inner.buckets.retain(|_, queue| {
            while let Some(front) = queue.front() {
                if now.saturating_duration_since(front.last_used) >= config.idle_ttl {
                    queue.pop_front();
                    evicted += 1;
                } else {
                    break;
                }
            }
            !queue.is_empty()
        });
        inner.stats.retained = inner.stats.retained.saturating_sub(evicted);
        inner.stats.evicted_ttl += evicted as u64;
        evicted
    }

    pub fn evict_expired(&self) -> usize {
        self.evict_expired_at(Instant::now())
    }

    pub fn evict_expired_at(&self, now: Instant) -> usize {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Self::evict_locked(&self.config, &mut guard, now)
    }

    /// Reclaim idle warm instances (oldest first) so higher-priority batch or
    /// training jobs can reclaim capacity immediately. `None` reclaims all.
    pub fn preempt(&self, count: Option<usize>) -> Vec<(WarmKey, T)> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let limit = count.unwrap_or(usize::MAX);
        let mut out = Vec::new();
        while out.len() < limit {
            let Some(item) = Self::drop_oldest(&mut guard) else { break };
            guard.stats.preempted += 1;
            out.push(item);
        }
        out
    }

    pub fn preempt_key(&self, key: &WarmKey) -> Vec<T> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(queue) = guard.buckets.remove(key) else {
            return Vec::new();
        };
        let n = queue.len();
        guard.stats.retained = guard.stats.retained.saturating_sub(n);
        guard.stats.preempted += n as u64;
        queue.into_iter().map(|e| e.value).collect()
    }

    pub fn stats(&self) -> WarmStats {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).stats.clone()
    }
}

/// Handle for a retained warm worker process or GPU model instance.
pub struct WarmWorkerHandle {
    pub worker_id: String,
    pub op_hash: Hash,
    pub abi: String,
    pub memory_bytes: u64,
    pub gpu_count: u32,
    pub shutdown: watch::Sender<bool>,
    pub payload: Option<Arc<dyn Any + Send + Sync>>,
}

impl WarmWorkerHandle {
    pub fn new(
        worker_id: impl Into<String>,
        op_hash: impl Into<Hash>,
        abi: impl Into<String>,
        memory_bytes: u64,
        gpu_count: u32,
    ) -> (Self, watch::Receiver<bool>) {
        let (shutdown, rx) = watch::channel(false);
        (
            Self {
                worker_id: worker_id.into(),
                op_hash: op_hash.into(),
                abi: abi.into(),
                memory_bytes,
                gpu_count,
                shutdown,
                payload: None,
            },
            rx,
        )
    }

    pub fn signal_shutdown(&self) {
        let _ = self.shutdown.send(true);
    }
}

/// Registry retaining warm worker handles across continuous micro-batches with
/// memory/GPU accounting, TTL eviction, and immediate preemption.
pub struct WarmWorkerRegistry {
    pool: WarmPool<WarmWorkerHandle>,
}

impl WarmWorkerRegistry {
    pub fn new(config: WarmConfig) -> Self {
        Self { pool: WarmPool::new(config) }
    }

    pub fn checkout(&self, op_hash: &str, abi: &str) -> Option<WarmWorkerHandle> {
        self.pool.acquire(&WarmKey::new(op_hash, abi))
    }

    pub fn checkout_at(&self, op_hash: &str, abi: &str, now: Instant) -> Option<WarmWorkerHandle> {
        self.pool.acquire_at(&WarmKey::new(op_hash, abi), now)
    }

    pub fn retain(&self, handle: WarmWorkerHandle) -> bool {
        self.retain_at(handle, Instant::now())
    }

    pub fn retain_at(&self, handle: WarmWorkerHandle, now: Instant) -> bool {
        let key = WarmKey::new(handle.op_hash.clone(), handle.abi.clone());
        self.pool.release_at(key, handle, now)
    }

    pub fn evict_expired(&self) -> usize {
        self.evict_expired_at(Instant::now())
    }

    pub fn evict_expired_at(&self, now: Instant) -> usize {
        self.pool.evict_expired_at(now)
    }

    /// Reclaim idle warm workers until `target_memory_bytes` and `target_gpus`
    /// have been freed (or all idle workers when both are `None`). Signals each
    /// reclaimed worker's shutdown channel before dropping it.
    pub fn preempt(&self, target_memory_bytes: Option<u64>, target_gpus: Option<u32>) -> usize {
        let mut freed_mem = 0u64;
        let mut freed_gpus = 0u32;
        let mut count = 0usize;
        let need_all = target_memory_bytes.is_none() && target_gpus.is_none();
        while need_all
            || target_memory_bytes.is_some_and(|need| freed_mem < need)
            || target_gpus.is_some_and(|need| freed_gpus < need)
        {
            let mut batch = self.pool.preempt(Some(1));
            let Some((_, worker)) = batch.pop() else { break };
            freed_mem = freed_mem.saturating_add(worker.memory_bytes);
            freed_gpus = freed_gpus.saturating_add(worker.gpu_count);
            worker.signal_shutdown();
            count += 1;
        }
        count
    }

    pub fn retained_bytes(&self) -> u64 {
        let guard = self.pool.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.buckets.values().flatten().map(|e| e.value.memory_bytes).sum()
    }

    pub fn retained_gpus(&self) -> u32 {
        let guard = self.pool.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.buckets.values().flatten().map(|e| e.value.gpu_count).sum()
    }

    pub fn stats(&self) -> WarmStats {
        self.pool.stats()
    }
}
