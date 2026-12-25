//! Asynchronous bounded ring-buffer shadow-logger for online actor/op calls.
//! Enqueue is strictly non-blocking (drop-oldest on saturation) so stalled or
//! unreachable storage never blocks or fails online RPCs.
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tl_core::{Map, Result, invalid, raw_hash, runtime};
use tokio::{sync::Notify, task::JoinHandle};

/// Configuration for asynchronous shadow-logging into an `external` table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShadowConfig {
    pub target_table: String,
    pub branch: String,
    pub flush_interval_ms: u64,
    pub max_batch_rows: usize,
    pub ring_capacity: usize,
}

impl ShadowConfig {
    pub fn validate(&self) -> Result<()> {
        if self.target_table.trim().is_empty() {
            return Err(invalid("shadow_log target_table must not be empty"));
        }
        if self.branch.trim().is_empty() || self.branch.starts_with("failed/") {
            return Err(invalid("shadow_log branch must be a valid data branch"));
        }
        if self.flush_interval_ms == 0 {
            return Err(invalid("shadow_log flush_interval_ms must be > 0"));
        }
        if self.max_batch_rows == 0 {
            return Err(invalid("shadow_log max_batch_rows must be > 0"));
        }
        if self.ring_capacity == 0 {
            return Err(invalid("shadow_log ring_capacity must be > 0"));
        }
        Ok(())
    }
}

/// One captured online call enqueued off the hot RPC path.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ShadowRecord {
    pub request_id: String,
    pub timestamp_ms: u64,
    pub actor_rev: String,
    pub inputs: serde_json::Value,
    pub outputs: serde_json::Value,
    pub latency_ms: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Optional binary payloads (e.g., audio turns) to offload to direct blobs
    /// on the background flusher path before appending the table row.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub binary_payloads: Map<String, Vec<u8>>,
    /// 52-byte content-addressed `BlobRef` descriptors (`hash[32] || hint[12] || len[8]`).
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub blob_refs: Map<String, Vec<u8>>,
}

/// Encode a canonical 52-byte Tensorlane `BlobRef` descriptor for raw bytes
/// matching `tl_pack::Blob::Descriptor([u8; 52])`.
pub fn encode_blob_ref(bytes: &[u8], hint: [u8; 12]) -> [u8; 52] {
    let mut out = [0u8; 52];
    out[..32].copy_from_slice(&raw_hash(bytes));
    out[32..44].copy_from_slice(&hint);
    out[44..52].copy_from_slice(&(bytes.len() as u64).to_le_bytes());
    out
}

/// Offload all attached `binary_payloads` on a batch of records into 52-byte
/// `BlobRef` descriptors via a caller-supplied direct blob uploader.
pub async fn offload_binary_payloads<F, Fut>(records: &mut [ShadowRecord], mut upload: F) -> Result<usize>
where
    F: FnMut(String, Vec<u8>) -> Fut,
    Fut: Future<Output = Result<[u8; 52]>>,
{
    let mut offloaded = 0usize;
    for record in records.iter_mut() {
        let pending = std::mem::take(&mut record.binary_payloads);
        for (field, bytes) in pending {
            let descriptor = upload(field.clone(), bytes).await?;
            record.blob_refs.insert(field, descriptor.to_vec());
            offloaded += 1;
        }
    }
    Ok(offloaded)
}

/// Snapshot of shadow-logger counters.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowStats {
    pub target_table: String,
    pub recorded: u64,
    pub buffered: u64,
    pub in_flight: u64,
    pub flushed: u64,
    pub dropped: u64,
}

/// Type-erased async batch flush callback invoked by the background flusher.
pub type ShadowFlushFn =
    Arc<dyn Fn(Vec<ShadowRecord>) -> Pin<Box<dyn Future<Output = Result<usize>> + Send>> + Send + Sync>;

struct ShadowInner {
    config: ShadowConfig,
    ring: Mutex<VecDeque<ShadowRecord>>,
    wake: Notify,
    closed: AtomicBool,
    recorded: AtomicU64,
    buffered: AtomicU64,
    in_flight: AtomicU64,
    flushed: AtomicU64,
    dropped: AtomicU64,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl ShadowInner {
    fn take_batch(&self) -> Vec<ShadowRecord> {
        let mut ring = self.ring.lock().unwrap_or_else(|e| e.into_inner());
        let n = ring.len().min(self.config.max_batch_rows);
        if n == 0 {
            return Vec::new();
        }
        let batch: Vec<_> = ring.drain(..n).collect();
        self.buffered.store(ring.len() as u64, Ordering::Relaxed);
        batch
    }
}

impl Drop for ShadowInner {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        self.wake.notify_one();
        if let Ok(mut slot) = self.task.lock()
            && let Some(handle) = slot.take()
        {
            handle.abort();
        }
    }
}

/// Non-blocking ring-buffer shadow-logger backed by an async Tokio flush loop.
#[derive(Clone)]
pub struct ShadowLogger {
    inner: Arc<ShadowInner>,
}

impl ShadowLogger {
    /// Start a shadow-logger on the current Tokio runtime.
    pub fn start<F, Fut>(config: ShadowConfig, flusher: F) -> Result<Self>
    where
        F: Fn(Vec<ShadowRecord>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<usize>> + Send + 'static,
    {
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|_| runtime("ShadowLogger::start requires an active Tokio runtime"))?;
        Self::start_on(&handle, config, flusher)
    }

    /// Start a shadow-logger on an explicit Tokio runtime handle.
    pub fn start_on<F, Fut>(handle: &tokio::runtime::Handle, config: ShadowConfig, flusher: F) -> Result<Self>
    where
        F: Fn(Vec<ShadowRecord>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<usize>> + Send + 'static,
    {
        let flush: ShadowFlushFn = Arc::new(move |batch| Box::pin(flusher(batch)));
        Self::start_boxed(handle, config, flush)
    }

    /// Start a shadow-logger using a pre-boxed `ShadowFlushFn`.
    pub fn start_boxed(
        handle: &tokio::runtime::Handle,
        config: ShadowConfig,
        flusher: ShadowFlushFn,
    ) -> Result<Self> {
        config.validate()?;
        let prealloc = config.ring_capacity.min(256);
        let inner = Arc::new(ShadowInner {
            config,
            ring: Mutex::new(VecDeque::with_capacity(prealloc)),
            wake: Notify::new(),
            closed: AtomicBool::new(false),
            recorded: AtomicU64::new(0),
            buffered: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
            flushed: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            task: Mutex::new(None),
        });
        let worker = Arc::clone(&inner);
        let task = handle.spawn(async move {
            flush_loop(worker, flusher).await;
        });
        *inner.task.lock().unwrap_or_else(|e| e.into_inner()) = Some(task);
        Ok(Self { inner })
    }

    pub fn config(&self) -> &ShadowConfig {
        &self.inner.config
    }

    /// Hot-path non-blocking enqueue. Never awaits disk or network I/O.
    /// If the ring buffer is full, evicts the oldest record, increments
    /// `dropped`, and returns `false`.
    pub fn try_record(&self, record: ShadowRecord) -> bool {
        let mut ring = self.inner.ring.lock().unwrap_or_else(|e| e.into_inner());
        let mut evicted = false;
        if ring.len() >= self.inner.config.ring_capacity {
            ring.pop_front();
            self.inner.dropped.fetch_add(1, Ordering::Relaxed);
            evicted = true;
        }
        ring.push_back(record);
        let len = ring.len();
        self.inner.recorded.fetch_add(1, Ordering::Relaxed);
        self.inner.buffered.store(len as u64, Ordering::Relaxed);
        drop(ring);
        if len >= self.inner.config.max_batch_rows {
            self.inner.wake.notify_one();
        }
        !evicted
    }

    /// Wake the background flusher immediately without blocking the caller.
    pub fn trigger_flush(&self) {
        self.inner.wake.notify_one();
    }

    /// Signal graceful shutdown and wait up to `timeout` for the background
    /// flusher to drain. If the sink is stalled, aborts cleanly so shutdown
    /// never hangs and accounts any un-flushed records in `dropped`.
    pub async fn shutdown_with_timeout(&self, timeout: Duration) {
        self.inner.closed.store(true, Ordering::Release);
        self.inner.wake.notify_one();
        let handle = self.inner.task.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(mut handle) = handle
            && tokio::time::timeout(timeout, &mut handle).await.is_err()
        {
            handle.abort();
            let _ = handle.await;
            let in_flight = self.inner.in_flight.swap(0, Ordering::AcqRel);
            let remaining = {
                let mut ring = self.inner.ring.lock().unwrap_or_else(|e| e.into_inner());
                let n = ring.len() as u64;
                ring.clear();
                self.inner.buffered.store(0, Ordering::Relaxed);
                n
            };
            self.inner.dropped.fetch_add(in_flight + remaining, Ordering::Relaxed);
        }
    }

    /// Signal graceful shutdown with a bounded 2-second drain timeout so a
    /// stalled storage sink can never hang process shutdown.
    pub async fn shutdown(&self) {
        self.shutdown_with_timeout(Duration::from_secs(2)).await;
    }

    pub fn stats(&self) -> ShadowStats {
        ShadowStats {
            target_table: self.inner.config.target_table.clone(),
            recorded: self.inner.recorded.load(Ordering::Relaxed),
            buffered: self.inner.buffered.load(Ordering::Relaxed),
            in_flight: self.inner.in_flight.load(Ordering::Relaxed),
            flushed: self.inner.flushed.load(Ordering::Relaxed),
            dropped: self.inner.dropped.load(Ordering::Relaxed),
        }
    }
}

async fn flush_loop(inner: Arc<ShadowInner>, flusher: ShadowFlushFn) {
    let interval = Duration::from_millis(inner.config.flush_interval_ms.max(1));
    loop {
        let batch = inner.take_batch();
        if !batch.is_empty() {
            let count = batch.len() as u64;
            inner.in_flight.fetch_add(count, Ordering::Relaxed);
            match flusher(batch).await {
                Ok(written) => {
                    let written = (written as u64).min(count);
                    inner.flushed.fetch_add(written, Ordering::Relaxed);
                    if written < count {
                        inner.dropped.fetch_add(count - written, Ordering::Relaxed);
                    }
                }
                Err(_) => {
                    inner.dropped.fetch_add(count, Ordering::Relaxed);
                }
            }
            inner.in_flight.fetch_sub(count, Ordering::Relaxed);
            continue;
        }
        if inner.closed.load(Ordering::Acquire) {
            break;
        }
        let _ = tokio::time::timeout(interval, inner.wake.notified()).await;
    }
}
