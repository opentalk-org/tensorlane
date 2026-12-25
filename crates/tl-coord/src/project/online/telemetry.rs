//! Runtime atomic telemetry counters, bounded ring buffer of live
//! `LoopMetricPoint` summaries, and asynchronous drop-oldest shadow-logger.
use std::{
    collections::VecDeque,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tl_api::{Health, LoopMetricPoint, OnlineServiceStats, ShadowLogConfig, TelemetryReport};
use tl_core::{Result, invalid, runtime};
use tokio::{sync::Notify, task::JoinHandle};

/// Default bounded capacity for buffered in-flight `LoopMetricPoint`s.
pub const DEFAULT_LOOP_METRICS_CAPACITY: usize = 4096;

/// One captured online call row buffered for asynchronous `external` table flush.
#[derive(Clone, Debug)]
pub struct ShadowRow {
    pub request_id: String,
    pub timestamp_ms: u64,
    pub actor_rev: String,
    pub inputs: serde_json::Value,
    pub outputs: serde_json::Value,
    pub latency_ms: f64,
    pub error: Option<String>,
}

pub type ShadowFlushFn =
    Arc<dyn Fn(Vec<ShadowRow>) -> Pin<Box<dyn Future<Output = Result<usize>> + Send>> + Send + Sync>;

struct ShadowCore {
    cfg: ShadowLogConfig,
    ring: Mutex<VecDeque<ShadowRow>>,
    wake: Notify,
    closed: AtomicBool,
    buffered: AtomicU64,
    in_flight: AtomicU64,
    flushed: AtomicU64,
    dropped: AtomicU64,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl ShadowCore {
    fn take_batch(&self) -> Vec<ShadowRow> {
        let mut ring = self.ring.lock().unwrap_or_else(|e| e.into_inner());
        let n = ring.len().min(self.cfg.max_batch_rows);
        if n == 0 {
            return Vec::new();
        }
        let batch: Vec<_> = ring.drain(..n).collect();
        self.buffered.store(ring.len() as u64, Ordering::Relaxed);
        batch
    }
}

impl Drop for ShadowCore {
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

#[derive(Clone)]
pub(super) struct CoordShadowLogger {
    core: Arc<ShadowCore>,
}

impl CoordShadowLogger {
    pub(super) fn start(cfg: ShadowLogConfig, flusher: ShadowFlushFn) -> Result<Self> {
        if cfg.target_table.trim().is_empty() {
            return Err(invalid("shadow_log target_table must not be empty"));
        }
        if !tl_lang::valid_reference(&cfg.branch) || cfg.branch.starts_with("failed/") {
            return Err(invalid("shadow_log branch must be a valid data branch"));
        }
        if cfg.flush_interval_ms == 0 || cfg.max_batch_rows == 0 || cfg.ring_capacity == 0 {
            return Err(invalid(
                "shadow_log flush_interval_ms, max_batch_rows, and ring_capacity must be > 0",
            ));
        }
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|_| runtime("shadow-logging requires an active Tokio runtime"))?;
        let prealloc = cfg.ring_capacity.min(256);
        let core = Arc::new(ShadowCore {
            cfg,
            ring: Mutex::new(VecDeque::with_capacity(prealloc)),
            wake: Notify::new(),
            closed: AtomicBool::new(false),
            buffered: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
            flushed: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            task: Mutex::new(None),
        });
        let worker = Arc::clone(&core);
        let task = handle.spawn(async move {
            let interval = Duration::from_millis(worker.cfg.flush_interval_ms.max(1));
            loop {
                let batch = worker.take_batch();
                if !batch.is_empty() {
                    let count = batch.len() as u64;
                    worker.in_flight.fetch_add(count, Ordering::Relaxed);
                    match flusher(batch).await {
                        Ok(written) => {
                            let written = (written as u64).min(count);
                            worker.flushed.fetch_add(written, Ordering::Relaxed);
                            if written < count {
                                worker.dropped.fetch_add(count - written, Ordering::Relaxed);
                            }
                        }
                        Err(_) => {
                            worker.dropped.fetch_add(count, Ordering::Relaxed);
                        }
                    }
                    worker.in_flight.fetch_sub(count, Ordering::Relaxed);
                    continue;
                }
                if worker.closed.load(Ordering::Acquire) {
                    break;
                }
                let _ = tokio::time::timeout(interval, worker.wake.notified()).await;
            }
        });
        *core.task.lock().unwrap_or_else(|e| e.into_inner()) = Some(task);
        Ok(Self { core })
    }

    pub(super) fn try_record(&self, row: ShadowRow) {
        let mut ring = self.core.ring.lock().unwrap_or_else(|e| e.into_inner());
        if ring.len() >= self.core.cfg.ring_capacity {
            ring.pop_front();
            self.core.dropped.fetch_add(1, Ordering::Relaxed);
        }
        ring.push_back(row);
        let len = ring.len();
        self.core.buffered.store(len as u64, Ordering::Relaxed);
        drop(ring);
        if len >= self.core.cfg.max_batch_rows {
            self.core.wake.notify_one();
        }
    }

    pub(super) async fn shutdown_with_timeout(&self, timeout: Duration) {
        self.core.closed.store(true, Ordering::Release);
        self.core.wake.notify_one();
        let handle = self.core.task.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(mut handle) = handle
            && tokio::time::timeout(timeout, &mut handle).await.is_err()
        {
            handle.abort();
            let _ = handle.await;
            let in_flight = self.core.in_flight.swap(0, Ordering::AcqRel);
            let remaining = {
                let mut ring = self.core.ring.lock().unwrap_or_else(|e| e.into_inner());
                let n = ring.len() as u64;
                ring.clear();
                self.core.buffered.store(0, Ordering::Relaxed);
                n
            };
            self.core.dropped.fetch_add(in_flight + remaining, Ordering::Relaxed);
        }
    }

    pub(super) fn stats(&self) -> (String, u64, u64, u64) {
        (
            self.core.cfg.target_table.clone(),
            self.core.buffered.load(Ordering::Relaxed),
            self.core.flushed.load(Ordering::Relaxed),
            self.core.dropped.load(Ordering::Relaxed),
        )
    }
}

struct Inner {
    capacity: usize,
    total_commits: AtomicU64,
    last_commit_epoch_s: AtomicU64,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
    gc_reclaimed_bytes: AtomicU64,
    pending_uploads: AtomicU64,
    dropped_loop_metrics: AtomicU64,
    loop_metrics: Mutex<VecDeque<LoopMetricPoint>>,
}

#[derive(Clone)]
pub(in crate::project) struct TelemetryState {
    inner: Arc<Inner>,
}

impl Default for TelemetryState {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_LOOP_METRICS_CAPACITY)
    }
}

impl TelemetryState {
    pub(super) fn with_capacity(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            inner: Arc::new(Inner {
                capacity: cap,
                total_commits: AtomicU64::new(0),
                last_commit_epoch_s: AtomicU64::new(0),
                cache_hits: AtomicU64::new(0),
                cache_misses: AtomicU64::new(0),
                gc_reclaimed_bytes: AtomicU64::new(0),
                pending_uploads: AtomicU64::new(0),
                dropped_loop_metrics: AtomicU64::new(0),
                loop_metrics: Mutex::new(VecDeque::with_capacity(cap.min(256))),
            }),
        }
    }

    pub(super) fn record_loop_metrics(&self, point: LoopMetricPoint) {
        let mut ring = self.inner.loop_metrics.lock().unwrap_or_else(|e| e.into_inner());
        if ring.len() >= self.inner.capacity {
            ring.pop_front();
            self.inner.dropped_loop_metrics.fetch_add(1, Ordering::Relaxed);
        }
        ring.push_back(point);
    }

    pub(super) fn recent_loop_metrics(&self) -> Vec<LoopMetricPoint> {
        self.inner.loop_metrics.lock().unwrap_or_else(|e| e.into_inner()).iter().cloned().collect()
    }

    pub(in crate::project) fn record_commit(&self, count: u64) {
        if count > 0 {
            self.inner.total_commits.fetch_add(count, Ordering::Relaxed);
            self.inner.last_commit_epoch_s.store(now_s(), Ordering::Relaxed);
        }
    }

    pub(in crate::project) fn record_cache_lookup(&self, hits: u64, misses: u64) {
        if hits > 0 {
            self.inner.cache_hits.fetch_add(hits, Ordering::Relaxed);
        }
        if misses > 0 {
            self.inner.cache_misses.fetch_add(misses, Ordering::Relaxed);
        }
    }

    pub(in crate::project) fn record_gc_reclaimed(&self, bytes: u64) {
        if bytes > 0 {
            self.inner.gc_reclaimed_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    pub(super) fn set_pending_uploads(&self, count: u64) {
        self.inner.pending_uploads.store(count, Ordering::Relaxed);
    }

    pub(super) fn record_event(&self, event: &str, value: u64) -> Result<()> {
        match event {
            "commit" | "commits" => self.record_commit(value),
            "cache_hit" | "cache_hits" => self.record_cache_lookup(value, 0),
            "cache_miss" | "cache_misses" => self.record_cache_lookup(0, value),
            "gc_reclaimed_bytes" | "gc_reclaimed" => self.record_gc_reclaimed(value),
            "pending_uploads" => self.set_pending_uploads(value),
            _ => return Err(invalid(format!("unknown telemetry event '{event}'"))),
        }
        Ok(())
    }

    pub(super) fn report(
        &self,
        health: Health,
        store_latest_commit_s: Option<u64>,
        node_pending_uploads: u64,
        services: Vec<OnlineServiceStats>,
    ) -> TelemetryReport {
        let recorded_commits = self.inner.total_commits.load(Ordering::Relaxed);
        let recorded_last = self.inner.last_commit_epoch_s.load(Ordering::Relaxed);
        let latest_s = recorded_last.max(store_latest_commit_s.unwrap_or(0));
        let total_commits =
            if store_latest_commit_s.is_some() { recorded_commits.max(1) } else { recorded_commits };
        let last_commit_age_s = if latest_s == 0 { 0 } else { now_s().saturating_sub(latest_s) };
        let pending_uploads =
            self.inner.pending_uploads.load(Ordering::Relaxed).saturating_add(node_pending_uploads);
        TelemetryReport {
            store: health.store,
            owner_term: health.owner_term,
            active_runs: health.active_runs,
            active_queries: health.active_queries,
            total_commits,
            last_commit_age_s,
            cache_hits: self.inner.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.inner.cache_misses.load(Ordering::Relaxed),
            gc_reclaimed_bytes: self.inner.gc_reclaimed_bytes.load(Ordering::Relaxed),
            pending_uploads,
            services,
            recent_loop_metrics: self.recent_loop_metrics(),
        }
    }
}

fn now_s() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}
