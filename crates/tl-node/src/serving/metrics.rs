//! Lock-free atomic worker counters and bounded drop-oldest ring buffer of
//! batched per-iteration `LoopMetricPoint` summaries for Prometheus/OTLP export.
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use tl_core::Map;
use tl_run::RunId;

/// Default maximum number of buffered loop-metric points per node collector.
pub const DEFAULT_METRIC_RING_CAPACITY: usize = 4096;

/// Batched per-iteration or per-batch numeric summary emitted by a worker/node.
/// Wire-identical to `tl_api::LoopMetricPoint` without adding a `tl-api` edge.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoopMetricPoint {
    pub project: String,
    pub branch: String,
    pub run_id: RunId,
    pub op: String,
    pub iteration: u32,
    pub timestamp_ms: u64,
    pub metrics: Map<String, f64>,
}

/// Point-in-time readout of lock-free node/worker runtime counters.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeMetricSnapshot {
    pub calls_total: u64,
    pub call_errors: u64,
    pub bytes_transferred: u64,
    pub active_leases: u64,
    pub upload_queue_depth: u64,
    pub warm_workers: u64,
    pub loop_points_emitted: u64,
    pub loop_points_buffered: u64,
    pub loop_points_dropped: u64,
}

struct Inner {
    capacity: usize,
    ring: Mutex<VecDeque<LoopMetricPoint>>,
    calls_total: AtomicU64,
    call_errors: AtomicU64,
    bytes_transferred: AtomicU64,
    active_leases: AtomicU64,
    upload_queue_depth: AtomicU64,
    warm_workers: AtomicU64,
    loop_points_emitted: AtomicU64,
    loop_points_buffered: AtomicU64,
    loop_points_dropped: AtomicU64,
}

/// Lock-free atomic node counters + bounded ring buffer of `LoopMetricPoint`s.
/// Never performs per-row coordinator RPCs or blocks computation on collector lag.
#[derive(Clone)]
pub struct MetricCollector {
    inner: Arc<Inner>,
}

impl Default for MetricCollector {
    fn default() -> Self {
        Self::new(DEFAULT_METRIC_RING_CAPACITY)
    }
}

impl MetricCollector {
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            inner: Arc::new(Inner {
                capacity: cap,
                ring: Mutex::new(VecDeque::with_capacity(cap.min(256))),
                calls_total: AtomicU64::new(0),
                call_errors: AtomicU64::new(0),
                bytes_transferred: AtomicU64::new(0),
                active_leases: AtomicU64::new(0),
                upload_queue_depth: AtomicU64::new(0),
                warm_workers: AtomicU64::new(0),
                loop_points_emitted: AtomicU64::new(0),
                loop_points_buffered: AtomicU64::new(0),
                loop_points_dropped: AtomicU64::new(0),
            }),
        }
    }

    pub fn capacity(&self) -> usize {
        self.inner.capacity
    }

    /// Hot-path atomic counter updates: zero allocations, zero locks.
    pub fn record_calls(&self, count: u64) {
        self.inner.calls_total.fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_call_errors(&self, count: u64) {
        self.inner.call_errors.fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_bytes_transferred(&self, bytes: u64) {
        self.inner.bytes_transferred.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn set_active_leases(&self, count: u64) {
        self.inner.active_leases.store(count, Ordering::Relaxed);
    }

    pub fn set_upload_queue_depth(&self, depth: u64) {
        self.inner.upload_queue_depth.store(depth, Ordering::Relaxed);
    }

    pub fn set_warm_workers(&self, count: u64) {
        self.inner.warm_workers.store(count, Ordering::Relaxed);
    }

    /// Push one per-iteration/per-batch metric point into the bounded ring buffer.
    /// Uses drop-oldest backpressure when full and returns `false` if an older
    /// point had to be evicted.
    pub fn record_loop_point(&self, point: LoopMetricPoint) -> bool {
        let mut ring = self.inner.ring.lock().unwrap_or_else(|e| e.into_inner());
        let mut evicted = false;
        if ring.len() >= self.inner.capacity {
            ring.pop_front();
            self.inner.loop_points_dropped.fetch_add(1, Ordering::Relaxed);
            evicted = true;
        }
        ring.push_back(point);
        self.inner.loop_points_emitted.fetch_add(1, Ordering::Relaxed);
        self.inner.loop_points_buffered.store(ring.len() as u64, Ordering::Relaxed);
        !evicted
    }

    /// Push a batch of metric points in a single lock acquisition. Returns the
    /// number of oldest points dropped due to ring capacity.
    pub fn record_loop_batch(&self, points: impl IntoIterator<Item = LoopMetricPoint>) -> u64 {
        let mut ring = self.inner.ring.lock().unwrap_or_else(|e| e.into_inner());
        let mut dropped = 0u64;
        let mut emitted = 0u64;
        for point in points {
            if ring.len() >= self.inner.capacity {
                ring.pop_front();
                dropped += 1;
            }
            ring.push_back(point);
            emitted += 1;
        }
        if emitted > 0 {
            self.inner.loop_points_emitted.fetch_add(emitted, Ordering::Relaxed);
        }
        if dropped > 0 {
            self.inner.loop_points_dropped.fetch_add(dropped, Ordering::Relaxed);
        }
        self.inner.loop_points_buffered.store(ring.len() as u64, Ordering::Relaxed);
        dropped
    }

    /// Non-destructive snapshot of currently buffered loop metrics.
    pub fn snapshot_loop_metrics(&self) -> Vec<LoopMetricPoint> {
        let ring = self.inner.ring.lock().unwrap_or_else(|e| e.into_inner());
        ring.iter().cloned().collect()
    }

    /// Drain up to `max` oldest loop-metric points for asynchronous OTLP export.
    pub fn drain_loop_metrics(&self, max: usize) -> Vec<LoopMetricPoint> {
        if max == 0 {
            return Vec::new();
        }
        let mut ring = self.inner.ring.lock().unwrap_or_else(|e| e.into_inner());
        let n = ring.len().min(max);
        let drained: Vec<_> = ring.drain(..n).collect();
        self.inner.loop_points_buffered.store(ring.len() as u64, Ordering::Relaxed);
        drained
    }

    /// Read lock-free runtime counters for Prometheus `/metrics` scrape.
    pub fn counters(&self) -> NodeMetricSnapshot {
        NodeMetricSnapshot {
            calls_total: self.inner.calls_total.load(Ordering::Relaxed),
            call_errors: self.inner.call_errors.load(Ordering::Relaxed),
            bytes_transferred: self.inner.bytes_transferred.load(Ordering::Relaxed),
            active_leases: self.inner.active_leases.load(Ordering::Relaxed),
            upload_queue_depth: self.inner.upload_queue_depth.load(Ordering::Relaxed),
            warm_workers: self.inner.warm_workers.load(Ordering::Relaxed),
            loop_points_emitted: self.inner.loop_points_emitted.load(Ordering::Relaxed),
            loop_points_buffered: self.inner.loop_points_buffered.load(Ordering::Relaxed),
            loop_points_dropped: self.inner.loop_points_dropped.load(Ordering::Relaxed),
        }
    }
}
