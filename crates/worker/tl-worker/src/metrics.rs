//! Counters of this worker, and a bounded ring of per-iteration loop metrics that drops its oldest points.
//! Counting takes no lock.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde::{Deserialize, Serialize};
use tl_core::Map;
use tl_run::RunId;

/// Loop points that a collector keeps by default.
pub const DEFAULT_METRIC_RING_CAPACITY: usize = 4096;

/// Numeric summary of one iteration or batch, in the wire form of `tl_api::LoopMetricPoint`.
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

/// Runtime telemetry counters exposed for Prometheus/OTLP and `tl status`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WorkerMetrics {
    pub active_units: u32,
    pub completed_units: u64,
    pub failed_units: u64,
    /// Micro-batches handed from one fused stage to the next in RAM.
    pub fused_batches: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub tee_spilled_bytes: u64,
    /// Physical calls of operators, and those that failed.
    pub calls: u64,
    pub call_errors: u64,
    pub loop_points_emitted: u64,
    pub loop_points_buffered: u64,
    pub loop_points_dropped: u64,
}

#[derive(Default)]
struct Counters {
    active_units: AtomicU32,
    completed_units: AtomicU64,
    failed_units: AtomicU64,
    fused_batches: AtomicU64,
    bytes_in: AtomicU64,
    bytes_out: AtomicU64,
    tee_spilled_bytes: AtomicU64,
    calls: AtomicU64,
    call_errors: AtomicU64,
    loop_points_emitted: AtomicU64,
    loop_points_dropped: AtomicU64,
}

struct Inner {
    counters: Counters,
    capacity: usize,
    ring: Mutex<VecDeque<LoopMetricPoint>>,
}

/// Collects the metrics of one worker. Clones share them.
#[derive(Clone)]
pub struct MetricCollector(Arc<Inner>);

impl Default for MetricCollector {
    fn default() -> Self {
        Self::new(DEFAULT_METRIC_RING_CAPACITY)
    }
}

fn add(counter: &AtomicU64, count: u64) {
    counter.fetch_add(count, Ordering::Relaxed);
}

impl MetricCollector {
    /// Keep up to `capacity` loop points, and at least one.
    pub fn new(capacity: usize) -> Self {
        let (counters, ring) = (Counters::default(), Mutex::default());
        Self(Arc::new(Inner { counters, capacity: capacity.max(1), ring }))
    }

    /// Count a unit as active until the guard drops. It fails unless `complete` is called.
    pub fn start_unit(&self) -> UnitMetric {
        self.0.counters.active_units.fetch_add(1, Ordering::Relaxed);
        UnitMetric { collector: self.clone(), completed: false }
    }

    pub fn record_call(&self, failed: bool) {
        add(&self.0.counters.calls, 1);
        add(&self.0.counters.call_errors, u64::from(failed));
    }

    pub fn record_fused_batch(&self) {
        add(&self.0.counters.fused_batches, 1);
    }

    pub fn record_bytes_in(&self, bytes: u64) {
        add(&self.0.counters.bytes_in, bytes);
    }

    pub fn record_bytes_out(&self, bytes: u64) {
        add(&self.0.counters.bytes_out, bytes);
    }

    pub fn record_tee_spill(&self, bytes: u64) {
        add(&self.0.counters.tee_spilled_bytes, bytes);
    }

    fn ring(&self) -> MutexGuard<'_, VecDeque<LoopMetricPoint>> {
        self.0.ring.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Append points and return how many older ones had to go. Never waits for a collector that lags.
    pub fn record_loop_points(&self, points: impl IntoIterator<Item = LoopMetricPoint>) -> u64 {
        let (mut emitted, mut dropped) = (0, 0);
        let mut ring = self.ring();
        for point in points {
            if ring.len() >= self.0.capacity {
                ring.pop_front();
                dropped += 1;
            }
            ring.push_back(point);
            emitted += 1;
        }
        drop(ring);
        add(&self.0.counters.loop_points_emitted, emitted);
        add(&self.0.counters.loop_points_dropped, dropped);
        dropped
    }

    /// Take up to `max` of the oldest points, for export.
    pub fn drain_loop_points(&self, max: usize) -> Vec<LoopMetricPoint> {
        let mut ring = self.ring();
        let count = ring.len().min(max);
        ring.drain(..count).collect()
    }

    /// Up to `max` of the newest points, which stay for the next one who asks.
    pub fn recent_loop_points(&self, max: usize) -> Vec<LoopMetricPoint> {
        let ring = self.ring();
        ring.iter().skip(ring.len().saturating_sub(max)).cloned().collect()
    }

    pub fn snapshot(&self) -> WorkerMetrics {
        let counters = &self.0.counters;
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        WorkerMetrics {
            active_units: counters.active_units.load(Ordering::Relaxed),
            completed_units: read(&counters.completed_units),
            failed_units: read(&counters.failed_units),
            fused_batches: read(&counters.fused_batches),
            bytes_in: read(&counters.bytes_in),
            bytes_out: read(&counters.bytes_out),
            tee_spilled_bytes: read(&counters.tee_spilled_bytes),
            calls: read(&counters.calls),
            call_errors: read(&counters.call_errors),
            loop_points_emitted: read(&counters.loop_points_emitted),
            loop_points_buffered: self.ring().len() as u64,
            loop_points_dropped: read(&counters.loop_points_dropped),
        }
    }
}

/// One active unit.
pub struct UnitMetric {
    collector: MetricCollector,
    completed: bool,
}

impl UnitMetric {
    pub fn complete(mut self) {
        self.completed = true;
    }
}

impl Drop for UnitMetric {
    fn drop(&mut self) {
        let counters = &self.collector.0.counters;
        counters.active_units.fetch_sub(1, Ordering::Relaxed);
        add(if self.completed { &counters.completed_units } else { &counters.failed_units }, 1);
    }
}
