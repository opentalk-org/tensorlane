//! Counters of this worker, and a bounded ring of per-iteration loop metrics that drops its oldest points.
//! Counting takes no lock.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tl_core::{Map, Result, runtime};
use tl_graph::OpNode;
use tl_run::RunId;
use tl_types::UnitUsage;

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

/// The hint with a [`LoopStep`] in JSON, which the owner of a run gives the stage that ends an iteration.
const LOOP_HINT: &str = "tl.loop";

/// Which iteration a stage ends, and what the owner of the run measured of it.
#[derive(Deserialize)]
struct LoopStep {
    project: String,
    branch: String,
    op: String,
    iteration: u32,
    metrics: Map<String, f64>,
}

impl LoopMetricPoint {
    /// The point of the iteration that `op` ends, if it ends one that its owner named. `more` is what the stage
    /// itself measured.
    pub(crate) fn of_stage(op: &OpNode, run_id: &str, more: Map<String, f64>) -> Result<Option<Self>> {
        let Some(step) = op.loop_stage().and_then(|_| op.hints.get(LOOP_HINT)) else { return Ok(None) };
        let LoopStep { project, branch, op, iteration, mut metrics } =
            serde_json::from_str(step).map_err(runtime)?;
        metrics.extend(more);
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?;
        let timestamp_ms = u64::try_from(now.as_millis()).map_err(runtime)?;
        let run_id = run_id.to_owned();
        Ok(Some(Self { project, branch, run_id, op, iteration, timestamp_ms, metrics }))
    }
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

/// What one unit took so far. A peak of zero was never measured.
#[derive(Default)]
struct Usage {
    bytes_in: AtomicU64,
    bytes_out: AtomicU64,
    blob_us: AtomicU64,
    transfer_us: AtomicU64,
    peak_ram_bytes: AtomicU64,
    peak_vram_bytes: AtomicU64,
}

/// Collects the metrics of one worker. Clones share them.
#[derive(Clone)]
pub struct MetricCollector {
    shared: Arc<Inner>,
    /// Counts the same for one unit, if this belongs to one.
    unit: Option<Arc<Usage>>,
}

impl Default for MetricCollector {
    fn default() -> Self {
        Self::new(DEFAULT_METRIC_RING_CAPACITY)
    }
}

fn add(counter: &AtomicU64, count: u64) {
    counter.fetch_add(count, Ordering::Relaxed);
}

pub(crate) fn micros(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_micros()).unwrap_or(u64::MAX)
}

impl MetricCollector {
    /// Keep up to `capacity` loop points, and at least one.
    pub fn new(capacity: usize) -> Self {
        let (counters, ring) = (Counters::default(), Mutex::default());
        Self { shared: Arc::new(Inner { counters, capacity: capacity.max(1), ring }), unit: None }
    }

    /// The same collector, which from now on also tells what a new unit took.
    pub(crate) fn of_unit(&self) -> Self {
        Self { shared: self.shared.clone(), unit: Some(Arc::default()) }
    }

    fn count(&self, of: impl Fn(&Usage) -> &AtomicU64, count: u64) {
        self.unit.iter().for_each(|unit| add(of(unit), count));
    }

    /// Everything that was counted for the unit. Its times and reused rows are only known to who runs it.
    pub(crate) fn usage(&self) -> UnitUsage {
        let Some(unit) = &self.unit else { return UnitUsage::default() };
        let read = |counter: &AtomicU64| Some(counter.load(Ordering::Relaxed));
        UnitUsage {
            blob_us: read(&unit.blob_us),
            transfer_us: read(&unit.transfer_us),
            bytes_in: read(&unit.bytes_in),
            bytes_out: read(&unit.bytes_out),
            peak_ram_bytes: read(&unit.peak_ram_bytes).filter(|bytes| *bytes > 0),
            peak_vram_bytes: read(&unit.peak_vram_bytes).filter(|bytes| *bytes > 0),
            ..UnitUsage::default()
        }
    }

    /// Count how long some rows take to move.
    pub(crate) async fn transfer<T>(&self, work: impl Future<Output = T>) -> T {
        let started = Instant::now();
        let done = work.await;
        self.count(|unit| &unit.transfer_us, micros(started));
        done
    }

    /// Count how long the content of blobs takes to move.
    pub(crate) async fn blob<T>(&self, work: impl Future<Output = T>) -> T {
        let started = Instant::now();
        let done = work.await;
        self.count(|unit| &unit.blob_us, micros(started));
        done
    }

    /// Note what one worker process holds.
    pub(crate) fn record_peak_ram(&self, bytes: u64) {
        if let Some(unit) = &self.unit {
            unit.peak_ram_bytes.fetch_max(bytes, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_peak_vram(&self, bytes: u64) {
        if let Some(unit) = &self.unit {
            unit.peak_vram_bytes.fetch_max(bytes, Ordering::Relaxed);
        }
    }

    /// Count a unit as active until the guard drops. It fails unless `complete` is called.
    pub fn start_unit(&self) -> UnitMetric {
        self.shared.counters.active_units.fetch_add(1, Ordering::Relaxed);
        UnitMetric { collector: self.clone(), completed: false }
    }

    pub fn record_call(&self, failed: bool) {
        add(&self.shared.counters.calls, 1);
        add(&self.shared.counters.call_errors, u64::from(failed));
    }

    pub fn record_fused_batch(&self) {
        add(&self.shared.counters.fused_batches, 1);
    }

    pub fn record_bytes_in(&self, bytes: u64) {
        add(&self.shared.counters.bytes_in, bytes);
        self.count(|unit| &unit.bytes_in, bytes);
    }

    pub fn record_bytes_out(&self, bytes: u64) {
        add(&self.shared.counters.bytes_out, bytes);
        self.count(|unit| &unit.bytes_out, bytes);
    }

    pub fn record_tee_spill(&self, bytes: u64) {
        add(&self.shared.counters.tee_spilled_bytes, bytes);
    }

    fn ring(&self) -> MutexGuard<'_, VecDeque<LoopMetricPoint>> {
        self.shared.ring.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Append points and return how many older ones had to go. Never waits for a collector that lags.
    pub fn record_loop_points(&self, points: impl IntoIterator<Item = LoopMetricPoint>) -> u64 {
        let (mut emitted, mut dropped) = (0, 0);
        let mut ring = self.ring();
        for point in points {
            if ring.len() >= self.shared.capacity {
                ring.pop_front();
                dropped += 1;
            }
            ring.push_back(point);
            emitted += 1;
        }
        drop(ring);
        add(&self.shared.counters.loop_points_emitted, emitted);
        add(&self.shared.counters.loop_points_dropped, dropped);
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
        let counters = &self.shared.counters;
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
        let counters = &self.collector.shared.counters;
        counters.active_units.fetch_sub(1, Ordering::Relaxed);
        add(if self.completed { &counters.completed_units } else { &counters.failed_units }, 1);
    }
}
