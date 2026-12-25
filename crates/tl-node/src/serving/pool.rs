//! Persistent online serving worker pool with strict serving-vs-training label
//! isolation, bounded queue admission (`<= 64` in-flight, `<= 64 MiB` retained
//! args), sliding-window QPS rate limiting, and low-overhead p50/p99 tracking.
use super::shadow::{ShadowLogger, ShadowRecord};
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tl_core::{Error, Map, Result, Set, invalid, runtime};

/// Default node placement label for online serving pools.
pub const DEFAULT_POOL_LABEL: &str = "serving";
/// Hard per-service concurrency cap matching Tensorlane's actor queue bound.
pub const MAX_IN_FLIGHT_CAP: u32 = 64;
/// Hard per-service retained argument byte cap (64 MiB).
pub const MAX_RETAINED_BYTES: u64 = 64 << 20;
const LATENCY_WINDOW: usize = 1024;
const QPS_WINDOW: Duration = Duration::from_secs(1);

/// Configuration for one registered online actor/op service in a `ServingPool`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceSpec {
    pub name: String,
    pub pool_label: String,
    pub replicas: u32,
    pub max_qps: u32,
    pub max_in_flight: u32,
    pub max_retained_bytes: u64,
}

impl ServiceSpec {
    pub fn new(name: impl Into<String>, replicas: u32, max_qps: u32, max_in_flight: u32) -> Self {
        Self {
            name: name.into(),
            pool_label: DEFAULT_POOL_LABEL.into(),
            replicas,
            max_qps,
            max_in_flight,
            max_retained_bytes: MAX_RETAINED_BYTES,
        }
    }
}

/// Live stats snapshot for a service managed by `ServingPool`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ServiceSnapshot {
    pub name: String,
    pub pool_label: String,
    pub replicas: u32,
    pub draining: bool,
    pub active_sessions: u32,
    pub in_flight: u32,
    pub retained_bytes: u64,
    pub total_calls: u64,
    pub qps: f64,
    pub p50_ms: f64,
    pub p99_ms: f64,
    pub shadow_target: Option<String>,
    pub shadow_buffered: u64,
    pub shadow_flushed: u64,
    pub shadow_dropped: u64,
}

/// Reject labels reserved for offline batch/training pools.
pub fn is_forbidden_serving_label(label: &str) -> bool {
    label
        .split(['-', '_', ':', '/', '.', ',', '@'])
        .any(|tok| matches!(tok.to_ascii_lowercase().as_str(), "training" | "batch"))
}

struct QpsLimiter {
    limit: u32,
    stamps: VecDeque<Instant>,
}

impl QpsLimiter {
    fn new(limit: u32) -> Self {
        Self { limit, stamps: VecDeque::with_capacity((limit as usize).min(1024)) }
    }

    fn evict(&mut self, now: Instant) {
        let cutoff = now.checked_sub(QPS_WINDOW);
        while self.stamps.front().is_some_and(|&front| cutoff.is_some_and(|c| front <= c)) {
            self.stamps.pop_front();
        }
    }

    fn try_acquire(&mut self, now: Instant) -> bool {
        self.evict(now);
        if self.stamps.len() >= self.limit as usize {
            return false;
        }
        self.stamps.push_back(now);
        true
    }

    fn current_qps(&mut self, now: Instant) -> f64 {
        self.evict(now);
        self.stamps.len() as f64
    }
}

struct LatencyRing {
    samples: Vec<f64>,
    pos: usize,
}

impl LatencyRing {
    fn new() -> Self {
        Self { samples: Vec::with_capacity(LATENCY_WINDOW), pos: 0 }
    }

    fn record(&mut self, ms: f64) {
        if self.samples.len() < LATENCY_WINDOW {
            self.samples.push(ms);
        } else {
            self.samples[self.pos] = ms;
            self.pos = (self.pos + 1) % LATENCY_WINDOW;
        }
    }

    fn percentiles(&self) -> (f64, f64) {
        if self.samples.is_empty() {
            return (0.0, 0.0);
        }
        let mut sorted = self.samples.clone();
        sorted.sort_by(f64::total_cmp);
        let p = |pct: f64| {
            let idx = ((sorted.len() as f64 * pct).ceil() as usize).saturating_sub(1);
            sorted[idx.min(sorted.len() - 1)]
        };
        (p(0.50), p(0.99))
    }
}

struct ServiceEntry {
    name: String,
    pool_label: String,
    max_in_flight: u32,
    max_retained_bytes: u64,
    replicas: AtomicU32,
    draining: AtomicBool,
    active_sessions: AtomicU32,
    in_flight: AtomicU32,
    retained_bytes: AtomicU64,
    total_calls: AtomicU64,
    qps: Mutex<QpsLimiter>,
    latency: Mutex<LatencyRing>,
    shadow: Option<ShadowLogger>,
}

impl ServiceEntry {
    fn snapshot(&self) -> ServiceSnapshot {
        let qps = self.qps.lock().unwrap_or_else(|e| e.into_inner()).current_qps(Instant::now());
        let (p50_ms, p99_ms) = self.latency.lock().unwrap_or_else(|e| e.into_inner()).percentiles();
        let (shadow_target, shadow_buffered, shadow_flushed, shadow_dropped) = match &self.shadow {
            Some(s) => {
                let st = s.stats();
                (Some(st.target_table), st.buffered, st.flushed, st.dropped)
            }
            None => (None, 0, 0, 0),
        };
        ServiceSnapshot {
            name: self.name.clone(),
            pool_label: self.pool_label.clone(),
            replicas: self.replicas.load(Ordering::Acquire),
            draining: self.draining.load(Ordering::Acquire),
            active_sessions: self.active_sessions.load(Ordering::Acquire),
            in_flight: self.in_flight.load(Ordering::Acquire),
            retained_bytes: self.retained_bytes.load(Ordering::Acquire),
            total_calls: self.total_calls.load(Ordering::Relaxed),
            qps,
            p50_ms,
            p99_ms,
            shadow_target,
            shadow_buffered,
            shadow_flushed,
            shadow_dropped,
        }
    }

    fn complete(&self, payload_bytes: u64, started: Instant, record: Option<ShadowRecord>) {
        if let Some(shadow) = &self.shadow {
            let record = match record {
                Some(mut r) => {
                    if r.latency_ms <= 0.0 {
                        r.latency_ms = started.elapsed().as_secs_f64() * 1000.0;
                    }
                    r
                }
                None => ShadowRecord {
                    request_id: String::new(),
                    timestamp_ms: now_ms(),
                    actor_rev: String::new(),
                    inputs: serde_json::Value::Null,
                    outputs: serde_json::Value::Null,
                    latency_ms: started.elapsed().as_secs_f64() * 1000.0,
                    error: None,
                    binary_payloads: Map::new(),
                    blob_refs: Map::new(),
                },
            };
            shadow.try_record(record);
        }
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        self.latency.lock().unwrap_or_else(|e| e.into_inner()).record(elapsed_ms);
        self.in_flight.fetch_sub(1, Ordering::Release);
        self.retained_bytes.fetch_sub(payload_bytes, Ordering::Release);
    }
}

/// Active admission permit for one online call. Releases `in_flight` and
/// `retained_bytes`, records exact latency, and enqueues shadow-log on finish/drop.
pub struct CallPermit {
    entry: Arc<ServiceEntry>,
    payload_bytes: u64,
    started: Instant,
    finished: bool,
}

impl CallPermit {
    pub fn elapsed_ms(&self) -> f64 {
        self.started.elapsed().as_secs_f64() * 1000.0
    }

    pub fn finish(mut self, record: ShadowRecord) {
        self.finished = true;
        self.entry.complete(self.payload_bytes, self.started, Some(record));
    }
}

impl Drop for CallPermit {
    fn drop(&mut self) {
        if !self.finished {
            self.finished = true;
            self.entry.complete(self.payload_bytes, self.started, None);
        }
    }
}

/// RAII handle tracking one open persistent online session.
pub struct SessionGuard {
    entry: Arc<ServiceEntry>,
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        self.entry.active_sessions.fetch_sub(1, Ordering::Release);
    }
}

/// Node-local pool of warm online serving actor/op services strictly isolated
/// from `"training"` / `"batch"` pools.
pub struct ServingPool {
    pool_label: String,
    node_labels: Set<String>,
    services: RwLock<Map<String, Arc<ServiceEntry>>>,
}

impl ServingPool {
    pub fn new(pool_label: impl Into<String>) -> Result<Self> {
        let label = normalize_label(&pool_label.into())?;
        Self::with_labels(label.clone(), Set::from([label]))
    }

    pub fn with_labels(pool_label: impl Into<String>, node_labels: Set<String>) -> Result<Self> {
        let label = normalize_label(&pool_label.into())?;
        if node_labels.iter().any(|l| is_forbidden_serving_label(l)) {
            return Err(invalid("serving pool cannot run on nodes tagged training or batch"));
        }
        if !node_labels.contains(&label) {
            return Err(invalid(format!("node labels do not contain serving pool label '{label}'")));
        }
        Ok(Self { pool_label: label, node_labels, services: RwLock::new(Map::new()) })
    }

    pub fn pool_label(&self) -> &str {
        &self.pool_label
    }
    pub fn node_labels(&self) -> &Set<String> {
        &self.node_labels
    }

    pub fn register(&self, spec: ServiceSpec, shadow: Option<ShadowLogger>) -> Result<()> {
        if spec.name.trim().is_empty() {
            return Err(invalid("online service name must not be empty"));
        }
        let label = normalize_label(&spec.pool_label)?;
        if label != self.pool_label || !self.node_labels.contains(&label) {
            return Err(invalid(format!(
                "service pool_label '{label}' does not match '{}'",
                self.pool_label
            )));
        }
        if spec.max_qps == 0 || spec.max_in_flight == 0 {
            return Err(invalid("max_qps and max_in_flight must be at least 1"));
        }
        let max_retained_bytes = if spec.max_retained_bytes == 0 {
            MAX_RETAINED_BYTES
        } else {
            spec.max_retained_bytes.min(MAX_RETAINED_BYTES)
        };
        let entry = Arc::new(ServiceEntry {
            name: spec.name.clone(),
            pool_label: label,
            max_in_flight: spec.max_in_flight.min(MAX_IN_FLIGHT_CAP),
            max_retained_bytes,
            replicas: AtomicU32::new(spec.replicas),
            draining: AtomicBool::new(spec.replicas == 0),
            active_sessions: AtomicU32::new(0),
            in_flight: AtomicU32::new(0),
            retained_bytes: AtomicU64::new(0),
            total_calls: AtomicU64::new(0),
            qps: Mutex::new(QpsLimiter::new(spec.max_qps)),
            latency: Mutex::new(LatencyRing::new()),
            shadow,
        });
        self.services.write().map_err(runtime)?.insert(spec.name, entry);
        Ok(())
    }

    pub fn open_session(&self, name: &str) -> Result<SessionGuard> {
        let entry = self.get(name)?;
        if entry.draining.load(Ordering::Acquire) || entry.replicas.load(Ordering::Acquire) == 0 {
            return Err(runtime("online service is draining or scaled to zero"));
        }
        entry.active_sessions.fetch_add(1, Ordering::AcqRel);
        Ok(SessionGuard { entry })
    }

    pub fn admit(&self, name: &str, payload_bytes: u64) -> Result<CallPermit> {
        let entry = self.get(name)?;
        if entry.draining.load(Ordering::Acquire) || entry.replicas.load(Ordering::Acquire) == 0 {
            return Err(runtime("online service is draining or scaled to zero"));
        }
        if payload_bytes > entry.max_retained_bytes {
            return Err(runtime("payload exceeds 64 MiB retained argument limit"));
        }
        entry
            .in_flight
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                (cur < entry.max_in_flight).then_some(cur + 1)
            })
            .map_err(|_| runtime("online service max_in_flight capacity exceeded"))?;
        if entry
            .retained_bytes
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                cur.checked_add(payload_bytes).filter(|&next| next <= entry.max_retained_bytes)
            })
            .is_err()
        {
            entry.in_flight.fetch_sub(1, Ordering::Release);
            return Err(runtime("online service retained_bytes limit exceeded"));
        }
        let now = Instant::now();
        if !entry.qps.lock().unwrap_or_else(|e| e.into_inner()).try_acquire(now) {
            entry.retained_bytes.fetch_sub(payload_bytes, Ordering::Release);
            entry.in_flight.fetch_sub(1, Ordering::Release);
            return Err(runtime("online service max_qps rate limit exceeded (429)"));
        }
        entry.total_calls.fetch_add(1, Ordering::Relaxed);
        Ok(CallPermit { entry, payload_bytes, started: now, finished: false })
    }

    pub fn scale(&self, name: &str, replicas: u32) -> Result<()> {
        let entry = self.get(name)?;
        entry.replicas.store(replicas, Ordering::Release);
        entry.draining.store(replicas == 0, Ordering::Release);
        Ok(())
    }

    pub fn drain(&self, name: &str) -> Result<()> {
        let entry = self.get(name)?;
        entry.draining.store(true, Ordering::Release);
        entry.replicas.store(0, Ordering::Release);
        Ok(())
    }

    pub fn snapshot(&self, name: &str) -> Result<ServiceSnapshot> {
        Ok(self.get(name)?.snapshot())
    }

    pub fn list(&self) -> Result<Vec<ServiceSnapshot>> {
        let map = self.services.read().map_err(runtime)?;
        Ok(map.values().map(|e| e.snapshot()).collect())
    }

    fn get(&self, name: &str) -> Result<Arc<ServiceEntry>> {
        self.services
            .read()
            .map_err(runtime)?
            .get(name)
            .cloned()
            .ok_or_else(|| Error::NotFound(format!("unknown online service '{name}'")))
    }
}

fn normalize_label(raw: &str) -> Result<String> {
    let label = if raw.trim().is_empty() { DEFAULT_POOL_LABEL } else { raw.trim() };
    if is_forbidden_serving_label(label) {
        return Err(invalid("online serving services cannot use training or batch pool labels"));
    }
    Ok(label.to_owned())
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}
