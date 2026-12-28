//! Online actor/op service registry, serving-vs-training pool isolation,
//! bounded QPS/in-flight/retained-bytes admission, and p50/p99 latency tracking.
use super::telemetry::{CoordShadowLogger, ShadowFlushFn, ShadowRow};
use std::{
    cmp::Reverse,
    collections::VecDeque,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tl_api::{NodeCapacity, OnlineServiceConfig, OnlineServiceStats};
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_run::NodeHealth;

pub const DEFAULT_POOL_LABEL: &str = "serving";
pub const MAX_IN_FLIGHT_CAP: u32 = 64;
pub const MAX_RETAINED_BYTES: u64 = 64 << 20;
const LATENCY_WINDOW: usize = 1024;
const QPS_WINDOW: Duration = Duration::from_secs(1);

/// Returns true if a label or node tag belongs to offline training/batch pools.
pub fn is_non_serving_pool(label: &str) -> bool {
    label
        .split(['-', '_', ':', '/', '.', ',', '@'])
        .any(|tok| matches!(tok.to_ascii_lowercase().as_str(), "training" | "batch"))
}

fn normalize_pool_label(raw: &str) -> Result<String> {
    let label = if raw.trim().is_empty() { DEFAULT_POOL_LABEL } else { raw.trim() };
    if is_non_serving_pool(label) {
        return Err(invalid("online serving services cannot be placed on training or batch pools"));
    }
    Ok(label.to_owned())
}

fn node_matches_pool(node_id: &str, pool_label: &str) -> bool {
    let (target, lower) = (pool_label.to_ascii_lowercase(), node_id.to_ascii_lowercase());
    if lower == target {
        return true;
    }
    if target.contains(['-', '_', ':', '/', '.', ',', '@']) {
        return lower.split([':', '/', ',', '@']).any(|seg| {
            seg == target || seg.starts_with(&format!("{target}-")) || seg.starts_with(&format!("{target}_"))
        });
    }
    lower.split(['-', '_', ':', '/', '.', ',', '@']).any(|tok| tok == target)
}

/// Strictly select live, ready serving nodes for `pool_label`, excluding any
/// `"training"` or `"batch"` nodes and never spilling over when serving nodes saturate.
pub fn select_serving_nodes(pool_label: &str, nodes: &Map<String, NodeCapacity>) -> Vec<String> {
    select_nodes_by_labels(pool_label, nodes, &Map::new())
}

/// Select serving nodes using explicit per-node label sets (from heartbeats)
/// when available, falling back to node-ID pool tags otherwise.
pub fn select_nodes_by_labels(
    pool_label: &str,
    nodes: &Map<String, NodeCapacity>,
    labels: &Map<String, Set<String>>,
) -> Vec<String> {
    let target = if pool_label.trim().is_empty() { DEFAULT_POOL_LABEL } else { pool_label.trim() };
    if is_non_serving_pool(target) {
        return Vec::new();
    }
    let mut selected: Vec<(usize, String)> = nodes
        .iter()
        .filter(|(id, cap)| {
            if cap.health == NodeHealth::Closed || cap.slots == 0 || cap.available == 0 {
                return false;
            }
            if let Some(node_labels) = labels.get(*id) {
                if node_labels.iter().any(|l| is_non_serving_pool(l)) {
                    return false;
                }
                node_labels.iter().any(|l| l.eq_ignore_ascii_case(target))
            } else {
                !is_non_serving_pool(id) && node_matches_pool(id, target)
            }
        })
        .map(|(id, cap)| (cap.available, id.clone()))
        .collect();
    selected.sort_by(|a, b| (Reverse(a.0), &a.1).cmp(&(Reverse(b.0), &b.1)));
    selected.into_iter().map(|(_, id)| id).collect()
}

struct QpsWindow {
    max_qps: u32,
    stamps: VecDeque<Instant>,
}

impl QpsWindow {
    fn new(max_qps: u32) -> Self {
        Self { max_qps, stamps: VecDeque::with_capacity((max_qps as usize).min(1024)) }
    }

    fn evict(&mut self, now: Instant) {
        let cutoff = now.checked_sub(QPS_WINDOW);
        while self.stamps.front().is_some_and(|&front| cutoff.is_some_and(|c| front <= c)) {
            self.stamps.pop_front();
        }
    }

    fn try_acquire(&mut self, now: Instant) -> bool {
        self.evict(now);
        if self.stamps.len() >= self.max_qps as usize {
            return false;
        }
        self.stamps.push_back(now);
        true
    }

    fn current(&mut self, now: Instant) -> f64 {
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
        let at = |pct: f64| {
            let idx = ((sorted.len() as f64 * pct).ceil() as usize).saturating_sub(1);
            sorted[idx.min(sorted.len() - 1)]
        };
        (at(0.50), at(0.99))
    }
}

struct ServiceEntry {
    name: String,
    pool_label: String,
    max_in_flight: u32,
    replicas: AtomicU32,
    draining: AtomicBool,
    active_sessions: AtomicU32,
    in_flight: AtomicU32,
    retained_bytes: AtomicU64,
    total_calls: AtomicU64,
    qps: Mutex<QpsWindow>,
    latency: Mutex<LatencyRing>,
    shadow: Option<CoordShadowLogger>,
}

impl ServiceEntry {
    fn stats(&self) -> OnlineServiceStats {
        let qps = self.qps.lock().unwrap_or_else(|e| e.into_inner()).current(Instant::now());
        let (p50_ms, p99_ms) = self.latency.lock().unwrap_or_else(|e| e.into_inner()).percentiles();
        let (shadow_target, shadow_buffered, shadow_flushed, shadow_dropped) = match &self.shadow {
            Some(s) => {
                let (t, b, f, d) = s.stats();
                (Some(t), b, f, d)
            }
            None => (None, 0, 0, 0),
        };
        OnlineServiceStats {
            name: self.name.clone(),
            pool_label: self.pool_label.clone(),
            replicas: self.replicas.load(Ordering::Acquire),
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

    #[allow(clippy::too_many_arguments)]
    fn finish_call(
        &self,
        payload_bytes: u64,
        started: Instant,
        request_id: Option<String>,
        actor_rev: Option<String>,
        inputs: serde_json::Value,
        outputs: serde_json::Value,
        error: Option<String>,
    ) {
        if let Some(shadow) = &self.shadow {
            let call_ms = started.elapsed().as_secs_f64() * 1000.0;
            shadow.try_record(ShadowRow {
                request_id: request_id.unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string()),
                timestamp_ms: now_ms(),
                actor_rev: actor_rev.unwrap_or_else(|| self.name.clone()),
                inputs,
                outputs,
                latency_ms: call_ms,
                error,
            });
        }
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        self.latency.lock().unwrap_or_else(|e| e.into_inner()).record(elapsed_ms);
        self.in_flight.fetch_sub(1, Ordering::Release);
        self.retained_bytes.fetch_sub(payload_bytes, Ordering::Release);
    }
}

/// Active admission guard for one online actor/op call. Releases `in_flight`
/// and `retained_bytes`, records latency, and enqueues shadow-log on finish/drop.
pub struct OnlineCallGuard {
    entry: Arc<ServiceEntry>,
    payload_bytes: u64,
    started: Instant,
    finished: bool,
}

impl OnlineCallGuard {
    pub fn elapsed_ms(&self) -> f64 {
        self.started.elapsed().as_secs_f64() * 1000.0
    }

    pub fn complete(mut self, inputs: serde_json::Value, outputs: serde_json::Value, error: Option<String>) {
        self.finished = true;
        self.entry.finish_call(self.payload_bytes, self.started, None, None, inputs, outputs, error);
    }

    pub fn complete_with_meta(
        mut self,
        request_id: String,
        actor_rev: String,
        inputs: serde_json::Value,
        outputs: serde_json::Value,
        error: Option<String>,
    ) {
        self.finished = true;
        self.entry.finish_call(
            self.payload_bytes,
            self.started,
            Some(request_id),
            Some(actor_rev),
            inputs,
            outputs,
            error,
        );
    }
}

impl Drop for OnlineCallGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.finished = true;
            self.entry.finish_call(
                self.payload_bytes,
                self.started,
                None,
                None,
                serde_json::Value::Null,
                serde_json::Value::Null,
                None,
            );
        }
    }
}

/// RAII handle tracking one persistent online session on a service.
pub struct OnlineSessionGuard {
    entry: Arc<ServiceEntry>,
}

impl Drop for OnlineSessionGuard {
    fn drop(&mut self) {
        self.entry.active_sessions.fetch_sub(1, Ordering::Release);
    }
}

#[derive(Clone, Default)]
pub(super) struct OnlinePool {
    services: Arc<RwLock<Map<String, Arc<ServiceEntry>>>>,
    node_labels: Arc<RwLock<Map<String, Set<String>>>>,
}

impl OnlinePool {
    pub(super) fn register(&self, cfg: OnlineServiceConfig, flusher: Option<ShadowFlushFn>) -> Result<()> {
        if cfg.actor_name.trim().is_empty() {
            return Err(invalid("online service actor_name must not be empty"));
        }
        let pool_label = normalize_pool_label(&cfg.pool_label)?;
        if cfg.max_qps == 0 || cfg.max_in_flight == 0 {
            return Err(invalid("online service max_qps and max_in_flight must be at least 1"));
        }
        let shadow = match (cfg.shadow_log, flusher) {
            (Some(scfg), Some(f)) => Some(CoordShadowLogger::start(scfg, f)?),
            (Some(_), None) => return Err(invalid("shadow_log configured without flush sink")),
            (None, _) => None,
        };
        let entry = Arc::new(ServiceEntry {
            name: cfg.actor_name.clone(),
            pool_label,
            max_in_flight: cfg.max_in_flight.min(MAX_IN_FLIGHT_CAP),
            replicas: AtomicU32::new(cfg.replicas),
            draining: AtomicBool::new(cfg.replicas == 0),
            active_sessions: AtomicU32::new(0),
            in_flight: AtomicU32::new(0),
            retained_bytes: AtomicU64::new(0),
            total_calls: AtomicU64::new(0),
            qps: Mutex::new(QpsWindow::new(cfg.max_qps)),
            latency: Mutex::new(LatencyRing::new()),
            shadow,
        });
        self.services.write().map_err(runtime)?.insert(cfg.actor_name, entry);
        Ok(())
    }

    pub(super) fn admit(&self, service: &str, payload_bytes: u64) -> Result<OnlineCallGuard> {
        let entry = self.get(service)?;
        if entry.draining.load(Ordering::Acquire) || entry.replicas.load(Ordering::Acquire) == 0 {
            return Err(runtime("online service is draining or scaled to zero"));
        }
        if payload_bytes > MAX_RETAINED_BYTES {
            return Err(runtime("payload exceeds 64 MiB retained argument limit"));
        }
        entry
            .in_flight
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                (cur < entry.max_in_flight).then_some(cur + 1)
            })
            .map_err(|_| runtime("online service max_in_flight limit exceeded"))?;
        if entry
            .retained_bytes
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                cur.checked_add(payload_bytes).filter(|&next| next <= MAX_RETAINED_BYTES)
            })
            .is_err()
        {
            entry.in_flight.fetch_sub(1, Ordering::Release);
            return Err(runtime("online service retained_bytes 64 MiB limit exceeded"));
        }
        let now = Instant::now();
        if !entry.qps.lock().unwrap_or_else(|e| e.into_inner()).try_acquire(now) {
            entry.retained_bytes.fetch_sub(payload_bytes, Ordering::Release);
            entry.in_flight.fetch_sub(1, Ordering::Release);
            return Err(runtime("online service max_qps rate limit exceeded (429)"));
        }
        entry.total_calls.fetch_add(1, Ordering::Relaxed);
        Ok(OnlineCallGuard { entry, payload_bytes, started: now, finished: false })
    }

    pub(super) fn open_session(&self, service: &str) -> Result<OnlineSessionGuard> {
        let entry = self.get(service)?;
        if entry.draining.load(Ordering::Acquire) || entry.replicas.load(Ordering::Acquire) == 0 {
            return Err(runtime("online service is draining or scaled to zero"));
        }
        entry.active_sessions.fetch_add(1, Ordering::AcqRel);
        Ok(OnlineSessionGuard { entry })
    }

    pub(super) fn scale(&self, name: &str, replicas: u32) -> Result<()> {
        let entry = self.get(name)?;
        entry.replicas.store(replicas, Ordering::Release);
        entry.draining.store(replicas == 0, Ordering::Release);
        Ok(())
    }

    pub(super) fn drain(&self, name: &str) -> Result<()> {
        let entry = self.get(name)?;
        entry.draining.store(true, Ordering::Release);
        entry.replicas.store(0, Ordering::Release);
        Ok(())
    }

    pub(super) async fn shutdown_service(&self, name: &str, timeout: Duration) -> Result<()> {
        let entry = self.get(name)?;
        entry.draining.store(true, Ordering::Release);
        entry.replicas.store(0, Ordering::Release);
        if let Some(shadow) = entry.shadow.clone() {
            shadow.shutdown_with_timeout(timeout).await;
        }
        Ok(())
    }

    pub(super) fn list_stats(&self) -> Result<Vec<OnlineServiceStats>> {
        Ok(self.services.read().map_err(runtime)?.values().map(|e| e.stats()).collect())
    }

    pub(super) fn register_node_labels(&self, node: String, labels: Set<String>) -> Result<()> {
        if node.trim().is_empty() {
            return Err(invalid("node id must not be empty"));
        }
        self.node_labels.write().map_err(runtime)?.insert(node, labels);
        Ok(())
    }

    pub(super) fn node_labels(&self) -> Result<Map<String, Set<String>>> {
        Ok(self.node_labels.read().map_err(runtime)?.clone())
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

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}
