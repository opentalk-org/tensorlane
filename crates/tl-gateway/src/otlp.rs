//! Asynchronous, timer-flushed, drop-oldest OTLP/HTTP JSON metrics exporter.

pub use crate::otlp_encode::build_otlp_payload;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tl_api::{LoopMetricPoint, TelemetryReport};
use tl_core::{Result, invalid, runtime};
use tokio::{
    sync::{Notify, watch},
    task::JoinHandle,
};

/// Configuration for the asynchronous OTLP/HTTP JSON push exporter.
#[derive(Clone, Debug)]
pub struct OtlpConfig {
    pub endpoint: String,
    pub flush_interval_ms: u64,
    pub ring_capacity: usize,
    pub request_timeout_ms: u64,
    pub service_name: String,
    pub bearer_token: Option<String>,
}

impl OtlpConfig {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            flush_interval_ms: 2_000,
            ring_capacity: 256,
            request_timeout_ms: 2_000,
            service_name: "tensorlane".into(),
            bearer_token: None,
        }
    }

    pub fn metrics_url(&self) -> Result<String> {
        let base = self.endpoint.trim().trim_end_matches('/');
        if base.is_empty() || !(base.starts_with("http://") || base.starts_with("https://")) {
            return Err(invalid("OTLP endpoint must be an http:// or https:// URL"));
        }
        if base.ends_with("/v1/metrics") { Ok(base.to_owned()) } else { Ok(format!("{base}/v1/metrics")) }
    }
}

/// Live health snapshot of the OTLP exporter (for Workbench status strip & tests).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OtlpHealth {
    pub endpoint: String,
    pub connected: bool,
    pub last_flush_ms: Option<u64>,
    pub flushed_batches: u64,
    pub dropped_batches: u64,
    pub buffered_batches: usize,
    pub last_error: Option<String>,
}

/// Batched telemetry payload queued in the bounded drop-oldest ring buffer.
#[derive(Clone, Debug)]
pub enum OtlpBatch {
    Runtime { timestamp_ms: u64, report: TelemetryReport },
    LoopMetrics(Vec<LoopMetricPoint>),
}

struct SharedState {
    endpoint: String,
    ring_capacity: usize,
    queue: Mutex<VecDeque<OtlpBatch>>,
    connected: AtomicBool,
    last_flush_ms: AtomicU64,
    flushed_batches: AtomicU64,
    dropped_batches: AtomicU64,
    last_error: Mutex<Option<String>>,
    flush_notify: Notify,
}

impl SharedState {
    fn push(&self, batch: OtlpBatch) {
        let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        if queue.len() >= self.ring_capacity {
            queue.pop_front();
            self.dropped_batches.fetch_add(1, Ordering::Relaxed);
        }
        queue.push_back(batch);
    }

    fn drain(&self) -> Vec<OtlpBatch> {
        let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        queue.drain(..).collect()
    }

    fn record_success(&self, batch_count: usize) {
        self.connected.store(true, Ordering::Relaxed);
        self.last_flush_ms.store(now_unix_ms(), Ordering::Relaxed);
        self.flushed_batches.fetch_add(batch_count as u64, Ordering::Relaxed);
        if let Ok(mut err) = self.last_error.lock() {
            *err = None;
        }
    }

    fn record_failure(&self, batch_count: usize, msg: String) {
        self.connected.store(false, Ordering::Relaxed);
        self.dropped_batches.fetch_add(batch_count as u64, Ordering::Relaxed);
        if let Ok(mut err) = self.last_error.lock() {
            *err = Some(msg);
        }
    }

    fn health(&self) -> OtlpHealth {
        let last_flush = self.last_flush_ms.load(Ordering::Relaxed);
        let buffered = self.queue.lock().map(|q| q.len()).unwrap_or(0);
        let last_error = self.last_error.lock().ok().and_then(|e| e.clone());
        OtlpHealth {
            endpoint: self.endpoint.clone(),
            connected: self.connected.load(Ordering::Relaxed),
            last_flush_ms: (last_flush > 0).then_some(last_flush),
            flushed_batches: self.flushed_batches.load(Ordering::Relaxed),
            dropped_batches: self.dropped_batches.load(Ordering::Relaxed),
            buffered_batches: buffered,
            last_error,
        }
    }
}

/// Non-blocking, drop-oldest asynchronous OTLP/HTTP JSON metrics exporter.
pub struct OtlpExporter {
    state: Arc<SharedState>,
    shutdown: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl OtlpExporter {
    pub fn start(config: OtlpConfig) -> Result<Self> {
        let url = config.metrics_url()?;
        let timeout = Duration::from_millis(config.request_timeout_ms.max(50));
        let client =
            reqwest::Client::builder().connect_timeout(timeout).timeout(timeout).build().map_err(runtime)?;

        let state = Arc::new(SharedState {
            endpoint: url.clone(),
            ring_capacity: config.ring_capacity.max(1),
            queue: Mutex::new(VecDeque::with_capacity(config.ring_capacity.min(1024))),
            connected: AtomicBool::new(false),
            last_flush_ms: AtomicU64::new(0),
            flushed_batches: AtomicU64::new(0),
            dropped_batches: AtomicU64::new(0),
            last_error: Mutex::new(None),
            flush_notify: Notify::new(),
        });

        let (shutdown, mut shutdown_rx) = watch::channel(false);
        let flush_interval = Duration::from_millis(config.flush_interval_ms.max(10));
        let service_name = config.service_name;
        let bearer = config.bearer_token;
        let bg_state = state.clone();

        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(flush_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    _ = ticker.tick() => {}
                    _ = bg_state.flush_notify.notified() => {}
                }
                let batches = bg_state.drain();
                if batches.is_empty() {
                    continue;
                }
                let batch_count = batches.len();
                let payload = build_otlp_payload(&service_name, &batches);
                let send_fut = send_payload(&client, &url, bearer.as_deref(), payload);
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        bg_state.record_failure(batch_count, "aborted during shutdown".into());
                        break;
                    }
                    result = send_fut => match result {
                        Ok(()) => bg_state.record_success(batch_count),
                        Err(msg) => bg_state.record_failure(batch_count, msg),
                    },
                }
            }
        });

        Ok(Self { state, shutdown, task })
    }

    /// Enqueue a runtime telemetry snapshot without blocking. Drops oldest on overflow.
    pub fn push_runtime(&self, report: TelemetryReport) {
        self.state.push(OtlpBatch::Runtime { timestamp_ms: now_unix_ms(), report });
    }

    /// Enqueue batched `loop` iteration metrics without blocking. Drops oldest on overflow.
    pub fn push_loop_metrics(&self, points: Vec<LoopMetricPoint>) {
        if !points.is_empty() {
            self.state.push(OtlpBatch::LoopMetrics(points));
        }
    }

    /// Request an immediate asynchronous flush on the background worker.
    pub fn trigger_flush(&self) {
        self.state.flush_notify.notify_one();
    }

    /// Read current connection, flush, and drop statistics.
    pub fn health(&self) -> OtlpHealth {
        self.state.health()
    }

    /// Shut down immediately without waiting on unreachable collectors.
    pub async fn shutdown(self) {
        let _ = self.shutdown.send(true);
        let _ = self.task.await;
    }
}

async fn send_payload(
    client: &reqwest::Client,
    url: &str,
    bearer: Option<&str>,
    payload: Value,
) -> std::result::Result<(), String> {
    let body = serde_json::to_vec(&payload).map_err(|e| format!("encode error: {e}"))?;
    let mut req = client.post(url).header("content-type", "application/json").body(body);
    if let Some(tok) = bearer {
        req = req.header("authorization", format!("Bearer {tok}"));
    }
    let resp = req.send().await.map_err(|e| format!("otlp send failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("otlp collector returned HTTP {}", resp.status()));
    }
    Ok(())
}

fn now_unix_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}
