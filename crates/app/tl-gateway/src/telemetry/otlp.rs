//! Pushes metrics to an OpenTelemetry collector (OTLP/HTTP JSON). Nobody waits for it: when the collector is
//! slow or gone, the oldest metrics are lost.
use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use reqwest::header::CONTENT_TYPE;
use serde::{Deserialize, Serialize};
use tl_api::{LoopMetricPoint, TelemetryReport};
use tl_core::{Result, invalid, runtime};
use tokio::sync::Notify;
use tokio::time::MissedTickBehavior;

use super::otlp_encode::build_otlp_payload;
use crate::listener::Background;

/// Values in one batch, and in the batches of one request together. They take about half of `MAX_PAYLOAD_BYTES`.
const MAX_VALUES: usize = 5_000;
/// Values that the encoding has for one service.
const SERVICE_VALUES: usize = 6;
/// Collectors refuse requests from 4 to 20 MiB on, depending on their configuration.
const MAX_PAYLOAD_BYTES: usize = 4 << 20;
/// A connection is used again only after its last answer was read. Longer answers are not worth it.
const MAX_ANSWER_BYTES: usize = 64 << 10;

#[derive(Clone)]
pub struct OtlpConfig {
    pub endpoint: String,
    pub flush_interval_ms: u64,
    /// Batches that wait for the next flush at most.
    pub ring_capacity: usize,
    pub request_timeout_ms: u64,
    pub service_name: String,
    pub bearer_token: Option<String>,
}

impl fmt::Debug for OtlpConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OtlpConfig")
            .field("endpoint", &self.endpoint)
            .field("flush_interval_ms", &self.flush_interval_ms)
            .field("ring_capacity", &self.ring_capacity)
            .field("request_timeout_ms", &self.request_timeout_ms)
            .field("service_name", &self.service_name)
            .field("bearer_token", &self.bearer_token.as_ref().map(|_| "[redacted]"))
            .finish()
    }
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

    fn metrics_url(&self) -> Result<String> {
        let base = self.endpoint.trim().trim_end_matches('/');
        let base = base.strip_suffix("/v1/metrics").unwrap_or(base);
        let host = base.strip_prefix("http://").or_else(|| base.strip_prefix("https://"));
        if host.is_none_or(str::is_empty) {
            return Err(invalid("OTLP endpoint must be an http:// or https:// URL"));
        }
        Ok(format!("{base}/v1/metrics"))
    }
}

/// How the export goes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OtlpHealth {
    pub endpoint: String,
    pub connected: bool,
    pub last_flush_ms: Option<u64>,
    pub flushed_batches: u64,
    pub dropped_batches: u64,
    /// Values of services and loops that did not fit into their batch.
    pub dropped_values: u64,
    pub buffered_batches: usize,
    pub last_error: Option<String>,
}

/// Metrics that were reported together.
#[derive(Clone, Debug)]
pub(super) enum OtlpBatch {
    Runtime { timestamp_ms: u64, report: TelemetryReport },
    LoopMetrics(Vec<LoopMetricPoint>),
}

impl OtlpBatch {
    fn points(&mut self) -> &mut Vec<LoopMetricPoint> {
        match self {
            Self::Runtime { report, .. } => &mut report.recent_loop_metrics,
            Self::LoopMetrics(points) => points,
        }
    }

    /// Values of services and loops, which are all that a batch can have many of.
    fn values(&self) -> usize {
        let (services, points) = match self {
            Self::Runtime { report, .. } => {
                (report.services.len() * SERVICE_VALUES, &report.recent_loop_metrics)
            }
            Self::LoopMetrics(points) => (0, points),
        };
        services + points.iter().map(|point| point.metrics.len()).sum::<usize>()
    }

    /// Forget what is too much for one batch, the oldest metrics first. Returns how many values that is.
    fn shorten(&mut self) -> usize {
        let before = self.values();
        if let Self::Runtime { report, .. } = self {
            report.services.truncate(MAX_VALUES / SERVICE_VALUES);
        }
        let mut excess = self.values().saturating_sub(MAX_VALUES);
        let points = self.points();
        let old = points.iter().take_while(|point| {
            let drop = excess > 0;
            excess = excess.saturating_sub(point.metrics.len());
            drop
        });
        let old = old.count();
        points.drain(..old);
        before - self.values()
    }
}

struct State {
    waiting: VecDeque<OtlpBatch>,
    health: OtlpHealth,
}

struct Shared {
    capacity: usize,
    state: Mutex<State>,
    flush: Notify,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn push(&self, mut batch: OtlpBatch) {
        let dropped = batch.shorten();
        let mut state = self.state();
        state.health.dropped_values += dropped as u64;
        if state.waiting.len() == self.capacity {
            state.waiting.pop_front();
            state.health.dropped_batches += 1;
        }
        state.waiting.push_back(batch);
    }

    /// The oldest batches that fit into one request.
    fn take(&self) -> Vec<OtlpBatch> {
        let waiting = &mut self.state().waiting;
        let mut values = 0;
        let fitting = waiting.iter().take_while(|batch| {
            values += batch.values();
            values <= MAX_VALUES
        });
        let fitting = fitting.count().max(1).min(waiting.len());
        waiting.drain(..fitting).collect()
    }

    fn sent(&self, batches: usize, result: std::result::Result<(), String>) {
        let health = &mut self.state().health;
        health.connected = result.is_ok();
        match result {
            Ok(()) => {
                health.flushed_batches += batches as u64;
                health.last_flush_ms = Some(now_ms());
            }
            Err(_) => health.dropped_batches += batches as u64,
        }
        health.last_error = result.err();
    }
}

/// Sends metrics in the background until it is shut down or dropped.
pub struct OtlpExporter {
    shared: Arc<Shared>,
    task: Background,
}

impl OtlpExporter {
    pub fn start(config: OtlpConfig) -> Result<Self> {
        let url = config.metrics_url()?;
        let timeout = Duration::from_millis(config.request_timeout_ms.max(50));
        let client =
            reqwest::Client::builder().connect_timeout(timeout).timeout(timeout).build().map_err(runtime)?;
        let health = OtlpHealth {
            endpoint: url.clone(),
            connected: false,
            last_flush_ms: None,
            flushed_batches: 0,
            dropped_batches: 0,
            dropped_values: 0,
            buffered_batches: 0,
            last_error: None,
        };
        let shared = Arc::new(Shared {
            capacity: config.ring_capacity.max(1),
            state: Mutex::new(State { waiting: VecDeque::new(), health }),
            flush: Notify::new(),
        });
        let task = Background::spawn(export(client, url, config, shared.clone()));
        Ok(Self { shared, task })
    }

    pub fn push_runtime(&self, report: TelemetryReport) {
        self.shared.push(OtlpBatch::Runtime { timestamp_ms: now_ms(), report });
    }

    pub fn push_loop_metrics(&self, points: Vec<LoopMetricPoint>) {
        if !points.is_empty() {
            self.shared.push(OtlpBatch::LoopMetrics(points));
        }
    }

    /// Send what is waiting now, without waiting for it.
    pub fn trigger_flush(&self) {
        self.shared.flush.notify_one();
    }

    pub fn health(&self) -> OtlpHealth {
        let state = self.shared.state();
        OtlpHealth { buffered_batches: state.waiting.len(), ..state.health.clone() }
    }

    /// Show why there is nothing to export.
    pub(crate) fn report_error(&self, error: String) {
        self.shared.state().health.last_error = Some(error);
    }

    /// Stop at once. What the collector did not take yet is lost.
    pub async fn shutdown(self) {
        self.task.stop().await;
    }
}

async fn export(client: reqwest::Client, url: String, config: OtlpConfig, shared: Arc<Shared>) {
    let mut ticker = tokio::time::interval(Duration::from_millis(config.flush_interval_ms.max(10)));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticker.tick().await;
    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            () = shared.flush.notified() => {}
        }
        loop {
            let batches = shared.take();
            if batches.is_empty() {
                break;
            }
            // Text of any length can make a request too large, so then each half gets its own.
            let mut parts = vec![&*batches];
            while let Some(part) = parts.pop() {
                let payload = build_otlp_payload(&config.service_name, part).to_string();
                if payload.len() > MAX_PAYLOAD_BYTES && part.len() > 1 {
                    let (first, second) = part.split_at(part.len() / 2);
                    parts.extend([second, first]);
                    continue;
                }
                let result = if payload.len() > MAX_PAYLOAD_BYTES {
                    Err("metrics are too large for one OTLP request".into())
                } else {
                    send(&client, &url, config.bearer_token.as_deref(), payload).await
                };
                shared.sent(part.len(), result);
            }
        }
    }
}

async fn send(
    client: &reqwest::Client,
    url: &str,
    token: Option<&str>,
    payload: String,
) -> std::result::Result<(), String> {
    let mut request = client.post(url).header(CONTENT_TYPE, "application/json").body(payload);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let mut response =
        request.send().await.map_err(|error| format!("OTLP collector is unreachable: {error}"))?;
    let status = response.status();
    let mut read = 0;
    while read < MAX_ANSWER_BYTES
        && let Ok(Some(chunk)) = response.chunk().await
    {
        read += chunk.len();
    }
    if status.is_success() { Ok(()) } else { Err(format!("OTLP collector returned HTTP {status}")) }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |time| time.as_millis() as u64)
}
