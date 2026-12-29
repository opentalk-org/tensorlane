//! `ExportMetricsServiceRequest` of OTLP/HTTP JSON, where 64-bit integers are strings.
use serde_json::{Value, json};
use tl_api::{LoopMetricPoint, TelemetryReport};

use super::otlp::OtlpBatch;

/// Encode batches as one request.
pub(super) fn build_otlp_payload(service_name: &str, batches: &[OtlpBatch]) -> Value {
    let mut metrics = Vec::new();
    for batch in batches {
        match batch {
            OtlpBatch::Runtime { timestamp_ms, report } => runtime(&mut metrics, *timestamp_ms, report),
            OtlpBatch::LoopMetrics(points) => loops(&mut metrics, points),
        }
    }
    json!({ "resourceMetrics": [{
        "resource": { "attributes": [text("service.name", service_name)] },
        "scopeMetrics": [{
            "scope": { "name": "tl-gateway", "version": env!("CARGO_PKG_VERSION") },
            "metrics": metrics,
        }],
    }] })
}

fn text(key: &str, value: &str) -> Value {
    json!({ "key": key, "value": { "stringValue": value } })
}

/// Writes data points of one moment with some attributes in common.
struct Points<'a> {
    out: &'a mut Vec<Value>,
    time: String,
    attributes: Vec<Value>,
}

impl<'a> Points<'a> {
    fn new(out: &'a mut Vec<Value>, time_ms: u64, attributes: Vec<Value>) -> Self {
        Self { out, time: (u128::from(time_ms) * 1_000_000).to_string(), attributes }
    }

    fn point(&self, field: &str, value: Value, more: Option<Value>) -> Value {
        let attributes: Vec<_> = self.attributes.iter().cloned().chain(more).collect();
        json!([{ "timeUnixNano": self.time, field: value, "attributes": attributes }])
    }

    fn gauge(&mut self, name: &str, value: impl Into<u64>) {
        let points = self.point("asInt", integer(value.into()), None);
        self.out.push(json!({ "name": name, "gauge": { "dataPoints": points } }));
    }

    fn sum(&mut self, name: &str, value: u64) {
        let points = self.point("asInt", integer(value), None);
        // 2 stands for cumulative.
        let sum = json!({ "isMonotonic": true, "aggregationTemporality": 2, "dataPoints": points });
        self.out.push(json!({ "name": name, "sum": sum }));
    }

    /// JSON has no spelling for other than finite numbers.
    fn float(&mut self, name: &str, value: f64, attribute: Option<Value>) {
        if value.is_finite() {
            let points = self.point("asDouble", value.into(), attribute);
            self.out.push(json!({ "name": name, "gauge": { "dataPoints": points } }));
        }
    }
}

/// OTLP integers are signed.
fn integer(value: u64) -> Value {
    i64::try_from(value).unwrap_or(i64::MAX).to_string().into()
}

fn runtime(out: &mut Vec<Value>, time_ms: u64, report: &TelemetryReport) {
    let store = text("store", &report.store.0);
    let mut points = Points::new(out, time_ms, vec![store.clone()]);
    points.gauge("tensorlane.active_runs", report.active_runs);
    points.gauge("tensorlane.active_queries", report.active_queries);
    points.sum("tensorlane.total_commits", report.total_commits);
    points.gauge("tensorlane.last_commit_age_seconds", report.last_commit_age_s);
    points.sum("tensorlane.cache_hits", report.cache_hits);
    points.sum("tensorlane.cache_misses", report.cache_misses);
    points.sum("tensorlane.gc_reclaimed_bytes", report.gc_reclaimed_bytes);
    points.gauge("tensorlane.pending_uploads", report.pending_uploads);
    if let Some(worker) = &report.worker {
        points.gauge("tensorlane.worker.active_units", worker.active_units);
        points.sum("tensorlane.worker.completed_units", worker.completed_units);
        points.sum("tensorlane.worker.failed_units", worker.failed_units);
        points.sum("tensorlane.worker.calls", worker.calls);
        points.sum("tensorlane.worker.call_errors", worker.call_errors);
        points.sum("tensorlane.worker.input_bytes", worker.bytes_in);
        points.sum("tensorlane.worker.output_bytes", worker.bytes_out);
        points.sum("tensorlane.worker.spilled_bytes", worker.spilled_bytes);
    }
    for service in &report.services {
        points.attributes =
            vec![store.clone(), text("service", &service.name), text("pool", &service.pool_label)];
        points.gauge("tensorlane.service.replicas", service.replicas);
        points.gauge("tensorlane.service.in_flight", service.in_flight);
        points.float("tensorlane.service.qps", service.qps, None);
        for (quantile, value) in [("0.5", service.p50_ms), ("0.99", service.p99_ms)] {
            points.float("tensorlane.service.latency_ms", value, Some(text("quantile", quantile)));
        }
        points.sum("tensorlane.service.shadow_dropped", service.shadow_dropped);
    }
    loops(out, &report.recent_loop_metrics);
}

fn loops(out: &mut Vec<Value>, reported: &[LoopMetricPoint]) {
    for point in reported {
        let attributes = vec![
            text("project", &point.project),
            text("branch", &point.branch),
            text("run_id", &point.run_id),
            text("op", &point.op),
            json!({ "key": "iteration", "value": { "intValue": point.iteration.to_string() } }),
        ];
        let mut points = Points::new(out, point.timestamp_ms, attributes);
        for (metric, value) in &point.metrics {
            points.float(&format!("tensorlane.loop.{metric}"), *value, Some(text("metric", metric)));
        }
    }
}
