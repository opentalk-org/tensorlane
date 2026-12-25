//! Pure OpenTelemetry OTLP/HTTP JSON (`ExportMetricsServiceRequest`) payload encoder.

use crate::otlp::OtlpBatch;
use serde_json::{Value, json};
use tl_api::{LoopMetricPoint, TelemetryReport};

/// Encode queued batches into standard OTLP/HTTP JSON (`ExportMetricsServiceRequest`).
pub fn build_otlp_payload(service_name: &str, batches: &[OtlpBatch]) -> Value {
    let mut metrics = Vec::new();
    for batch in batches {
        match batch {
            OtlpBatch::Runtime { timestamp_ms, report } => {
                append_runtime_metrics(&mut metrics, *timestamp_ms, report);
            }
            OtlpBatch::LoopMetrics(points) => {
                append_loop_metrics(&mut metrics, points);
            }
        }
    }
    json!({
        "resourceMetrics": [
            {
                "resource": {
                    "attributes": [
                        str_attr("service.name", service_name)
                    ]
                },
                "scopeMetrics": [
                    {
                        "scope": {
                            "name": "tl-gateway",
                            "version": env!("CARGO_PKG_VERSION")
                        },
                        "metrics": metrics
                    }
                ]
            }
        ]
    })
}

fn append_runtime_metrics(out: &mut Vec<Value>, ts_ms: u64, r: &TelemetryReport) {
    let ns = ms_to_ns_string(ts_ms);
    let store_attr = vec![str_attr("store", &r.store.0)];

    out.push(int_gauge("tensorlane.active_runs", &ns, r.active_runs as i64, store_attr.clone()));
    out.push(int_gauge("tensorlane.active_queries", &ns, r.active_queries as i64, store_attr.clone()));
    out.push(int_sum("tensorlane.total_commits", &ns, r.total_commits as i64, store_attr.clone()));
    out.push(int_gauge(
        "tensorlane.last_commit_age_seconds",
        &ns,
        r.last_commit_age_s as i64,
        store_attr.clone(),
    ));
    out.push(int_sum("tensorlane.cache_hits", &ns, r.cache_hits as i64, store_attr.clone()));
    out.push(int_sum("tensorlane.cache_misses", &ns, r.cache_misses as i64, store_attr.clone()));
    out.push(int_sum("tensorlane.gc_reclaimed_bytes", &ns, r.gc_reclaimed_bytes as i64, store_attr.clone()));
    out.push(int_gauge("tensorlane.pending_uploads", &ns, r.pending_uploads as i64, store_attr));

    for svc in &r.services {
        let attrs = vec![
            str_attr("store", &r.store.0),
            str_attr("service", &svc.name),
            str_attr("pool", &svc.pool_label),
        ];
        out.push(int_gauge("tensorlane.service.replicas", &ns, svc.replicas as i64, attrs.clone()));
        out.push(int_gauge("tensorlane.service.in_flight", &ns, svc.in_flight as i64, attrs.clone()));
        if svc.qps.is_finite() {
            out.push(double_gauge("tensorlane.service.qps", &ns, svc.qps, attrs.clone()));
        }
        if svc.p50_ms.is_finite() {
            let mut p50 = attrs.clone();
            p50.push(str_attr("quantile", "0.5"));
            out.push(double_gauge("tensorlane.service.latency_ms", &ns, svc.p50_ms, p50));
        }
        if svc.p99_ms.is_finite() {
            let mut p99 = attrs.clone();
            p99.push(str_attr("quantile", "0.99"));
            out.push(double_gauge("tensorlane.service.latency_ms", &ns, svc.p99_ms, p99));
        }
        out.push(int_sum("tensorlane.service.shadow_dropped", &ns, svc.shadow_dropped as i64, attrs));
    }

    if !r.recent_loop_metrics.is_empty() {
        append_loop_metrics(out, &r.recent_loop_metrics);
    }
}

fn append_loop_metrics(out: &mut Vec<Value>, points: &[LoopMetricPoint]) {
    for pt in points {
        let ns = ms_to_ns_string(pt.timestamp_ms);
        for (metric, &val) in &pt.metrics {
            if !val.is_finite() {
                continue;
            }
            let attrs = vec![
                str_attr("project", &pt.project),
                str_attr("branch", &pt.branch),
                str_attr("run_id", &pt.run_id),
                str_attr("op", &pt.op),
                int_attr("iteration", pt.iteration as i64),
                str_attr("metric", metric),
            ];
            out.push(double_gauge(&format!("tensorlane.loop.{metric}"), &ns, val, attrs));
        }
    }
}

fn str_attr(key: &str, value: &str) -> Value {
    json!({ "key": key, "value": { "stringValue": value } })
}

fn int_attr(key: &str, value: i64) -> Value {
    json!({ "key": key, "value": { "intValue": value.to_string() } })
}

fn int_gauge(name: &str, time_ns: &str, value: i64, attributes: Vec<Value>) -> Value {
    json!({
        "name": name,
        "gauge": {
            "dataPoints": [{
                "timeUnixNano": time_ns,
                "asInt": value.to_string(),
                "attributes": attributes
            }]
        }
    })
}

fn double_gauge(name: &str, time_ns: &str, value: f64, attributes: Vec<Value>) -> Value {
    json!({
        "name": name,
        "gauge": {
            "dataPoints": [{
                "timeUnixNano": time_ns,
                "asDouble": value,
                "attributes": attributes
            }]
        }
    })
}

fn int_sum(name: &str, time_ns: &str, value: i64, attributes: Vec<Value>) -> Value {
    json!({
        "name": name,
        "sum": {
            "isMonotonic": true,
            "aggregationTemporality": 2,
            "dataPoints": [{
                "timeUnixNano": time_ns,
                "asInt": value.to_string(),
                "attributes": attributes
            }]
        }
    })
}

fn ms_to_ns_string(ms: u64) -> String {
    (u128::from(ms) * 1_000_000).to_string()
}
