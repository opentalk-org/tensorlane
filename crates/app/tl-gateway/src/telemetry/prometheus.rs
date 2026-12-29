//! Prometheus text format 0.0.4.
use std::fmt::{Display, Write as _};

use tl_api::{OnlineServiceStats, TelemetryReport, WorkerStats};
use tl_core::Map;

pub(crate) const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Metrics as text. Every series occurs once.
#[derive(Default)]
struct Page(String);

impl Page {
    fn metric(&mut self, kind: &str, name: &str, help: &str) {
        // Writing to a string cannot fail.
        let _ = writeln!(self.0, "# HELP tensorlane_{name} {help}\n# TYPE tensorlane_{name} {kind}");
    }

    fn sample(&mut self, name: &str, labels: &[(&str, &str)], value: impl Display) {
        let _ = write!(self.0, "tensorlane_{name}");
        for (i, (label, text)) in labels.iter().enumerate() {
            let text = text.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
            let _ = write!(self.0, "{}{label}=\"{text}\"", if i == 0 { '{' } else { ',' });
        }
        let _ = writeln!(self.0, "{} {value}", if labels.is_empty() { "" } else { "}" });
    }
}

/// A number as Prometheus spells it.
fn number(value: f64) -> String {
    if value.is_infinite() {
        return if value > 0.0 { "+Inf" } else { "-Inf" }.into();
    }
    value.to_string()
}

pub(crate) fn render_prometheus(report: &TelemetryReport) -> String {
    let mut page = Page::default();
    for (kind, name, help, value) in [
        ("gauge", "active_runs", "Active Tensorlane runs.", report.active_runs.into()),
        ("gauge", "active_queries", "Active SQL queries.", report.active_queries.into()),
        ("counter", "total_commits", "Total published commits.", report.total_commits),
        (
            "gauge",
            "last_commit_age_seconds",
            "Seconds since the most recent commit.",
            report.last_commit_age_s,
        ),
        ("counter", "cache_hits_total", "Cumulative cache hits across runs.", report.cache_hits),
        ("counter", "cache_misses_total", "Cumulative cache misses across runs.", report.cache_misses),
        (
            "counter",
            "gc_reclaimed_bytes",
            "Total bytes reclaimed by garbage collection.",
            report.gc_reclaimed_bytes,
        ),
        ("gauge", "pending_uploads", "Pending payload object uploads.", report.pending_uploads),
    ] {
        page.metric(kind, name, help);
        page.sample(name, &[], value);
    }
    if let Some(worker) = &report.worker {
        self::worker(&mut page, worker);
    }
    if !report.services.is_empty() {
        services(&mut page, report);
    }
    loops(&mut page, report);
    page.0
}

fn worker(page: &mut Page, worker: &WorkerStats) {
    for (kind, name, help, value) in [
        ("gauge", "worker_active_units", "Units that the worker runs now.", worker.active_units.into()),
        (
            "counter",
            "worker_completed_units_total",
            "Units that the worker completed.",
            worker.completed_units,
        ),
        ("counter", "worker_failed_units_total", "Units that failed on the worker.", worker.failed_units),
        ("counter", "worker_calls_total", "Calls of operators.", worker.calls),
        ("counter", "worker_call_errors_total", "Calls of operators that failed.", worker.call_errors),
        ("counter", "worker_input_bytes_total", "Bytes that units read.", worker.bytes_in),
        ("counter", "worker_output_bytes_total", "Bytes that units wrote.", worker.bytes_out),
        (
            "counter",
            "worker_spilled_bytes_total",
            "Bytes that did not fit into memory.",
            worker.spilled_bytes,
        ),
    ] {
        page.metric(kind, name, help);
        page.sample(name, &[], value);
    }
}

fn services(page: &mut Page, report: &TelemetryReport) {
    // The last report of a service counts.
    let reported = report.services.iter().map(|service| ((&*service.name, &*service.pool_label), service));
    let services: Map<_, _> = reported.collect();
    let mut each = |kind, name, help, values: &dyn Fn(&OnlineServiceStats) -> Vec<Sample>| {
        page.metric(kind, name, help);
        for (&(service, pool), stats) in &services {
            for (quantile, value) in values(stats) {
                let mut labels = vec![("service", service), ("pool", pool)];
                labels.extend(quantile.map(|quantile| ("quantile", quantile)));
                page.sample(name, &labels, value);
            }
        }
    };
    type Sample = (Option<&'static str>, String);
    let plain = |value: String| vec![(None, value)];
    each("gauge", "service_replicas", "Active replicas per online service.", &|service| {
        plain(service.replicas.to_string())
    });
    each("gauge", "service_in_flight", "In-flight requests per online service.", &|service| {
        plain(service.in_flight.to_string())
    });
    each("gauge", "service_qps", "Observed queries per second per online service.", &|service| {
        plain(number(service.qps))
    });
    each("gauge", "service_latency_ms", "Service request latency quantiles in milliseconds.", &|service| {
        vec![(Some("0.5"), number(service.p50_ms)), (Some("0.99"), number(service.p99_ms))]
    });
    let help = "Dropped shadow-log batches per online service.";
    each("counter", "service_shadow_dropped_total", help, &|service| {
        plain(service.shadow_dropped.to_string())
    });
}

/// The newest value of each metric that a loop reports. A loop that starts again counts from the first iteration,
/// so time comes before the iteration.
fn loops(page: &mut Page, report: &TelemetryReport) {
    let mut newest = Map::new();
    for point in &report.recent_loop_metrics {
        for (metric, value) in point.metrics.iter().filter(|(_, value)| value.is_finite()) {
            let series = [&*point.project, &*point.branch, &*point.op, &**metric];
            let sample = (point.timestamp_ms, point.iteration, *value);
            let known = newest.entry(series).or_insert(sample);
            if (sample.0, sample.1) >= (known.0, known.1) {
                *known = sample;
            }
        }
    }
    if !newest.is_empty() {
        page.metric("gauge", "loop_metric", "Latest numeric metric reported by an active loop operator.");
    }
    for ([project, branch, op, metric], (_, _, value)) in newest {
        let labels = [("project", project), ("branch", branch), ("op", op), ("metric", metric)];
        page.sample("loop_metric", &labels, number(value));
    }
}
