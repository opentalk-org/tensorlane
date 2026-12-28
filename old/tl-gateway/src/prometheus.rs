//! Prometheus text format (0.0.4) renderer and HTTP `/metrics` server.

use crate::GatewayBackend;
use http_body_util::Full;
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header,
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use std::{collections::BTreeMap, fmt::Write as _, net::SocketAddr, sync::Arc, time::Duration};
use tl_api::TelemetryReport;
use tl_core::{Error, Result, runtime};
use tl_net::TlsAcceptor;
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
    task::JoinHandle,
    time::timeout,
};

pub const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Render a `TelemetryReport` snapshot into Prometheus exposition format 0.0.4.
pub fn render_prometheus(report: &TelemetryReport) -> String {
    let mut out = String::with_capacity(2048);

    write_metric_header(&mut out, "tensorlane_active_runs", "gauge", "Active Tensorlane runs.");
    let _ = writeln!(out, "tensorlane_active_runs {}", report.active_runs);

    write_metric_header(&mut out, "tensorlane_active_queries", "gauge", "Active SQL queries.");
    let _ = writeln!(out, "tensorlane_active_queries {}", report.active_queries);

    write_metric_header(&mut out, "tensorlane_total_commits", "counter", "Total published commits.");
    let _ = writeln!(out, "tensorlane_total_commits {}", report.total_commits);

    write_metric_header(
        &mut out,
        "tensorlane_last_commit_age_seconds",
        "gauge",
        "Seconds since the most recent commit.",
    );
    let _ = writeln!(out, "tensorlane_last_commit_age_seconds {}", report.last_commit_age_s);

    write_metric_header(
        &mut out,
        "tensorlane_cache_hits_total",
        "counter",
        "Cumulative cache hits across runs.",
    );
    let _ = writeln!(out, "tensorlane_cache_hits_total {}", report.cache_hits);

    write_metric_header(
        &mut out,
        "tensorlane_cache_misses_total",
        "counter",
        "Cumulative cache misses across runs.",
    );
    let _ = writeln!(out, "tensorlane_cache_misses_total {}", report.cache_misses);

    write_metric_header(
        &mut out,
        "tensorlane_gc_reclaimed_bytes",
        "counter",
        "Total bytes reclaimed by garbage collection.",
    );
    let _ = writeln!(out, "tensorlane_gc_reclaimed_bytes {}", report.gc_reclaimed_bytes);

    write_metric_header(&mut out, "tensorlane_pending_uploads", "gauge", "Pending payload object uploads.");
    let _ = writeln!(out, "tensorlane_pending_uploads {}", report.pending_uploads);

    if !report.services.is_empty() {
        write_metric_header(
            &mut out,
            "tensorlane_service_replicas",
            "gauge",
            "Active replicas per online service.",
        );
        for svc in &report.services {
            let _ = writeln!(
                out,
                "tensorlane_service_replicas{{service=\"{}\",pool=\"{}\"}} {}",
                escape_label(&svc.name),
                escape_label(&svc.pool_label),
                svc.replicas
            );
        }

        write_metric_header(
            &mut out,
            "tensorlane_service_in_flight",
            "gauge",
            "In-flight requests per online service.",
        );
        for svc in &report.services {
            let _ = writeln!(
                out,
                "tensorlane_service_in_flight{{service=\"{}\",pool=\"{}\"}} {}",
                escape_label(&svc.name),
                escape_label(&svc.pool_label),
                svc.in_flight
            );
        }

        write_metric_header(
            &mut out,
            "tensorlane_service_qps",
            "gauge",
            "Observed queries per second per online service.",
        );
        for svc in &report.services {
            let _ = writeln!(
                out,
                "tensorlane_service_qps{{service=\"{}\",pool=\"{}\"}} {}",
                escape_label(&svc.name),
                escape_label(&svc.pool_label),
                format_f64(svc.qps)
            );
        }

        write_metric_header(
            &mut out,
            "tensorlane_service_latency_ms",
            "gauge",
            "Service request latency quantiles in milliseconds.",
        );
        for svc in &report.services {
            let name = escape_label(&svc.name);
            let pool = escape_label(&svc.pool_label);
            let _ = writeln!(
                out,
                "tensorlane_service_latency_ms{{service=\"{name}\",pool=\"{pool}\",quantile=\"0.5\"}} {}",
                format_f64(svc.p50_ms)
            );
            let _ = writeln!(
                out,
                "tensorlane_service_latency_ms{{service=\"{name}\",pool=\"{pool}\",quantile=\"0.99\"}} {}",
                format_f64(svc.p99_ms)
            );
        }

        write_metric_header(
            &mut out,
            "tensorlane_service_shadow_dropped_total",
            "counter",
            "Dropped shadow-log batches per online service.",
        );
        for svc in &report.services {
            let _ = writeln!(
                out,
                "tensorlane_service_shadow_dropped_total{{service=\"{}\",pool=\"{}\"}} {}",
                escape_label(&svc.name),
                escape_label(&svc.pool_label),
                svc.shadow_dropped
            );
        }
    }

    // Deduplicate loop metrics by (project, branch, op, metric), keeping the newest sample.
    type LoopKey<'a> = (&'a str, &'a str, &'a str, &'a str);
    type LoopSample = (u32, u64, f64);
    let mut latest_loop: BTreeMap<LoopKey<'_>, LoopSample> = BTreeMap::new();
    for pt in &report.recent_loop_metrics {
        for (metric, &val) in &pt.metrics {
            if !val.is_finite() {
                continue;
            }
            let key = (pt.project.as_str(), pt.branch.as_str(), pt.op.as_str(), metric.as_str());
            let replace =
                latest_loop.get(&key).is_none_or(|&(it, ts, _)| (pt.iteration, pt.timestamp_ms) >= (it, ts));
            if replace {
                latest_loop.insert(key, (pt.iteration, pt.timestamp_ms, val));
            }
        }
    }
    if !latest_loop.is_empty() {
        write_metric_header(
            &mut out,
            "tensorlane_loop_metric",
            "gauge",
            "Latest numeric metric reported by an active loop operator.",
        );
        for ((project, branch, op, metric), (_, _, val)) in latest_loop {
            let _ = writeln!(
                out,
                "tensorlane_loop_metric{{project=\"{}\",branch=\"{}\",op=\"{}\",metric=\"{}\"}} {}",
                escape_label(project),
                escape_label(branch),
                escape_label(op),
                escape_label(metric),
                format_f64(val)
            );
        }
    }

    out
}

fn write_metric_header(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
}

fn escape_label(s: &str) -> String {
    let mut escaped = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            c => escaped.push(c),
        }
    }
    escaped
}

fn format_f64(v: f64) -> String {
    if v.is_nan() {
        "NaN".into()
    } else if v.is_infinite() {
        if v.is_sign_positive() { "+Inf".into() } else { "-Inf".into() }
    } else {
        format!("{v}")
    }
}

/// Running Prometheus HTTP server handle.
pub struct MetricsServer {
    addr: SocketAddr,
    shutdown: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl MetricsServer {
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub async fn shutdown(self) {
        let _ = self.shutdown.send(true);
        let _ = self.task.await;
    }
}

/// Bind and serve `GET /metrics` (Prometheus 0.0.4) and `GET /healthz`.
pub async fn serve_metrics<B: GatewayBackend>(
    listen: SocketAddr,
    tls: Option<TlsAcceptor>,
    backend: Arc<B>,
) -> Result<MetricsServer> {
    let listener = TcpListener::bind(listen).await.map_err(runtime)?;
    let addr = listener.local_addr().map_err(runtime)?;
    let (shutdown, mut shutdown_rx) = watch::channel(false);
    let permits = Arc::new(Semaphore::new(64));

    let task = tokio::spawn(async move {
        let mut active = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                accepted = listener.accept() => {
                    let Ok((stream, _peer)) = accepted else { continue };
                    let Ok(permit) = permits.clone().try_acquire_owned() else {
                        drop(stream);
                        continue;
                    };
                    let backend = backend.clone();
                    let tls = tls.clone();
                    let mut conn_stop = shutdown_rx.clone();
                    active.spawn(async move {
                        let _permit = permit;
                        let svc = service_fn(move |req| handle_http(backend.clone(), req));
                        let conn_fut = async move {
                            if let Some(acceptor) = tls {
                                let Ok(Ok(tls_stream)) =
                                    timeout(Duration::from_secs(10), acceptor.accept(stream)).await
                                else {
                                    return;
                                };
                                let _ = http1::Builder::new()
                                    .serve_connection(TokioIo::new(tls_stream), svc)
                                    .await;
                            } else {
                                let _ = http1::Builder::new()
                                    .serve_connection(TokioIo::new(stream), svc)
                                    .await;
                            }
                        };
                        tokio::select! {
                            _ = conn_stop.changed() => {}
                            _ = timeout(Duration::from_secs(30), conn_fut) => {}
                        }
                    });
                }
            }
            while active.try_join_next().is_some() {}
        }
        active.shutdown().await;
    });

    Ok(MetricsServer { addr, shutdown, task })
}

async fn handle_http<B: GatewayBackend>(
    backend: Arc<B>,
    req: Request<Incoming>,
) -> std::result::Result<Response<Full<Bytes>>, hyper::Error> {
    if req.method() != Method::GET {
        return Ok(text_response(StatusCode::METHOD_NOT_ALLOWED, "text/plain", "method not allowed\n"));
    }
    match req.uri().path() {
        "/healthz" => Ok(text_response(StatusCode::OK, "text/plain; charset=utf-8", "ok\n")),
        "/metrics" => {
            let token = req
                .headers()
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.strip_prefix("Bearer ").or_else(|| s.strip_prefix("bearer ")));
            match timeout(Duration::from_secs(10), backend.telemetry(token)).await {
                Ok(Ok(report)) => {
                    let body = render_prometheus(&report);
                    Ok(text_response(StatusCode::OK, PROMETHEUS_CONTENT_TYPE, body))
                }
                Ok(Err(Error::PermissionDenied(msg))) => {
                    Ok(text_response(StatusCode::UNAUTHORIZED, "text/plain", format!("{msg}\n")))
                }
                Ok(Err(err)) => {
                    Ok(text_response(StatusCode::SERVICE_UNAVAILABLE, "text/plain", format!("{err}\n")))
                }
                Err(_) => Ok(text_response(
                    StatusCode::GATEWAY_TIMEOUT,
                    "text/plain",
                    "telemetry snapshot timed out\n",
                )),
            }
        }
        _ => Ok(text_response(StatusCode::NOT_FOUND, "text/plain", "not found\n")),
    }
}

fn text_response(status: StatusCode, content_type: &str, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .body(Full::new(body.into()))
        .expect("static HTTP response headers are valid")
}
