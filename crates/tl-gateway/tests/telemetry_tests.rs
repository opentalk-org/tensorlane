//! End-to-end tests for Prometheus `/metrics` scraping and OTLP/HTTP JSON push
//! (including mock collector payload verification and blackhole/refused outage resilience).

use arrow_array::RecordBatch;
use http_body_util::{BodyExt, Full};
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tl_api::{LoopMetricPoint, OnlineServiceStats, TelemetryReport};
use tl_core::{Error, Map, Result};
use tl_gateway::{
    BoxFuture, GatewayBackend, GatewaySession, OtlpConfig, OtlpExporter, PROMETHEUS_CONTENT_TYPE,
    serve_metrics,
};
use tl_run::StoreId;
use tokio::net::TcpListener;

fn sample_report() -> TelemetryReport {
    TelemetryReport {
        store: StoreId("store-telemetry-1".into()),
        owner_term: 7,
        active_runs: 3,
        active_queries: 5,
        total_commits: 42,
        last_commit_age_s: 12,
        cache_hits: 900,
        cache_misses: 100,
        gc_reclaimed_bytes: 65_536,
        pending_uploads: 4,
        services: vec![OnlineServiceStats {
            name: "embedder".into(),
            pool_label: "gpu-a100".into(),
            replicas: 2,
            active_sessions: 8,
            in_flight: 11,
            retained_bytes: 1_048_576,
            total_calls: 5000,
            qps: 125.5,
            p50_ms: 4.2,
            p99_ms: 19.75,
            shadow_target: Some("logs:embed".into()),
            shadow_buffered: 10,
            shadow_flushed: 4990,
            shadow_dropped: 3,
        }],
        recent_loop_metrics: vec![
            LoopMetricPoint {
                project: "trainer".into(),
                branch: "main".into(),
                run_id: "run-1".into(),
                op: "train_step".into(),
                iteration: 1,
                timestamp_ms: 1_700_000_001_000,
                metrics: Map::from([("loss".into(), 1.25)]),
            },
            // Newer iteration for same series should win deduplication in Prometheus output.
            LoopMetricPoint {
                project: "trainer".into(),
                branch: "main".into(),
                run_id: "run-1".into(),
                op: "train_step".into(),
                iteration: 2,
                timestamp_ms: 1_700_000_002_000,
                metrics: Map::from([("loss".into(), 0.42), ("lr".into(), 0.001)]),
            },
        ],
    }
}

struct MetricsBackend {
    required_token: Option<String>,
    report: TelemetryReport,
}

impl GatewayBackend for MetricsBackend {
    fn authorize(&self, _token: &str, _database: &str) -> Result<GatewaySession> {
        Err(Error::PermissionDenied("not used".into()))
    }

    fn is_valid(&self, _token: &str) -> bool {
        true
    }

    fn execute_sql<'a>(
        &'a self,
        _session: &'a GatewaySession,
        _sql: &'a str,
    ) -> BoxFuture<'a, Result<Vec<RecordBatch>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn telemetry<'a>(&'a self, token: Option<&'a str>) -> BoxFuture<'a, Result<TelemetryReport>> {
        Box::pin(async move {
            if let Some(expected) = &self.required_token
                && token != Some(expected.as_str())
            {
                return Err(Error::PermissionDenied("missing or invalid bearer".into()));
            }
            Ok(self.report.clone())
        })
    }
}

#[tokio::test]
async fn prometheus_http_scrape_renders_valid_metrics_and_auth() {
    let backend =
        Arc::new(MetricsBackend { required_token: Some("metrics-tok".into()), report: sample_report() });
    let server = serve_metrics("127.0.0.1:0".parse().unwrap(), None, backend).await.unwrap();
    let base = format!("http://{}", server.local_addr());
    let client = reqwest::Client::new();

    // /healthz works without auth
    let health = client.get(format!("{base}/healthz")).send().await.unwrap();
    assert_eq!(health.status(), StatusCode::OK);
    assert_eq!(health.text().await.unwrap(), "ok\n");

    // /metrics requires bearer when configured
    let unauth = client.get(format!("{base}/metrics")).send().await.unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // Authenticated /metrics scrape returns valid Prometheus 0.0.4 text
    let resp = client
        .get(format!("{base}/metrics"))
        .header("authorization", "Bearer metrics-tok")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get("content-type").unwrap().to_str().unwrap(), PROMETHEUS_CONTENT_TYPE);
    let body = resp.text().await.unwrap();

    // Parse lines: ensure zero duplicate metric+label series and verify exact values.
    let mut seen_series = BTreeSet::new();
    for line in body.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (series, val) = line.rsplit_once(' ').expect("metric line must have value");
        assert!(val.parse::<f64>().is_ok(), "non-numeric value in line: {line}");
        assert!(seen_series.insert(series.to_owned()), "duplicate Prometheus series: {series}");
    }

    for expected in [
        "tensorlane_active_runs 3",
        "tensorlane_active_queries 5",
        "tensorlane_total_commits 42",
        "tensorlane_last_commit_age_seconds 12",
        "tensorlane_cache_hits_total 900",
        "tensorlane_cache_misses_total 100",
        "tensorlane_gc_reclaimed_bytes 65536",
        "tensorlane_pending_uploads 4",
        "tensorlane_service_replicas{service=\"embedder\",pool=\"gpu-a100\"} 2",
        "tensorlane_service_in_flight{service=\"embedder\",pool=\"gpu-a100\"} 11",
        "tensorlane_service_qps{service=\"embedder\",pool=\"gpu-a100\"} 125.5",
        "tensorlane_service_latency_ms{service=\"embedder\",pool=\"gpu-a100\",quantile=\"0.5\"} 4.2",
        "tensorlane_service_latency_ms{service=\"embedder\",pool=\"gpu-a100\",quantile=\"0.99\"} 19.75",
        "tensorlane_service_shadow_dropped_total{service=\"embedder\",pool=\"gpu-a100\"} 3",
        "tensorlane_loop_metric{project=\"trainer\",branch=\"main\",op=\"train_step\",metric=\"loss\"} 0.42",
        "tensorlane_loop_metric{project=\"trainer\",branch=\"main\",op=\"train_step\",metric=\"lr\"} 0.001",
    ] {
        assert!(body.contains(expected), "missing expected metric line `{expected}` in:\n{body}");
    }
    // Older iteration value (1.25) must NOT appear as a duplicate series.
    assert!(!body.contains("1.25"));

    server.shutdown().await;
}

#[tokio::test]
async fn otlp_exporter_pushes_runtime_and_loop_metrics_to_collector() {
    type ReceivedRequest = (String, Option<String>, Value);
    let received: Arc<Mutex<Vec<ReceivedRequest>>> = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let sink = received.clone();

    let collector = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { break };
            let sink = sink.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let sink = sink.clone();
                    async move {
                        let path = req.uri().path().to_owned();
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned);
                        let bytes = req.into_body().collect().await.unwrap().to_bytes();
                        let json: Value = serde_json::from_slice(&bytes).unwrap();
                        sink.lock().unwrap().push((path, auth, json));
                        Ok::<_, hyper::Error>(Response::new(Full::new(Bytes::from_static(b"{}"))))
                    }
                });
                let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
            });
        }
    });

    let mut cfg = OtlpConfig::new(format!("http://{addr}"));
    cfg.flush_interval_ms = 50;
    cfg.bearer_token = Some("otlp-key".into());
    let exporter = OtlpExporter::start(cfg).unwrap();

    exporter.push_runtime(sample_report());
    exporter.push_loop_metrics(vec![LoopMetricPoint {
        project: "trainer".into(),
        branch: "exp/lr".into(),
        run_id: "run-99".into(),
        op: "eval_step".into(),
        iteration: 17,
        timestamp_ms: 1_700_000_050_000,
        metrics: Map::from([("val_loss".into(), 0.31)]),
    }]);
    exporter.trigger_flush();

    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if exporter.health().flushed_batches >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let health = exporter.health();
    assert!(health.connected, "expected connected health: {health:?}");
    assert_eq!(health.dropped_batches, 0);
    assert!(health.flushed_batches >= 2);
    assert!(health.last_flush_ms.is_some());

    let payloads = received.lock().unwrap().clone();
    assert!(!payloads.is_empty());
    assert_eq!(payloads[0].0, "/v1/metrics");
    assert_eq!(payloads[0].1.as_deref(), Some("Bearer otlp-key"));

    let mut metric_names = Vec::new();
    let mut found_val_loss_attrs = false;
    for (_, _, doc) in &payloads {
        let rm = doc["resourceMetrics"].as_array().expect("resourceMetrics array");
        let metrics = rm[0]["scopeMetrics"][0]["metrics"].as_array().expect("metrics array");
        for m in metrics {
            let name = m["name"].as_str().unwrap().to_owned();
            if name == "tensorlane.loop.val_loss" {
                let dp = &m["gauge"]["dataPoints"][0];
                assert_eq!(dp["asDouble"].as_f64(), Some(0.31));
                let attrs = dp["attributes"].as_array().unwrap();
                let has = |k: &str, v: &str| {
                    attrs.iter().any(|a| {
                        a["key"] == k && (a["value"]["stringValue"] == v || a["value"]["intValue"] == v)
                    })
                };
                assert!(has("project", "trainer"));
                assert!(has("branch", "exp/lr"));
                assert!(has("run_id", "run-99"));
                assert!(has("op", "eval_step"));
                assert!(has("iteration", "17"));
                found_val_loss_attrs = true;
            }
            metric_names.push(name);
        }
    }
    assert!(metric_names.iter().any(|n| n == "tensorlane.active_runs"));
    assert!(metric_names.iter().any(|n| n == "tensorlane.cache_hits"));
    assert!(metric_names.iter().any(|n| n == "tensorlane.service.latency_ms"));
    assert!(found_val_loss_attrs, "missing live loop metric payload");

    exporter.shutdown().await;
    collector.abort();
}

#[tokio::test]
async fn otlp_outage_drops_oldest_without_blocking_push_or_shutdown() {
    // 1. Refused port: allocate ephemeral port then drop listener so connections refuse immediately.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = listener.local_addr().unwrap();
    drop(listener);

    let mut cfg = OtlpConfig::new(format!("http://{dead_addr}"));
    cfg.flush_interval_ms = 30;
    cfg.ring_capacity = 3;
    cfg.request_timeout_ms = 200;
    let exporter = OtlpExporter::start(cfg).unwrap();

    // Push 10 batches synchronously: must never block and must drop 7 oldest on overflow.
    let push_start = Instant::now();
    for _ in 0..10 {
        exporter.push_runtime(sample_report());
    }
    assert!(push_start.elapsed() < Duration::from_millis(50), "push blocked caller");

    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if exporter.health().dropped_batches >= 10 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let health = exporter.health();
    assert!(!health.connected);
    assert_eq!(health.flushed_batches, 0);
    assert_eq!(health.dropped_batches, 10);
    assert!(health.last_error.is_some());
    exporter.shutdown().await;

    // 2. Blackhole TCP listener (accepts socket, never sends HTTP response): shutdown must stay instant.
    let blackhole = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bh_addr = blackhole.local_addr().unwrap();
    let bh_task = tokio::spawn(async move {
        let mut sockets = Vec::new();
        while let Ok((sock, _)) = blackhole.accept().await {
            sockets.push(sock);
        }
    });

    let mut bh_cfg = OtlpConfig::new(format!("http://{bh_addr}"));
    bh_cfg.flush_interval_ms = 20;
    bh_cfg.request_timeout_ms = 5_000;
    let bh_exporter = OtlpExporter::start(bh_cfg).unwrap();
    bh_exporter.push_runtime(sample_report());
    bh_exporter.trigger_flush();
    tokio::time::sleep(Duration::from_millis(60)).await;

    let stop_start = Instant::now();
    bh_exporter.shutdown().await;
    assert!(
        stop_start.elapsed() < Duration::from_millis(500),
        "shutdown hung on blackhole collector: {:?}",
        stop_start.elapsed()
    );
    bh_task.abort();
}
