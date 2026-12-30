//! Encodings of telemetry, and connections that stay open between scrapes.
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use tl_api::{LoopMetricPoint, Query, TelemetryReport};
use tl_core::{Result, invalid};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

use super::http::serve;
use super::otlp::OtlpExporter;
use super::prometheus::render_prometheus;
use crate::backend::GatewayBackend;
use crate::limits::QueryPermit;
use crate::session::GatewaySession;
use crate::telemetry::OtlpConfig;
use report::sample_report;

#[path = "../../tests/gateway/support/report.rs"]
mod report;

const SOON: Duration = Duration::from_secs(20);

#[test]
fn prometheus_escapes_labels_and_keeps_series_unique() {
    let mut report = sample_report();
    report.services[0].name = "a\"b\\c\nd".into();
    report.services[0].qps = 1.0;
    let again = tl_api::OnlineServiceStats { qps: f64::INFINITY, ..report.services[0].clone() };
    report.services.push(again);
    report.recent_loop_metrics.reverse();
    report.recent_loop_metrics[1].metrics.insert("bad".into(), f64::NAN);
    let text = render_prometheus(&report);
    let qps: Vec<_> = text.lines().filter(|line| line.starts_with("tensorlane_service_qps{")).collect();
    assert_eq!(qps, [r#"tensorlane_service_qps{service="a\"b\\c\nd",pool="gpu-a100"} +Inf"#]);
    // The newest value wins in any order, and a loop that reports no number has no series for it.
    assert!(
        text.contains("metric=\"loss\"} 0.42") && !text.contains("1.25") && !text.contains("NaN"),
        "{text}"
    );

    // After a restart, the loop counts from the start again.
    let [newest, _] = &report.recent_loop_metrics[..] else { panic!() };
    let mut restarted =
        LoopMetricPoint { iteration: 0, timestamp_ms: newest.timestamp_ms + 1, ..newest.clone() };
    restarted.metrics.insert("loss".into(), 7.5);
    report.recent_loop_metrics.insert(0, restarted);
    let text = render_prometheus(&report);
    assert!(text.contains("metric=\"loss\"} 7.5") && !text.contains("0.42"), "{text}");
}

/// A collector that takes everything. Returns the sizes of the requests so far.
async fn collector() -> (String, tokio::sync::mpsc::UnboundedReceiver<usize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (sizes, received) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = tokio::io::BufReader::new(stream);
        loop {
            let mut length = 0;
            loop {
                let mut line = String::new();
                if tokio::io::AsyncBufReadExt::read_line(&mut stream, &mut line).await.unwrap() == 0 {
                    return;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
                if line == "\r\n" {
                    break;
                }
            }
            stream.read_exact(&mut vec![0; length]).await.unwrap();
            stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}").await.unwrap();
            sizes.send(length).unwrap();
        }
    });
    (endpoint, received)
}

fn points(count: usize, run: &str) -> Vec<LoopMetricPoint> {
    let point = LoopMetricPoint { run_id: run.into(), ..sample_report().recent_loop_metrics[0].clone() };
    vec![point; count]
}

#[tokio::test]
async fn otlp_requests_stay_small() {
    let (endpoint, mut received) = collector().await;
    let config = OtlpConfig { flush_interval_ms: 600_000, ..OtlpConfig::new(endpoint) };
    let exporter = OtlpExporter::start(config).unwrap();
    // More than one batch takes, two that share no request, and two whose names make one too large.
    exporter.push_loop_metrics(points(6_000, "run"));
    exporter.push_loop_metrics(points(3_000, "run"));
    let long = "r".repeat(3 << 20);
    exporter.push_loop_metrics(points(1, &long));
    exporter.push_loop_metrics(points(1, &long));
    // One that no request can take.
    exporter.push_loop_metrics(points(1, &long.repeat(2)));
    exporter.trigger_flush();
    let mut sizes = Vec::new();
    for _ in 0..4 {
        sizes.push(timeout(SOON, received.recv()).await.expect("no request in time").unwrap());
    }
    assert!(sizes.iter().all(|size| *size <= 4 << 20), "{sizes:?}");
    timeout(SOON, async {
        while exporter.health().dropped_batches == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the last batch was not dropped");
    let health = exporter.health();
    assert_eq!((health.flushed_batches, health.dropped_batches, health.dropped_values), (4, 1, 1_000));
    exporter.shutdown().await;
}

/// Answers nothing, since `/healthz` asks for nothing.
struct Silent;

#[async_trait]
impl GatewayBackend for Silent {
    async fn authorize(&self, _: &str, _: &str) -> Result<GatewaySession> {
        Err(invalid("not asked"))
    }
    async fn execute_sql(&self, _: &GatewaySession, _: &Query, _: QueryPermit) -> Result<Vec<RecordBatch>> {
        Err(invalid("not asked"))
    }
    async fn telemetry(&self, _: Option<&str>) -> Result<TelemetryReport> {
        Err(invalid("not asked"))
    }
}

#[tokio::test]
async fn a_scraper_keeps_its_connection_while_it_asks() {
    let patience = Duration::from_millis(400);
    let (mut client, server) = tokio::io::duplex(4096);
    let serving = tokio::spawn(serve(server, Arc::new(Silent), patience));
    let started = tokio::time::Instant::now();
    while started.elapsed() < 2 * patience {
        client.write_all(b"GET /healthz HTTP/1.1\r\nhost: x\r\n\r\n").await.unwrap();
        let mut answer = Vec::new();
        while !answer.ends_with(b"ok\n") {
            assert_ne!(timeout(SOON, client.read_buf(&mut answer)).await.unwrap().unwrap(), 0);
        }
        tokio::time::sleep(patience / 10).await;
    }
    // One that asks for nothing any more has to connect again.
    assert_eq!(timeout(SOON, client.read(&mut [0])).await.unwrap().unwrap(), 0);
    serving.await.unwrap();
}
