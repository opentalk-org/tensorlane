//! Telemetry with a value in every field.
use tl_api::{LoopMetricPoint, OnlineServiceStats, TelemetryReport, WorkerStats};
use tl_core::Map;
use tl_run::StoreId;

pub fn sample_report() -> TelemetryReport {
    let point = |iteration, timestamp_ms, metrics| LoopMetricPoint {
        project: "trainer".into(),
        branch: "main".into(),
        run_id: "run-1".into(),
        op: "train_step".into(),
        iteration,
        timestamp_ms,
        metrics,
    };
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
            point(1, 1_700_000_001_000, Map::from([("loss".into(), 1.25)])),
            point(2, 1_700_000_002_000, Map::from([("loss".into(), 0.42), ("lr".into(), 0.001)])),
        ],
        worker: Some(WorkerStats {
            active_units: 2,
            completed_units: 70,
            failed_units: 6,
            calls: 800,
            call_errors: 9,
            bytes_in: 1000,
            bytes_out: 2000,
            spilled_bytes: 300,
        }),
    }
}
