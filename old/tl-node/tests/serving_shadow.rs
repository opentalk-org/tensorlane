//! Integration tests for `tl-node` serving pools, non-blocking ring-buffer
//! shadow-logging, binary blob offloading, and lock-free loop metric collection.
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tl_core::{Map, Result, Set, raw_hash};
use tl_node::{
    LoopMetricPoint, MAX_IN_FLIGHT_CAP, MAX_RETAINED_BYTES, MetricCollector, ServiceSpec, ServingPool,
    ShadowConfig, ShadowLogger, ShadowRecord, encode_blob_ref, offload_binary_payloads,
};
use tokio::sync::Notify;

fn make_record(idx: usize) -> ShadowRecord {
    ShadowRecord {
        request_id: format!("req-{idx}"),
        timestamp_ms: 1_700_000_000_000 + idx as u64,
        actor_rev: "voice-asr@v1".into(),
        inputs: serde_json::json!({"turn": idx}),
        outputs: serde_json::json!({"text": "ok"}),
        latency_ms: 0.0,
        error: None,
        binary_payloads: Map::new(),
        blob_refs: Map::new(),
    }
}

#[tokio::test]
async fn shadow_logging_adds_sub_millisecond_latency_overhead() -> Result<()> {
    let flushed = Arc::new(AtomicUsize::new(0));
    let flushed_sink = Arc::clone(&flushed);
    let shadow = ShadowLogger::start(
        ShadowConfig {
            target_table: "voice.tlane:shadow_calls".into(),
            branch: "main".into(),
            flush_interval_ms: 10,
            max_batch_rows: 64,
            ring_capacity: 2048,
        },
        move |batch| {
            let counter = Arc::clone(&flushed_sink);
            async move {
                let n = batch.len();
                counter.fetch_add(n, Ordering::Relaxed);
                Ok(n)
            }
        },
    )?;

    let pool = ServingPool::new("serving")?;
    pool.register(ServiceSpec::new("plain", 2, 100_000, 64), None)?;
    pool.register(ServiceSpec::new("shadowed", 2, 100_000, 64), Some(shadow.clone()))?;

    let calls = 1_000;
    for i in 0..calls {
        let permit = pool.admit("plain", 512)?;
        std::hint::black_box(i * 31);
        drop(permit);
    }
    for i in 0..calls {
        let permit = pool.admit("shadowed", 512)?;
        std::hint::black_box(i * 31);
        permit.finish(make_record(i));
    }

    shadow.shutdown().await;
    let plain = pool.snapshot("plain")?;
    let shadowed = pool.snapshot("shadowed")?;
    assert_eq!(plain.total_calls, calls as u64);
    assert_eq!(shadowed.total_calls, calls as u64);
    assert_eq!(flushed.load(Ordering::Relaxed), calls);
    assert_eq!(shadowed.shadow_flushed, calls as u64);
    assert_eq!(shadowed.shadow_dropped, 0);
    assert!(shadowed.p50_ms > 0.0, "expected measured non-zero latency including shadow enqueue");
    assert!(
        (shadowed.p50_ms - plain.p50_ms).abs() < 1.0,
        "p50 overhead >= 1ms: shadowed={}ms plain={}ms",
        shadowed.p50_ms,
        plain.p50_ms
    );
    assert!(
        (shadowed.p99_ms - plain.p99_ms).abs() < 1.0,
        "p99 overhead >= 1ms: shadowed={}ms plain={}ms",
        shadowed.p99_ms,
        plain.p99_ms
    );
    Ok(())
}

#[tokio::test]
async fn blocked_flush_sink_completes_1200_calls_without_stalls_and_exact_drops() -> Result<()> {
    let gate = Arc::new(Notify::new());
    let unblocked = Arc::new(AtomicBool::new(false));
    let sink_entered = Arc::new(Notify::new());
    let gate_clone = Arc::clone(&gate);
    let unblocked_clone = Arc::clone(&unblocked);
    let entered_clone = Arc::clone(&sink_entered);
    let shadow = ShadowLogger::start(
        ShadowConfig {
            target_table: "voice.tlane:blocked_calls".into(),
            branch: "main".into(),
            flush_interval_ms: 5,
            max_batch_rows: 16,
            ring_capacity: 64,
        },
        move |batch| {
            let gate = Arc::clone(&gate_clone);
            let unblocked = Arc::clone(&unblocked_clone);
            let entered = Arc::clone(&entered_clone);
            async move {
                entered.notify_one();
                while !unblocked.load(Ordering::Acquire) {
                    gate.notified().await;
                }
                Ok(batch.len())
            }
        },
    )?;

    let pool = ServingPool::new("serving")?;
    pool.register(ServiceSpec::new("voice_asr", 4, 100_000, 64), Some(shadow.clone()))?;

    // Trigger the first flush batch and wait until the sink is actively blocked.
    for i in 0..16 {
        let permit = pool.admit("voice_asr", 256)?;
        permit.finish(make_record(i));
    }
    tokio::time::timeout(Duration::from_secs(2), sink_entered.notified())
        .await
        .expect("flusher entered blocked sink");

    // Flood 1,200 more calls while the sink is completely stalled.
    let started = Instant::now();
    for i in 16..1216 {
        let permit = pool.admit("voice_asr", 256)?;
        permit.finish(make_record(i));
    }
    let elapsed = started.elapsed();
    assert!(elapsed < Duration::from_millis(500), "blocked shadow sink stalled online RPCs: {elapsed:?}");

    let st = shadow.stats();
    assert_eq!(st.recorded, 1216);
    assert_eq!(st.flushed, 0);
    assert_eq!(st.in_flight, 16);
    assert_eq!(st.buffered, 64);
    assert_eq!(st.dropped, 1216 - 16 - 64);
    assert_eq!(st.flushed + st.in_flight + st.buffered + st.dropped, st.recorded);

    let snap = pool.snapshot("voice_asr")?;
    assert_eq!(snap.total_calls, 1216);
    assert_eq!(snap.shadow_dropped, st.dropped);
    assert_eq!(snap.shadow_buffered, 64);

    // Unblock sink and confirm graceful drain flushes in-flight + remaining buffered.
    unblocked.store(true, Ordering::Release);
    gate.notify_waiters();
    shadow.shutdown().await;
    let final_st = shadow.stats();
    assert_eq!(final_st.flushed, 16 + 64);
    assert_eq!(final_st.buffered, 0);
    assert_eq!(final_st.dropped, 1216 - 16 - 64);

    // Also prove shutdown_with_timeout never hangs when a sink stays permanently blocked.
    let stuck = ShadowLogger::start(
        ShadowConfig {
            target_table: "voice.tlane:stuck".into(),
            branch: "main".into(),
            flush_interval_ms: 5,
            max_batch_rows: 1,
            ring_capacity: 8,
        },
        |_batch| async { std::future::pending::<Result<usize>>().await },
    )?;
    stuck.try_record(make_record(0));
    tokio::time::sleep(Duration::from_millis(15)).await;
    let shutdown_start = Instant::now();
    stuck.shutdown_with_timeout(Duration::from_millis(40)).await;
    assert!(shutdown_start.elapsed() < Duration::from_millis(300), "stalled sink hung shutdown");
    assert_eq!(stuck.stats().dropped, 1);
    Ok(())
}

#[test]
fn bounds_enforce_max_qps_in_flight_64_retained_64mib_and_drain() -> Result<()> {
    let pool = ServingPool::new("serving")?;
    // Requesting max_in_flight=128 must be strictly capped at 64.
    pool.register(ServiceSpec::new("scorer", 2, 10_000, 128), None)?;

    let mut held = Vec::new();
    for _ in 0..MAX_IN_FLIGHT_CAP {
        held.push(pool.admit("scorer", 1024)?);
    }
    assert!(pool.admit("scorer", 1024).is_err(), "65th concurrent call must fail fast");
    assert_eq!(pool.snapshot("scorer")?.in_flight, MAX_IN_FLIGHT_CAP);
    held.pop();
    let extra = pool.admit("scorer", 1024)?;
    drop(extra);
    held.clear();
    assert_eq!(pool.snapshot("scorer")?.in_flight, 0);
    assert_eq!(pool.snapshot("scorer")?.retained_bytes, 0);

    // Retained bytes cap: 64 MiB total across in-flight calls and per-call.
    let single_too_large = pool.admit("scorer", MAX_RETAINED_BYTES + 1);
    assert!(single_too_large.is_err(), "payload > 64 MiB must fail fast");
    let p1 = pool.admit("scorer", 32 << 20)?;
    let p2 = pool.admit("scorer", 32 << 20)?;
    assert_eq!(pool.snapshot("scorer")?.retained_bytes, MAX_RETAINED_BYTES);
    assert!(pool.admit("scorer", 1).is_err(), "exceeding 64 MiB retained must fail fast");
    drop((p1, p2));
    assert_eq!(pool.snapshot("scorer")?.retained_bytes, 0);

    // Sliding-window max_qps = 5 rejects 6th call immediately.
    pool.register(ServiceSpec::new("throttled", 1, 5, 64), None)?;
    for _ in 0..5 {
        let p = pool.admit("throttled", 64)?;
        drop(p);
    }
    let err = pool.admit("throttled", 64).err().expect("6th call must hit QPS limit");
    assert!(err.to_string().contains("429"), "expected 429 rate limit error, got {err}");

    // Sessions, scale, and drain.
    let session = pool.open_session("scorer")?;
    assert_eq!(pool.snapshot("scorer")?.active_sessions, 1);
    pool.scale("scorer", 4)?;
    assert_eq!(pool.snapshot("scorer")?.replicas, 4);
    let active_call = pool.admit("scorer", 128)?;
    pool.drain("scorer")?;
    assert!(pool.snapshot("scorer")?.draining);
    assert_eq!(pool.snapshot("scorer")?.replicas, 0);
    assert!(pool.admit("scorer", 128).is_err(), "draining service must reject new calls");
    assert!(pool.open_session("scorer").is_err(), "draining service must reject new sessions");
    drop(active_call);
    drop(session);
    assert_eq!(pool.snapshot("scorer")?.in_flight, 0);
    assert_eq!(pool.snapshot("scorer")?.active_sessions, 0);
    Ok(())
}

#[test]
fn serving_pool_rejects_training_and_batch_labels() {
    assert!(ServingPool::new("training").is_err());
    assert!(ServingPool::new("batch").is_err());
    assert!(
        ServingPool::with_labels("serving", Set::from(["serving".to_owned(), "training".to_owned()]))
            .is_err()
    );
    let pool = ServingPool::new("serving").unwrap();
    let mut spec = ServiceSpec::new("bad", 1, 100, 8);
    spec.pool_label = "training".into();
    assert!(pool.register(spec, None).is_err());
}

#[tokio::test]
async fn binary_payload_offload_produces_canonical_52_byte_blob_ref() -> Result<()> {
    let audio_bytes = vec![0xABu8; 4096];
    let mut rec = make_record(1);
    rec.binary_payloads.insert("user_audio".into(), audio_bytes.clone());
    let uploaded = Arc::new(Mutex::new(Vec::new()));
    let uploaded_ref = Arc::clone(&uploaded);
    let mut batch = vec![rec];
    let count = offload_binary_payloads(&mut batch, |field, bytes| {
        let store = Arc::clone(&uploaded_ref);
        async move {
            let desc = encode_blob_ref(&bytes, [7u8; 12]);
            store.lock().unwrap().push((field, bytes.len(), desc));
            Ok(desc)
        }
    })
    .await?;
    assert_eq!(count, 1);
    assert!(batch[0].binary_payloads.is_empty());
    let desc = batch[0].blob_refs.get("user_audio").expect("blob ref attached");
    assert_eq!(desc.len(), 52);
    assert_eq!(&desc[..32], &raw_hash(&audio_bytes));
    assert_eq!(&desc[32..44], &[7u8; 12]);
    assert_eq!(u64::from_le_bytes(desc[44..52].try_into().unwrap()), 4096);
    Ok(())
}

#[test]
fn metric_collector_tracks_lock_free_counters_and_drop_oldest_loop_ring() {
    let collector = MetricCollector::new(8);
    collector.record_calls(100);
    collector.record_call_errors(3);
    collector.record_bytes_transferred(65_536);
    collector.set_active_leases(4);
    collector.set_upload_queue_depth(2);
    collector.set_warm_workers(6);

    for iter in 0..20u32 {
        collector.record_loop_point(LoopMetricPoint {
            project: "demo".into(),
            branch: "main".into(),
            run_id: "run-1".into(),
            op: "train_step".into(),
            iteration: iter,
            timestamp_ms: 1_700_000_000_000 + iter as u64,
            metrics: Map::from([("loss".into(), 1.0 / (iter + 1) as f64)]),
        });
    }

    let c = collector.counters();
    assert_eq!(c.calls_total, 100);
    assert_eq!(c.call_errors, 3);
    assert_eq!(c.bytes_transferred, 65_536);
    assert_eq!(c.active_leases, 4);
    assert_eq!(c.upload_queue_depth, 2);
    assert_eq!(c.warm_workers, 6);
    assert_eq!(c.loop_points_emitted, 20);
    assert_eq!(c.loop_points_buffered, 8);
    assert_eq!(c.loop_points_dropped, 12);

    let drained = collector.drain_loop_metrics(5);
    let iters: Vec<u32> = drained.iter().map(|p| p.iteration).collect();
    assert_eq!(iters, vec![12, 13, 14, 15, 16]);
    assert_eq!(collector.counters().loop_points_buffered, 3);
    let rest: Vec<u32> = collector.snapshot_loop_metrics().iter().map(|p| p.iteration).collect();
    assert_eq!(rest, vec![17, 18, 19]);
}
