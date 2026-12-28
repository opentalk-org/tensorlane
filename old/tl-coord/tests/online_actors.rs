//! End-to-end integration tests for `Project<S>` online actor/op services,
//! asynchronous shadow-logging into real `external` tables, serving-vs-training
//! pool isolation, admission bounds, and live `TelemetryReport` snapshots.
use arrow_array::{Float64Array, RecordBatch, StringArray};
use futures::TryStreamExt;
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tl_api::{LoopMetricPoint, NodeCapacity, OnlineServiceConfig, ShadowLogConfig, SubscribeRequest};
use tl_coord::Project;
use tl_core::{Map, Result, Set};
use tl_graph::LineageId;
use tl_pack::{ArtifactReader, Scoped};
use tl_run::{Caller, NodeHealth, NodeUsage};
use tl_storage::Local;
use tl_store::Store;
use tl_work::Scan;

fn init_shadow_repo(path: &Path) -> Result<PathBuf> {
    let status = std::process::Command::new("git").args(["init", "-q"]).current_dir(path).status().unwrap();
    assert!(status.success(), "git init");
    let dir = tl_repo::init(path)?;
    let src = "external shadow_calls: { key request_id:str, timestamp_ms:int, actor_rev:str, inputs:str, outputs:str, latency_ms:float, error:str? }\n";
    std::fs::write(dir.join("voice.tlane"), src).unwrap();
    let mut vfs = tl_source::InMemoryVfs::default();
    vfs.add("voice.tlane", src.as_bytes().to_vec());
    let mut fresh = |name: &str| tl_core::digest("shadow-test-root", [dir.to_string_lossy().as_ref(), name]);
    let roots = tl_lang::allocate_roots(&vfs, &Map::new(), &mut fresh)?;
    let mut lock = String::new();
    for (name, root) in roots {
        lock += &format!("[roots.\"{name}\"]\nid = \"{}\"\nschema = \"{}\"\n\n", root.id, root.schema);
    }
    std::fs::write(dir.join("tl.lock"), lock).unwrap();
    Ok(dir)
}

type TestEnv = (tempfile::TempDir, PathBuf, Store<Local>, Project<Local>, Caller);

fn test_project() -> Result<TestEnv> {
    let dir = tempfile::tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    let store_dir = dir.path().join("store");
    std::fs::create_dir_all(&repo_root).unwrap();
    std::fs::create_dir_all(&store_dir).unwrap();
    let repo = init_shadow_repo(&repo_root)?;
    let (local, _) = Local::open(store_dir.join("objects"), 4, 128 << 20)?;
    let store = Store::create(store_dir.join("catalog"), local)?;
    let caller = Caller::unlimited("operator", store.store().clone());
    let project = Project::new(store.clone(), repo.clone(), store_dir)?;
    Ok((dir, repo, store, project, caller))
}

fn node_cap(slots: usize, available: usize) -> NodeCapacity {
    NodeCapacity {
        usage: NodeUsage::default(),
        cpu_millis: 4000,
        ram_bytes: 16 << 30,
        disk_bytes: 100 << 30,
        gpu_millis: 1000,
        gpus: 1,
        vram_bytes: Some(24 << 30),
        slots,
        available,
        last_seen_ms: 1_700_000_000_000,
        health: NodeHealth::of(slots, available),
    }
}

fn svc_cfg(
    name: &str,
    pool: &str,
    replicas: u32,
    max_qps: u32,
    max_in_flight: u32,
    shadow_log: Option<ShadowLogConfig>,
) -> OnlineServiceConfig {
    OnlineServiceConfig {
        actor_name: name.into(),
        pool_label: pool.into(),
        replicas,
        max_qps,
        max_in_flight,
        shadow_log,
    }
}

#[tokio::test]
async fn shadow_logging_commits_to_real_external_table_with_sub_ms_overhead() -> Result<()> {
    let (_dir, repo, store, project, caller) = test_project()?;

    let mut sub_rx = project
        .subscribe(
            &caller,
            SubscribeRequest { branch: "main".into(), table: "voice.tlane:shadow_calls".into(), since: None },
        )
        .await?;

    project.register_online_service(&caller, svc_cfg("asr_plain", "serving", 2, 100_000, 64, None))?;
    project.register_online_service(
        &caller,
        svc_cfg(
            "asr_shadow",
            "serving",
            2,
            100_000,
            64,
            Some(ShadowLogConfig {
                target_table: "voice.tlane:shadow_calls".into(),
                branch: "main".into(),
                flush_interval_ms: 15,
                max_batch_rows: 50,
                ring_capacity: 1024,
            }),
        ),
    )?;

    let calls = 200usize;
    for i in 0..calls {
        let g = project.admit_online_call(&caller, "asr_plain", 512)?;
        std::hint::black_box(i * 17);
        g.complete(serde_json::json!({"idx": i}), serde_json::json!({"ok": true, "idx": i}), None);
    }
    for i in 0..calls {
        let g = project.admit_online_call(&caller, "asr_shadow", 512)?;
        std::hint::black_box(i * 17);
        g.complete_with_meta(
            format!("req-{i}"),
            "asr@v2".into(),
            serde_json::json!({"idx": i}),
            serde_json::json!({"ok": true, "idx": i}),
            None,
        );
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let svcs = project.online_services(&caller)?;
        let sh = svcs.iter().find(|s| s.name == "asr_shadow").unwrap();
        if sh.shadow_flushed == calls as u64 {
            break;
        }
        assert!(Instant::now() < deadline, "shadow log did not flush in time: {sh:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Confirm subscriber woke up via notify_head on shadow commits.
    let (delta, _) = tokio::time::timeout(Duration::from_secs(2), sub_rx.recv())
        .await
        .expect("subscriber should wake on shadow commit")
        .unwrap()?;
    assert!(delta.rows_added > 0);
    assert_eq!(delta.table, "voice.tlane:shadow_calls");

    let svcs = project.online_services(&caller)?;
    let plain = svcs.iter().find(|s| s.name == "asr_plain").unwrap();
    let shadow = svcs.iter().find(|s| s.name == "asr_shadow").unwrap();
    assert_eq!(shadow.shadow_flushed, calls as u64);
    assert_eq!(shadow.shadow_dropped, 0);
    assert_eq!(shadow.shadow_target.as_deref(), Some("voice.tlane:shadow_calls"));
    assert!(shadow.p50_ms > 0.0, "expected non-zero measured latency");
    assert!(
        (shadow.p50_ms - plain.p50_ms).abs() < 1.0,
        "p50 shadow overhead >= 1ms: shadow={} plain={}",
        shadow.p50_ms,
        plain.p50_ms
    );
    assert!(
        (shadow.p99_ms - plain.p99_ms).abs() < 1.0,
        "p99 shadow overhead >= 1ms: shadow={} plain={}",
        shadow.p99_ms,
        plain.p99_ms
    );

    // Confirm real compiled TargetPort (never fabricated raw table name) and real git_sha reused across batches.
    let snap = store.history().snapshot("main")?;
    assert!(!snap.nodes.contains_key(&LineageId("voice.tlane:shadow_calls".into())));
    let git_check = std::process::Command::new("git")
        .args(["cat-file", "-t", &snap.git.git_sha])
        .current_dir(&repo)
        .output()
        .unwrap();
    assert!(git_check.status.success() && git_check.stdout.trim_ascii() == b"commit");
    if let Some(parent_id) = snap.parent.as_deref() {
        assert_eq!(store.history().snapshot(parent_id)?.git.git_sha, snap.git.git_sha);
    }

    // Scan committed rows back from the real external table and assert actual values.
    let node = snap.nodes.values().next().expect("compiled shadow external node");
    let tbl = &node.tables[""];
    let root = tbl.root.as_ref().expect("committed table root");
    assert_eq!(root.rows, calls as u64);
    let batches: Vec<RecordBatch> = store
        .scan(Scan { root: &root.content, schema: &tbl.schema, projection: &[0, 3, 4, 5] })
        .try_collect()
        .await?;
    let mut seen = Map::new();
    for b in batches {
        let reqs = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let ins = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        let outs = b.column(2).as_any().downcast_ref::<StringArray>().unwrap();
        let lats = b.column(3).as_any().downcast_ref::<Float64Array>().unwrap();
        for r in 0..b.num_rows() {
            seen.insert(
                reqs.value(r).to_owned(),
                (ins.value(r).to_owned(), outs.value(r).to_owned(), lats.value(r)),
            );
        }
    }
    assert_eq!(seen.len(), calls);
    for i in 0..calls {
        let (inp, out, lat) = seen.get(&format!("req-{i}")).expect("missing shadow row");
        assert_eq!(serde_json::from_str::<serde_json::Value>(inp).unwrap(), serde_json::json!({"idx": i}));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(out).unwrap(),
            serde_json::json!({"ok": true, "idx": i})
        );
        assert!(lat.is_finite() && *lat >= 0.0 && *lat < 50.0, "unexpected latency_ms={lat}");
    }
    assert!(project.telemetry(&caller)?.total_commits >= 1);
    Ok(())
}

#[tokio::test]
async fn blocked_shadow_sink_never_stalls_1050_calls_and_reports_exact_drops() -> Result<()> {
    let (_dir, _repo, _store, project, caller) = test_project()?;
    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let entered_sink = std::sync::Arc::clone(&entered);

    project.register_online_service_with_sink(
        &caller,
        OnlineServiceConfig {
            actor_name: "live_qc".into(),
            pool_label: "serving".into(),
            replicas: 4,
            max_qps: 100_000,
            max_in_flight: 64,
            shadow_log: Some(ShadowLogConfig {
                target_table: "voice.tlane:shadow_calls".into(),
                branch: "main".into(),
                flush_interval_ms: 5,
                max_batch_rows: 16,
                ring_capacity: 64,
            }),
        },
        move |_batch| {
            let entered = std::sync::Arc::clone(&entered_sink);
            async move {
                entered.notify_one();
                std::future::pending::<Result<usize>>().await
            }
        },
    )?;

    for i in 0..16 {
        let g = project.admit_online_call(&caller, "live_qc", 128)?;
        g.complete(serde_json::json!({"i": i}), serde_json::json!({"pass": true}), None);
    }
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("background flusher entered blocked sink");

    let started = Instant::now();
    for i in 16..1050 {
        let g = project.admit_online_call(&caller, "live_qc", 128)?;
        g.complete(serde_json::json!({"i": i}), serde_json::json!({"pass": true}), None);
    }
    assert!(started.elapsed() < Duration::from_millis(500), "blocked sink stalled calls");

    let qc = project.online_services(&caller)?.into_iter().find(|s| s.name == "live_qc").unwrap();
    assert_eq!(
        (qc.total_calls, qc.shadow_flushed, qc.shadow_buffered, qc.shadow_dropped),
        (1050, 0, 64, 1050 - 16 - 64)
    );

    // Prove shutdown_with_timeout never hangs on a permanently stalled sink and accounts all drops.
    let shut_start = Instant::now();
    project.shutdown_online_service(&caller, "live_qc", Duration::from_millis(40)).await?;
    assert!(shut_start.elapsed() < Duration::from_millis(300), "stalled sink hung shutdown");
    let after = project.online_services(&caller)?.into_iter().find(|s| s.name == "live_qc").unwrap();
    assert_eq!((after.shadow_buffered, after.shadow_dropped), (0, 1050));
    Ok(())
}

#[tokio::test]
async fn admission_enforces_qps_in_flight_64_retained_64mib_scale_drain_and_auth() -> Result<()> {
    let (_dir, _repo, _store, project, caller) = test_project()?;
    let wrong_caller = Caller::unlimited("intruder", tl_run::StoreId("other".into()));
    assert!(project.online_services(&wrong_caller).is_err());

    assert!(project.register_online_service(&caller, svc_cfg("bad", "training", 1, 100, 16, None)).is_err());
    project.register_online_service(&caller, svc_cfg("scorer", "serving", 2, 10_000, 100, None))?;

    let mut guards = Vec::new();
    for _ in 0..64 {
        guards.push(project.admit_online_call(&caller, "scorer", 1024)?);
    }
    assert!(project.admit_online_call(&caller, "scorer", 1024).is_err(), "65th call must fail");
    guards.clear();

    assert!(project.admit_online_call(&caller, "scorer", (64 << 20) + 1).is_err());
    let g1 = project.admit_online_call(&caller, "scorer", 32 << 20)?;
    let g2 = project.admit_online_call(&caller, "scorer", 32 << 20)?;
    assert!(project.admit_online_call(&caller, "scorer", 1).is_err());
    drop((g1, g2));

    project.register_online_service(&caller, svc_cfg("limited", "serving", 1, 4, 64, None))?;
    for _ in 0..4 {
        drop(project.admit_online_call(&caller, "limited", 64)?);
    }
    assert!(project.admit_online_call(&caller, "limited", 64).is_err());

    project.scale_online_service(&caller, "scorer", 5)?;
    let s = project.online_services(&caller)?.into_iter().find(|x| x.name == "scorer").unwrap();
    assert_eq!(s.replicas, 5);
    let in_flight = project.admit_online_call(&caller, "scorer", 256)?;
    project.drain_online_service(&caller, "scorer")?;
    assert!(project.admit_online_call(&caller, "scorer", 256).is_err());
    drop(in_flight);
    let drained = project.online_services(&caller)?.into_iter().find(|x| x.name == "scorer").unwrap();
    assert_eq!((drained.replicas, drained.in_flight), (0, 0));
    Ok(())
}

#[test]
fn serving_pool_selection_strictly_excludes_training_and_never_spills_over() {
    let mut nodes = Map::from([
        ("serving-gpu-1".into(), node_cap(4, 2)),
        ("serving-gpu-2".into(), node_cap(4, 4)),
        ("training-gpu-1".into(), node_cap(8, 8)),
        ("batch-cpu-1".into(), node_cap(16, 16)),
        ("training-serving-mixed".into(), node_cap(4, 4)),
    ]);
    assert_eq!(
        Project::<Local>::select_serving_nodes("serving", &nodes),
        vec!["serving-gpu-2", "serving-gpu-1"]
    );
    assert!(Project::<Local>::select_serving_nodes("training", &nodes).is_empty());

    nodes.insert("serving-gpu-1".into(), node_cap(4, 0));
    nodes.insert("serving-gpu-2".into(), node_cap(4, 0));
    assert!(Project::<Local>::select_serving_nodes("serving", &nodes).is_empty());
    assert_eq!((nodes["training-gpu-1"].available, nodes["training-gpu-1"].health), (8, NodeHealth::Ready));

    let opaque = Map::from([
        ("node-a".into(), node_cap(4, 3)),
        ("node-b".into(), node_cap(8, 8)),
        ("node-c".into(), node_cap(4, 4)),
    ]);
    let labels = Map::from([
        ("node-a".into(), Set::from(["serving".into(), "gpu".into()])),
        ("node-b".into(), Set::from(["training".into(), "gpu".into()])),
        ("node-c".into(), Set::from(["serving".into(), "training".into()])),
    ]);
    assert_eq!(Project::<Local>::select_serving_nodes_by_labels("serving", &opaque, &labels), vec!["node-a"]);
}

#[tokio::test]
async fn live_loop_metrics_and_runtime_counters_visible_in_telemetry_before_completion() -> Result<()> {
    let (_dir, _repo, _store, project, caller) = test_project()?;
    project.register_online_service(&caller, svc_cfg("live_ranker", "serving", 3, 500, 32, None))?;
    let g = project.admit_online_call(&caller, "live_ranker", 512)?;
    g.complete(serde_json::json!({}), serde_json::json!({"score": 0.91}), None);

    for iter in 1..=3u32 {
        project.record_loop_metrics(LoopMetricPoint {
            project: "voice-eval".into(),
            branch: "exp/v2".into(),
            run_id: "run-live-1".into(),
            op: "train_epoch".into(),
            iteration: iter,
            timestamp_ms: 1_700_000_000_000 + iter as u64 * 1000,
            metrics: Map::from([
                ("loss".into(), 1.0 / iter as f64),
                ("grad_norm".into(), 0.25 * iter as f64),
            ]),
        });
    }
    project.record_telemetry_event("commit", 4)?;
    project.record_telemetry_event("cache_hit", 88)?;
    project.record_telemetry_event("cache_miss", 12)?;
    project.record_telemetry_event("gc_reclaimed_bytes", 16_384)?;
    project.record_telemetry_event("pending_uploads", 5)?;

    let report = project.telemetry(&caller)?;
    assert_eq!(&report.store, project.store());
    assert!(report.owner_term >= 1);
    assert_eq!(
        (
            report.total_commits,
            report.cache_hits,
            report.cache_misses,
            report.gc_reclaimed_bytes,
            report.pending_uploads
        ),
        (4, 88, 12, 16_384, 5)
    );
    assert_eq!(
        (report.services.len(), report.services[0].name.as_str(), report.services[0].total_calls),
        (1, "live_ranker", 1)
    );
    assert_eq!(
        (
            report.recent_loop_metrics.len(),
            report.recent_loop_metrics[0].iteration,
            report.recent_loop_metrics[2].iteration
        ),
        (3, 1, 3)
    );
    assert!((report.recent_loop_metrics[2].metrics["loss"] - (1.0 / 3.0)).abs() < 1e-9);
    Ok(())
}
