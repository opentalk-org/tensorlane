use tl_core::Map;
use tl_run::{CostPricing, CostSample, Eviction, GcPolicy, WorkerPricing};

#[test]
fn worker_pricing_overrides_globals_and_weights_placements() {
    let mut pricing = CostPricing {
        storage_usd_per_gb_day: 1.0,
        worker_usd_per_s: 0.001,
        upload_mb_per_s: 100.0,
        upload_usd_per_gb: 0.01,
        egress_usd_per_gb: 0.02,
        expected_reuses: 1.0,
        retention_days: 1.0,
        min_break_even_days: 1.0,
        ..Default::default()
    };
    pricing.workers.insert(
        "gpu-a100".into(),
        WorkerPricing {
            worker_usd_per_s: Some(0.01),
            upload_mb_per_s: Some(1000.0),
            upload_usd_per_gb: None,
            egress_usd_per_gb: Some(0.05),
        },
    );
    pricing.workers.insert(
        "cpu-home".into(),
        WorkerPricing {
            worker_usd_per_s: Some(0.0001),
            upload_mb_per_s: Some(25.0),
            upload_usd_per_gb: Some(0.08),
            egress_usd_per_gb: None,
        },
    );

    // Explicit profile override wins over placements and preserves unset global fields.
    let placements = Map::from([("cpu-home".into(), (100, 10.0))]);
    let gpu = pricing.resolve(Some("gpu-a100"), &placements);
    assert_eq!(gpu.worker_usd_per_s, 0.01);
    assert_eq!(gpu.upload_mb_per_s, 1000.0);
    assert_eq!(gpu.upload_usd_per_gb, 0.01);
    assert_eq!(gpu.egress_usd_per_gb, 0.05);

    // Multi-worker placements compute time-weighted worker rate and harmonic-mean bandwidth.
    let mixed = Map::from([("gpu-a100".into(), (50, 1.0)), ("cpu-home".into(), (50, 3.0))]);
    let resolved = pricing.resolve(None, &mixed);
    let expected_rate = (1.0 * 0.01 + 3.0 * 0.0001) / 4.0;
    assert!((resolved.worker_usd_per_s - expected_rate).abs() < 1e-12);
    let expected_bw = 100.0 / (50.0 / 1000.0 + 50.0 / 25.0);
    assert!((resolved.upload_mb_per_s - expected_bw).abs() < 1e-9);
    assert!((resolved.upload_usd_per_gb - 0.045).abs() < 1e-12);
    assert!((resolved.egress_usd_per_gb - 0.035).abs() < 1e-12);

    // Unmatched workers fall back to global defaults cleanly.
    let unknown = Map::from([("other".into(), (10, 2.0))]);
    let fallback = pricing.resolve(Some("unknown"), &unknown);
    assert_eq!(fallback.worker_usd_per_s, 0.001);
    assert_eq!(fallback.upload_mb_per_s, 100.0);
}

#[test]
fn gc_policy_validates_per_worker_pricing() {
    let mut pricing = CostPricing {
        storage_usd_per_gb_day: 0.5,
        worker_usd_per_s: 0.002,
        upload_mb_per_s: 50.0,
        upload_usd_per_gb: 0.01,
        egress_usd_per_gb: 0.02,
        ..Default::default()
    };
    pricing.workers.insert(
        "gpu".into(),
        WorkerPricing { worker_usd_per_s: Some(0.02), upload_mb_per_s: Some(500.0), ..Default::default() },
    );
    let policy = GcPolicy {
        eviction: Eviction::BreakEven { min_days: 2.0 },
        gc_pricing: Some(pricing),
        ..Default::default()
    };
    policy.validate().unwrap();
    let price = policy.gc_pricing.as_ref().unwrap();
    assert_eq!(price.workers["gpu"].worker_usd_per_s, Some(0.02));
    assert_eq!(price.workers["gpu"].upload_mb_per_s, Some(500.0));

    let mut zero_worker = policy.clone();
    zero_worker.gc_pricing.as_mut().unwrap().workers.get_mut("gpu").unwrap().worker_usd_per_s = Some(0.0);
    assert!(zero_worker.validate().is_err());

    let mut neg_bw = policy;
    neg_bw.gc_pricing.as_mut().unwrap().workers.get_mut("gpu").unwrap().upload_mb_per_s = Some(-1.0);
    assert!(neg_bw.validate().is_err());
}

#[test]
fn upload_bandwidth_and_measured_upload_time_affect_should_store_not_gc_sunk_upload() {
    let sample = CostSample {
        rows: 1,
        rows_cached: 0,
        worker_s: 0.25,
        bytes: 2 << 20,
        usd: 0.0,
        upload_s: 0.0,
        upload_bytes: 0,
    };
    let fast_net = CostPricing {
        storage_usd_per_gb_day: 1e9 / (2 << 20) as f64,
        worker_usd_per_s: 2.0,
        expected_reuses: 4.0,
        retention_days: 1.0,
        min_break_even_days: 1.0,
        upload_mb_per_s: 1000.0,
        ..Default::default()
    };
    // Compute = $0.50, 4 reuses -> $2.00 savings vs $1.00 storage + tiny upload -> store.
    assert!(fast_net.should_store(&sample));

    // Slow upload (0.5 MB/s -> ~4.2s upload * $2/s = $8.40 write cost) makes retention gain negative,
    // while break_even_days stays identical because upload is sunk for GC.
    let slow_net = CostPricing { upload_mb_per_s: 0.5, ..fast_net.clone() };
    assert!(!slow_net.should_store(&sample));
    assert_eq!(fast_net.break_even_days(&sample), slow_net.break_even_days(&sample));
}
