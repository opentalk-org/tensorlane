use std::time::{Duration, Instant};
use tl_core::Error;
use tl_node::{
    WarmConfig, WarmKey, WarmPool, WarmWorkerHandle, WarmWorkerRegistry, issue_upload_grant,
    verify_upload_grant, verify_uploaded_blob,
};
use tl_run::StoreId;

#[test]
fn warm_pool_retains_by_op_hash_and_abi_and_enforces_idle_ttl() {
    let pool =
        WarmPool::new(WarmConfig { idle_ttl: Duration::from_secs(30), max_entries: 4, max_per_key: 2 });
    let t0 = Instant::now();
    let k1 = WarmKey::new("op_a", "py312-linux");
    let k2 = WarmKey::new("op_a", "py311-linux");
    let k3 = WarmKey::new("op_b", "py312-linux");

    assert_eq!(pool.acquire_at(&k1, t0), None);
    assert!(pool.release_at(k1.clone(), "worker-1", t0));
    assert!(pool.release_at(k1.clone(), "worker-2", t0 + Duration::from_secs(5)));
    assert!(pool.release_at(k2.clone(), "worker-3", t0 + Duration::from_secs(6)));

    // Different ABI or op_hash does not collide; LIFO returns newest warm instance.
    assert_eq!(pool.acquire_at(&k3, t0 + Duration::from_secs(7)), None);
    assert_eq!(pool.acquire_at(&k1, t0 + Duration::from_secs(7)), Some("worker-2"));
    assert_eq!(pool.acquire_at(&k2, t0 + Duration::from_secs(8)), Some("worker-3"));

    // worker-1 released at t0 expires at t0 + 30s.
    let evicted = pool.evict_expired_at(t0 + Duration::from_secs(31));
    assert_eq!(evicted, 1);
    assert_eq!(pool.acquire_at(&k1, t0 + Duration::from_secs(31)), None);

    let stats = pool.stats();
    assert_eq!(stats.hits, 2);
    assert_eq!(stats.misses, 3);
    assert_eq!(stats.evicted_ttl, 1);
    assert_eq!(stats.retained, 0);
}

#[test]
fn warm_worker_registry_preempts_capacity_and_signals_shutdown() {
    let registry = WarmWorkerRegistry::new(WarmConfig {
        idle_ttl: Duration::from_secs(120),
        max_entries: 8,
        max_per_key: 4,
    });
    let t0 = Instant::now();
    let (w1, rx1) = WarmWorkerHandle::new("w1", "embed", "cuda12", 4 << 30, 1);
    let (w2, rx2) = WarmWorkerHandle::new("w2", "embed", "cuda12", 4 << 30, 1);
    let (w3, rx3) = WarmWorkerHandle::new("w3", "rerank", "cuda12", 4 << 30, 1);

    assert!(registry.retain_at(w1, t0));
    assert!(registry.retain_at(w2, t0 + Duration::from_secs(1)));
    assert!(registry.retain_at(w3, t0 + Duration::from_secs(2)));
    assert_eq!(registry.retained_bytes(), 12 << 30);
    assert_eq!(registry.retained_gpus(), 3);

    // High-priority training job needs 6 GiB + 2 GPUs -> preempts oldest 2 warm workers!
    let reclaimed = registry.preempt(Some(6 << 30), Some(2));
    assert_eq!(reclaimed, 2);
    assert!(*rx1.borrow());
    assert!(*rx2.borrow());
    assert!(!*rx3.borrow());
    assert_eq!(registry.retained_bytes(), 4 << 30);
    assert_eq!(registry.retained_gpus(), 1);
    assert_eq!(registry.stats().preempted, 2);

    // Remaining worker is still reusable.
    let reused = registry.checkout_at("rerank", "cuda12", t0 + Duration::from_secs(3));
    assert_eq!(reused.as_ref().map(|w| w.worker_id.as_str()), Some("w3"));
}

#[test]
fn direct_blob_upload_grant_signs_verifies_and_rejects_tampering() {
    let store = StoreId("store-hosted-1".into());
    let key = b"super-secret-node-signing-key-32b";
    let payload = b"raw-audio-frames-bypassing-coordinator";
    let now_s = 1_700_000_000;

    let grant = issue_upload_grant(
        &store,
        "https://data-node.example.com",
        key,
        payload.len() as u64,
        1 << 20,
        300,
        now_s,
    )
    .unwrap();
    assert!(grant.url.starts_with("https://data-node.example.com/blobs/direct/"));
    assert_eq!(grant.headers.get("x-tl-upload-token"), Some(&grant.token));

    // Valid verification produces canonical 52-byte descriptor.
    let verified = verify_uploaded_blob(&grant, key, payload, None, now_s + 10).unwrap();
    assert_eq!(verified.length, payload.len() as u64);
    assert_eq!(verified.descriptor.len(), 52);
    assert_eq!(&verified.descriptor[..32], &tl_core::raw_hash(payload));
    assert_eq!(u64::from_le_bytes(verified.descriptor[44..52].try_into().unwrap()), payload.len() as u64);
    assert!(verify_uploaded_blob(&grant, key, payload, Some(&verified.hash), now_s + 10).is_ok());

    // Expired grant is rejected.
    assert!(matches!(
        verify_upload_grant(&grant, key, payload.len() as u64, now_s + 301),
        Err(Error::PermissionDenied(_))
    ));
    // Wrong signing key is rejected.
    assert!(matches!(
        verify_upload_grant(&grant, b"wrong-key", payload.len() as u64, now_s + 1),
        Err(Error::PermissionDenied(_))
    ));
    // Tampered token is rejected.
    let mut bad = grant.clone();
    bad.token = "00".repeat(32);
    assert!(matches!(
        verify_upload_grant(&bad, key, payload.len() as u64, now_s + 1),
        Err(Error::PermissionDenied(_))
    ));
    // Length mismatch and checksum mismatch are rejected.
    assert!(verify_uploaded_blob(&grant, key, b"short", None, now_s + 1).is_err());
    assert!(verify_uploaded_blob(&grant, key, payload, Some("deadbeef"), now_s + 1).is_err());
}
