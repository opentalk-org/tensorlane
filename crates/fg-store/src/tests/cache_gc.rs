use super::*;
use crate::commit::StoreCatalog;
use crate::objstore::Store;
use bytes::Bytes;
use object_store::path::Path as ObjPath;
use std::collections::BTreeMap;

async fn mem_store() -> (Store, StoreCatalog) {
    let store = Store::connect("memory://", &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();
    (store, cat)
}

async fn put_edge(store: &Store, edge_hex: &str, group_hex: &str, size: usize) {
    let path = format!("edges/{edge_hex}/{group_hex}.lance");
    store.put(&ObjPath::from(path.as_str()), Bytes::from(vec![0u8; size])).await.unwrap();
}

#[test]
fn dollar_breakeven_separates_cheap_cpu_from_expensive_gpu_and_api() {
    let pricing = CachePricing::default(); // R2 $0.015/GB-mo, CPU $0.20/hr, GPU tiers
    let now_ms = 10 * 86_400_000i64; // day 10
    let idle_3d = now_ms - 3 * 86_400_000;

    // 50 GB fast CPU decode (5 min CPU) -> cheap recompute, huge storage -> low break-even (~0.67d) -> OVERDUE
    let cpu_stats = EdgeCallStats {
        op_name: Some("decode_video".into()),
        cpu_s: 300.0,
        gpu_s: 0.0,
        gpu_model: None,
        rows_computed: 1000,
    };
    let cpu = score_edge(50_000_000_000, &cpu_stats, idle_3d, 0, now_ms, &pricing);
    assert!(cpu.overdue, "50GB 5min CPU decode idle 3d must be overdue: {cpu:?}");
    assert!(cpu.breakeven_days < 2.0, "expected <2d breakeven, got {}", cpu.breakeven_days);

    // 300 MB 4090 embeddings (15 min GPU @ $0.80/hr) -> $0.20 recompute, $0.0045/mo -> >1000d breakeven -> KEEP
    let gpu_stats = EdgeCallStats {
        op_name: Some("embed".into()),
        cpu_s: 0.0,
        gpu_s: 900.0,
        gpu_model: Some("RTX 4090".into()),
        rows_computed: 100_000,
    };
    let gpu = score_edge(300_000_000, &gpu_stats, idle_3d, 2, now_ms, &pricing);
    assert!(!gpu.overdue, "300MB 4090 embeddings must NOT be overdue: {gpu:?}");
    assert!(gpu.keep_ratio > cpu.keep_ratio * 100.0);

    // Paid LLM op override ($15 / 1M rows = $0.015 / 1k rows) -> high recompute USD despite 0.5s CPU
    let mut api_pricing = pricing.clone();
    api_pricing.op_cost_usd_per_1k_rows.insert("llm_label".into(), 0.015);
    let llm_stats = EdgeCallStats {
        op_name: Some("llm_label".into()),
        cpu_s: 0.5,
        gpu_s: 0.0,
        gpu_model: None,
        rows_computed: 1_000_000,
    };
    let llm = score_edge(50_000_000, &llm_stats, idle_3d, 0, now_ms, &api_pricing);
    assert!((llm.recompute_usd - 15.0).abs() < 0.01, "expected ~$15, got {}", llm.recompute_usd);
    assert!(!llm.overdue);
}

#[tokio::test]
async fn protection_set_preserves_pins_tags_leases_and_renames() {
    let (store, cat) = mem_store().await;
    let now_ms = 20 * 86_400_000i64;
    let edge_pinned = "11111111111111111111111111111111";
    let edge_cheap = "22222222222222222222222222222222";
    let edge_gpu = "33333333333333333333333333333333";
    let group_a = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    put_edge(&store, edge_pinned, group_a, 10_000).await;
    put_edge(&store, edge_cheap, group_a, 10_000).await;
    put_edge(&store, edge_gpu, group_a, 10_000).await;

    // Pin by edge_hash (label is purely informational; renaming column keeps same edge_hash)
    cat.pin_cache_key(&format!("edge:{edge_pinned}"), "edge", Some("docs.embeddings"), now_ms).await.unwrap();
    let pins = cat.list_cache_pins().await.unwrap();
    assert_eq!(pins.len(), 1);
    assert_eq!(pins[0].pin_key, format!("edge:{edge_pinned}"));

    // Record old last-hit timestamps so cheap edge is idle 10 days
    let old_ms = now_ms - 10 * 86_400_000;
    cat.record_edge_hit(edge_cheap, old_ms).await.unwrap();
    cat.record_edge_hit(edge_gpu, old_ms).await.unwrap();

    let mut stats = BTreeMap::new();
    stats.insert(
        edge_cheap.to_owned(),
        EdgeCallStats {
            op_name: Some("fast_cpu".into()),
            cpu_s: 0.01,
            gpu_s: 0.0,
            gpu_model: None,
            rows_computed: 10,
        },
    );
    stats.insert(
        edge_gpu.to_owned(),
        EdgeCallStats {
            op_name: Some("h100_embed".into()),
            cpu_s: 0.0,
            gpu_s: 3600.0,
            gpu_model: Some("H100".into()),
            rows_computed: 10,
        },
    );

    // Dry-run budget GC (max 20_000 bytes -> must evict 10_000 bytes: edge_cheap, NOT edge_pinned or edge_gpu)
    let mode = CacheGcMode::Budget { max_bytes: Some(20_000), max_usd_mo: None, retention_ms: None };
    let dry = cat
        .plan_dollar_gc(&store, &stats, &CachePricing::default(), mode.clone(), now_ms, true)
        .await
        .unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.evict_refs, vec![format!("edges/{edge_cheap}/{group_a}.lance")]);
    // Dry run must NOT delete any object
    assert!(
        store
            .head(&ObjPath::from(format!("edges/{edge_cheap}/{group_a}.lance").as_str()))
            .await
            .unwrap()
            .is_some()
    );

    // Real GC executes deletion of edge_cheap only
    let real =
        cat.plan_dollar_gc(&store, &stats, &CachePricing::default(), mode, now_ms, false).await.unwrap();
    assert!(!real.dry_run);
    assert_eq!(real.evict_refs, vec![format!("edges/{edge_cheap}/{group_a}.lance")]);
    assert!(
        store
            .head(&ObjPath::from(format!("edges/{edge_cheap}/{group_a}.lance").as_str()))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .head(&ObjPath::from(format!("edges/{edge_pinned}/{group_a}.lance").as_str()))
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .head(&ObjPath::from(format!("edges/{edge_gpu}/{group_a}.lance").as_str()))
            .await
            .unwrap()
            .is_some()
    );

    // Unpinning edge_pinned makes it reclaimable
    assert!(cat.unpin_cache_key(&format!("edge:{edge_pinned}")).await.unwrap());
    assert!(!cat.unpin_cache_key(&format!("edge:{edge_pinned}")).await.unwrap());
    let after = cat
        .plan_dollar_gc(
            &store,
            &stats,
            &CachePricing::default(),
            CacheGcMode::Budget { max_bytes: Some(10_000), max_usd_mo: None, retention_ms: None },
            now_ms,
            true,
        )
        .await
        .unwrap();
    assert_eq!(after.evict_refs, vec![format!("edges/{edge_pinned}/{group_a}.lance")]);
}

#[tokio::test]
async fn protection_set_covers_leases_tags_external_pins_and_commit_edge_hits() {
    use fg_model::edge::{CommitOp, DoneBits};
    use fg_model::ids::{Domain, Key};

    let (store, cat) = mem_store().await;
    let now_ms = 50 * 86_400_000i64;
    let e_ext = "44444444444444444444444444444444";
    let e_tag = "55555555555555555555555555555555";
    let grp = "cccccccccccccccccccccccccccccccc";
    let p_ext = format!("edges/{e_ext}/{grp}.lance");
    let p_tag = format!("edges/{e_tag}/{grp}.lance");
    put_edge(&store, e_ext, grp, 2048).await;
    put_edge(&store, e_tag, grp, 2048).await;

    // 1. SetSupergroupDone commit populates edge_hits automatically
    let sg = Key::derive(Domain::Group, &[b"sg1"]);
    let eh: Key = e_ext.parse().unwrap();
    let fn_k = Key::derive(Domain::Op, &[b"fn1"]);
    cat.commit(
        &store,
        vec![CommitOp::SetSupergroupDone {
            supergroup: sg,
            edge_hash: eh,
            canon_fn: fn_k,
            mask: Key::default(),
            del_seq: 0,
            done_bits: DoneBits([1u8; 32]),
        }],
        now_ms - 1000,
    )
    .await
    .unwrap();
    let hits = cat.edge_hits_map().await.unwrap();
    assert_eq!(hits.get(e_ext).expect("edge_hits must be recorded on commit").hit_count, 1);

    // 2. external_pins protects p_ext; tagged run protects p_tag
    let snap = serde_json::to_vec(&vec![fg_model::edge::RunSnapshotEntry {
        source_id: "src".into(),
        supergroups: vec![grp.parse().unwrap()],
        edges: vec![(p_tag.clone(), e_tag.parse().unwrap())],
    }])
    .unwrap();
    cat.commit(
        &store,
        vec![
            CommitOp::SetExternalPin {
                owner_project: "p1".into(),
                container_ref: p_ext.clone(),
                held_by_project: "p2".into(),
            },
            CommitOp::RecordRun {
                run_id: "job-99".into(),
                project: "p1".into(),
                snapshot_inline: Some(snap),
                snapshot_path: None,
                pinned: false,
            },
        ],
        now_ms,
    )
    .await
    .unwrap();
    cat.set_tag("v1", "job-99").await.unwrap();

    let prot = cat.protected_cache_set(&store, now_ms).await.unwrap();
    assert!(prot.contains(&p_ext), "external_pins must protect container");
    assert!(prot.contains(&p_tag), "tagged run must protect container");

    // 3. Active lease protects all edges until expired
    let e_free = "66666666666666666666666666666666";
    let p_free = format!("edges/{e_free}/{grp}.lance");
    put_edge(&store, e_free, grp, 2048).await;
    cat.register_lease("l1", now_ms - 100, now_ms + 60_000).await.unwrap();
    assert!(cat.protected_cache_set(&store, now_ms).await.unwrap().contains(&p_free));
    cat.release_lease("l1").await.unwrap();
    assert!(!cat.protected_cache_set(&store, now_ms).await.unwrap().contains(&p_free));
}
