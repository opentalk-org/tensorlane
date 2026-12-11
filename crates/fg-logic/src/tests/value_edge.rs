use crate::value_edge::*;
use fg_model::edge::{CacheMode, DoneBits, FnIndexMode};
use fg_model::ids::{Domain, Key};
use std::collections::{BTreeMap, BTreeSet};

#[test]
fn keep_map_resolves_canonical_root_and_guards_cycles() {
    let k1 = Key::derive(Domain::Op, &[b"v1"]);
    let k2 = Key::derive(Domain::Op, &[b"v2"]);
    let k3 = Key::derive(Domain::Op, &[b"v3"]);
    let mut km = KeepMap::default();
    km.insert(k2, k1);
    km.insert(k3, k2);
    assert_eq!(km.canon_fn(k3), k1);
    assert_eq!(km.canon_fn(k2), k1);
    assert_eq!(km.canon_fn(k1), k1);
    km.insert(k1, k3); // cycle guard
    let _ = km.canon_fn(k3);
}

#[test]
fn fold_fn_hash_tracks_transitive_helper_and_its_packages() {
    let mut summaries = BTreeMap::new();
    summaries.insert(
        "op.py".into(),
        FileSummary {
            path: "op.py".into(),
            file_hash: Key::derive(Domain::Op, &[b"op"]),
            symbols: [("score".into(), Key::derive(Domain::Op, &[b"score_ast"]))].into(),
            refs: [("score".into(), vec![("utils.py".into(), "helper".into())])].into(),
            imported_pkgs: ["numpy".into()].into(),
        },
    );
    summaries.insert(
        "utils.py".into(),
        FileSummary {
            path: "utils.py".into(),
            file_hash: Key::derive(Domain::Op, &[b"utils"]),
            symbols: [("helper".into(), Key::derive(Domain::Op, &[b"helper_v1"]))].into(),
            refs: BTreeMap::new(),
            imported_pkgs: ["scipy".into()].into(),
        },
    );
    let mut lock1 = BTreeMap::from([("numpy".into(), "2.0".into()), ("scipy".into(), "1.14".into())]);
    let h1 = fold_fn_hash("op.py", "score", &summaries, b"", &lock1).unwrap();

    // Upgrading scipy (imported only by helper in utils.py) MUST change fn_hash.
    lock1.insert("scipy".into(), "1.15".into());
    let h2 = fold_fn_hash("op.py", "score", &summaries, b"", &lock1).unwrap();
    assert_ne!(h1, h2);
}

#[test]
fn single_root_check_rejects_mismatched_roots() {
    let r1 = Key::derive(Domain::Group, &[b"a"]);
    let r2 = Key::derive(Domain::Group, &[b"b"]);
    assert_eq!(check_single_root(&[r1, r1]).unwrap(), r1);
    assert!(check_single_root(&[r1, r2]).is_err());
}

#[test]
fn sql_tier_classification_matches_v3_rules() {
    assert_eq!(classify_sql(SqlOp::Project).tier, SqlTier::Tier1ZeroCopy);
    let sparse_filter = classify_sql(SqlOp::Filter { selectivity: Some(0.01) });
    assert!(sparse_filter.auto_compact_dense);
    assert!(sparse_filter.needs_geff);

    let dense_filter = classify_sql(SqlOp::Filter { selectivity: Some(0.5) });
    assert!(!dense_filter.auto_compact_dense);
    assert!(!dense_filter.needs_geff);

    assert_eq!(
        classify_sql(SqlOp::OrderBy { has_limit: false, order_sensitive_consumer: false }).tier,
        SqlTier::OrderByLazy
    );
    assert_eq!(
        classify_sql(SqlOp::OrderBy { has_limit: false, order_sensitive_consumer: true }).tier,
        SqlTier::Tier4Global
    );
    assert_eq!(classify_sql(SqlOp::CrossJoin).tier, SqlTier::Tier4Global);
    assert_eq!(
        classify_sql(SqlOp::EquiJoin { right_groups: 8, is_left: false }).tier,
        SqlTier::Tier2PerGroup
    );
    assert_eq!(
        classify_sql(SqlOp::EquiJoin { right_groups: 64, is_left: false }).tier,
        SqlTier::Tier3Incremental
    );
}

#[test]
fn auto_index_mode_latches_only_on_steady_state_batches() {
    // Tiny batch (1 row, 300 us IPC) must NOT latch.
    assert_eq!(decide_index_mode(None, None, 1, 300, true), None);
    // Steady-state cheap batch (1000 rows, 10ms = 10 us/row) latches GroupOnly.
    assert_eq!(decide_index_mode(None, None, 1000, 10_000, true), Some(FnIndexMode::GroupOnly));
    // Latched mode never oscillates on later calls.
    assert_eq!(
        decide_index_mode(Some(FnIndexMode::GroupOnly), None, 1000, 900_000, true),
        Some(FnIndexMode::GroupOnly)
    );
    // Steady-state GPU batch (64 rows, 64ms = 1000 us/row) latches ValueIndexed on S3.
    assert_eq!(decide_index_mode(None, None, 64, 64_000, true), Some(FnIndexMode::ValueIndexed));
}

#[test]
fn fenced_gc_waits_for_pre_tombstone_leases_before_delete() {
    let owned = vec![("c1".into(), 0), ("c2".into(), 950), ("c3".into(), 0)];
    let live = BTreeSet::from(["c3".into()]);
    let mut tombstones = BTreeMap::new();
    // Pass 1: c1 is older than retention (1000 - 0 >= 500) -> tombstoned; c2 too new; c3 live.
    let p1 = plan_fenced_gc(&owned, &live, &tombstones, 1000, 500, Some(900));
    assert_eq!(p1.to_tombstone, vec!["c1"]);
    assert!(p1.to_delete.is_empty());

    // Pass 2: c1 tombstoned at 1000, but an active lease started at 900 -> MUST NOT delete yet!
    tombstones.insert("c1".into(), 1000);
    let p2 = plan_fenced_gc(&owned, &live, &tombstones, 1100, 500, Some(900));
    assert!(p2.to_delete.is_empty());

    // Pass 3: oldest active lease started at 1050 (> 1000) -> safe to delete c1!
    let p3 = plan_fenced_gc(&owned, &live, &tombstones, 1200, 500, Some(1050));
    assert_eq!(p3.to_delete, vec!["c1"]);
}

#[test]
fn size_tiered_compaction_groups_fan_in_8_and_deleted_groups() {
    let mut groups: Vec<(u64, usize, f64)> = (0..9).map(|i| (i, 1024, 0.0)).collect();
    groups.push((99, 64_000_000, 0.25)); // >10% deleted
    let batches = plan_size_tiered_compaction(&groups);
    assert_eq!(batches.len(), 2);
    assert!(batches.contains(&vec![99]));
    assert!(batches.contains(&(0..8).collect::<Vec<u64>>()));
}

#[test]
fn supergroup_plan_skips_completed_bits() {
    let gs = [Key::derive(Domain::Group, &[b"0"]), Key::derive(Domain::Group, &[b"1"])];
    let mut bits = DoneBits::default();
    bits.set(0);
    assert_eq!(plan_supergroup(&gs, bits), SupergroupPlan::RunGroups(vec![(1, gs[1])]));
    bits.set(1);
    assert_eq!(plan_supergroup(&gs, bits), SupergroupPlan::SkipAll);
}

#[test]
fn index_mode_hysteresis_requires_two_consecutive_steady_batches() {
    // Explicit CacheMode overrides take effect immediately even on tiny batches.
    assert_eq!(
        decide_index_mode_hysteresis(FnIndexMode::GroupOnly, 1, 1, 1, true, Some(CacheMode::Value)),
        (FnIndexMode::ValueIndexed, 0)
    );
    assert_eq!(
        decide_index_mode_hysteresis(FnIndexMode::ValueIndexed, 1, 9000, 1, false, Some(CacheMode::Group)),
        (FnIndexMode::GroupOnly, 0)
    );
    // Noisy tiny batch does not advance streak.
    assert_eq!(
        decide_index_mode_hysteresis(FnIndexMode::GroupOnly, 0, 2000, 1, true, None),
        (FnIndexMode::GroupOnly, 0)
    );
    // First steady-state expensive batch advances streak to 1 without flipping.
    let (m, s) = decide_index_mode_hysteresis(FnIndexMode::GroupOnly, 0, 800, 64, true, None);
    assert_eq!((m, s), (FnIndexMode::GroupOnly, 1));
    // Cheap steady-state batch resets streak to 0.
    assert_eq!(decide_index_mode_hysteresis(m, s, 100, 64, true, None), (FnIndexMode::GroupOnly, 0));
    // Two consecutive expensive steady-state batches latch ValueIndexed (remote 500 us threshold).
    let (m, s) =
        decide_index_mode_hysteresis(FnIndexMode::GroupOnly, 0, 600, 128, true, Some(CacheMode::Auto));
    assert_eq!((m, s), (FnIndexMode::GroupOnly, 1));
    let (m, s) = decide_index_mode_hysteresis(m, s, 700, 128, true, Some(CacheMode::Auto));
    assert_eq!((m, s), (FnIndexMode::ValueIndexed, 0));
    // Single cheap blip does not oscillate back.
    assert_eq!(decide_index_mode_hysteresis(m, s, 50, 128, true, None), (FnIndexMode::ValueIndexed, 1));
    // Local store uses 50 us threshold (100 us is expensive locally, cheap remotely).
    let (m, s) = decide_index_mode_hysteresis(FnIndexMode::GroupOnly, 0, 100, 128, false, None);
    assert_eq!((m, s), (FnIndexMode::GroupOnly, 1));
    assert_eq!(decide_index_mode_hysteresis(m, s, 100, 128, false, None), (FnIndexMode::ValueIndexed, 0));
}

#[test]
fn bloom_filter_64_tracks_membership_and_overlaps() {
    assert_eq!(std::mem::size_of::<BloomFilter64>(), 64);
    let mut left = BloomFilter64::default();
    let mut right_disjoint = BloomFilter64::default();
    let mut right_shared = BloomFilter64::default();
    assert!(!left.overlaps(&right_disjoint));

    left.insert_bytes(b"key-alpha");
    left.insert_bytes(b"key-beta");
    assert!(left.may_contain_bytes(b"key-alpha"));
    assert!(left.may_contain_bytes(b"key-beta"));
    assert!(!left.may_contain_bytes(b"key-gamma"));

    right_shared.insert_bytes(b"key-beta");
    assert!(left.overlaps(&right_shared));

    right_disjoint.insert_bytes(b"key-zzz-only");
    assert!(!right_disjoint.may_contain_bytes(b"key-alpha"));
}

#[test]
fn partial_failure_fold_and_order_by_tier_promotion() {
    assert!(!needs_partial_failure_fold(0));
    assert!(!needs_partial_failure_fold(7));
    assert!(needs_partial_failure_fold(8));
    assert!(needs_partial_failure_fold(12));

    assert_eq!(promote_order_by_tier(false, 10_000), SqlTier::OrderByLazy);
    assert_eq!(promote_order_by_tier(false, 2_000_000), SqlTier::OrderByLazy);
    assert_eq!(promote_order_by_tier(false, 2_000_001), SqlTier::Tier4Global);
    assert_eq!(promote_order_by_tier(true, 100), SqlTier::Tier4Global);
}

#[test]
fn overlay_edge_hash_differs_from_base_and_v2_and_normalizes_whitespace() {
    let fn_v1 = Key::derive(Domain::Op, &[b"clean_v1"]);
    let fn_v2 = Key::derive(Domain::Op, &[b"clean_v2"]);
    let inp = Key::derive(Domain::Edge, &[b"root_body"]);
    let edge_v1 = edge_hash(fn_v1, &[inp], all_mask());
    let edge_v2 = edge_hash(fn_v2, &[inp], all_mask());

    let ov1 = overlay_edge_hash(edge_v1, "domain = 'code'", fn_v2);
    let ov2 = overlay_edge_hash(edge_v1, "  domain   =  'code'\n", fn_v2);
    let ov_other = overlay_edge_hash(edge_v1, "domain = 'news'", fn_v2);

    assert_ne!(ov1, edge_v1, "overlay edge must not overwrite base v1 edge");
    assert_ne!(ov1, edge_v2, "overlay edge must differ from pure v2 edge");
    assert_eq!(ov1, ov2, "whitespace-only differences must produce identical overlay edge hash");
    assert_ne!(ov1, ov_other, "different predicates must produce distinct overlay edge hashes");
}
