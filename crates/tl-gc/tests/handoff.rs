use tl_core::Set;
use tl_gc::ActiveRuns;
use tl_run::{ArtifactId, Eviction, GcPolicy};

#[test]
fn readers_pending_and_skipped_objects_are_protected_even_during_explicit_drop() {
    let ids = ["read", "upload", "skipped", "dead"].map(|s| ArtifactId(s.into()));
    let runs = ActiveRuns {
        reading: Set::from([ids[0].clone()]),
        pending_uploads: Set::from([ids[1].clone()]),
        skipped_units: Set::from([ids[2].clone()]),
        ..Default::default()
    };
    let mut policy = GcPolicy { orphan_grace_s: 1, ..Default::default() };
    assert_eq!(policy.grace_s(), 3600);
    policy.orphan_grace_s = 7200;
    assert_eq!(policy.grace_s(), 7200);
    let targets = Set::from(ids.clone());
    let plan =
        tl_gc::plan_manual_page(4, targets.iter().map(|id| (id.clone(), 1, runs.protects(id)))).unwrap();
    let unprotected: Vec<_> = plan.remove.iter().collect();
    assert_eq!(unprotected, [&ids[3]]);
}

#[test]
fn grace_cost_and_global_capacity_are_checked_before_selection() {
    use tl_run::GcCandidate;
    let mut item = GcCandidate {
        execution: "id".into(),
        port: String::new(),
        last_seen: 0,
        bytes: 1024,
        rebuild_usd: Some(0.1),
        break_even_days: Some(0.4),
        together: 1,
    };
    let mut policy = GcPolicy::default();
    assert!(!tl_gc::select_candidate(&policy, &item, 3600, 1025).0);
    policy.eviction = Eviction::Budget { max_bytes: 1024, min_break_even_days: 0.1 };
    assert!(!tl_gc::select_candidate(&policy, &item, 3599, 1025).0);
    assert!(tl_gc::select_candidate(&policy, &item, 3600, 1025).0);
    assert!(!tl_gc::select_candidate(&policy, &item, 3600, 1024).0);
    policy.eviction = Eviction::BreakEven { min_days: 0.5 };
    assert!(tl_gc::select_candidate(&policy, &item, 3600, 1024).0);
    item.break_even_days = None;
    assert!(!tl_gc::select_candidate(&policy, &item, 3600, 1024).0);
    policy.eviction = Eviction::Ttl { seconds: 5000 };
    assert!(!tl_gc::select_candidate(&policy, &item, 4999, 1024).0);
    assert!(tl_gc::select_candidate(&policy, &item, 5000, 1024).0);
    policy.keep_history = 5001;
    assert!(!tl_gc::select_candidate(&policy, &item, 5000, 1024).0);
}
