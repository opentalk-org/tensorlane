use tl_core::Set;
use tl_gc::{ActiveRuns, effective_grace_s};
use tl_run::{ArtifactId, Eviction, Retention};

#[test]
fn readers_pending_and_skipped_objects_are_protected_even_during_explicit_drop() {
    let ids = ["read", "upload", "skipped", "dead"].map(|s| ArtifactId(s.into()));
    let runs = ActiveRuns {
        reading: Set::from([ids[0].clone()]),
        pending_uploads: Set::from([ids[1].clone()]),
        skipped_units: Set::from([ids[2].clone()]),
        ..Default::default()
    };
    let mut policy = Retention {
        eviction: Eviction::Manual,
        drop: Set::from(ids.clone()),
        storage_usd_per_gb_day: 0.1,
        orphan_grace_s: 1,
    };
    assert_eq!(effective_grace_s(&policy), 3600);
    policy.orphan_grace_s = 7200;
    assert_eq!(effective_grace_s(&policy), 7200);
    let unprotected: Vec<_> = policy.drop.iter().filter(|id| !runs.protects(id)).collect();
    assert_eq!(unprotected, [&ids[3]]);
}
