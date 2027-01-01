use tl_run::{CostPricing, GcCandidate, GcPolicy};

use super::*;

const HOUR: u64 = 3600;

/// What a policy makes of a result that was replaced at the start of time, this many seconds later.
fn judged(eviction: Eviction, protected: bool, now: u64) -> (bool, String, u64) {
    let policy = GcPolicy { eviction, gc_pricing: Some(CostPricing::default()), ..GcPolicy::default() };
    let (execution, port) = ("e".into(), "p".into());
    let found = GcCandidate { execution, port, bytes: 7, replaced_ms: 0, protected };
    match Change::candidate(found, &policy, now * 1000) {
        Change::Candidate { selected, reason, eligible_at, .. } => (selected, reason, eligible_at),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_candidate_says_what_each_rule_makes_of_it() {
    let ttl = || Eviction::Ttl { seconds: 2 * HOUR };
    let even = || Eviction::BreakEven { min_days: 1.0 };
    let budget = || Eviction::Budget { max_bytes: 1, min_break_even_days: 1.0 };
    let kept = "but its history is still kept";
    for (rule, protected, now, selected, reason) in [
        (Eviction::Manual, false, 9 * HOUR, false, "no automatic eviction rule is set"),
        (ttl(), false, 2 * HOUR, false, kept),
        (ttl(), false, 2 * HOUR + 1, true, "and its time is over"),
        (Eviction::Ttl { seconds: 0 }, false, HOUR, false, kept),
        (Eviction::Ttl { seconds: 0 }, false, HOUR + 1, true, "and its time is over"),
        (even(), false, HOUR, false, kept),
        (even(), false, HOUR + 1, false, "evaluated by rebuild cost during cleanup"),
        (budget(), false, HOUR, false, kept),
        (budget(), false, HOUR + 1, false, "evaluated by rebuild cost during cleanup"),
        (Eviction::Manual, true, 9 * HOUR, false, "kept by a protected branch, pin, or tag"),
        (ttl(), true, 9 * HOUR, false, "kept by a protected branch, pin, or tag"),
        (even(), true, 9 * HOUR, false, "kept by a protected branch, pin, or tag"),
        (budget(), true, 9 * HOUR, false, "kept by a protected branch, pin, or tag"),
    ] {
        let case = format!("{rule:?} {protected} {now}");
        let said = judged(rule, protected, now);
        assert_eq!((said.0, said.2), (selected, HOUR), "{case}");
        assert_eq!(said.1, format!("the code no longer has it, {reason}"), "{case}");
    }
}

#[test]
fn a_collection_of_an_older_server_has_none_of_the_newer_counts() {
    let old = r#"{"Collection":{"dry_run":true,"target":null,"protected":false,"retired_bytes":0,"expired_failures":1,
        "reclaimable_bytes":2,"deleted_bytes":0,"selected":3,"selected_bytes":2,"stamp":4}}"#;
    let mut found: Change = serde_json::from_str(old).unwrap();
    let Change::Collection { mode, evicted_commits, evicted_bytes, compacted_packs, stamp, .. } = &mut found
    else {
        panic!("{found:?}")
    };
    assert_eq!((*mode, *evicted_commits, *evicted_bytes, *compacted_packs), Default::default());
    assert_eq!(*stamp, 4);
    (*mode, *evicted_commits, *evicted_bytes, *compacted_packs) = (CollectionMode::Full, 5, 6, 7);
    let text = serde_json::to_string(&found).unwrap();
    assert!(text.contains(r#""mode":"full""#), "{text}");
    let again: Change = serde_json::from_str(&text).unwrap();
    assert_eq!(format!("{again:?}"), format!("{found:?}"));
}

#[test]
fn a_collection_with_a_mode_withdraws_nothing() {
    for mode in [CollectionMode::Manual, CollectionMode::Auto, CollectionMode::Compact, CollectionMode::Full]
    {
        assert!(Gc { mode, ..Gc::default() }.check().is_ok());
        let drop = Gc { drop: Some("a.tlane:t".into()), mode, ..Gc::default() }.check();
        assert_eq!(drop.is_ok(), mode == CollectionMode::Manual, "{mode:?}");
    }
    assert!(Gc { policy: Some("{}".into()), ..Gc::default() }.check().is_err());
}
