use tl_run::CostPricing;

use super::*;

const HOUR: u64 = 3600;

fn version(made: u64, replaced: Option<u64>, rebuild_usd: Option<f64>) -> StoredVersion {
    StoredVersion {
        version: "v".into(),
        commit: "c".into(),
        run_id: "r".into(),
        title: String::new(),
        made_ms: made * 1000,
        replaced_ms: replaced.map(|at| at * 1000),
        rows: 1,
        own_bytes: 9,
        free_bytes: 7,
        rebuild_s: None,
        rebuild_usd,
        keepers: Vec::new(),
        current: false,
    }
}

fn kept(eviction: Eviction, now: u64) -> Kept {
    let policy = GcPolicy { eviction, gc_pricing: Some(CostPricing::default()), ..GcPolicy::default() };
    Kept { failed: Set::new(), pins: Map::new(), policy, evicts: true, now }
}

fn priced() -> [Eviction; 2] {
    [Eviction::BreakEven { min_days: 1.0 }, Eviction::Budget { max_bytes: 1, min_break_even_days: 1.0 }]
}

#[test]
fn only_what_the_policy_gives_up_can_be_freed() {
    let free = |eviction, now, usd, computed| {
        let said = kept(eviction, now).version(&version(HOUR, None, usd), computed);
        (said["free_bytes"].as_u64().unwrap(), said["reason"].as_str().is_some())
    };
    let ttl = |seconds| Eviction::Ttl { seconds };
    for (seconds, over) in [(0, 2 * HOUR), (5 * HOUR, 6 * HOUR)] {
        assert_eq!(free(ttl(seconds), over, None, true), (0, false));
        assert_eq!(free(ttl(seconds), over + 1, None, true), (7, false));
    }
    for priced in priced() {
        assert_eq!(free(priced.clone(), 2 * HOUR, Some(1.0), true), (0, false));
        assert_eq!(free(priced.clone(), 2 * HOUR + 1, Some(1.0), true), (7, false));
        assert_eq!(free(priced.clone(), 100 * HOUR, None, true), (0, true), "nobody measured what it takes");
        assert_eq!(free(priced, 100 * HOUR, None, false), (0, false), "and an input has no such cost");
    }
}

#[test]
fn a_version_stays_as_long_after_it_was_replaced() {
    let (old, now) = (version(0, Some(100 * HOUR), Some(1.0)), 100 * HOUR + 60);
    for eviction in [Eviction::Ttl { seconds: 0 }].into_iter().chain(priced()) {
        let said = kept(eviction.clone(), now).version(&old, true);
        assert_eq!((&said["free_bytes"], &said["eligible_at"]), (&json!(0), &json!(101 * HOUR)));
        assert_eq!(said["seen_at"], 0);
        assert_eq!(kept(eviction, 101 * HOUR + 1).free_bytes(&old), 7);
    }
}

#[test]
fn nothing_can_be_freed_where_a_collection_would_evict_nothing() {
    let old = version(0, Some(HOUR), Some(1.0));
    for eviction in [Eviction::Manual, Eviction::Ttl { seconds: 0 }].into_iter().chain(priced()) {
        let kept = Kept { evicts: false, ..kept(eviction, 100 * HOUR) };
        assert_eq!(kept.free_bytes(&old), 0);
    }
    for eviction in priced() {
        let mut kept = kept(eviction, 100 * HOUR);
        assert_eq!(kept.free_bytes(&old), 7);
        kept.policy.gc_pricing = None;
        assert_eq!(kept.free_bytes(&old), 0, "without prices");
    }
}
