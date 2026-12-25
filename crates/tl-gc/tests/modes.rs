//! Automatic modes decide over bounded pages with a supplied clock.
use tl_run::{CostPricing, Eviction, GcCandidate, GcPolicy};

const NOW: u64 = 1_000_000;

fn item(id: &str, age: u64, bytes: u64, days: Option<f64>) -> GcCandidate {
    GcCandidate {
        execution: id.into(),
        port: String::new(),
        last_seen: NOW - age,
        bytes,
        rebuild_usd: days.map(|_| 1.),
        break_even_days: days,
        together: 1,
    }
}

fn priced(eviction: Eviction) -> GcPolicy {
    let gc_pricing =
        Some(CostPricing { storage_usd_per_gb_day: 1., worker_usd_per_s: 1., ..Default::default() });
    let policy = GcPolicy { eviction, gc_pricing, ..Default::default() };
    policy.validate().unwrap();
    policy
}

fn selected(policy: &GcPolicy, remaining: u64, page: &[GcCandidate]) -> Vec<bool> {
    tl_gc::plan_automatic_page(policy, NOW, remaining, page).unwrap().into_iter().map(|(s, _)| s).collect()
}

#[test]
fn manual_never_selects_and_ttl_starts_at_its_boundary() {
    let page = [item("old", 100_000, 10, Some(0.1))];
    assert_eq!(selected(&GcPolicy::default(), 10, &page), [false]);
    let ttl = GcPolicy { eviction: Eviction::Ttl { seconds: 7200 }, ..Default::default() };
    let page = [item("edge", 7200, 10, None), item("young", 7199, 10, None)];
    // TTL needs no cost evidence.
    assert_eq!(selected(&ttl, 20, &page), [true, false]);
}

#[test]
fn break_even_selects_strictly_below_the_threshold_with_evidence() {
    let policy = priced(Eviction::BreakEven { min_days: 2. });
    let page = [
        item("cheap", 7200, 10, Some(1.)),
        item("edge", 7200, 10, Some(2.)),
        item("unknown", 7200, 10, None),
    ];
    assert_eq!(selected(&policy, 30, &page), [true, false, false]);
    let reasons = tl_gc::plan_automatic_page(&policy, NOW, 30, &page).unwrap();
    assert_eq!(reasons[2].1, "missing cost estimate");
}

#[test]
fn budget_selects_lowest_break_even_until_storage_fits() {
    let policy = priced(Eviction::Budget { max_bytes: 1000, min_break_even_days: 0. });
    let page = [
        item("unknown", 7200, 600, None),
        item("first", 7200, 600, Some(0.1)),
        item("second", 7200, 600, Some(5.)),
        item("third", 7200, 600, Some(50.)),
    ];
    // Missing evidence never counts toward the budget, even when over it.
    assert_eq!(selected(&policy, 2000, &page), [false, true, true, false]);
    // Within budget the price rule alone applies.
    assert_eq!(selected(&policy, 1000, &page), [false; 4]);
    let both = priced(Eviction::Budget { max_bytes: 1000, min_break_even_days: 10. });
    let small =
        [item("a", 7200, 300, Some(0.1)), item("b", 7200, 300, Some(5.)), item("c", 7200, 300, Some(50.))];
    assert_eq!(selected(&both, 1000, &small), [true, true, false]);
}

#[test]
fn keep_history_and_the_orphan_grace_floor_both_hold_recent_outputs() {
    let mut policy =
        GcPolicy { eviction: Eviction::Ttl { seconds: 0 }, keep_history: 60, ..Default::default() };
    let page = [item("hour", 3600, 10, None), item("recent", 3599, 10, None)];
    assert_eq!(selected(&policy, 20, &page), [true, false]);
    policy.keep_history = 7200;
    assert_eq!(selected(&policy, 20, &page), [false, false]);
    policy.keep_history = 0;
    policy.orphan_grace_s = 1;
    assert_eq!(policy.grace_s(), tl_gc::MIN_ORPHAN_GRACE_S);
    assert_eq!(selected(&policy, 20, &page), [true, false]);
}

#[test]
fn pages_are_bounded_and_inconsistent_totals_are_stale() {
    let policy = GcPolicy { eviction: Eviction::Ttl { seconds: 0 }, ..Default::default() };
    let page = (0..=tl_gc::PLAN_PAGE).map(|_| item("x", 7200, 1, None)).collect::<Vec<_>>();
    assert!(tl_gc::plan_automatic_page(&policy, NOW, u64::MAX, &page).is_err());
    assert!(tl_gc::plan_automatic_page(&policy, NOW, u64::MAX, &page[1..]).is_ok());
    assert!(tl_gc::plan_automatic_page(&policy, NOW, 0, &[item("x", 7200, 1, None)]).is_err());
    assert!(tl_gc::plan_automatic_page(&policy, NOW, 0, &[]).unwrap().is_empty());
}

/// Every reason the planner selects with has a recorded eviction reason.
#[test]
fn selecting_reasons_have_an_eviction_reason() {
    let recorded = |policy: &GcPolicy, remaining| {
        let page = [item("x", 7200, 1, Some(1.))];
        let (selected, reason) = tl_gc::plan_automatic_page(policy, NOW, remaining, &page).unwrap()[0];
        assert!(selected);
        tl_gc::eviction_reason(reason).unwrap()
    };
    let ttl = GcPolicy { eviction: Eviction::Ttl { seconds: 7200 }, ..Default::default() };
    assert_eq!(recorded(&ttl, 1), "ttl");
    assert_eq!(recorded(&priced(Eviction::BreakEven { min_days: 2. }), 1), "break_even");
    let budget = priced(Eviction::Budget { max_bytes: 1, min_break_even_days: 0. });
    assert_eq!(recorded(&budget, 2), "budget");
    assert!(tl_gc::eviction_reason("manual").is_err());
}

#[test]
fn a_protected_output_keeps_the_whole_drop() {
    let plan = |held| {
        let page = ["a", "b"].map(|id| (tl_run::ArtifactId(id.into()), 5, held && id == "b"));
        tl_gc::plan_manual_page(1, page).unwrap()
    };
    assert_eq!(tl_gc::dropped_bytes(&plan(false), 2), Some(10));
    assert_eq!(tl_gc::dropped_bytes(&plan(true), 2), None);
}

#[test]
fn a_budget_takes_all_outputs_of_one_table_or_none() {
    let policy = priced(Eviction::Budget { max_bytes: 100, min_break_even_days: 0. });
    let mut page =
        [item("a", 7200, 10, Some(1.)), item("b", 7200, 10, Some(1.)), item("c", 7200, 10, Some(2.))];
    page[0].together = 2;
    let chosen = |remaining| {
        let plan = tl_gc::plan_automatic_page(&policy, NOW, remaining, &page).unwrap();
        plan.into_iter().map(|(selected, _)| selected).collect::<Vec<_>>()
    };
    // The first share alone would satisfy the budget.
    assert_eq!(chosen(105), [true, true, false]);
    assert_eq!(chosen(100), [false; 3]);
    assert_eq!(chosen(125), [true; 3]);
}
