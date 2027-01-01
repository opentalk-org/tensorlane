//! Which old revisions go because they cost more to keep than to compute again.
use tl_objects::Objects;
use tl_refs::{ObjectRefs, RefKeys};
use tl_run::{CommitId, CostPricing, CostSample, Eviction, GcPolicy};
use tl_tables::{CommitRef, RunCost, RunHooks, TableStore, Tables};
use tl_types::{Commit, GcMode, GcReport};

use crate::gc::{HOUR, set, table};
use crate::gc_expired::filed;
use crate::support::*;

/// Runs took the seconds that their ID says, if it says any.
struct Seconds;

#[async_trait::async_trait]
impl RunHooks for Seconds {
    async fn cost(&self, commit: &Commit) -> tl_core::Result<Option<RunCost>> {
        let Ok(worker_s) = commit.git.run_id.parse() else { return Ok(None) };
        let sample = CostSample { rows: 50, worker_s, ..CostSample::default() };
        Ok(Some(RunCost { sample, ..RunCost::default() }))
    }
}

/// A gigabyte costs one dollar a day, as does a millisecond of work. So these small tables are worth keeping
/// for ages if they took a second, and for less than a day if they took nanoseconds.
fn policy(eviction: Eviction) -> GcPolicy {
    let prices =
        CostPricing { storage_usd_per_gb_day: 1.0, worker_usd_per_s: 1000.0, ..CostPricing::default() };
    GcPolicy { eviction, gc_pricing: Some(prices), ..GcPolicy::default() }
}

const CHEAP: &str = "0.000000000001";
const DEAR: &str = "1";

/// A branch of revisions with nothing in common, from runs that took this long. All are old.
async fn history(fixture: &Fixture, runs: &[&str]) -> Vec<CommitId> {
    let mut ids = Vec::new();
    for (index, run) in runs.iter().enumerate() {
        let table = table(&fixture.store, &format!("v{index}")).await;
        let commit = commit([(target("t"), table)], run);
        ids.push(publish(&fixture.store, &fixture.objects, "main", commit).await);
    }
    fixture.objects.wait(2 * HOUR);
    ids
}

async fn collect(store: &TableStore, mode: GcMode, dry_run: bool, policy: &GcPolicy) -> GcReport {
    store.collect(mode, dry_run, policy, Some(&Seconds)).await.unwrap()
}

/// How many revisions are left, counted from the oldest that is gone.
async fn left(store: &TableStore, ids: &[CommitId]) -> Vec<bool> {
    let mut found = Vec::new();
    for id in ids {
        found.push(store.read_commit(0, id).await.unwrap().is_some());
    }
    found
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_cheap_end_of_a_history_goes() {
    let fixture = fixture(0);
    let store = &fixture.store;
    let ids = history(&fixture, &[CHEAP, CHEAP, DEAR, CHEAP, "tip"]).await;
    let even = policy(Eviction::BreakEven { min_days: 1.0 });
    assert_eq!(collect(store, GcMode::Manual, false, &even).await.evicted_commits, 0, "nobody asked for it");
    let dry = collect(store, GcMode::Auto, true, &even).await;
    assert_eq!(left(store, &ids).await, [true; 5]);
    let done = collect(store, GcMode::Auto, false, &even).await;
    assert_eq!((done.evicted_commits, done.deleted_objects), (2, 4), "two commits with a pack each");
    assert_eq!(
        (dry.evicted_commits, dry.evicted_bytes, dry.deleted_bytes),
        (2, done.evicted_bytes, done.deleted_bytes)
    );
    assert!(done.evicted_bytes > 0 && done.evicted_bytes <= done.deleted_bytes);
    // The fourth is cheap too, but without it history would have a gap.
    assert_eq!(left(store, &ids).await, [false, false, true, true, true]);
    assert_eq!(collect(store, GcMode::Auto, false, &even).await.evicted_commits, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_nobody_measured_stays() {
    let fixture = fixture(0);
    let store = &fixture.store;
    let ids = history(&fixture, &["edit", CHEAP, "tip"]).await;
    let even = policy(Eviction::BreakEven { min_days: 1.0 });
    assert_eq!(collect(store, GcMode::Auto, false, &even).await.evicted_commits, 0);
    let unmeasured = store.gc(GcMode::Auto, false, &even).await.unwrap();
    assert_eq!(unmeasured.evicted_commits, 0);
    assert_eq!(left(store, &ids).await, [true; 3]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_budget_drops_no_more_than_it_has_to() {
    let fixture = fixture(0);
    let store = &fixture.store;
    let ids = history(&fixture, &[CHEAP, CHEAP, CHEAP, "tip"]).await;
    let mut stored = 0;
    for key in fixture.objects.keys("packs/").await {
        stored += fixture.objects.head(&key).await.unwrap().unwrap().len;
    }
    let budget = |max_bytes| policy(Eviction::Budget { max_bytes, min_break_even_days: 1.0 });
    assert_eq!(collect(store, GcMode::Auto, false, &budget(stored)).await.evicted_commits, 0);
    assert_eq!(collect(store, GcMode::Auto, false, &budget(stored - 1)).await.evicted_commits, 1);
    assert_eq!(left(store, &ids).await, [false, true, true, true]);
    let guarded = GcPolicy { protect_branches: ["main".to_owned()].into(), ..budget(1) };
    assert_eq!(collect(store, GcMode::Auto, false, &guarded).await.evicted_commits, 0);
    let recent = GcPolicy { keep_history: 24 * HOUR, ..budget(1) };
    assert_eq!(collect(store, GcMode::Auto, false, &recent).await.evicted_commits, 0);
    assert_eq!(collect(store, GcMode::Auto, false, &budget(1)).await.evicted_commits, 2);
    assert_eq!(left(store, &ids).await, [false, false, false, true]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_object_counts_as_freed_with_the_last_history_that_has_it() {
    let fixture = fixture(0);
    let Fixture { objects, store, .. } = &fixture;
    let shared = table(store, "shared").await;
    let size = objects.head(&objects.keys("packs/").await[0]).await.unwrap().unwrap().len;
    let mut old = Vec::new();
    for branch in ["main", "fork"] {
        // Another run made the same rows there.
        let first = Commit { keep_map: [("of".into(), branch.into())].into(), ..commit([], CHEAP) };
        let first = Commit { tables: [(target("t"), shared.clone())].into(), ..first };
        old.push(publish(store, objects, branch, first).await);
        let tip = commit([(target("t"), table(store, branch).await)], "tip");
        publish(store, objects, branch, tip).await;
    }
    objects.wait(2 * HOUR);
    let even = policy(Eviction::BreakEven { min_days: 1.0 });
    let files = [filed(objects, &old[0]).await, filed(objects, &old[1]).await];
    assert_eq!(files[0], files[1]);
    let first = collect(store, GcMode::Auto, false, &even).await;
    assert_eq!(
        (first.evicted_commits, first.evicted_bytes),
        (1, files[0]),
        "the other branch still has the rows"
    );
    assert_eq!(objects.keys("packs/").await.len(), 3);
    let second = collect(store, GcMode::Auto, false, &even).await;
    assert_eq!((second.evicted_commits, second.evicted_bytes), (1, size + files[1]));
    assert_eq!(objects.keys("packs/").await.len(), 2);
    assert_eq!(left(store, &old).await, [false; 2]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_protected_tag_ends_what_a_budget_may_take() {
    let fixture = fixture(0);
    let store = &fixture.store;
    let ids = history(&fixture, &[CHEAP, CHEAP, CHEAP, "tip"]).await;
    let refs = ObjectRefs::new(fixture.objects.clone());
    set(&refs, &RefKeys::tag("v1"), Some(&CommitRef { commit: ids[1].clone() })).await;
    let budget = policy(Eviction::Budget { max_bytes: 1, min_break_even_days: 1.0 });
    let guarded = GcPolicy { protect_tags: ["v1".to_owned()].into(), ..budget };
    assert_eq!(collect(store, GcMode::Auto, false, &guarded).await.evicted_commits, 1);
    assert_eq!(left(store, &ids).await, [true, true, false, true]);
}
