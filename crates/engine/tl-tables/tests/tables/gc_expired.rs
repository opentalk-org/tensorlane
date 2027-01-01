//! What a collection says about the history that it gives up.
use tl_objects::Objects;
use tl_refs::{ObjectRefs, RefKeys};
use tl_run::{CostPricing, CostSample, Eviction, GcPolicy};
use tl_storage::{Storage, TreeEdit};
use tl_tables::{CacheRef, HeadRef, RunCost, RunHooks, TableStore, Tables, encode_cbor};
use tl_types::{Commit, Completion, GcMode, GcReport, PortCompletion, TableRoot};

use crate::gc::{HOUR, set, table};
use crate::support::*;

fn ttl() -> GcPolicy {
    GcPolicy { eviction: Eviction::Ttl { seconds: HOUR }, ..GcPolicy::default() }
}

/// What a dry run says, once the collection has done just that.
async fn collected(store: &TableStore, mode: GcMode, policy: &GcPolicy) -> GcReport {
    let dry = store.gc(mode, true, policy).await.unwrap();
    let done = store.gc(mode, false, policy).await.unwrap();
    assert_eq!(
        GcReport { dry_run: false, epoch: 0, server_time_ms: 0, ..dry },
        GcReport { epoch: 0, server_time_ms: 0, ..done.clone() }
    );
    assert!(done.evicted_bytes <= done.deleted_bytes, "{done:?}");
    done
}

/// A table, and the size of its only object.
async fn sized(fixture: &Fixture, version: &str) -> (TableRoot, u64) {
    let before = fixture.objects.keys("packs/").await;
    let table = table(&fixture.store, version).await;
    let new: Vec<_> =
        fixture.objects.keys("packs/").await.into_iter().filter(|key| !before.contains(key)).collect();
    let [pack] = &new[..] else { panic!("{new:?}") };
    (table, fixture.objects.head(pack).await.unwrap().unwrap().len)
}

/// The size of the file of a commit.
pub async fn filed(objects: &Counted, id: &str) -> u64 {
    objects.head(&format!("commits/{id}.cbor")).await.unwrap().unwrap().len
}

#[tokio::test(flavor = "multi_thread")]
async fn expired_history_is_counted_apart_from_unused_data() {
    let fixture = &fixture(0);
    let Fixture { objects, store, .. } = fixture;
    let (mut sizes, mut files) = (Vec::new(), Vec::new());
    for version in ["1", "2", "tip"] {
        let (table, size) = sized(fixture, version).await;
        let id = publish(store, objects, "main", commit([(target("t"), table)], version)).await;
        sizes.push(size);
        files.push(filed(objects, &id).await);
    }
    let (_, orphan) = sized(fixture, "orphan").await;
    objects.wait(2 * HOUR);
    let manual = store.gc(GcMode::Manual, true, &ttl()).await.unwrap();
    assert_eq!((manual.evicted_commits, manual.evicted_bytes, manual.deleted_bytes), (0, 0, orphan));
    let guarded = GcPolicy { protect_branches: ["main".to_owned()].into(), ..ttl() };
    let guarded = store.gc(GcMode::Auto, true, &guarded).await.unwrap();
    assert_eq!((guarded.evicted_commits, guarded.evicted_bytes), (0, 0));

    let done = collected(store, GcMode::Auto, &ttl()).await;
    assert_eq!((done.evicted_commits, done.evicted_bytes), (2, sizes[0] + sizes[1] + files[0] + files[1]));
    assert_eq!(done.deleted_objects, 5, "two commits with a pack each, and the orphan");
    assert_eq!(done.deleted_bytes, done.evicted_bytes + orphan);
    assert_eq!(collected(store, GcMode::Auto, &ttl()).await.deleted_objects, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_another_branch_has_is_not_evicted() {
    let fixture = &fixture(0);
    let Fixture { objects, store, .. } = fixture;
    let ((shared, shared_size), (own, own_size)) =
        (sized(fixture, "shared").await, sized(fixture, "own").await);
    let both = commit([(target("t"), shared.clone()), (target("u"), own)], "both");
    let both = publish(store, objects, "main", both).await;
    publish(store, objects, "main", commit([(target("t"), table(store, "tip").await)], "tip")).await;
    publish(store, objects, "fork", commit([(target("t"), shared.clone())], "fork")).await;
    objects.wait(2 * HOUR);
    let file = filed(objects, &both).await;
    let done = collected(store, GcMode::Auto, &ttl()).await;
    assert_eq!((done.evicted_commits, done.evicted_bytes), (1, own_size + file));
    assert_eq!(pairs(store, &shared).await.len(), 50);

    // The other branch was no history, so what only it had is unused and not evicted.
    let refs = &ObjectRefs::new(objects.clone());
    set(refs, &RefKeys::head("fork"), None::<&HeadRef>).await;
    let done = collected(store, GcMode::Auto, &ttl()).await;
    assert_eq!((done.evicted_commits, done.evicted_bytes), (0, 0));
    assert!(done.deleted_bytes > shared_size, "{done:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn branches_with_the_same_history_count_it_once() {
    let fixture = &fixture(0);
    let Fixture { objects, store, .. } = fixture;
    let refs = &ObjectRefs::new(objects.clone());
    let (old, size) = sized(fixture, "old").await;
    let first = publish(store, objects, "main", commit([(target("t"), old)], "old")).await;
    let base = Commit { compacted_from: Some(first.clone()), ..commit([], "moved") };
    let base = publish(store, objects, "main", base).await;
    let files = filed(objects, &first).await + filed(objects, &base).await;
    set(refs, &RefKeys::head("fork"), Some(&HeadRef { head: Some(base), protected: false })).await;
    for branch in ["main", "fork"] {
        publish(store, objects, branch, commit([(target("t"), table(store, branch).await)], branch)).await;
    }
    objects.wait(2 * HOUR);
    let done = collected(store, GcMode::Auto, &ttl()).await;
    assert_eq!(done.deleted_objects, 3, "both commits, and the pack");
    assert_eq!((done.evicted_commits, done.evicted_bytes), (1, files), "a compaction had replaced the first");
    assert_eq!(done.deleted_bytes, files + size, "and its data was unused before");
}

/// Every run took next to nothing.
struct Cheap;

#[async_trait::async_trait]
impl RunHooks for Cheap {
    async fn cost(&self, _: &Commit) -> tl_core::Result<Option<RunCost>> {
        let sample = CostSample { rows: 50, worker_s: 1e-12, ..CostSample::default() };
        Ok(Some(RunCost { sample, ..RunCost::default() }))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn what_the_cache_still_has_is_not_evicted() {
    let fixture = &fixture(0);
    let Fixture { objects, store, .. } = fixture;
    let (cached, _) = sized(fixture, "cached").await;
    let old = publish(store, objects, "main", commit([(target("t"), cached.clone())], "old")).await;
    let file = filed(objects, &old).await;
    publish(store, objects, "main", commit([(target("t"), table(store, "tip").await)], "tip")).await;
    let port = PortCompletion { port: "out".into(), rows: cached.rows, table: cached.clone() };
    let unit = Completion { ports: vec![port], ..Completion::default() };
    let edit = TreeEdit { key: b"unit".to_vec(), value: Some(encode_cbor(&unit).unwrap().into()) };
    let root = store.storage().tree_update(None, &[edit]).await.unwrap();
    let refs = &ObjectRefs::new(objects.clone());
    set(refs, RefKeys::cache_units(), Some(&CacheRef { root })).await;
    objects.wait(2 * HOUR);
    let prices =
        CostPricing { storage_usd_per_gb_day: 1.0, worker_usd_per_s: 1000.0, ..CostPricing::default() };
    let even = Eviction::BreakEven { min_days: 1.0 };
    let even = GcPolicy { eviction: even, gc_pricing: Some(prices), ..GcPolicy::default() };
    for policy in [ttl(), even] {
        let dry = store.collect(GcMode::Auto, true, &policy, Some(&Cheap)).await.unwrap();
        assert_eq!((dry.evicted_commits, dry.evicted_bytes), (1, file), "{policy:?}");
        assert_eq!(dry.deleted_objects, 1, "only the commit goes: {policy:?}");
    }
}

/// That many versions without data, all but the last of which are over.
async fn long(fixture: &Fixture, versions: usize) {
    for version in 0..versions {
        publish(&fixture.store, &fixture.objects, "main", commit([], &version.to_string())).await;
    }
    fixture.objects.wait(2 * HOUR);
}

#[tokio::test(start_paused = true)]
async fn a_very_long_history_goes_whole_and_is_counted_in_part() {
    let fixture = &fixture(0);
    long(fixture, 1031).await;
    let done = collected(&fixture.store, GcMode::Auto, &ttl()).await;
    assert_eq!((done.deleted_objects, done.evicted_commits), (1030, 1024));
}

#[tokio::test(start_paused = true)]
async fn counting_what_expired_does_not_hold_up_the_collection() {
    let fixture = &fixture(0);
    long(fixture, 61).await;
    fixture.objects.set_latency(200);
    let start = tokio::time::Instant::now();
    let done = fixture.store.gc(GcMode::Auto, false, &ttl()).await.unwrap();
    assert_eq!(done.deleted_objects, 60);
    assert!((1..=25).contains(&done.evicted_commits), "a round trip each for five seconds: {done:?}");
    assert!(start.elapsed().as_secs() < 12, "{:?}", start.elapsed());
}
