//! What a collection could free, as the breakdown of a store tells it.
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use tl_core::Error;
use tl_engine::{Engine, StorageBreakdown};
use tl_objects::Payload;
use tl_run::{Eviction, GcPolicy};
use tl_types::GcMode;

use super::filled;
use super::storage::stored;
use crate::faults::{Fault, FaultyRefs, Verb};
use crate::rig::{Rig, caller, target};
use crate::worker::Calls;

const ORPHAN: u64 = 100_000;

/// The breakdown under a policy, with every byte in it once.
async fn under(rig: &Rig, eviction: Eviction) -> StorageBreakdown {
    let policy = GcPolicy { eviction, ..GcPolicy::default() };
    let found = rig.engine.storage_breakdown_with_policy(&caller(), "main", &policy).await.unwrap();
    let tables: u64 = found.tables.iter().map(|table| table.bytes).sum();
    assert_eq!(found.other.total(), found.other_bytes, "{found:?}");
    assert_eq!(tables + found.other_bytes, found.stored_bytes, "{found:?}");
    found
}

/// Let everything in the store be two days old.
fn age(rig: &Rig) {
    let old = SystemTime::now() - Duration::from_secs(2 * 86_400);
    for path in crate::sharing::stored(&rig.dir.path().join("store")) {
        std::fs::File::options().write(true).open(path).unwrap().set_modified(old).unwrap();
    }
}

/// A store with two old versions of its tables and an object that nothing refers to. All of it is days old.
async fn aged() -> Rig {
    let rig = Rig::new();
    let source = filled(&rig, 0..100).await;
    rig.run(&source).await;
    let orphan = Payload::Bytes(vec![7; ORPHAN as usize].into());
    rig.engine.stores().objects().put("packs/main/orphan.pk", orphan).await.unwrap();
    age(&rig);
    rig
}

#[tokio::test(flavor = "multi_thread")]
async fn unused_data_is_told_apart_from_what_the_policy_gives_up() {
    let rig = aged().await;
    let manual = under(&rig, Eviction::Manual).await;
    assert_eq!((manual.gc_mode, manual.evicted_commits, manual.evicted_bytes), (GcMode::Manual, 0, 0));
    assert!(manual.other.unused_bytes >= ORPHAN && manual.server_time_ms > 0, "{manual:?}");
    assert_eq!(manual.other.unused_bytes, manual.reclaimable_bytes);
    assert_eq!(manual.other.unused_objects, manual.reclaimable_objects);
    let default = rig.engine.storage_breakdown(&caller(), "main").await.unwrap();
    assert_eq!((default.gc_mode, default.other), (GcMode::Manual, manual.other.clone()));

    let auto = under(&rig, Eviction::Ttl { seconds: 0 }).await;
    assert!(auto.gc_mode == GcMode::Auto && auto.evicted_commits > 0, "{auto:?}");
    assert!(auto.reclaimable_bytes >= manual.reclaimable_bytes + auto.evicted_bytes, "{auto:?}");
    assert_eq!(auto.other.unused_bytes, auto.reclaimable_bytes - auto.evicted_bytes);
    assert_eq!(auto.other.unused_objects, 0, "some of the objects are history");
    // What the versions have does not depend on the policy.
    assert_eq!(auto.tables, manual.tables);
    assert!(stored(&auto, "a.tlane:a").versions.len() > 1);

    let policy = GcPolicy { eviction: Eviction::Ttl { seconds: 0 }, ..GcPolicy::default() };
    let done = rig.engine.gc(&caller(), GcMode::Auto, false, &policy).await.unwrap();
    assert_eq!((done.evicted_commits, done.evicted_bytes), (auto.evicted_commits, auto.evicted_bytes));
    assert_eq!(done.deleted_bytes, auto.reclaimable_bytes);
    let after = under(&rig, Eviction::Ttl { seconds: 0 }).await;
    assert_eq!((after.other.unused_bytes, after.reclaimable_bytes), (0, 0), "{after:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn too_new_history_is_not_reclaimable() {
    let rig = aged().await;
    let auto = under(&rig, Eviction::Ttl { seconds: 30 * 86_400 }).await;
    assert_eq!((auto.gc_mode, auto.evicted_commits, auto.evicted_bytes), (GcMode::Auto, 0, 0));
    assert!(auto.other.unused_bytes >= ORPHAN);
    assert_eq!(auto.other.unused_objects, auto.reclaimable_objects);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_files_of_expired_versions_are_not_unused() {
    let rig = Rig::new();
    let source = filled(&rig, 0..100).await;
    rig.run(&source).await;
    age(&rig);
    // Both runs left older pages of the unit cache.
    rig.engine.gc(&caller(), GcMode::Manual, false, &GcPolicy::default()).await.unwrap();
    let manual = under(&rig, Eviction::Manual).await;
    assert_eq!((manual.reclaimable_bytes, manual.other.unused_bytes), (0, 0), "{manual:?}");
    let auto = under(&rig, Eviction::Ttl { seconds: 0 }).await;
    assert!(auto.evicted_commits > 0 && auto.evicted_bytes > 0, "{auto:?}");
    assert_eq!((auto.reclaimable_bytes, auto.other.unused_bytes), (auto.evicted_bytes, 0), "{auto:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_version_says_when_it_was_replaced() {
    let rig = Rig::new();
    let source = filled(&rig, 0..100).await;
    rig.append(&target(&source, "numbers"), 100..200).await;
    let found = rig.engine.storage_breakdown(&caller(), "main").await.unwrap();
    let versions = &stored(&found, "a.tlane:numbers").versions;
    let [newest, middle, oldest] = &versions[..] else { panic!("{versions:?}") };
    assert_eq!(newest.replaced_ms, None);
    assert_eq!((middle.replaced_ms, oldest.replaced_ms), (Some(newest.made_ms), Some(middle.made_ms)));
}

/// What a breakdown says if the largest object is gone for so many looks at the unit cache, which come after the tables
/// were measured.
async fn without_the_largest(looks: usize) -> tl_core::Result<StorageBreakdown> {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let refs = FaultyRefs::new(dir.path());
    let rig = Rig::over(dir.clone(), Calls::usual(), refs.clone(), |builder| builder);
    filled(&rig, (0..100_000_i64).map(|x| x.wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64))).await;
    let size = |path: &Path| std::fs::metadata(path).unwrap().len();
    let paths = crate::sharing::stored(&dir.path().join("store"));
    let largest = paths.into_iter().max_by_key(|path| size(path)).unwrap();
    let (away, seen) = (dir.path().join("away"), AtomicUsize::new(0));
    refs.rule(move |verb, key| {
        if verb == Verb::Get && key == "refs/cache/units" {
            match seen.fetch_add(1, Ordering::SeqCst) {
                0 => std::fs::rename(&largest, &away).unwrap(),
                look if look == looks => std::fs::rename(&away, &largest).unwrap(),
                _ => {}
            }
        }
        Fault::None
    });
    rig.engine.storage_breakdown(&caller(), "main").await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_breakdown_adds_up_or_fails_if_something_goes_meanwhile() {
    let found = without_the_largest(1).await.unwrap();
    let tables: u64 = found.tables.iter().map(|table| table.bytes).sum();
    assert_eq!(tables + found.other_bytes, found.stored_bytes, "{found:?}");
    let lost = without_the_largest(usize::MAX).await;
    assert!(matches!(lost, Err(Error::PlanStale)), "{lost:?}");
}
