//! The store lease `_coordinator.lock` and catalog snapshots, on a `FaultStore` with a fake clock.
use fg_model::{Error, Result};
use fg_store::catalog::Catalog;
use fg_store::lease::{Holder, MARGIN, RENEW, StoreLease, TTL, acquire};
use fg_store::objstore::Store;
use fg_store::snapshot::{changed, restore, snapshot};
use fg_testkit::{Action, FakeClock, FaultStore, Op, eventually};
use object_store::memory::InMemory;
use std::sync::Arc;
use std::time::Duration;

fn store() -> (Store, FaultStore) {
    let faults = FaultStore::new(Arc::new(InMemory::new()));
    (Store::new(Arc::new(faults.clone()), "memory:///").unwrap(), faults)
}

async fn take(store: &Store, clock: &FakeClock, id: &str, force: bool) -> Result<StoreLease> {
    let clock = clock.clone();
    let holder = Holder { id: id.into(), addr: format!("{id}:7000"), clock: Arc::new(move || clock.now()) };
    acquire(store, holder, force).await
}

fn denied<T>(r: Result<T>) -> bool {
    matches!(r, Err(Error::Denied(_)))
}

#[tokio::test]
async fn store_lease_by_conditional_put() -> Result<()> {
    let (store, faults) = store();
    let clock = FakeClock::default();
    clock.advance(Duration::from_secs(1000));
    let a = take(&store, &clock, "a", false).await?;
    a.check()?;
    let refused = take(&store, &clock, "b", false).await.err().unwrap().to_string();
    assert!(refused.contains("coordinator a") && refused.contains("a:7000"), "names the holder: {refused}");
    clock.advance(RENEW);
    faults.take_requests();
    a.renew().await?;
    let made: Vec<Op> = faults.take_requests().iter().map(|r| r.op).collect();
    assert_eq!(made, [Op::Put], "a renewal is one conditional PUT: an idle store sees nothing else");
    clock.advance(TTL - MARGIN - Duration::from_secs(1));
    a.check()?;
    clock.advance(Duration::from_secs(1));
    assert!(denied(a.check()), "stops committing at TTL - 5 s");
    assert!(denied(take(&store, &clock, "b", false).await), "not expired yet");
    clock.advance(MARGIN);
    let b = take(&store, &clock, "b", false).await?;
    assert!(denied(a.renew().await) && denied(a.check()), "a stale writer is refused");
    faults.inject(Op::Put, "_coordinator.lock", Action::Unavailable);
    assert!(matches!(b.renew().await, Err(Error::Transient(_))), "a heartbeat failure is reported");
    b.check()?;
    faults.clear("_coordinator.lock");
    b.renew().await?;
    let c = take(&store, &clock, "c", true).await?;
    assert!(denied(b.renew().await), "a forced takeover fences the old holder");
    c.release().await?;
    b.release().await?;
    let d = Arc::new(take(&store, &clock, "d", false).await?);
    d.check()?;
    clock.advance(TTL - MARGIN); // no renewal in time: the heartbeat ends and its server stops
    assert!(denied::<()>(Err(d.heartbeat().await)), "the heartbeat returns once commits must stop");
    Ok(())
}

#[tokio::test]
async fn snapshot_holds_no_write_lock_during_upload() -> Result<()> {
    let (store, faults) = store();
    let dir = tempfile::tempdir().unwrap();
    let cat = Catalog::open(dir.path().join("c.sqlite").to_str().unwrap()).await?;
    cat.create_table("before").await?;
    faults.inject(Op::Put, "_catalog/snapshots", Action::Block);
    let upload = tokio::spawn({
        let (cat, store) = (cat.clone(), store.clone());
        async move { snapshot(&cat, &store, 1).await }
    });
    eventually(Duration::from_secs(5), async || faults.blocked() > 0).await;
    let during = tokio::time::timeout(Duration::from_secs(5), cat.create_table("during")).await;
    assert!(during.is_ok_and(|r| r.is_ok()), "commits proceed while the upload is blocked");
    faults.clear("_catalog/snapshots");
    upload.await.unwrap()?;
    let restored = tempfile::tempdir().unwrap();
    let back = Catalog::open(restore(&store, restored.path()).await?.unwrap().to_str().unwrap()).await?;
    let names = (back.table_id("before").await?.is_some(), back.table_id("during").await?.is_some());
    assert_eq!(names, (true, false), "the snapshot is the catalog when it started");
    Ok(())
}

#[tokio::test]
async fn an_idle_catalog_is_snapshotted_once() -> Result<()> {
    let (store, faults) = store();
    let dir = tempfile::tempdir().unwrap();
    let cat = Catalog::open(dir.path().join("c.sqlite").to_str().unwrap()).await?;
    cat.reserve("a", 1).await?;
    changed(&cat, &store).await?;
    faults.take_requests();
    changed(&cat, &store).await?;
    assert!(faults.take_requests().is_empty(), "an idle catalog uploads nothing");
    cat.reserve("a", 1).await?;
    changed(&cat, &store).await?;
    let put = |r: &fg_testkit::Request| r.op == Op::Put && r.path.contains("_catalog/snapshots/2");
    assert!(faults.take_requests().iter().any(put), "a commit is snapshotted at the next seq");
    Ok(())
}

#[tokio::test]
async fn a_forced_takeover_stops_the_old_holder_without_conditional_writes() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let fs = object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap();
    let store = Store::new(Arc::new(fs), &format!("file://{}", dir.path().display()))?;
    let clock = FakeClock::default();
    let a = take(&store, &clock, "a", false).await?;
    let b = take(&store, &clock, "b", true).await?;
    assert!(denied(a.renew().await) && denied(a.check()), "renewal reads the lock back first");
    b.renew().await?;
    Ok(())
}
