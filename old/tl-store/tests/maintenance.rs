use std::{
    pin::pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};
use tl_core::{Result, Set, invalid};
use tl_pack::Scoped;
use tl_run::{ArtifactId, GcPlan, GitRevision, RunRef, StoreId};
use tl_store::{Maintenance, Reclaimer, apply_gc};

fn ready<T>(future: impl Future<Output = T>) -> T {
    let mut cx = Context::from_waker(Waker::noop());
    let Poll::Ready(value) = pin!(future).poll(&mut cx) else { panic!("unexpected suspension") };
    value
}

#[derive(Default, Clone)]
struct Store {
    id: StoreId,
    reject_write: bool,
    calls: Arc<Mutex<Vec<&'static str>>>,
}

impl Scoped for Store {
    fn store(&self) -> &StoreId {
        &self.id
    }
}

impl Maintenance for Store {
    type Owner = Self;
    async fn inventory(&self) -> Result<u64> {
        Ok(5)
    }
    async fn exclusive(&self, epoch: u64) -> Result<Self> {
        self.calls.lock().unwrap().push("exclusive");
        if self.inventory().await? != epoch {
            return Err(invalid("stale plan"));
        }
        Ok(self.clone())
    }
}

impl Reclaimer for Store {
    type Tombstone = Set<ArtifactId>;
    async fn tombstone(&mut self, epoch: u64, artifacts: &Set<ArtifactId>) -> Result<Self::Tombstone> {
        self.calls.lock().unwrap().push("tombstone");
        assert_eq!(epoch, 5);
        if self.reject_write {
            return Err(invalid("write failed"));
        }
        Ok(artifacts.clone())
    }
    async fn delete(&mut self, committed: Self::Tombstone) -> Result<u64> {
        self.calls.lock().unwrap().push("delete");
        assert_eq!(committed, plan().remove);
        Ok(12)
    }
}

fn plan() -> GcPlan {
    let run = RunRef { commit: "commit".into(), git_sha: GitRevision::parse(&"a".repeat(40)).unwrap() };
    GcPlan {
        expected_epoch: 5,
        remove: [ArtifactId("obsolete".into())].into(),
        release_runs: [("old".into(), run)].into(),
        bytes: 42,
    }
}

#[test]
fn release_only_after_exclusive_tombstone_and_delete() -> Result<()> {
    let store = Store::default();
    let result = ready(apply_gc(&store, plan()))?;
    assert_eq!(result.deleted_bytes, 12);
    assert_eq!(result.release_runs, plan().release_runs);
    assert_eq!(*store.calls.lock().unwrap(), ["exclusive", "tombstone", "delete"]);
    Ok(())
}

#[test]
fn stale_epoch_or_failed_tombstone_prevents_deletion() {
    let store = Store::default();
    let stale = GcPlan { expected_epoch: 4, ..plan() };
    assert!(ready(apply_gc(&store, stale)).is_err());
    assert_eq!(*store.calls.lock().unwrap(), ["exclusive"]);
    let store = Store { reject_write: true, ..Default::default() };
    assert!(ready(apply_gc(&store, plan())).is_err());
    assert_eq!(*store.calls.lock().unwrap(), ["exclusive", "tombstone"]);
}

#[test]
fn release_without_artifacts_still_checks_the_epoch() -> Result<()> {
    let store = Store::default();
    let result = ready(apply_gc(&store, GcPlan { remove: Set::new(), bytes: 0, ..plan() }))?;
    assert_eq!(result.deleted_bytes, 0);
    assert_eq!(result.release_runs, plan().release_runs);
    assert_eq!(*store.calls.lock().unwrap(), ["exclusive"]);
    Ok(())
}

#[test]
fn oversized_page_is_denied_before_acquiring_an_owner() {
    let store = Store::default();
    let remove = (0..128).map(|id| ArtifactId(id.to_string())).collect();
    assert!(ready(apply_gc(&store, GcPlan { remove, ..plan() })).is_err());
    assert!(store.calls.lock().unwrap().is_empty());
}
