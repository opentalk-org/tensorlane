use super::{Calls, Joined, Metadata, Types, caller, project, ready};
use tl_coord::GcResult;
use tl_core::{Error, Map, Result, Set};
use tl_gc::{ActiveRuns, RetentionPolicy};
use tl_run::{ArtifactId, Caller, Eviction, GcPlan, LiveObjectGraph, Retention, StoreId};
use tl_store::{Maintenance, Reclaimer};

impl Maintenance for Metadata {
    type Owner = Calls;
    async fn inventory(&self) -> Result<LiveObjectGraph> {
        self.calls.record("inventory");
        Ok(LiveObjectGraph { epoch: 7, ..Default::default() })
    }

    async fn exclusive(&self, epoch: u64) -> Result<Calls> {
        self.calls.record("exclusive");
        assert_eq!(epoch, 7);
        Ok(self.calls.clone())
    }
}

impl Reclaimer for Calls {
    type Tombstone = Set<ArtifactId>;
    async fn tombstone(&mut self, epoch: u64, artifacts: &Set<ArtifactId>) -> Result<Self::Tombstone> {
        self.record("tombstone");
        assert_eq!(epoch, 7);
        Ok(artifacts.clone())
    }
    async fn delete(&mut self, committed: Self::Tombstone) -> Result<u64> {
        self.record("delete");
        assert_eq!(committed, [ArtifactId("cold".into())].into());
        Ok(20)
    }
}

struct DropRequested;
impl RetentionPolicy for DropRequested {
    fn plan_gc(
        graph: &LiveObjectGraph,
        active: &ActiveRuns,
        policy: &Retention,
        now_s: u64,
    ) -> Result<GcPlan> {
        assert_eq!(now_s, 17);
        let remove = policy.drop.iter().filter(|id| !active.protects(id)).cloned().collect();
        Ok(GcPlan { expected_epoch: graph.epoch, remove, release_runs: Map::new(), bytes: 42 })
    }
}

#[test]
fn gc_checks_caller_and_stops_before_writes_on_preview() -> Result<()> {
    let calls = Calls::default();
    let user = caller();
    let (owner, _) =
        project(user.store.clone(), Metadata::new(&calls), Joined(calls.clone()), Types(calls.clone()));
    let store = Metadata::new(&calls);
    let hot = ArtifactId("in use".into());
    let active = ActiveRuns { reading: [hot.clone()].into(), ..Default::default() };
    let policy = Retention {
        eviction: Eviction::Manual,
        storage_usd_per_gb_day: 0.0,
        orphan_grace_s: 3600,
        drop: [ArtifactId("cold".into()), hot].into(),
    };
    let gc = |caller: &Caller, provider: &Metadata, dry| {
        ready(owner.collect(
            caller,
            &provider.id,
            dry,
            || provider.inventory(),
            |inventory| DropRequested::plan_gc(inventory, &active, &policy, 17),
            |plan| tl_store::apply_gc(provider, plan),
        ))
    };
    let wrong = Caller { store: StoreId("other".into()), ..caller() };
    assert!(matches!(gc(&wrong, &store, false), Err(Error::PermissionDenied(_))));
    calls.expect(&[]);
    let other = Metadata { id: wrong.store, ..Metadata::new(&calls) };
    let denied = gc(&user, &other, false);
    assert!(matches!(denied, Err(Error::PermissionDenied(_))));
    calls.expect(&[]);
    let GcResult::Preview(plan) = gc(&user, &store, true)? else { panic!("expected preview") };
    assert_eq!(plan.remove, [ArtifactId("cold".into())].into());
    calls.expect(&["inventory"]);
    let GcResult::Applied(result) = gc(&user, &store, false)? else { panic!("expected collection") };
    assert_eq!(result.deleted_bytes, 20);
    calls.expect(&["inventory", "exclusive", "tombstone", "delete"]);
    Ok(())
}

#[test]
fn rejects_stale_inventory_decisions_before_exclusive_access() {
    let calls = Calls::default();
    let user = caller();
    let (owner, _) =
        project(user.store.clone(), Metadata::new(&calls), Joined(calls.clone()), Types(calls.clone()));
    let store = Metadata::new(&calls);
    let result = ready(owner.collect(
        &user,
        &user.store,
        false,
        || store.inventory(),
        |graph| {
            Ok(GcPlan {
                expected_epoch: graph.epoch - 1,
                remove: Set::new(),
                release_runs: Map::new(),
                bytes: 0,
            })
        },
        |plan| tl_store::apply_gc(&store, plan),
    ));
    assert!(result.is_err());
    calls.expect(&["inventory"]);
}
