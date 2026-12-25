use super::{Calls, Joined, Metadata, Types, caller, project, ready};
use tl_coord::GcResult;
use tl_core::{Error, Map, Result, Set};
use tl_gc::ActiveRuns;
use tl_run::{ArtifactId, Caller, GcPlan, StoreId};
use tl_store::{Maintenance, Reclaimer};

impl Maintenance for Metadata {
    type Owner = Calls;
    async fn inventory(&self) -> Result<u64> {
        self.calls.record("inventory");
        Ok(7)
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

#[test]
fn gc_checks_caller_and_stops_before_writes_on_preview() -> Result<()> {
    let calls = Calls::default();
    let user = caller();
    let (owner, _) =
        project(user.store.clone(), Metadata::new(&calls), Joined(calls.clone()), Types(calls.clone()));
    let store = Metadata::new(&calls);
    let hot = ArtifactId("in use".into());
    let active = ActiveRuns { reading: [hot.clone()].into(), ..Default::default() };
    let targets = Set::from([ArtifactId("cold".into()), hot]);
    let gc = |caller: &Caller, provider: &Metadata, dry| {
        ready(owner.collect(
            caller,
            &provider.id,
            dry,
            || provider.inventory(),
            |inventory| plan_gc(inventory, &active, &targets, 17),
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
        |epoch| {
            Ok(GcPlan { expected_epoch: epoch - 1, remove: Set::new(), release_runs: Map::new(), bytes: 0 })
        },
        |plan| tl_store::apply_gc(&store, plan),
    ));
    assert!(result.is_err());
    calls.expect(&["inventory"]);
}

fn plan_gc(epoch: u64, active: &ActiveRuns, targets: &Set<ArtifactId>, now_s: u64) -> Result<GcPlan> {
    assert_eq!(now_s, 17);
    tl_gc::plan_manual_page(epoch, targets.iter().map(|id| (id.clone(), 42, active.protects(id))))
}
