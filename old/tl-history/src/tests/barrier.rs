use crate::Barrier;
use tl_core::{Error, Map, Result};
use tl_owner::Owner;
use tl_storage::Local;

/// A sealed compiled loop records one barrier whose iteration is the
/// proof's scope count. Any other count or an undeclared actor is stale.
#[tokio::test]
async fn sealed_loop_barrier_verifies_only_its_iteration_count() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 16 << 20)?;
    let store = Owner::create(dir.path().join("catalog"), objects)?;
    let spec = tl_graph::ActorSpec { call: Default::default(), deterministic: true, hints: Map::new() };
    let body = tl_graph::DesiredGraph { nodes: Map::new(), actors: Map::from([("a".into(), spec)]) };
    let id = tl_graph::LineageId("loop".into());
    let barrier = Barrier::last(&store, &body, &Map::new(), 3, &id).await?;
    let order = store.write(|tx, _| barrier.save(tx))?;
    let verify = |scopes, actor: Option<&str>| {
        let coverage = tl_work::Coverage { order: order.clone(), scopes, ..Default::default() };
        store.read(|tx, _| Barrier::verify(tx, &coverage, actor.map(String::from).as_ref()).map(|_| ()))
    };
    verify(3, None)?;
    verify(3, Some("a"))?;
    for scopes in [2, 4] {
        assert!(matches!(verify(scopes, None), Err(Error::PlanStale)), "iteration count {scopes}");
    }
    assert!(matches!(verify(3, Some("b")), Err(Error::PlanStale)), "undeclared actor");
    Ok(())
}
