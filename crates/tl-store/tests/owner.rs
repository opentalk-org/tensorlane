use tl_storage::Local;
use tl_store::{Scoped, Store};
#[test]
fn no_reinitialize_and_old_grants_fenced() {
    let root = tempfile::tempdir().unwrap();
    let (local, _) = Local::open(root.path().join("objects"), 2, 1024).unwrap();
    let dir = root.path().join("owner");
    assert!(Store::open(&dir, local.clone()).is_err());
    let mut store = Store::create(&dir, local.clone()).unwrap();
    let id = store.store().clone();
    let head = store.head("main").unwrap();
    store.revoke().unwrap();
    assert_ne!(head.authorization, store.head("main").unwrap().authorization);
    assert!(Store::create(&dir, local.clone()).is_err());
    assert!(Store::open(&dir, local.clone()).is_err());
    drop(store);
    let reopened = Store::open(dir, local).unwrap();
    assert_eq!(reopened.store(), &id);
    assert!(reopened.head("main").unwrap().owner_term > head.owner_term);
    assert_eq!(reopened.traffic().requests, 0);
}

#[tokio::test]
async fn operation_policy_is_fenced_durable_and_bound_to_one_executable() -> tl_core::Result<()> {
    use tl_catalog::OperationPolicy;
    use tl_core::{Map, Set};
    use tl_graph::{ComputeShape, OpKind, OpNode, PersistMode, Runtime};
    use tl_store::Catalog;
    use tl_work::{ValueMode, ValuePolicy};
    let root = tempfile::tempdir().unwrap();
    let (local, _) = Local::open(root.path().join("objects"), 2, 1024)?;
    let dir = root.path().join("owner");
    let mut store = Store::create(&dir, local.clone())?;
    let old = store.head("main")?;
    let key = "a".repeat(64);
    let reuse = Some(ValuePolicy { probe: ValueMode::Force, fill: ValueMode::Off });
    let policy = OperationPolicy { runtime: Runtime::Python, retention: None, reuse };
    assert!(store.set_operation_policies(Map::from([("prefix".into(), policy.clone())])).is_err());
    let other = store.clone();
    assert!(store.set_operation_policies(Map::new()).is_err());
    drop(other);
    store.set_operation_policies(Map::from([(key.clone(), policy)]))?;
    assert!(old.owner_term < store.head("main")?.owner_term);
    drop(store);
    let mut reopened = Store::open(dir, local)?;
    let caller = tl_run::Caller { principal: "owner".into(), store: reopened.store().clone() };
    let selected = Set::new();
    let base = reopened.base(&caller, "main", None, None, &selected).await?;
    let mut op = OpNode {
        id: Default::default(),
        op_hash: key.clone(),
        kind: OpKind::Compute {
            runtime: Runtime::Python,
            shape: ComputeShape::Map1To1,
            call: Box::default(),
        },
        inputs: Map::new(),
        outputs: Map::new(),
        actors: vec![],
        hints: Map::new(),
        persist: PersistMode::Stored,
    };
    assert_eq!(base.pricing.policy(&op).unwrap().reuse, reuse);
    op.op_hash = "b".repeat(64);
    assert!(base.pricing.policy(&op).is_none());
    op.op_hash = key;
    op.kind = OpKind::Compute { runtime: Runtime::Rust, shape: ComputeShape::Map1To1, call: Box::default() };
    assert!(base.pricing.policy(&op).is_none());
    reopened.set_operation_policies(Map::new())?;
    assert!(reopened.base(&caller, "main", None, None, &selected).await?.pricing.policies.is_empty());
    assert_eq!(reopened.traffic().requests, 0);
    Ok(())
}
