use super::*;
use tl_catalog::{Completion, NodePlanState, ResolvedNode, ResolvedTable};
use tl_core::Map;
use tl_graph::{InputSpec, OpKind, OpNode, PersistMode};

fn resolved(op: &OpNode, proof: Completion) -> ResolvedNode {
    let root = &proof.ports[""];
    assert_eq!(root.rows, 0);
    ResolvedNode {
        lineage_hash: op.id.0.clone(),
        execution: Some(proof.execution),
        snapshot_hash: root.content.clone(),
        state: NodePlanState::Completed,
        tables: Map::from([(
            "".into(),
            ResolvedTable { root: Some(root.clone()), schema: op.outputs[""].clone(), ready: None },
        )]),
        ..Default::default()
    }
}

#[tokio::test]
async fn admission_binds_each_new_source_to_its_own_empty_root() -> Result<()> {
    let (_root, store) = store();
    let head = store.head("main")?;
    let op = OpNode {
        id: LineageId("fresh".into()),
        kind: OpKind::Input(InputSpec::Editable),
        inputs: Map::new(),
        actors: vec![],
        outputs: Map::from([("".into(), schema())]),
        op_hash: "source".into(),
        persist: PersistMode::Stored,
        hints: Map::new(),
    };
    let admit = |run: &str, nodes: &[&OpNode]| {
        store.admit_run(
            &head,
            &git(run),
            None,
            Default::default(),
            &Default::default(),
            nodes.iter().copied().enumerate(),
            None,
        )
    };
    let before = store.traffic().requests;
    let mut invalid = op.clone();
    invalid.kind = OpKind::Union;
    assert!(matches!(admit("start", &[&invalid]), Err(Error::PlanStale)), "non-source admitted");
    assert!(matches!(admit("start", &[&op, &op]), Err(Error::PlanStale)), "duplicate admitted");
    let mut first = admit("start", &[&op])?;
    assert_eq!(first.len(), 1);
    let (stage, proof) = first.pop().unwrap();
    assert_eq!(stage, 0);
    assert_eq!(store.head("main")?, head);
    let mut other = op.clone();
    other.outputs.get_mut("").unwrap().pop();
    let alternative = admit("other", &[&other])?.pop().unwrap().1;
    assert_ne!(proof.execution, alternative.execution);
    let manifest = |node| CommitManifest {
        nodes: Map::from([(op.id.clone(), node)]),
        targets: vec![TargetPort { node: op.id.clone(), port: None }],
        git: git("start"),
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    let other_root = manifest(resolved(&other, alternative));
    assert_eq!(
        store.publish(head.clone(), other_root).await,
        Err(Error::PlanStale),
        "replaced the admitted proof with a different valid source certificate"
    );
    assert_eq!(store.head("main")?, head);
    let good = manifest(resolved(&op, proof));
    assert!(matches!(store.publish(head, good).await?, Publication::Advanced(_)));
    assert_eq!(store.traffic().requests, before);
    let head = store.head("main")?;
    let duplicate = store.admit_run(
        &head,
        &git("repeat"),
        head.expected.clone(),
        Default::default(),
        &Default::default(),
        std::iter::once((0, &op)),
        None,
    );
    assert!(matches!(duplicate, Err(Error::PlanStale)), "reinitialized a seeded source");
    Ok(())
}
