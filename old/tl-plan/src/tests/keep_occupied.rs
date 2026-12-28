use super::support::Base;
use crate::{CacheRule, PlanRequest};
use tl_catalog::BaseSnapshot;
use tl_core::Map;
use tl_graph::{
    ComputeShape, DesiredGraph, Field, InputRef, NodeId, OpKind, OpNode, PersistMode, Runtime, TypeSpec,
};

fn source(graph: &mut DesiredGraph, code: &str) -> NodeId {
    let node = OpNode {
        id: NodeId::default(),
        op_hash: code.into(),
        kind: OpKind::Compute { shape: ComputeShape::Source, runtime: Runtime::Python, call: Box::default() },
        inputs: Map::new(),
        outputs: Map::from([(String::new(), vec![Field::new("x", TypeSpec::Int)])]),
        persist: PersistMode::Stored,
        actors: vec![],
        hints: Map::new(),
    };
    graph.insert(node).unwrap()
}

/// An alias covers every call of the new code. It used to give the kept rows
/// to an unselected call that already had its own.
#[test]
fn keep_never_replaces_the_results_another_call_already_has() {
    let mut old = PlanRequest::default();
    let (v1, v2) = (source(&mut old.graph, "v1"), source(&mut old.graph, "v2"));
    old.targets = [&v1, &v2].map(|id| InputRef { node: id.clone(), ..InputRef::default() }.target()).to_vec();
    let empty = Base::default();
    let (keys, spec) = crate::derive_keys(&old, &BaseSnapshot::from(&empty)).unwrap();
    let facts = super::catalog::sealed(&spec, &Map::new(), 0);
    let done = crate::finalize_plan(keys, &facts, &Map::new(), &Default::default()).unwrap();
    let mut base = Base { nodes: done.resolved.nodes, ..Default::default() };

    // The first call now runs v2 as well, so both are one node.
    let mut edited = PlanRequest::default();
    source(&mut edited.graph, "v2");
    edited.targets = vec![old.targets[1].clone()];
    let rule = |wildcard| vec![CacheRule::Keep { node: v2.clone(), base: v1.clone(), wildcard }];
    edited.cache = rule(false);
    let snapshot = BaseSnapshot::from(&base);
    let (keys, _) = crate::derive_keys(&edited, &snapshot).unwrap();
    assert!(keys.report.refused.is_some_and(|reason| reason.contains("another call")));
    edited.cache = rule(true);
    let (keys, spec) = crate::derive_keys(&edited, &BaseSnapshot::from(&base)).unwrap();
    let facts = super::catalog::sealed(&spec, &base.nodes, 0);
    let skipped = crate::finalize_plan(keys, &facts, &Map::new(), &Default::default()).unwrap();
    assert!(skipped.keep_map.is_empty() && skipped.stages.is_empty());
    assert_eq!(skipped.report.warnings.len(), 1);

    // Without results of its own the new code takes over the old ones.
    base.nodes.remove(&v2);
    edited.cache = rule(false);
    let (keys, _) = crate::derive_keys(&edited, &BaseSnapshot::from(&base)).unwrap();
    assert_eq!(keys.report.refused, None);
    assert_eq!(keys.keep.get("v2").map(String::as_str), Some("v1"));
}
