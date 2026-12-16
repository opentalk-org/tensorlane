mod support;
use support::Base;
use tl_core::{Error, Map, Result, Set};
use tl_graph::{
    ActorSpec, ComputeShape, DesiredGraph, Field, InputRef, InputSpec, LineageId, NodeId, OpKind, OpNode,
    PersistMode, Runtime, TargetPort, TypeSpec,
};
use tl_plan::{
    BaseSnapshot, CacheRule, ExecutionPlan, NodePlanState, PlanRequest, Pricing, ProbeResult, Reason,
    ResolvedNode, RetrySpec, derive_keys, finalize_plan,
};
use tl_run::ArtifactId;
use tl_work::{
    ChunkVersion, MaskSpec, RefreshOverlay, RowFilter, SliceAction, UnitKey, WorkKind, WorkVolume,
};
fn add(g: &mut DesiredGraph, label: &str, src: Option<NodeId>, shape: ComputeShape) -> NodeId {
    let mut inputs = Map::new();
    if let Some(node) = src {
        inputs.insert("pos:0".into(), InputRef { node, ..Default::default() });
    }
    let id = LineageId::default();
    let kind = if label == "inline" {
        OpKind::Input(InputSpec::Inline(vec![vec!["7".into()]]))
    } else {
        OpKind::Compute { shape, runtime: Runtime::Python, call: Box::default() }
    };
    g.insert(OpNode {
        id,
        kind,
        inputs,
        actors: vec![],
        outputs: Map::from([("".into(), vec![Field::new("x", TypeSpec::Int)])]),
        op_hash: label.into(),
        persist: PersistMode::Stored,
        hints: Map::new(),
    })
    .unwrap()
}
fn graph() -> (PlanRequest, NodeId, NodeId, NodeId) {
    let mut req = PlanRequest::default();
    let a = add(&mut req.graph, "inline", None, ComputeShape::Source);
    let b = add(&mut req.graph, "expand", Some(a.clone()), ComputeShape::Expand1ToN);
    let c = add(&mut req.graph, "step", Some(b.clone()), ComputeShape::Map1To1);
    req.targets.push(TargetPort { node: c.clone(), port: None });
    (req, a, b, c)
}
fn plan(req: PlanRequest, m: &Base, epoch: u64) -> Result<ExecutionPlan> {
    let (keys, _) = derive_keys(&req, &BaseSnapshot::from(m))?;
    finalize_plan(keys, &ProbeResult { epoch, ..Default::default() }, &Map::new(), &Pricing::default())
}
#[test]
fn dynamic_closure_and_cas() {
    let (mut req, a, b, c) = graph();
    let m = Base::default();
    let p = plan(req.clone(), &m, 1).unwrap();
    assert_eq!(p.stages.iter().map(|s| &s.node_id).collect::<Vec<_>>(), [&a, &b, &c]);
    assert!(matches!(p.stages[2].volume, WorkVolume::Dynamic { .. }));
    assert!(p.report.est_usd.is_none());
    req.expected_plan_hash = Some(p.plan_hash);
    add(&mut req.graph, "unrelated", None, ComputeShape::Source);
    assert_eq!(plan(req.clone(), &m, 1).unwrap().graph.nodes.len(), 3);
    assert_eq!(plan(req.clone(), &m, 2).unwrap_err(), Error::PlanStale);
    req.cache.push(CacheRule::Refresh(b, Some("x > 0".into())));
    assert_eq!(plan(req, &m, 1).unwrap_err(), Error::PlanStale);
}
#[test]
fn partial_never_hit_and_refresh_slice() {
    let (mut req, _, b, _) = graph();
    let mut m = Base::default();
    m.nodes = plan(req.clone(), &m, 1).unwrap().resolved.nodes;
    assert!(plan(req.clone(), &m, 1).unwrap().stages.is_empty());
    m.nodes.get_mut(&b).unwrap().incomplete.insert("x".into());
    let p = plan(req.clone(), &m, 1).unwrap();
    assert!(matches!(p.resolved.nodes[&b].state, NodePlanState::Partial(_)));
    assert_eq!(p.stages.len(), 2);
    req.cache.push(CacheRule::Refresh(b, Some("x < 5".into())));
    let p = plan(req, &m, 1).unwrap();
    assert!(
        matches!(&p.stages[0].mask,MaskSpec::PushdownSql(w) if w==&[SliceAction::Refresh("x < 5".into())])
    );
}
#[test]
fn eviction_and_actor_invalidate_hits() {
    let (mut req, a, b, _) = graph();
    let mut m = Base::default();
    m.nodes = plan(req.clone(), &m, 1).unwrap().resolved.nodes;
    let art = ArtifactId("lost".into());
    m.nodes.get_mut(&a).unwrap().ready.insert((None, UnitKey::Global), art.clone());
    let (keys, spec) = derive_keys(&req, &BaseSnapshot::from(&m)).unwrap();
    assert!(spec.units.contains(&art));
    let probe = ProbeResult { evicted: Set::from([art]), ..Default::default() };
    assert_eq!(finalize_plan(keys, &probe, &Map::new(), &Pricing::default()).unwrap().stages.len(), 3);
    req.graph.nodes.get_mut(&b).unwrap().actors.push("score".into());
    req.graph.actors.insert(
        "score".into(),
        ActorSpec { deterministic: true, call: Default::default(), hints: Default::default() },
    );
    assert!(plan(req.clone(), &m, 1).unwrap().graph.actors.is_empty());
    req.graph.actors.get_mut("score").unwrap().deterministic = false;
    let p = plan(req, &m, 1).unwrap();
    assert!(matches!(p.stages[0].work, WorkKind::Actor(_)));
    assert_eq!(p.resolved.nodes[&b].state, NodePlanState::Stale(vec![Reason::NonDeterministicActor]));
}
#[test]
fn exact_volume_at_inline_boundary() {
    let (req, _, _, _) = graph();
    let p = plan(req, &Base::default(), 0).unwrap();
    assert!(matches!(p.stages[1].volume, WorkVolume::Exact { chunks: 1, rows_upper_bound: 1 }));
}
#[test]
fn append_does_not_invalidate_completed_chunks() {
    let (mut req, a, b, _) = graph();
    req.graph.nodes.get_mut(&a).unwrap().kind = OpKind::Input(InputSpec::Editable);
    let mut m = Base::default();
    let mut chunks = vec![ChunkVersion { hash: "first".into(), rows: 10, ..Default::default() }];
    let build = |m: &Base, chunks: Vec<ChunkVersion>| {
        finalize_plan(
            derive_keys(&req, &BaseSnapshot::from(m)).unwrap().0,
            &ProbeResult::default(),
            &Map::from([(a.clone(), chunks)]),
            &Pricing::default(),
        )
        .unwrap()
    };
    m.nodes = build(&m, chunks.clone()).resolved.nodes;
    m.nodes
        .get_mut(&b)
        .unwrap()
        .ready
        .insert((None, UnitKey::Chunk("first".into())), ArtifactId("ok".into()));
    chunks.push(ChunkVersion { hash: "next".into(), rows: 2, ..Default::default() });
    let p = build(&m, chunks);
    let stage = p.stages.iter().find(|s| s.node_id == b).unwrap();
    assert!(matches!(stage.volume, WorkVolume::Exact { chunks: 1, rows_upper_bound: 2 }));
}
#[test]
fn keep_external_fence_and_committed_inline_artifact() -> Result<()> {
    let (mut req, id, _, _) = graph();
    let mut m = Base::default();
    let mut resolved = plan(req.clone(), &m, 0)?.resolved;
    resolved.nodes.get_mut(&id).unwrap().tables.get_mut("").unwrap().chunks[0].artifact =
        Some(ArtifactId("stored".into()));
    m.nodes = resolved.nodes;
    assert!(plan(req.clone(), &m, 0)?.resolved.nodes[&id].tables[""].chunks[0].artifact.is_some());
    req.graph.nodes.get_mut(&id).unwrap().kind =
        OpKind::Input(InputSpec::External { uri: "data.jsonl".into(), format: "jsonl".into() });
    let (keys, probe) = derive_keys(&req, &BaseSnapshot::from(&Base::default()))?;
    assert_eq!(probe.external[&id].uri, "data.jsonl");
    let (missing, _) = derive_keys(&req, &BaseSnapshot::from(&m))?;
    assert!(finalize_plan(missing, &ProbeResult::default(), &Map::new(), &Pricing::default()).is_err());
    let inputs = Map::from([(id.clone(), vec![ChunkVersion { hash: "etag".into(), ..Default::default() }])]);
    let p = finalize_plan(keys, &ProbeResult::default(), &inputs, &Pricing::default())?;
    assert_eq!(p.resolved.nodes[&id].tables[""].chunks[0].hash, "etag");
    Ok(())
}

#[test]
fn imported_outputs_cut_upstream_work_preserve_identity_and_fail_closed_when_gone() {
    let (mut req, a, b, c) = graph();
    let m = Base::default();
    let mut previous = plan(req.clone(), &m, 0).unwrap().resolved.nodes.remove(&b).unwrap();
    let key = ArtifactId("immutable".into());
    previous.tables.get_mut("").unwrap().chunks = vec![ChunkVersion {
        hash: "snapshot".into(),
        rows: 3,
        artifact: Some(key.clone()),
        ..Default::default()
    }];
    // Even an invalid upstream import is irrelevant once b is bound.
    let mut inputs = Map::from([(b.clone(), previous), (a.clone(), ResolvedNode::default())]);
    let run = |request: PlanRequest, import: &Map<NodeId, ResolvedNode>, probe: &ProbeResult| {
        let (keys, spec) = derive_keys(&request, &BaseSnapshot { imports: Some(import), ..(&m).into() })?;
        assert!(!spec.nodes.contains(&a));
        assert!(spec.units.contains(&key));
        finalize_plan(keys, probe, &Map::new(), &Pricing::default())
    };
    let p = run(req.clone(), &inputs, &ProbeResult::default()).unwrap();
    assert_eq!(p.stages.len(), 1);
    assert_eq!(p.stages[0].node_id, c);
    assert_eq!(p.resolved.nodes[&b].state, NodePlanState::Cached);
    assert_eq!(p.resolved.nodes[&b].lineage_hash, b.0);
    let probe = ProbeResult { evicted: Set::from([key.clone()]), ..Default::default() };
    assert!(matches!(run(req.clone(), &inputs, &probe), Err(Error::VersionGone(_))));
    req.expected_plan_hash = Some(p.plan_hash);
    inputs.get_mut(&b).unwrap().tables.get_mut("").unwrap().chunks[0].hash = "changed".into();
    assert!(matches!(run(req.clone(), &inputs, &ProbeResult::default()), Err(Error::PlanStale)));
    req.cache.push(CacheRule::Refresh(b, None));
    assert!(derive_keys(&req, &BaseSnapshot { imports: Some(&inputs), ..(&m).into() }).is_err());
}

#[test]
fn unrefresh_whole_generator_probes_saved_ranges_and_rejects_missing_bases() {
    let (mut req, _, generator, next) = graph();
    let mut m = Base::default();
    m.nodes = plan(req.clone(), &m, 1).unwrap().resolved.nodes;
    let base = ArtifactId("original".into());
    let table = m.nodes.get_mut(&generator).unwrap().tables.get_mut("").unwrap();
    table.base_children.insert(
        "parent".into(),
        vec![ChunkVersion { artifact: Some(base.clone()), rows: 1, ..Default::default() }],
    );
    req.cache.push(CacheRule::Unrefresh(generator.clone(), None));
    let p = plan(req.clone(), &m, 1).unwrap();
    assert_eq!(p.stages.len(), 2);
    assert_eq!(p.stages[0].node_id, generator);
    assert!(
        matches!(&p.stages[0].mask, MaskSpec::PushdownSql(w) if w==&[SliceAction::Unrefresh("TRUE".into())])
    );
    assert_eq!(p.stages[1].node_id, next);
    let (keys, spec) = derive_keys(&req, &BaseSnapshot::from(&m)).unwrap();
    assert!(spec.units.contains(&base));
    let missing = ProbeResult { evicted: Set::from([base]), ..Default::default() };
    assert!(matches!(
        finalize_plan(keys, &missing, &Map::new(), &Pricing::default()),
        Err(Error::VersionGone(_))
    ));
}

#[test]
fn refresh_and_clear_are_ordered_per_row() {
    let (mut req, _, id, _) = graph();
    let mut base = Base::default();
    base.nodes = plan(req.clone(), &base, 0).unwrap().resolved.nodes;
    base.nodes.get_mut(&id).unwrap().tables.get_mut("").unwrap().chunks.push(ChunkVersion {
        overlay: Some(RefreshOverlay { mask: ArtifactId("mask".into()), delta: ArtifactId("delta".into()) }),
        ..Default::default()
    });
    for predicate in ["x=1", "x=2", "x>=1"] {
        let mut rules = vec![
            CacheRule::Unrefresh(id.clone(), Some("x=1".into())),
            CacheRule::Refresh(id.clone(), Some(predicate.into())),
        ];
        let mut expected = vec![SliceAction::Unrefresh("x=1".into()), SliceAction::Refresh(predicate.into())];
        for _ in 0..2 {
            req.cache = rules.clone();
            let p = plan(req.clone(), &base, 0).unwrap();
            let stage = p.stages.iter().find(|s| s.node_id == id).unwrap();
            assert!(matches!(&stage.mask,MaskSpec::PushdownSql(actions) if actions==&expected));
            rules.reverse();
            expected.reverse();
        }
    }
}

#[test]
fn retry_filters_intersect_with_failure_selection() {
    let (mut req, _, _, _) = graph();
    for only_errors in [false, true] {
        req.retry = Some(RetrySpec { only_errors, filter: Some("x>0".into()), run_id: "run".into() });
        let p = plan(req.clone(), &Base::default(), 0).unwrap();
        assert!(p.stages.iter().all(|s| matches!(&s.row_filter,RowFilter::RetrySql{predicate,only_errors:flag} if predicate=="x>0" && *flag==only_errors)));
    }
}
