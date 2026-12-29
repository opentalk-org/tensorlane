mod support;
use support::Base;
use tl_core::{Error, Map, Result};
use tl_graph::{
    ActorSpec, ComputeShape, DesiredGraph, Field, InputRef, InputSpec, LineageId, NodeId, OpKind, OpNode,
    PersistMode, Runtime, TargetPort, TypeSpec,
};
use tl_plan::{BaseSnapshot, NodePlanState, Pricing, ProbeResult, Reason, ResolvedNode};
use tl_plan::{CacheRule, Plan, PlanRequest, RetrySpec, derive_keys, finalize_plan};
use tl_types::{
    MaskSpec, RowFilter, SliceAction, TableChanges, TableHandle, WorkIndex, WorkKind, WorkVolume,
};

fn add(g: &mut DesiredGraph, label: &str, src: Option<NodeId>, shape: ComputeShape) -> NodeId {
    let mut inputs = Map::new();
    let mut call = tl_graph::CallSpec::default();
    if let Some(node) = src {
        let row = InputRef { node, ..Default::default() };
        inputs.insert("row".into(), row.clone());
        inputs.insert("pos:0".into(), row.at(0));
        call.args.insert(
            "pos:0".into(),
            tl_graph::Arg::Input {
                domain: "row".into(),
                value: tl_graph::Projection::Slot("pos:0".into()),
                delivery: tl_graph::Delivery::Row,
            },
        );
    } else {
        call.scope = tl_graph::InvocationScope::Once;
    }
    if shape == ComputeShape::Expand1ToN {
        call.output = tl_graph::OutputDelivery::Iterator;
    }
    let id = LineageId::default();
    let kind = if label == "inline" {
        OpKind::Input(InputSpec::Inline(vec![vec!["7".into()]].into()))
    } else {
        OpKind::Compute { shape, runtime: Runtime::Python, call: Box::new(call) }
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
fn plan(req: PlanRequest, m: &Base, epoch: u64) -> Result<Plan> {
    let (keys, spec) = derive_keys(&req, &BaseSnapshot::from(m))?;
    finalize_plan(keys, &sealed::seal(&spec, &m.nodes, epoch), &Map::new(), &Pricing::default())
}
#[test]
fn dynamic_closure_and_cas() {
    let (mut req, a, b, c) = graph();
    let m = Base::default();
    let p = plan(req.clone(), &m, 1).unwrap();
    assert_eq!(p.stages().iter().map(|s| &s.node_id).collect::<Vec<_>>(), [&a, &b, &c]);
    assert!(matches!(p.stages()[2].volume, WorkVolume::Dynamic { .. }));
    for id in [&a, &b, &c] {
        assert_eq!(p.resolved().nodes[id].state, NodePlanState::New);
    }
    assert!(p.report().est_usd.is_none());
    req.expected_plan_hash = Some(p.plan_hash().clone());
    add(&mut req.graph, "unrelated", None, ComputeShape::Source);
    assert_eq!(plan(req.clone(), &m, 1).unwrap().graph().nodes.len(), 3);
    assert_eq!(plan(req.clone(), &m, 2).unwrap_err(), Error::PlanStale);
    req.cache.push(CacheRule::Refresh(b, Some("x > 0".into())));
    assert_eq!(plan(req, &m, 1).unwrap_err(), Error::PlanStale);
}
#[test]
fn partial_never_hit_and_refresh_slice() {
    let (mut req, _, b, _) = graph();
    let mut m = Base::default();
    m.nodes = plan(req.clone(), &m, 1).unwrap().resolved().nodes.clone();
    assert!(plan(req.clone(), &m, 1).unwrap().stages().is_empty());
    m.nodes.get_mut(&b).unwrap().state = NodePlanState::Partial(vec![Reason::PriorFailures]);
    let p = plan(req.clone(), &m, 1).unwrap();
    assert!(matches!(p.resolved().nodes[&b].state, NodePlanState::Partial(_)));
    let downstream = &p.resolved().nodes[&req.targets[0].node];
    assert!(matches!(&downstream.state, NodePlanState::Stale(r) if r.contains(&Reason::UpstreamChanged)));
    assert_eq!(p.stages().len(), 2);
    req.cache.push(CacheRule::Refresh(b.clone(), Some("x < 5".into())));
    let p = plan(req, &m, 1).unwrap();
    // A partial result is no complete starting view for the predicate, so
    // the refresh executes every parent instead of an unresolvable mask.
    assert!(p.stages()[0].node_id == b && matches!(p.stages()[0].mask, MaskSpec::None));
    assert!(!p.reuse().contains_key(&b));
    assert!(
        matches!(&p.resolved().nodes[&b].state, NodePlanState::Partial(r) if r.contains(&Reason::RefreshSlice))
    );
}
#[test]
fn eviction_and_actor_invalidate_hits() {
    let (mut req, a, b, _) = graph();
    let mut m = Base::default();
    m.nodes = plan(req.clone(), &m, 1).unwrap().resolved().nodes.clone();
    m.nodes.get_mut(&a).unwrap().execution = Some("lost".into());
    let (keys, spec) = derive_keys(&req, &BaseSnapshot::from(&m)).unwrap();
    assert!(spec.units.contains_key(&a));
    let probe = ProbeResult { binding: spec.binding, ..Default::default() };
    assert_eq!(finalize_plan(keys, &probe, &Map::new(), &Pricing::default()).unwrap().stages().len(), 3);
    req.graph.nodes.get_mut(&b).unwrap().actors.push("score".into());
    req.graph.actors.insert(
        "score".into(),
        ActorSpec { deterministic: true, call: Default::default(), hints: Default::default() },
    );
    assert!(plan(req.clone(), &m, 1).unwrap().graph().actors.is_empty());
    req.graph.actors.get_mut("score").unwrap().deterministic = false;
    let p = plan(req, &m, 1).unwrap();
    assert!(matches!(p.stages()[0].work, WorkKind::Actor(_)));
    assert_eq!(p.resolved().nodes[&b].state, NodePlanState::Stale(vec![Reason::NonDeterministicActor]));
}
#[test]
fn exact_volume_at_inline_boundary() {
    let (req, _, _, _) = graph();
    let p = plan(req, &Base::default(), 0).unwrap();
    assert!(matches!(p.stages()[1].volume, WorkVolume::Exact { chunks: 1, rows_upper_bound: 1 }));
}
#[test]
fn append_does_not_invalidate_completed_chunks() {
    let (mut req, a, b, _) = graph();
    req.graph.nodes.get_mut(&a).unwrap().kind = OpKind::Input(InputSpec::Editable);
    let mut m = Base::default();
    let build = |m: &Base, version: &str, rows: u64| {
        let (keys, spec) = derive_keys(&req, &BaseSnapshot::from(m)).unwrap();
        let mut probe = sealed::seal(&spec, &m.nodes, 0);
        if version == "next" {
            probe.appends.insert(
                a.clone(),
                TableChanges {
                    columns: Default::default(),
                    previous: "first".into(),
                    current: version.into(),
                    selection: WorkIndex { root: "tail".into(), rows: 2, units: 1, generation: 2 },
                },
            );
        }
        let source = TableHandle {
            shape: Default::default(),
            row_ids: None,
            domain: version.into(),
            content: version.into(),
            rows,
            blocks: rows.div_ceil(10),
            columns: vec![],
        };
        finalize_plan(keys, &probe, &Map::from([(a.clone(), source)]), &Pricing::default()).unwrap()
    };
    m.nodes = build(&m, "first", 10).resolved().nodes.clone();
    m.nodes.get_mut(&b).unwrap().execution = Some("ok".into());
    let p = build(&m, "next", 12);
    let stage = p.stages().iter().find(|s| s.node_id == b).unwrap();
    assert!(matches!(stage.volume, WorkVolume::Exact { chunks: 1, rows_upper_bound: 2 }));
}
#[test]
fn keep_external_fence_and_committed_inline_artifact() -> Result<()> {
    let (mut req, id, _, _) = graph();
    let mut m = Base::default();
    let mut resolved = plan(req.clone(), &m, 0)?.resolved().clone();
    resolved.nodes.get_mut(&id).unwrap().execution = Some("stored".into());
    m.nodes = resolved.nodes.clone();
    let hit = plan(req.clone(), &m, 0)?;
    assert_eq!(hit.reuse()[&id].ports[""].rows, 1);
    assert_eq!(hit.resolved().nodes[&id].execution.as_deref(), Some("stored"));
    req.graph.nodes.get_mut(&id).unwrap().kind =
        OpKind::Input(InputSpec::External { uri: "data.jsonl".into(), format: "jsonl".into() });
    let empty = Base::default();
    let (keys, probe) = derive_keys(&req, &BaseSnapshot::from(&empty))?;
    assert_eq!(probe.external[&id].uri, "data.jsonl");
    let (missing, absent) = derive_keys(&req, &BaseSnapshot::from(&m))?;
    let external_etags = Map::from([("data.jsonl".to_owned(), tl_types::CasToken::default())]);
    let absent =
        ProbeResult { binding: absent.binding, external_etags: external_etags.clone(), ..Default::default() };
    assert!(finalize_plan(missing, &absent, &Map::new(), &Pricing::default()).is_err());
    let inputs = Map::from([(
        id.clone(),
        TableHandle { content: "etag".into(), domain: "empty".into(), ..Default::default() },
    )]);
    let probe = ProbeResult { binding: probe.binding, external_etags, ..Default::default() };
    let p = finalize_plan(keys, &probe, &inputs, &Pricing::default())?;
    assert_eq!(p.resolved().nodes[&id].tables[""].root.as_ref().unwrap().content, "etag");
    Ok(())
}

#[test]
fn imported_outputs_cut_upstream_work_preserve_identity_and_fail_closed_when_gone() {
    let (mut req, a, b, c) = graph();
    let m = Base::default();
    let mut previous = plan(req.clone(), &m, 0).unwrap().resolved().nodes.get(&b).cloned().unwrap();
    previous.origin =
        Some(tl_plan::ImportOrigin { store: tl_run::StoreId("origin".into()), commit: "rev".into() });
    previous.execution = Some("immutable".into());
    previous.tables.get_mut("").unwrap().root = Some(TableHandle {
        shape: Default::default(),
        content: "snapshot".into(),
        row_ids: None,
        domain: "domain".into(),
        rows: 3,
        blocks: 1,
        columns: vec![],
    });
    // Even an invalid upstream import is irrelevant once b is bound.
    let mut inputs = Map::from([(b.clone(), previous), (a.clone(), ResolvedNode::default())]);
    let run = |request: PlanRequest, import: &Map<NodeId, ResolvedNode>, available: bool| {
        let (keys, spec) = derive_keys(&request, &BaseSnapshot { imports: Some(import), ..(&m).into() })?;
        assert!(!spec.nodes.contains(&a));
        assert!(spec.units.contains_key(&b));
        let mut probe = sealed::seal(&spec, import, 0);
        if !available {
            probe.certificates.get_mut(&b).unwrap().available.clear();
        }
        finalize_plan(keys, &probe, &Map::new(), &Pricing::default())
    };
    let p = run(req.clone(), &inputs, true).unwrap();
    assert_eq!(p.stages().len(), 1);
    assert_eq!(p.stages()[0].node_id, c);
    assert_eq!(p.resolved().nodes[&b].state, NodePlanState::Cached);
    assert_eq!(p.graph().nodes[&b].id, b);
    assert!(matches!(run(req.clone(), &inputs, false), Err(Error::VersionGone(_))));
    req.expected_plan_hash = Some(p.plan_hash().clone());
    inputs.get_mut(&b).unwrap().tables.get_mut("").unwrap().root.as_mut().unwrap().content = "changed".into();
    assert!(matches!(run(req.clone(), &inputs, true), Err(Error::PlanStale)));
    req.cache.push(CacheRule::Refresh(b.clone(), None));
    assert!(derive_keys(&req, &BaseSnapshot { imports: Some(&inputs), ..(&m).into() }).is_err());
}

#[test]
fn unrefresh_whole_generator_probes_saved_ranges_and_rejects_missing_bases() {
    let (mut req, _, generator, next) = graph();
    let mut m = Base::default();
    m.nodes = plan(req.clone(), &m, 1).unwrap().resolved().nodes.clone();
    m.nodes.get_mut(&generator).unwrap().overrides = true;
    req.cache.push(CacheRule::Unrefresh(generator.clone(), None));
    let p = plan(req.clone(), &m, 1).unwrap();
    assert_eq!(p.stages().len(), 2);
    assert_eq!(p.stages()[0].node_id, generator);
    assert!(
        matches!(&p.stages()[0].mask, MaskSpec::PushdownSql(w) if w==&[SliceAction::Whole { undo: true }])
    );
    assert_eq!(p.stages()[1].node_id, next);
    let (keys, spec) = derive_keys(&req, &BaseSnapshot::from(&m)).unwrap();
    assert!(spec.units.contains_key(&generator));
    let missing = ProbeResult { binding: spec.binding, ..Default::default() };
    assert!(matches!(
        finalize_plan(keys, &missing, &Map::new(), &Pricing::default()),
        Err(Error::VersionGone(_))
    ));
}

#[test]
fn refresh_and_clear_are_ordered_per_row() {
    let (mut req, _, id, _) = graph();
    let mut base = Base::default();
    base.nodes = plan(req.clone(), &base, 0).unwrap().resolved().nodes.clone();
    base.nodes.get_mut(&id).unwrap().overrides = true;
    for predicate in ["x=1", "x=2", "x>=1"] {
        let mut rules = vec![
            CacheRule::Unrefresh(id.clone(), Some("x=1".into())),
            CacheRule::Refresh(id.clone(), Some(predicate.into())),
        ];
        let mut expected = vec![SliceAction::Unrefresh("x=1".into()), SliceAction::Refresh(predicate.into())];
        for _ in 0..2 {
            req.cache = rules.clone();
            let p = plan(req.clone(), &base, 0).unwrap();
            let stage = p.stages().iter().find(|s| s.node_id == id).unwrap();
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
        req.retry = Some(RetrySpec {
            failed: Default::default(),
            skipped: Default::default(),
            only_errors,
            filter: Some("x>0".into()),
            run_id: "run".into(),
            accepted: Default::default(),
        });
        let p = plan(req.clone(), &Base::default(), 0).unwrap();
        assert!(p.stages().iter().all(|s| matches!(&s.row_filter,RowFilter::RetrySql{predicate,only_errors:flag} if predicate=="x>0" && *flag==only_errors)));
    }
}

#[path = "support/grouping.rs"]
mod grouping;
#[test]
fn materialized_windows_use_bucketed_work() -> Result<()> {
    use tl_graph::{Arg, Delivery, InvocationScope};
    let (mut req, source, _, _) = graph();
    let window = add(&mut req.graph, "total", Some(source), ComputeShape::Reduce);
    req.targets = vec![TargetPort { node: window.clone(), port: None }];
    let node = req.graph.nodes.get_mut(&window).unwrap();
    let OpKind::Compute { call, .. } = &mut node.kind else { panic!() };
    call.scope = InvocationScope::Window { keys: 0, count: 2 };
    call.args.insert(
        "pos:0".into(),
        Arg::Input {
            domain: "group:0".into(),
            value: tl_graph::Projection::Slot("pos:0".into()),
            delivery: Delivery::List,
        },
    );
    let row = node.inputs.remove("row").unwrap();
    node.inputs.insert("group:0".into(), row);
    let p = plan(req, &Base::default(), 0)?;
    assert!(matches!(p.stages().last().unwrap().work, WorkKind::Bucketed));
    Ok(())
}

#[test]
fn row_routing_is_dynamic_for_alternatives_and_aligned_for_tuples() -> Result<()> {
    for (ports, dynamic) in [(["A", "B"], true), (["0", "1"], false)] {
        let (mut req, _, b, c) = graph();
        let node = req.graph.nodes.get_mut(&b).unwrap();
        let OpKind::Compute { shape, .. } = &mut node.kind else { panic!() };
        *shape = ComputeShape::Map1To1;
        let schema = node.outputs.remove("").unwrap();
        node.outputs = Map::from(ports.map(|p| (p.into(), schema.clone())));
        for input in req.graph.nodes.get_mut(&c).unwrap().inputs.values_mut() {
            input.port = Some(ports[0].into());
        }
        let plan = plan(req, &Base::default(), 0)?;
        assert_eq!(matches!(plan.stages().last().unwrap().volume, WorkVolume::Dynamic { .. }), dynamic);
        assert_eq!(plan.resolved().nodes[&b].tables.len(), 2);
        if !dynamic {
            assert!(matches!(
                plan.stages().last().unwrap().volume,
                WorkVolume::Exact { chunks: 1, rows_upper_bound: 1 }
            ));
        }
    }
    Ok(())
}

#[path = "support/sealed.rs"]
mod sealed;

#[test]
fn only_ready_whole_refresh_assigns_without_a_predicate() -> Result<()> {
    let (mut req, _, id, child) = graph();
    let mut base = Base::default();
    base.nodes = plan(req.clone(), &base, 1)?.resolved().nodes.clone();
    let refresh = CacheRule::Refresh(id.clone(), None);
    let undo = CacheRule::Unrefresh(id.clone(), None);
    for clear in [undo.clone(), CacheRule::UnrefreshAll] {
        req.cache = vec![refresh.clone(), clear];
        assert!(plan(req.clone(), &base, 1)?.stages().is_empty(), "whole undo was ignored");
        req.cache.extend([refresh.clone(), refresh.clone()]);
        let forced = plan(req.clone(), &base, 1)?;
        assert_eq!(forced.stages().iter().filter(|s| s.node_id == id).count(), 1);
        assert!(matches!(forced.assignment_stage(0)?.mask, MaskSpec::None), "whole refresh left a predicate");
        assert!(matches!(forced.stages()[0].mask, MaskSpec::PushdownSql(_)), "lost logical selection");
        assert_eq!(forced.stages()[1].node_id, child);
        assert!(forced.assignment_stage(1).is_err(), "assigned blocked child");
        assert!(forced.assignment_stage(2).is_err(), "accepted unknown stage");
    }
    for rules in [
        vec![CacheRule::Refresh(id.clone(), Some("TRUE".into()))],
        vec![refresh.clone(), CacheRule::Unrefresh(id.clone(), Some("x = 0".into()))],
        vec![CacheRule::Refresh(id.clone(), Some("x = 2".into())), refresh.clone()],
    ] {
        req.cache = rules;
        let p = plan(req.clone(), &base, 1)?;
        assert!(matches!(p.assignment_stage(0)?.mask, MaskSpec::PushdownSql(_)), "broadened predicate");
    }
    base.nodes.get_mut(&id).unwrap().overrides = true;
    req.cache = vec![undo, refresh];
    let restored = plan(req, &base, 1)?;
    assert!(
        matches!(restored.assignment_stage(0)?.mask, MaskSpec::PushdownSql(actions)
            if actions == [SliceAction::Whole { undo: true }, SliceAction::Whole { undo: false }]),
        "rollback discarded"
    );
    Ok(())
}
