use super::support::Base;
use crate::keys::{apply_keep, canonical, canonicalize, rekey_source_map};
use crate::{BaseSnapshot, ResolvedNode, ResolvedTable};
use crate::{CacheRule, Plan, PlanReport, PlanRequest};
use tl_core::{Error, Map, Set, digest};
use tl_graph::{
    ComputeShape, DesiredGraph, Field, InputRef, InputSpec, LineageId, LoopBindings, LoopExport, NodeId,
    OpKind, OpNode, PersistMode, PortRef, Runtime, SourceMap, SqlSpec, TypeSpec, can_widen,
};
use tl_types::{KeepMap, MaskSpec};

fn op(shape: ComputeShape) -> OpKind {
    OpKind::Compute { shape, runtime: Runtime::Python, call: Box::default() }
}

fn reference(id: &NodeId) -> InputRef {
    InputRef { node: id.clone(), ..InputRef::default() }
}

fn node(code: &str, kind: OpKind, inputs: &[&NodeId]) -> OpNode {
    OpNode {
        id: NodeId::default(),
        op_hash: code.into(),
        kind,
        inputs: inputs.iter().enumerate().map(|(i, id)| (i.to_string(), reference(id))).collect(),
        outputs: Map::from([(String::new(), vec![Field::new("x", TypeSpec::Int)])]),
        persist: PersistMode::Stored,
        actors: vec![],
        hints: Map::new(),
    }
}

fn base(version: &str) -> Base {
    let old = LineageId("old".into());
    let resolved = ResolvedNode {
        canonical_op_hash: version.into(),
        tables: Map::from([(
            String::new(),
            ResolvedTable { ready: None, schema: vec![Field::new("x", TypeSpec::Int)], ..Default::default() },
        )]),
        ..Default::default()
    };
    Base {
        nodes: Map::from([(old.clone(), resolved)]),
        ops: Map::from([(old, version.into())]),
        ..Default::default()
    }
}

fn keep(id: &NodeId, wildcard: bool) -> CacheRule {
    CacheRule::Keep { node: id.clone(), base: LineageId("old".into()), wildcard }
}

#[test]
fn keep_chains_branch_isolation_and_statement_order() {
    let mut previous = base("v1");
    previous.ops.insert(LineageId("old".into()), "v3".into());
    previous.keep_map = KeepMap::from([("v2".into(), "v1".into()), ("v3".into(), "v2".into())]);
    let mut req = PlanRequest::default();
    let id = req.graph.insert(node("v4", op(ComputeShape::Map1To1), &[])).unwrap();
    req.cache = vec![keep(&id, false), CacheRule::Unkeep("v2".into())];
    let mut summary = PlanReport::default();
    let next = apply_keep(&req, &BaseSnapshot::from(&previous), &mut summary).unwrap();
    assert_eq!(next, KeepMap::from([("v4".into(), "v1".into()), ("v3".into(), "v1".into())]));
    assert_eq!(previous.keep_map["v3"], "v2");
    assert_eq!(canonical(&"v3".into(), &previous.keep_map).unwrap(), "v1");
    req.cache.push(CacheRule::Unkeep("v4".into()));
    assert!(!apply_keep(&req, &BaseSnapshot::from(&previous), &mut summary).unwrap().contains_key("v4"));
    req.cache.push(keep(&id, false));
    assert_eq!(apply_keep(&req, &BaseSnapshot::from(&previous), &mut summary).unwrap()["v4"], "v1");
    previous.keep_map.insert("v1".into(), "v3".into());
    assert!(canonical(&"v3".into(), &previous.keep_map).is_err());
    assert!(apply_keep(&req, &BaseSnapshot::from(&previous), &mut summary).is_err());
}

#[test]
fn only_compatible_changed_shapes_are_kept() {
    let previous = base("v1");
    let mut summary = PlanReport::default();
    use ComputeShape::{Expand1ToN, ManyToMany, Map1To1, Reduce, Source};
    for shape in [Map1To1, Expand1ToN, Source, ManyToMany] {
        let mut req = PlanRequest::default();
        let id = req.graph.insert(node("v2", op(shape), &[])).unwrap();
        req.cache.push(keep(&id, true));
        assert_eq!(apply_keep(&req, &BaseSnapshot::from(&previous), &mut summary).unwrap()["v2"], "v1");
        assert!(summary.warnings.is_empty());
    }
    for kind in [
        op(Reduce),
        OpKind::Input(InputSpec::Editable),
        OpKind::Union,
        OpKind::Sql(SqlSpec {
            provenance: Default::default(),
            volatile: false,
            system_inputs: Default::default(),
            query: "SELECT 1".into(),
            incremental: false,
            computed_filter: false,
            mask: false,
            aligned: false,
            columns: vec![],
        }),
        OpKind::Loop {
            body: Box::default(),
            stop_cond: None,
            max_iters: Some(1),
            bindings: LoopBindings::default(),
        },
    ] {
        let mut req = PlanRequest::default();
        let id = req.graph.insert(node("v2", kind, &[])).unwrap();
        req.cache = vec![keep(&id, false)];
        assert!(apply_keep(&req, &BaseSnapshot::from(&previous), &mut summary).is_err());
        req.cache = vec![keep(&id, true)];
        assert!(apply_keep(&req, &BaseSnapshot::from(&previous), &mut summary).unwrap().is_empty());
        assert_eq!(summary.warnings.len(), 1);
        summary.warnings.clear();
    }
}

#[test]
fn schema_alias_and_widening_rules() {
    use TypeSpec::{Bool, Float, Int, Nullable, Str};
    let previous = vec![Field::new("a", Int), Field::new("b", Int)];
    let mut fields = previous.clone();
    fields.swap(0, 1);
    assert!(!can_widen(&previous, &fields));
    fields[0].name = "alias".into();
    fields[1].name = "b".into();
    fields[0].ty = Float;
    fields.push(Field::new("extra", Nullable(Box::new(Str))));
    assert!(can_widen(&previous, &fields));
    assert!(!can_widen(&fields, &previous));
    fields[2].ty = Str;
    assert!(!can_widen(&previous, &fields));
    let mut req = PlanRequest::default();
    let mut desired = node("new", op(ComputeShape::Map1To1), &[]);
    desired.outputs.get_mut("").unwrap()[0].ty = Bool;
    let id = req.graph.insert(desired).unwrap();
    let mut summary = PlanReport::default();
    req.cache = vec![keep(&id, false)];
    assert!(matches!(
        apply_keep(&req, &BaseSnapshot::from(&base("prior")), &mut summary),
        Err(Error::Schema(_))
    ));
    req.cache = vec![keep(&id, true)];
    assert!(apply_keep(&req, &BaseSnapshot::from(&base("prior")), &mut summary).unwrap().is_empty());
    assert!(summary.warnings[0].contains("schema"));
}

struct Pipeline {
    graph: DesiredGraph,
    source: NodeId,
    compute: NodeId,
    loop_id: NodeId,
    final_id: NodeId,
    version: NodeId,
}

fn pipeline(source_code: &str, body_code: &str) -> Pipeline {
    let mut graph = DesiredGraph::default();
    let source = graph.insert(node(source_code, op(ComputeShape::Source), &[])).unwrap();
    let mut body = DesiredGraph::default();
    let seed = body.insert(node("seed", OpKind::Input(InputSpec::Feedback(0)), &[&source])).unwrap();
    let compute = body.insert(node(body_code, op(ComputeShape::ManyToMany), &[&seed, &source])).unwrap();
    let export = LoopExport { row: reference(&compute), columns: vec![reference(&compute).at(0)] };
    let bindings = LoopBindings {
        exports: Map::from([(String::new(), export)]),
        feedback: vec![String::new()],
        stop_inputs: Map::from([("condition".into(), reference(&compute).at(0))]),
    };
    let inputs = bindings.captures(&body);
    let hash = bindings.hash(Some(3), Some("condition"));
    let mut iter = node(
        &hash,
        OpKind::Loop {
            body: Box::new(body),
            stop_cond: Some("condition".into()),
            max_iters: Some(3),
            bindings,
        },
        &[],
    );
    iter.inputs = inputs;
    let loop_id = graph.insert(iter).unwrap();
    let final_id = graph.insert(node("last", op(ComputeShape::Map1To1), &[&loop_id])).unwrap();
    let version = graph
        .insert(node(
            &digest("version", [final_id.0.as_str(), "v1"]),
            OpKind::Input(InputSpec::Version {
                source: reference(&final_id).target(),
                reference: "v1".into(),
            }),
            &[],
        ))
        .unwrap();
    Pipeline { graph, source, compute, loop_id, final_id, version }
}

#[test]
fn inner_keep_rekeys_all_consumers_and_preserves_execution_code() {
    let old = pipeline("source-1", "code-1");
    let new = pipeline("source-2", "code-2");
    assert_ne!(old.final_id, new.final_id);
    let mut req = PlanRequest { graph: new.graph.clone(), ..Default::default() };
    req.cache.push(keep(&new.compute, false));
    let mut keep =
        apply_keep(&req, &BaseSnapshot::from(&base("code-1")), &mut PlanReport::default()).unwrap();
    keep.insert("source-2".into(), "source-1".into());
    let (graph, ids) = canonicalize(&new.graph, &keep).unwrap();
    assert_eq!(ids[&new.compute], old.compute);
    assert_eq!(ids[&new.final_id], old.final_id);
    assert_eq!(ids[&new.version], old.version);
    assert!(graph.nodes.keys().eq(old.graph.nodes.keys()));
    let OpKind::Loop { body, bindings, .. } = &graph.nodes[&old.loop_id].kind else { panic!("loop missing") };
    assert_eq!(body.nodes[&old.compute].op_hash, "code-2");
    assert_eq!(body.nodes[&old.compute].inputs["1"].node, old.source);
    assert_eq!(bindings.states().next().unwrap().node, old.compute);
    assert_eq!(bindings.stop_inputs["condition"], reference(&old.compute).at(0));
    assert_eq!(bindings.exports[""].row, reference(&old.compute));
    assert_eq!(bindings.exports[""].columns[0], reference(&old.compute).at(0));
    let mut map = SourceMap::default();
    let mut table = PortRef { row: reference(&new.source), ..Default::default() };
    table.columns.insert("out".into(), reference(&new.final_id).at(0));
    map.tables.insert("a.tlane:data".into(), table);
    map.ops.insert("ops.py:f".into(), Set::from([new.compute.clone()]));
    rekey_source_map(&new.graph, &mut map, &keep).unwrap();
    assert!(map.ops["ops.py:f"].contains(&old.compute));
    assert_eq!(map.tables["a.tlane:data"].row.node, old.source);
    assert_eq!(map.tables["a.tlane:data"].columns["out"].node, old.final_id);
}

#[test]
fn merged_nodes_retain_strongest_persistence_and_new_code() {
    let mut graph = DesiredGraph::default();
    let old = graph.insert(node("v1", op(ComputeShape::Source), &[])).unwrap();
    let mut changed = node("v2", op(ComputeShape::Source), &[]);
    changed.persist = PersistMode::Ephemeral;
    let new = graph.insert(changed).unwrap();
    let (output, ids) = canonicalize(&graph, &KeepMap::from([("v2".into(), "v1".into())])).unwrap();
    assert_eq!(ids[&new], old);
    assert_eq!(output.nodes.len(), 1);
    assert_eq!(output.nodes[&old].op_hash, "v2");
    assert_eq!(output.nodes[&old].persist, PersistMode::Stored);
}

#[test]
fn reject_cycle_or_missing_input() {
    let mut graph = DesiredGraph::default();
    let id = graph.insert(node("v1", op(ComputeShape::Source), &[])).unwrap();
    let missing = reference(&LineageId("missing".into()));
    graph.nodes.get_mut(&id).unwrap().inputs.insert("0".into(), missing);
    assert!(canonicalize(&graph, &KeepMap::new()).is_err());
    graph.nodes.get_mut(&id).unwrap().inputs.insert("0".into(), reference(&id));
    assert!(canonicalize(&graph, &KeepMap::new()).is_err());
}

fn plan(req: PlanRequest, base: &Base) -> Plan {
    let (keys, spec) = crate::derive_keys(&req, &BaseSnapshot::from(base)).unwrap();
    let facts = super::sealed::seal(&spec, &base.nodes, 0);
    crate::finalize_plan(keys, &facts, &Map::new(), &Default::default()).unwrap()
}

fn chain(code: &str) -> (PlanRequest, SourceMap, NodeId) {
    let mut req = PlanRequest::default();
    let mut map = SourceMap::default();
    let data = req
        .graph
        .insert(node("data", OpKind::Input(InputSpec::Inline(vec![vec!["1".into()]].into())), &[]))
        .unwrap();
    let first = req.graph.insert(node(code, op(ComputeShape::Map1To1), &[&data])).unwrap();
    let second = req.graph.insert(node("second", op(ComputeShape::Map1To1), &[&first])).unwrap();
    req.targets.push(reference(&second).target());
    map.ops.insert("ops.py:first".into(), Set::from([first.clone()]));
    map.tables.insert("a.tlane:out".into(), PortRef { row: reference(&first), ..Default::default() });
    (req, map, first)
}

#[test]
fn keep_avoids_cascade_but_refresh_executes_replacement() {
    let (old, old_map, prior) = chain("first-v1");
    let old_plan = plan(old.clone(), &Base::default());
    let base = Base {
        nodes: old_plan.resolved.nodes,
        ops: old.graph.nodes.iter().map(|(id, node)| (id.clone(), node.op_hash.clone())).collect(),
        ..Default::default()
    };
    let (mut current, map, changed) = chain("first-v2");
    let parse = |src: &str| {
        crate::targets::cache_rules(
            src,
            &current.graph,
            &map,
            Some((&old.graph, &old_map)),
            &current.targets,
            &mut Default::default(),
        )
        .unwrap()
    };
    current.cache = parse("KEEP ops.py:first");
    let retained = plan(current.clone(), &base);
    assert_eq!(retained.keep_map["first-v2"], "first-v1");
    assert_eq!(retained.report.cached, 3);
    assert!(retained.stages.is_empty());
    assert!(retained.graph.nodes.contains_key(&prior));
    assert!(!retained.graph.nodes.contains_key(&changed));
    current.cache = parse("KEEP ops.py:first; REFRESH a.tlane:out WHERE x=1");
    let refreshed = plan(current.clone(), &base);
    let stage = &refreshed.stages[0];
    assert_eq!(stage.node_id, prior);
    assert_eq!(stage.canonical_op_hash, "first-v1");
    assert_eq!(refreshed.graph.nodes[&prior].op_hash, "first-v2");
    assert!(matches!(stage.mask, MaskSpec::PushdownSql(_)));
    current.cache = parse("KEEP ops.py:first; UNKEEP ops.py:first");
    let undo = plan(current, &base);
    assert!(undo.keep_map.is_empty());
    assert_eq!(undo.stages[0].node_id, changed);
    assert_eq!(undo.stages.len(), 2);
}

#[test]
fn keep_convergence_allows_widening_and_rejects_conflicting_outputs() {
    let mut g = DesiredGraph::default();
    let old = g.insert(node("v1", op(ComputeShape::Source), &[])).unwrap();
    let mut new = node("v2", op(ComputeShape::Source), &[]);
    new.outputs.get_mut("").unwrap()[0].ty = TypeSpec::Float;
    let id = g.insert(new).unwrap();
    let keep = KeepMap::from([("v2".into(), "v1".into())]);
    assert_eq!(canonicalize(&g, &keep).unwrap().0.nodes[&old].outputs[""][0].ty, TypeSpec::Float);
    g.nodes.get_mut(&id).unwrap().outputs.get_mut("").unwrap()[0].ty = TypeSpec::Str;
    assert!(matches!(canonicalize(&g, &keep), Err(Error::Schema(_))));
}

#[test]
fn keep_after_keep_binds_the_persisted_id_and_fences_the_base() {
    use tl_graph::Compilation;
    let (old, names, original) = chain("v1");
    let mut base = Base {
        id: "first".into(),
        nodes: plan(old.clone(), &Base::default()).resolved.nodes,
        ..Default::default()
    };
    let mut archived = Compilation { graph: old.graph, names };
    for version in ["v2", "v3"] {
        let (current, names, _) = chain(version);
        let source = Compilation { graph: current.graph, names };
        let request = PlanRequest::bind(
            source.clone(),
            &["a.tlane:out".into()],
            "main".into(),
            Some("KEEP ops.py:first"),
            Some((&archived, &BaseSnapshot::from(&base))),
        )
        .unwrap();
        let retained = plan(request.clone(), &base);
        assert!(retained.stages.is_empty());
        assert_eq!(retained.keep_map[version], "v1");
        assert_eq!(retained.graph.nodes[&original].op_hash, version);
        base.id = version.into();
        base.keep_map = retained.keep_map;
        base.nodes = retained.resolved.nodes;
        base.ops = retained.graph.nodes.into_iter().map(|(id, n)| (id, n.op_hash)).collect();
        archived = source;
        assert!(matches!(crate::derive_keys(&request, &(&base).into()), Err(Error::PlanStale)));
    }
}

#[test]
fn unselected_alias_cannot_substitute_the_code_for_a_selected_operation() {
    let mut req = PlanRequest::default();
    let old = req.graph.insert(node("v1", op(ComputeShape::Source), &[])).unwrap();
    req.graph.insert(node("v2", op(ComputeShape::Source), &[])).unwrap();
    let sibling = req.graph.insert(node("sibling", op(ComputeShape::Source), &[])).unwrap();
    req.targets.push(reference(&old).target());
    let base = Base { keep_map: KeepMap::from([("v2".into(), "v1".into())]), ..Default::default() };
    let result = plan(req, &base);
    assert_eq!(result.graph.nodes[&old].op_hash, "v1");
    assert_eq!(result.active, Set::from([old, sibling.clone()]));
    assert!(!result.graph.nodes.contains_key(&sibling));
}

#[test]
fn refresh_binds_the_selected_executable_before_keep_collapses_two_sites() {
    let mut req = PlanRequest::default();
    let old = req.graph.insert(node("v1", op(ComputeShape::Source), &[])).unwrap();
    let new = req.graph.insert(node("v2", op(ComputeShape::Source), &[])).unwrap();
    req.targets = vec![reference(&old).target(), reference(&new).target()];
    let base = Base { keep_map: KeepMap::from([("v2".into(), "v1".into())]), ..Default::default() };
    let mut hashes = Set::new();
    for (site, expected) in [(&new, "v2"), (&old, "v1")] {
        req.cache = vec![CacheRule::Refresh(site.clone(), None)];
        let result = plan(req.clone(), &base);
        assert_eq!(result.graph.nodes[&old].op_hash, expected);
        assert_eq!(result.stages[0].canonical_op_hash, "v1");
        hashes.insert(result.plan_hash);
    }
    assert_eq!(hashes.len(), 2);
    req.cache.push(CacheRule::Refresh(new, None));
    assert!(matches!(crate::derive_keys(&req, &(&base).into()), Err(Error::Planning(_))));
}
