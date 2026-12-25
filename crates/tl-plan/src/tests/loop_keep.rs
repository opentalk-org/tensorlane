//! KEEP of an operation inside a loop body against a real base commit. The
//! base is built from a previous plan's resolved records, so it holds exactly
//! what publication persists for the loop and its consumers.
use super::support::Base;
use crate::{ExecutionPlan, PlanRequest};
use tl_catalog::BaseSnapshot;
use tl_core::{Error, Map, Result, Set};
use tl_graph::{
    ComputeShape, DesiredGraph, Field, InputRef, InputSpec, LoopBindings, LoopExport, NodeId, OpKind, OpNode,
    PersistMode, PortRef, Runtime, SourceMap, TypeSpec,
};

fn reference(id: &NodeId) -> InputRef {
    InputRef { node: id.clone(), ..InputRef::default() }
}

fn node(code: &str, kind: OpKind, inputs: &[&NodeId], ty: TypeSpec) -> OpNode {
    OpNode {
        id: NodeId::default(),
        op_hash: code.into(),
        kind,
        inputs: inputs.iter().enumerate().map(|(i, id)| (i.to_string(), reference(id))).collect(),
        outputs: Map::from([(String::new(), vec![Field::new("x", ty)])]),
        persist: PersistMode::Stored,
        actors: vec![],
        hints: Map::new(),
    }
}

fn compute(shape: ComputeShape) -> OpKind {
    OpKind::Compute { shape, runtime: Runtime::Python, call: Box::default() }
}

struct Pipeline {
    request: PlanRequest,
    names: SourceMap,
    inner: NodeId,
    loop_id: NodeId,
    after: NodeId,
}

/// `data -> loop { inner(data) } -> after`, where `inner` is an N->M call
/// like `generate_rollouts(prompts, ckpts, group_size = 4 cogroup all)`.
fn pipeline(inner_code: &str, inner_type: TypeSpec) -> Pipeline {
    let mut request = PlanRequest::default();
    let inline = OpKind::Input(InputSpec::Inline(vec![vec!["1".into()]].into()));
    let data = request.graph.insert(node("data", inline, &[], TypeSpec::Int)).unwrap();
    let mut body = DesiredGraph::default();
    let inner = body
        .insert(node(inner_code, compute(ComputeShape::ManyToMany), &[&data], inner_type.clone()))
        .unwrap();
    let export = LoopExport { row: reference(&inner), columns: vec![reference(&inner).at(0)] };
    let bindings = LoopBindings { exports: Map::from([(String::new(), export)]), ..Default::default() };
    let mut iter = node(
        &bindings.hash(Some(3), None),
        OpKind::Loop {
            body: Box::new(body),
            stop_cond: None,
            max_iters: Some(3),
            bindings: LoopBindings::default(),
        },
        &[],
        inner_type,
    );
    let OpKind::Loop { body, bindings: slot, .. } = &mut iter.kind else { unreachable!() };
    iter.inputs = bindings.captures(body);
    *slot = bindings;
    let loop_id = request.graph.insert(iter).unwrap();
    let after = request
        .graph
        .insert(node("after", compute(ComputeShape::Map1To1), &[&loop_id], TypeSpec::Int))
        .unwrap();
    request.targets.push(reference(&after).target());
    let mut names = SourceMap::default();
    names.ops.insert("ops/train.py:inner".into(), Set::from([inner.clone()]));
    names.tables.insert("p.tlane:rl".into(), PortRef { row: reference(&loop_id), ..Default::default() });
    names.tables.insert("p.tlane:after".into(), PortRef { row: reference(&after), ..Default::default() });
    Pipeline { request, names, inner, loop_id, after }
}

/// `looped` is the loop's base identity. Its sealed coverage counts the
/// three iterations, as a real seal records (tl_work::Coverage).
fn plan(request: &PlanRequest, base: &Base, looped: &NodeId) -> Result<ExecutionPlan> {
    let (keys, spec) = crate::derive_keys(request, &BaseSnapshot::from(base))?;
    let mut facts = super::catalog::sealed(&spec, &base.nodes, 0);
    if let Some(proof) = facts.certificates.get_mut(looped) {
        (proof.coverage.scopes, proof.coverage.completed) = (3, 3);
    }
    crate::finalize_plan(keys, &facts, &Map::new(), &Default::default())
}

/// What a successful run of `old` publishes: resolved records and executables.
fn published(old: &Pipeline) -> Base {
    let run = plan(&old.request, &Base::default(), &old.loop_id).unwrap();
    let ops = old.request.graph.nodes.iter().map(|(id, n)| (id.clone(), n.op_hash.clone())).collect();
    Base { nodes: run.resolved.nodes, ops, ..Default::default() }
}

fn with_cache(old: &Pipeline, new: &Pipeline, program: &str) -> Result<PlanRequest> {
    let mut request = new.request.clone();
    request.cache = crate::cache_rules(
        program,
        &new.request.graph,
        &new.names,
        Some((&old.request.graph, &old.names)),
        &new.request.targets,
        &mut Default::default(),
    )?;
    Ok(request)
}

#[test]
fn inner_keep_against_a_published_loop_caches_the_loop_and_its_consumers() {
    let old = pipeline("inner-v1", TypeSpec::Int);
    let base = published(&old);
    assert!(base.nodes.contains_key(&old.loop_id) && base.nodes.contains_key(&old.after));

    let new = pipeline("inner-v2", TypeSpec::Int);
    assert_ne!(new.loop_id, old.loop_id, "an inner code change must change the loop key");
    let unkept = plan(&new.request, &base, &old.loop_id).unwrap();
    assert!(!unkept.stages.is_empty(), "without KEEP the loop and its consumer recompute");

    let kept =
        plan(&with_cache(&old, &new, "KEEP ops/train.py:inner").unwrap(), &base, &old.loop_id).unwrap();
    assert_eq!(kept.keep_map.get("inner-v2").map(String::as_str), Some("inner-v1"));
    assert!(kept.stages.is_empty(), "loop and consumer must be cached: {:?}", kept.stages);
    assert!(kept.graph.nodes.contains_key(&old.loop_id), "loop key must match the base");
    assert!(kept.graph.nodes.contains_key(&old.after), "downstream key must match the base");
    // The executable stays the edited code under the retained identity.
    let OpKind::Loop { body, .. } = &kept.graph.nodes[&old.loop_id].kind else { panic!("loop missing") };
    assert_eq!(body.nodes[&old.inner].op_hash, "inner-v2");

    // The persisted alias alone keeps the next plan cached without `--cache`.
    let next = Base {
        nodes: base.nodes.clone(),
        ops: base.ops.clone(),
        keep_map: kept.keep_map,
        ..Default::default()
    };
    let again = plan(&new.request, &next, &old.loop_id).unwrap();
    assert!(again.stages.is_empty(), "persisted inner KEEP must stay cached: {:?}", again.stages);

    // UNKEEP of the inner op restores recomputation.
    let undo = with_cache(&old, &new, "UNKEEP ops/train.py:inner").unwrap();
    let undone = plan(&undo, &next, &old.loop_id).unwrap();
    assert!(undone.keep_map.is_empty());
    assert!(!undone.stages.is_empty());
}

#[test]
fn incompatible_inner_keep_errors_and_wildcard_skips_with_a_warning() {
    let old = pipeline("inner-v1", TypeSpec::Int);
    let base = published(&old);
    // Int -> Str is neither exact nor a widening of the recorded output schema.
    let new = pipeline("inner-v2", TypeSpec::Str);
    let explicit = with_cache(&old, &new, "KEEP ops/train.py:inner").unwrap();
    let err = plan(&explicit, &base, &old.loop_id).unwrap_err();
    assert!(matches!(err, Error::Schema(_)), "expected an output schema error, got {err}");

    let wildcard = plan(&with_cache(&old, &new, "KEEP *").unwrap(), &base, &old.loop_id).unwrap();
    assert!(wildcard.keep_map.is_empty());
    assert!(
        wildcard.report.warnings.iter().any(|w| w.starts_with("KEEP skipped")),
        "{:?}",
        wildcard.report.warnings
    );
    assert!(!wildcard.stages.is_empty());

    // The loop itself is never a KEEP target (docs/runtime.md, "Cache programs").
    assert!(with_cache(&old, &new, "KEEP p.tlane:rl").is_err());
}
