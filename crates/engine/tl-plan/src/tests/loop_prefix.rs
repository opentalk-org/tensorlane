//! A changed stop rule reuses every recorded iteration (docs/language.md,
//! "Loops and feedback": recompute the affected suffix). Only the new stop
//! decisions run; recorded body operations stay cached.
use super::support::Base;
use crate::BaseSnapshot;
use crate::{Plan, PlanRequest};
use tl_core::{Map, Result};
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, DesiredGraph, Field, InputRef, InputSpec, LoopBindings,
    LoopExport, NodeId, OpKind, OpNode, PersistMode, Projection, Runtime, TypeSpec,
};

pub(super) fn reference(id: &NodeId) -> InputRef {
    InputRef { node: id.clone(), ..InputRef::default() }
}

pub(super) fn node(code: &str, kind: OpKind, inputs: Map<String, InputRef>) -> OpNode {
    OpNode {
        id: NodeId::default(),
        op_hash: code.into(),
        kind,
        inputs,
        outputs: Map::from([(String::new(), vec![Field::new("value", TypeSpec::Int)])]),
        persist: PersistMode::Stored,
        actors: vec![],
        hints: Map::new(),
    }
}

/// `seed -> loop { state = [...seed, ...next]; next = bump(state) }`.
pub(super) fn ramp(stop: Option<&str>) -> (PlanRequest, NodeId) {
    let mut request = PlanRequest::default();
    let looped = add_ramp(&mut request, stop, |_, _, _| {});
    (request, looped)
}

/// Add the loop of [`ramp`] as a target. `edit` gets its body, its exports and
/// the operation `bump`.
pub(super) fn add_ramp(
    request: &mut PlanRequest,
    stop: Option<&str>,
    edit: impl FnOnce(&mut DesiredGraph, &mut LoopExport, &NodeId),
) -> NodeId {
    let inline = OpKind::Input(InputSpec::Inline(vec![vec!["1".into()]].into()));
    let seed = request.graph.insert(node("seed", inline, Map::new())).unwrap();
    let mut body = DesiredGraph::default();
    let feedback = OpKind::Input(InputSpec::Feedback(0));
    let seeds = Map::from([("seed".into(), reference(&seed)), ("seed.0".into(), reference(&seed).at(0))]);
    let previous = body.insert(node("previous", feedback, seeds)).unwrap();
    // `bump(value)` by row, like any pure map.
    let mut call = CallSpec::default();
    let value = Projection::Slot("pos:0".into());
    call.args.insert("pos:0".into(), Arg::Input { domain: "row".into(), value, delivery: Delivery::Row });
    let kind =
        OpKind::Compute { shape: ComputeShape::Map1To1, runtime: Runtime::Python, call: Box::new(call) };
    let inputs =
        Map::from([("row".into(), reference(&previous)), ("pos:0".into(), reference(&previous).at(0))]);
    let next = body.insert(node("bump", kind, inputs)).unwrap();
    let mut export = LoopExport { row: reference(&next), columns: vec![reference(&next).at(0)] };
    // The feedback is a port of its own, so an edit of the other one keeps it.
    let state = export.clone();
    edit(&mut body, &mut export, &next);
    let fields = export.columns.iter().enumerate().map(|(i, _)| Field::new(format!("c{i}"), TypeSpec::Int));
    let outputs = Map::from([
        (String::new(), fields.collect()),
        ("state".into(), vec![Field::new("value", TypeSpec::Int)]),
    ]);
    let mut bindings = LoopBindings {
        feedback: vec!["state".into()],
        exports: Map::from([(String::new(), export), ("state".into(), state)]),
        ..Default::default()
    };
    if stop.is_some() {
        bindings.stop_inputs.insert("$0.0".into(), reference(&next).at(0));
    }
    let looped = OpNode {
        inputs: bindings.captures(&body),
        op_hash: bindings.hash(Some(3), stop),
        kind: OpKind::Loop {
            body: Box::new(body),
            stop_cond: stop.map(str::to_owned),
            max_iters: Some(3),
            bindings,
        },
        outputs,
        ..node("", OpKind::Union, Map::new())
    };
    let looped = request.graph.insert(looped).unwrap();
    request.targets.push(reference(&looped).target());
    looped
}

pub(super) fn plan(request: &PlanRequest, base: &Base) -> Result<Plan> {
    let (keys, spec) = crate::derive_keys(request, &BaseSnapshot::from(base))?;
    crate::finalize_plan(keys, &super::sealed::seal(&spec, &base.nodes, 0), &Map::new(), &Default::default())
}

#[test]
fn a_changed_until_runs_only_new_stop_decisions_over_recorded_iterations() {
    let (bounded, _) = ramp(None);
    let cold = plan(&bounded, &Base::default()).unwrap();
    let bumps = |p: &Plan| p.stages.iter().filter(|s| p.graph.nodes[&s.node_id].op_hash == "bump").count();
    assert_eq!(bumps(&cold), 3, "every bounded iteration is planned");
    let base = Base { nodes: cold.resolved.nodes, ..Default::default() };

    let (until, looped) = ramp(Some("($0.0 >= 4)"));
    let edited = plan(&until, &base).unwrap();
    assert_eq!(bumps(&edited), 0, "recorded iterations stay cached: {:?}", edited.stages);
    let decisions: Vec<_> =
        edited.stages.iter().filter(|s| edited.graph.nodes[&s.node_id].loop_stage().is_some()).collect();
    assert_eq!(decisions.len(), 3, "one new stop decision per recorded iteration");
    let iterations = edited.loop_run(&looped).unwrap().iterations();
    assert_eq!(iterations.len(), 3);
    // Iteration k+1 never starts before decision k.
    for pair in iterations.windows(2) {
        let id = pair[1].order.first().unwrap();
        assert_eq!(edited.gate(id), Some(&pair[0].until.as_ref().unwrap().id));
    }
}
