//! No compiler, repository or store is linked into these tests.
#[path = "../../tl-work/tests/support/branch.rs"]
mod branch;
#[path = "support/cases.rs"]
mod cases;
mod support;
use branch::numbers;
use serde_json::json;
use support::Base;
use tl_core::{Error, Map, Result};
use tl_graph::{
    ComputeShape, DesiredGraph, InputRef, InputSpec, LoopBindings, LoopExport, OpKind, OpNode, TargetPort,
};
use tl_plan::{ExecutionPlan, PlanRequest, derive_keys, finalize_plan};

use tl_catalog::{InputSnapshots, Pricing, ProbeSpec, ResolvedNode};
use tl_work::WorkKind;

fn plan(req: &PlanRequest, base: &Base, epoch: u64) -> Result<(ProbeSpec, ExecutionPlan)> {
    let (keys, spec) = derive_keys(req, &base.into())?;
    let probe = catalog::sealed(&spec, &base.nodes, epoch);
    Ok((spec, finalize_plan(keys, &probe, &InputSnapshots::new(), &Pricing::default())?))
}

#[test]
fn shared_plans_cover_cold_full_hit_and_recovery() -> Result<()> {
    for case in cases::cases() {
        let base = Base { id: case.id.into(), nodes: case.nodes, ..Default::default() };
        let request = cases::request();
        let (spec, p) = plan(&request, &base, cases::EPOCH)?;
        assert!(spec.roots.keys().eq(base.nodes.keys()));
        assert_eq!(json!(p.stages), json!(case.stages));
        assert_eq!(p.plan_hash, case.hash);
        assert_eq!(p.report.cached, 2 - case.stages.len());
        let states = p.resolved.nodes.into_iter().map(|(id, n)| (id, n.state)).collect::<Map<_, _>>();
        assert_eq!(states, case.states);
        let checked = PlanRequest { expected_plan_hash: Some(p.plan_hash), ..request };
        assert_eq!(plan(&checked, &base, cases::EPOCH + 1).unwrap_err(), Error::PlanStale);
    }
    Ok(())
}

#[test]
fn shared_work_excludes_the_other_branch() -> Result<()> {
    use ComputeShape::{Expand1ToN, Reduce};
    for (selected, sibling) in [(Expand1ToN, Reduce), (Reduce, Expand1ToN)] {
        let (expected, stage, _) = branch::task(selected);
        let mut req = PlanRequest::default();
        req.graph.insert(numbers::input())?;
        let target = req.graph.insert(numbers::compute(selected))?;
        let other = req.graph.insert(numbers::compute(sibling))?;
        req.targets.push(TargetPort { node: target, port: None });
        let mut base = Base::default();
        let prior = ResolvedNode { execution: Some("unrelated".into()), ..Default::default() };
        base.nodes.insert(other.clone(), prior);
        let (spec, p) = plan(&req, &base, cases::EPOCH)?;
        assert!(spec.roots.is_empty());
        assert!(!spec.nodes.contains(&other));
        assert!(p.active.contains(&other));
        assert!(!p.graph.nodes.contains_key(&other));
        assert!(!p.resolved.nodes.contains_key(&other));
        assert_eq!(json!(p.stages.last().unwrap()), json!(stage));
        assert_eq!(json!(p.graph.nodes[&expected.id]), json!(expected));
    }
    Ok(())
}

#[test]
fn feedback_stays_inside_one_loop_stage() -> Result<()> {
    // Each iteration appends the previous result to the original seed.
    let mut graph = DesiredGraph::default();
    let mut body = DesiredGraph::default();
    let seed = graph.insert(numbers::input())?;
    let previous = body.insert(OpNode {
        kind: OpKind::Input(InputSpec::Feedback(0)),
        op_hash: "previous".into(),
        ..numbers::input()
    })?;
    let row = |node| InputRef { node, ..Default::default() };
    let history = body.insert(OpNode {
        kind: OpKind::Union,
        op_hash: "history".into(),
        inputs: Map::from([("0".into(), row(seed)), ("1".into(), row(previous))]),
        ..numbers::input()
    })?;
    let output = row(history);
    let export = LoopExport { row: output.clone(), columns: vec![output.at(0)] };
    let bindings = LoopBindings {
        feedback: vec![output],
        exports: Map::from([("1".into(), export)]),
        ..Default::default()
    };
    let max_iters = Some(3);
    let node = graph.insert(OpNode {
        inputs: bindings.captures(&body),
        op_hash: bindings.hash(max_iters, None),
        kind: OpKind::Loop { body: Box::new(body), bindings, stop_cond: None, max_iters },
        outputs: Map::from([("1".into(), numbers::input().outputs.remove("").unwrap())]),
        ..numbers::input()
    })?;
    let target = TargetPort { node, port: Some("1".into()) };
    let req = PlanRequest { graph, targets: vec![target], ..Default::default() };
    let (_, p) = plan(&req, &Base::default(), 0)?;
    assert_eq!(p.stages.len(), 2);
    assert!(matches!(p.stages[1].work, WorkKind::Loop));
    Ok(())
}

#[path = "../../tl-catalog/tests/support/mod.rs"]
mod catalog;
