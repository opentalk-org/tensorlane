mod support;
use support::Base;
// No compiler, repository or store is linked into these tests.
use serde_json::{Value, from_str, from_value, json};
use tl_core::{Error, Map, Result};
use tl_graph::{DesiredGraph, OpKind, OpNode, TargetPort};
use tl_plan::{
    ExecutionPlan, InputSnapshots, PlanRequest, Pricing, ProbeResult, ProbeSpec, ResolvedNode, derive_keys,
    finalize_plan,
};
use tl_run::ArtifactId;
use tl_work::{StageWork, UnitKey, WorkKind};

fn plan(req: &PlanRequest, base: &Base, epoch: u64) -> Result<(ProbeSpec, ExecutionPlan)> {
    let (keys, spec) = derive_keys(req, &base.into())?;
    let probe = ProbeResult { epoch, ..Default::default() };
    Ok((spec, finalize_plan(keys, &probe, &InputSnapshots::new(), &Pricing::default())?))
}

#[test]
fn shared_plans_cover_cold_full_hit_and_recovery() -> Result<()> {
    for data in [
        include_str!("../../../contracts/planning/cold.json"),
        include_str!("../../../contracts/planning/cached.json"),
        include_str!("../../../contracts/planning/partial.json"),
    ] {
        let fixture: Value = from_str(data).unwrap();
        let base: Base = from_value(fixture["base"].clone()).unwrap();
        let request = PlanRequest {
            graph: from_str(include_str!("../../../contracts/graph/simple.json")).unwrap(),
            targets: from_value(fixture["targets"].clone()).unwrap(),
            ..Default::default()
        };
        let epoch = fixture["epoch"].as_u64().unwrap();
        let (spec, p) = plan(&request, &base, epoch)?;
        assert_eq!(json!(spec.units), fixture["probe_artifacts"]);
        assert_eq!(json!(p.stages), fixture["stages"]);
        assert_eq!(json!(p.plan_hash), fixture["plan_hash"]);
        assert_eq!(json!(p.report.cached), fixture["cached"]);
        let states = p.resolved.nodes.iter().map(|(id, n)| (id, &n.state)).collect::<Map<_, _>>();
        assert_eq!(json!(states), fixture["states"]);
        let checked = PlanRequest { expected_plan_hash: Some(p.plan_hash), ..request };
        assert_eq!(plan(&checked, &base, epoch + 1).unwrap_err(), Error::PlanStale);
    }
    Ok(())
}

#[test]
fn shared_work_excludes_the_other_branch() -> Result<()> {
    #[derive(serde::Deserialize)]
    struct Expected {
        operation: OpNode,
        stage: StageWork,
    }
    for job in [
        include_str!("../../../contracts/execution/expand.json"),
        include_str!("../../../contracts/execution/reduce.json"),
    ] {
        let assignment: Value = from_str(job).unwrap();
        let expected: Expected = from_value(assignment["task"]["Execute"].clone()).unwrap();
        let req = PlanRequest {
            graph: from_str(include_str!("../../../contracts/graph/branching.json")).unwrap(),
            targets: vec![TargetPort { node: expected.operation.id.clone(), port: None }],
            ..Default::default()
        };
        let mut base = Base::default();
        let other = req
            .graph
            .nodes
            .keys()
            .find(|id| {
                !expected.operation.inputs.values().any(|r| &r.node == *id) && **id != expected.operation.id
            })
            .unwrap();
        let mut prior = ResolvedNode::default();
        prior.ready.insert((None, UnitKey::Global), ArtifactId("unrelated".into()));
        base.nodes.insert(other.clone(), prior);
        let (spec, p) = plan(&req, &base, assignment["lease"]["eviction_epoch"].as_u64().unwrap())?;
        assert!(spec.units.is_empty());
        assert!(!spec.nodes.contains(other));
        assert!(p.active.contains(other));
        assert!(!p.graph.nodes.contains_key(other));
        assert!(!p.resolved.nodes.contains_key(other));
        assert_eq!(json!(p.stages.last().unwrap()), json!(expected.stage));
        assert_eq!(json!(p.graph.nodes[&expected.operation.id]), json!(expected.operation));
    }
    Ok(())
}

#[test]
fn feedback_stays_inside_one_loop_stage() -> Result<()> {
    let graph: DesiredGraph = from_str(include_str!("../../../contracts/graph/feedback_loop.json")).unwrap();
    let node = graph.nodes.values().find(|n| matches!(n.kind, OpKind::Loop { .. })).unwrap();
    let target = TargetPort { node: node.id.clone(), port: Some("1".into()) };
    let req = PlanRequest { graph, targets: vec![target], ..Default::default() };
    let (_, p) = plan(&req, &Base::default(), 0)?;
    assert_eq!(p.stages.len(), 2);
    assert!(matches!(p.stages[1].work, WorkKind::Loop));
    Ok(())
}
