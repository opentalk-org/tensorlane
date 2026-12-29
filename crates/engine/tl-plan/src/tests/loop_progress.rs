//! A running loop: which stages each sealed decision adds, hides or releases.
use super::loop_prefix::{add_ramp, node, plan, ramp, reference};
use super::support::Base;
use crate::{CacheRule, Plan, PlanRequest, StageCompletion};
use tl_core::{Error, Map, Result};
use tl_graph::{ComputeShape, NodeId, OpKind, Runtime};
use tl_types::{CompletionProof, Coverage, TableHandle};

const STOP: &str = "($0.0 >= 4)";

/// The stage of the only operation with this code whose result is still open.
fn open(p: &Plan, code: &str) -> usize {
    let named = |s: &&tl_types::StageWork| {
        p.graph.nodes[&s.node_id].op_hash == code && !p.sealed(&s.node_id) && !p.hidden.contains(&s.node_id)
    };
    let stage = p.stages.iter().find(named).unwrap_or_else(|| panic!("no open stage of {code}"));
    p.stages.iter().position(|s| s.node_id == stage.node_id).unwrap()
}

/// The open stop decision of a loop.
fn decision(p: &Plan, looped: &NodeId) -> usize {
    let its = p.loop_run(looped).unwrap().iterations();
    let until = its.iter().filter_map(|it| it.until.as_ref()).find(|u| !p.sealed(&u.id)).unwrap();
    p.stages.iter().position(|s| s.node_id == until.id).unwrap()
}

fn result(p: &Plan, stage: usize, rows: u64, scopes: u64) -> StageCompletion {
    let id = &p.stages[stage].node_id;
    let op = &p.graph.nodes[id];
    let tables = &p.resolved.nodes[id].tables;
    let parent = op.inputs.get("row").and_then(|r| p.resolved.nodes[&r.node].tables[""].root.as_ref());
    let port = |(port, schema): (&String, &tl_graph::Schema)| {
        let known = tables[port].root.clone();
        let table = known.unwrap_or_else(|| TableHandle {
            content: format!("{id}-{port}"),
            domain: parent.map_or_else(|| "one row".into(), |p| p.domain.clone()),
            columns: (0..schema.len()).map(|i| format!("{id}-{port}-{i}")).collect(),
            rows,
            blocks: 1,
            ..Default::default()
        });
        (port.clone(), table)
    };
    let proof = CompletionProof {
        execution: format!("run-{id}"),
        dependencies: p.resolved.nodes[id].snapshot_hash.clone(),
        coverage: Coverage {
            root: "calls".into(),
            order: "input".into(),
            scopes,
            completed: scopes,
            ..Default::default()
        },
        ports: op.outputs.iter().map(port).collect(),
        available: op.outputs.keys().cloned().collect(),
        ..Default::default()
    };
    StageCompletion { plan_hash: p.plan_hash.clone(), stage, proof, changes: Map::new() }
}

fn complete(p: &mut Plan, stage: usize, rows: u64) -> Result<Vec<usize>> {
    let done = result(p, stage, rows, 1);
    p.complete_stage(done)
}

fn compute(shape: ComputeShape) -> OpKind {
    OpKind::Compute { shape, runtime: Runtime::Python, call: Box::default() }
}

#[test]
fn an_assembled_export_of_an_until_loop_runs_before_the_loop() -> Result<()> {
    let mut request = PlanRequest::default();
    // `{...next, again: next.value}` is no whole table of one operation.
    let looped = add_ramp(&mut request, Some(STOP), |_, export, next| {
        export.columns.push(reference(next).at(0));
    });
    let mut p = plan(&request, &Base::default())?;
    let own = p.stages.iter().position(|s| s.node_id == looped).unwrap();
    let seed = open(&p, "seed");
    complete(&mut p, seed, 1)?;
    let bump = open(&p, "bump");
    complete(&mut p, bump, 1)?;
    let until = decision(&p, &looped);
    let planned = p.stages.len();
    let ready = complete(&mut p, until, 1)?;
    assert_eq!(ready, [planned], "the projection is new work that nothing else starts");
    assert!(matches!(p.graph.nodes[&p.stages[planned].node_id].kind, OpKind::Union));
    assert!(p.held(own));
    assert_eq!(complete(&mut p, planned, 1)?, [own]);

    // The loop closes exactly the iterations that its decisions chose.
    let last = result(&p, own, 1, 1);
    for wrong in [2, 3] {
        assert_eq!(p.complete_stage(result(&p, own, 1, wrong)), Err(Error::PlanStale));
    }
    assert!(p.complete_stage(last)?.is_empty());
    assert!(p.sealed(&looped));
    Ok(())
}

#[test]
fn a_held_loop_takes_no_result_and_has_no_key() -> Result<()> {
    let (request, looped) = ramp(Some(STOP));
    let mut p = plan(&request, &Base::default())?;
    let own = p.stages.iter().position(|s| s.node_id == looped).unwrap();
    let seed = open(&p, "seed");
    complete(&mut p, seed, 1)?;
    assert!(p.held(own) && !p.execution.propagation.waits(own), "only the decision is missing");
    assert_eq!(p.unit_key(own)?, None);
    assert_eq!(p.assignment_stage(own).unwrap_err(), Error::PlanStale);
    assert_eq!(complete(&mut p, own, 1), Err(Error::PlanStale));
    Ok(())
}

#[test]
fn a_stop_decision_has_at_most_one_row() -> Result<()> {
    let (request, looped) = ramp(Some(STOP));
    let mut p = plan(&request, &Base::default())?;
    for code in ["seed", "bump"] {
        let stage = open(&p, code);
        complete(&mut p, stage, 1)?;
    }
    let until = decision(&p, &looped);
    assert_eq!(complete(&mut p, until, 2), Err(Error::PlanStale));
    let next = complete(&mut p, until, 0)?;
    assert_eq!(next, [open(&p, "bump")], "no row continues with the next iteration");
    Ok(())
}

#[test]
fn an_appended_iteration_reuses_and_records_answers_like_a_planned_one() -> Result<()> {
    let (mut request, looped) = ramp(Some(STOP));
    let bump = plan(&request, &Base::default())?.loop_run(&looped).unwrap().iterations()[0].order[0].clone();
    for refresh in [false, true] {
        if refresh {
            request.cache = vec![CacheRule::Refresh(bump.clone(), None)];
        }
        let mut p = plan(&request, &Base::default())?;
        p.name_answers("run-7", true);
        let first = open(&p, "bump");
        let seed = open(&p, "seed");
        complete(&mut p, seed, 1)?;
        complete(&mut p, first, 1)?;
        let until = decision(&p, &looped);
        complete(&mut p, until, 0)?;
        let second = open(&p, "bump");
        assert_ne!(first, second);
        let [first, second] = [first, second].map(|stage| &p.stages[stage]);
        assert!(first.value_policy.is_some(), "a pure row map stores its answers");
        assert_eq!(first.answers.is_empty(), !refresh);
        if !refresh {
            assert_eq!(second.value_policy, first.value_policy);
        }
        assert!(second.value_policy.is_some());
        assert_eq!(second.answers, first.answers);
        let marks = |id: &NodeId| &p.resolved.nodes[id].answers.marks;
        assert_eq!(marks(&second.node_id), marks(&first.node_id));
        assert!(p.unit_key(open(&p, "bump"))?.is_some(), "its answers have a name");
    }
    Ok(())
}

#[test]
fn a_loop_takes_back_the_stage_that_another_one_hid() -> Result<()> {
    // Three iterations of `bump` are on record without their results. The
    // second loop has an unrecorded operation, so it plans one at a time.
    let (recorded, _) = ramp(None);
    let nodes = plan(&recorded, &Base::default())?.resolved.nodes;
    let mut request = PlanRequest::default();
    let first = add_ramp(&mut request, Some(STOP), |_, _, _| {});
    let second = add_ramp(&mut request, Some("($0.0 >= 5)"), |body, export, next| {
        let inputs = Map::from([("row".into(), reference(next))]);
        let extra = body.insert(node("extra", compute(ComputeShape::Map1To1), inputs)).unwrap();
        *export = tl_graph::LoopExport { row: reference(&extra), columns: vec![reference(&extra).at(0)] };
    });
    let base = Base { nodes, ..Default::default() };
    let (keys, spec) = crate::derive_keys(&request, &(&base).into())?;
    let lost = crate::ProbeResult { binding: spec.binding, ..Default::default() };
    let mut p = crate::finalize_plan(keys, &lost, &Map::new(), &Default::default())?;
    assert_eq!(p.loop_run(&first).unwrap().iterations().len(), 3);
    assert_eq!(p.loop_run(&second).unwrap().iterations().len(), 1);
    let shared = p.loop_run(&first).unwrap().iterations()[1].order[0].clone();

    for code in ["seed", "bump"] {
        let stage = open(&p, code);
        complete(&mut p, stage, 1)?;
    }
    let stop = decision(&p, &first);
    complete(&mut p, stop, 1)?;
    assert!(p.hidden.contains(&shared));
    let go = decision(&p, &second);
    let ready = complete(&mut p, go, 0)?;
    assert!(!p.hidden.contains(&shared) && p.active.contains(&shared));
    let stages: Vec<_> = (0..p.stages.len()).filter(|&i| p.stages[i].node_id == shared).collect();
    assert_eq!(stages.len(), 1, "the operation has one stage");
    assert!(ready.contains(&stages[0]));
    Ok(())
}
