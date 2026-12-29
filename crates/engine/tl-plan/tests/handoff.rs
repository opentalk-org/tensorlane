//! No compiler, repository or store is linked into these tests.
#[path = "support/branch.rs"]
mod branch;
#[path = "support/cases.rs"]
mod cases;
mod support;
use branch::numbers;
use cases::snapshot::{COLUMN, INPUT, SHAPE};
use serde_json::json;
use support::Base;
use tl_core::{Error, Map, Result};
use tl_graph::{
    ComputeShape, DesiredGraph, InputRef, InputSpec, LineageId, LoopBindings, LoopExport, OpKind, OpNode,
    TargetPort,
};
use tl_plan::{InputSnapshots, Pricing, ProbeSpec, ResolvedNode};
use tl_plan::{Plan, PlanRequest, derive_keys, finalize_plan};
use tl_types::WorkKind;

fn plan(req: &PlanRequest, base: &Base, epoch: u64) -> Result<(ProbeSpec, Plan)> {
    let (keys, spec) = derive_keys(req, &base.into())?;
    let probe = sealed::seal(&spec, &base.nodes, epoch);
    Ok((spec, finalize_plan(keys, &probe, &InputSnapshots::new(), &Pricing::default())?))
}

#[test]
fn shared_plans_cover_cold_full_hit_and_recovery() -> Result<()> {
    for case in cases::cases() {
        let base = Base { id: case.id.into(), nodes: case.nodes, ..Default::default() };
        let request = cases::request();
        let (spec, p) = plan(&request, &base, cases::EPOCH)?;
        assert!(spec.units.keys().eq(base.nodes.keys()));
        assert_eq!(json!(p.stages()), json!(case.stages));
        assert_eq!(p.plan_hash(), case.hash);
        assert_eq!(p.report().cached, 2 - case.stages.len());
        let states =
            p.resolved().nodes.iter().map(|(id, n)| (id.clone(), n.state.clone())).collect::<Map<_, _>>();
        assert_eq!(states, case.states);
        // The literal's version, pinned independently of the planner.
        let literal = p.resolved().nodes[&LineageId(INPUT.into())].tables[""].root.as_ref().unwrap();
        assert_eq!(
            (literal.columns.as_slice(), literal.shape.as_str()),
            ([COLUMN.to_owned()].as_slice(), SHAPE)
        );
        let checked = PlanRequest { expected_plan_hash: Some(p.plan_hash().clone()), ..request };
        assert_eq!(plan(&checked, &base, cases::EPOCH + 1).unwrap_err(), Error::PlanStale);
    }
    Ok(())
}

#[test]
fn shared_work_excludes_the_other_branch() -> Result<()> {
    use ComputeShape::{Expand1ToN, Reduce};
    for (selected, sibling) in [(Expand1ToN, Reduce), (Reduce, Expand1ToN)] {
        let (expected, stage) = branch::task(selected);
        let mut req = PlanRequest::default();
        req.graph.insert(numbers::input())?;
        let target = req.graph.insert(numbers::compute(selected))?;
        let other = req.graph.insert(numbers::compute(sibling))?;
        req.targets.push(TargetPort { node: target, port: None });
        let mut base = Base::default();
        let prior = ResolvedNode { execution: Some("unrelated".into()), ..Default::default() };
        base.nodes.insert(other.clone(), prior);
        let (spec, p) = plan(&req, &base, cases::EPOCH)?;
        assert!(spec.units.is_empty());
        assert!(!spec.nodes.contains(&other));
        assert!(p.active().contains(&other));
        assert!(!p.graph().nodes.contains_key(&other));
        assert!(!p.resolved().nodes.contains_key(&other));
        assert_eq!(json!(p.stages().last().unwrap()), json!(stage));
        assert_eq!(json!(p.graph().nodes[&expected.id]), json!(expected));
    }
    Ok(())
}

#[test]
fn every_iteration_is_an_ordinary_stage_before_the_held_loop() -> Result<()> {
    // Each iteration appends the previous result to the original seed.
    let mut graph = DesiredGraph::default();
    let mut body = DesiredGraph::default();
    let seed = graph.insert(numbers::input())?;
    let row = |node| InputRef { node, ..Default::default() };
    // The compiler seeds feedback with the spread's leading outer table.
    let previous = body.insert(OpNode {
        kind: OpKind::Input(InputSpec::Feedback(0)),
        op_hash: "previous".into(),
        inputs: Map::from([("seed".into(), row(seed.clone()))]),
        ..numbers::input()
    })?;
    let history = body.insert(OpNode {
        kind: OpKind::Union,
        op_hash: "history".into(),
        inputs: Map::from([("0".into(), row(seed)), ("1".into(), row(previous))]),
        ..numbers::input()
    })?;
    let output = row(history);
    let export = LoopExport { row: output.clone(), columns: vec![output.at(0)] };
    let bindings = LoopBindings {
        feedback: vec!["1".into()],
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
    let target = TargetPort { node: node.clone(), port: Some("1".into()) };
    let req = PlanRequest { graph, targets: vec![target], ..Default::default() };
    let (_, p) = plan(&req, &Base::default(), 0)?;
    let history: Vec<_> =
        p.stages().iter().filter(|s| p.graph().nodes[&s.node_id].op_hash == "history").collect();
    assert_eq!(history.len(), 3, "one union per iteration");
    let looped = p.stages().iter().position(|s| s.node_id == node).unwrap();
    assert!(matches!(p.stages()[looped].work, WorkKind::Loop));
    assert!(p.held(looped), "the loop waits for its last iteration");
    assert_eq!(p.loop_run(&node).unwrap().iterations().len(), 3);
    Ok(())
}

#[path = "support/sealed.rs"]
mod sealed;

// The union's exact input count includes A twice. Do not
// accept a complete-looking output that omitted or added one writer row.
fn repeated_spread() -> Result<(PlanRequest, tl_graph::NodeId)> {
    let mut req = PlanRequest::default();
    let a = req.graph.insert(numbers::input())?;
    let b = req.graph.insert(OpNode {
        op_hash: "single".into(),
        kind: OpKind::Input(InputSpec::Inline(vec![vec!["7".into()]].into())),
        ..numbers::input()
    })?;
    let mut inputs = Map::new();
    for (i, node) in [a.clone(), b, a].into_iter().enumerate() {
        let row = InputRef { node, ..Default::default() };
        inputs.insert(format!("{i}.0"), row.at(0));
        inputs.insert(i.to_string(), row);
    }
    let id = req.graph.insert(OpNode {
        op_hash: "spread".into(),
        kind: OpKind::Union,
        inputs,
        ..numbers::input()
    })?;
    req.targets.push(TargetPort { node: id.clone(), port: None });
    Ok((req, id))
}
fn union_proof(snapshot: &str, rows: u64) -> tl_types::CompletionProof {
    let table = tl_types::TableHandle {
        shape: Default::default(),
        content: format!("spread-{rows}"),
        row_ids: None,
        domain: "combined".into(),
        columns: vec!["values".into()],
        rows,
        blocks: 3,
    };
    tl_types::CompletionProof {
        execution: "spread-run".into(),
        dependencies: snapshot.into(),
        checked_epoch: 0,
        coverage: tl_types::Coverage {
            root: "sealed".into(),
            order: "writers".into(),
            scopes: rows,
            completed: rows,
            ready: None,
            routes: None,
        },
        available: [String::new()].into(),
        overrides: false,
        ports: Map::from([(String::new(), table)]),
    }
}
#[test]
fn spreading_a_b_a_cannot_complete_with_a_contradictory_row_count() -> Result<()> {
    let (req, id) = repeated_spread()?;
    for rows in [5, 4, 6] {
        let (_, mut p) = plan(&req, &Base::default(), 0)?;
        let stage = &p.stages()[2];
        assert_eq!(stage.node_id, id);
        assert!(matches!(stage.volume, tl_types::WorkVolume::Exact { chunks: 3, rows_upper_bound: 5 }));
        let result = tl_plan::StageCompletion {
            stage: 2,
            plan_hash: p.plan_hash().clone(),
            proof: union_proof(&p.resolved().nodes[&id].snapshot_hash, rows),
            changes: Map::new(),
        };
        let success = p.complete_stage(result);
        assert_eq!(success.is_ok(), rows == 5, "A,B,A completion rows={rows} {success:?}");
    }
    Ok(())
}
#[test]
fn a_contradictory_union_seal_cannot_be_a_cache_hit() -> Result<()> {
    let (req, id) = repeated_spread()?;
    let (_, cold) = plan(&req, &Base::default(), 0)?;
    let base = Base::default();
    for rows in [5, 4, 6] {
        let (keys, spec) = derive_keys(&req, &(&base).into())?;
        let mut probe = sealed::seal(&spec, &cold.resolved().nodes, 0);
        probe.certificates.insert(id.clone(), union_proof(&cold.resolved().nodes[&id].snapshot_hash, rows));
        let result = finalize_plan(keys, &probe, &Map::new(), &Pricing::default());
        let hit = result.as_ref().is_ok_and(|p| p.stages().is_empty() && p.reuse().contains_key(&id));
        assert_eq!(hit, rows == 5, "A,B,A cache rows={rows}");
    }
    Ok(())
}

#[test]
fn rejected_union_proof_leaves_the_same_stage_retryable() -> Result<()> {
    let (req, id) = repeated_spread()?;
    let (_, mut p) = plan(&req, &Base::default(), 0)?;
    let valid = tl_plan::StageCompletion {
        stage: 2,
        plan_hash: p.plan_hash().clone(),
        proof: union_proof(&p.resolved().nodes[&id].snapshot_hash, 5),
        changes: Map::new(),
    };
    for rows in [4, 6] {
        let mut bad = valid.clone();
        bad.proof.ports.get_mut("").unwrap().rows = rows;
        assert_eq!(
            p.complete_stage(bad),
            Err(Error::PlanStale),
            "mismatched union output with full coverage"
        );
        assert!(p.resolved().nodes[&id].execution.is_none());
    }
    assert!(p.complete_stage(valid)?.is_empty());
    assert_eq!(p.resolved().nodes[&id].tables[""].root.as_ref().unwrap().rows, 5);
    Ok(())
}

#[test]
fn a_wrapped_sum_must_not_justify_a_cached_spread() -> Result<()> {
    let (mut req, id) = repeated_spread()?;
    let first = req.graph.nodes[&id].inputs["0"].node.clone();
    req.graph.nodes.get_mut(&first).unwrap().kind = OpKind::Input(InputSpec::Editable);
    let base = Base::default();
    let (keys, spec) = derive_keys(&req, &(&base).into())?;
    let mut facts = tl_plan::ProbeResult { binding: spec.binding, ..Default::default() };
    let input = union_proof("seed", 2).ports.remove("").unwrap();
    facts.sources.insert(first.clone(), input.clone());
    let cold = finalize_plan(keys, &facts, &Map::new(), &Pricing::default())?;

    // Keep the advertised roots and versions but supply contradictory counts.
    // MAX + 1 + MAX would wrap back to MAX with unchecked arithmetic.
    let (keys, spec) = derive_keys(&req, &(&base).into())?;
    let mut probe = sealed::seal(&spec, &cold.resolved().nodes, 0);
    let large = tl_types::TableHandle { rows: u64::MAX, ..input };
    let prior = probe.certificates.get_mut(&first).unwrap();
    prior.coverage.completed = u64::MAX;
    prior.coverage.scopes = u64::MAX;
    prior.ports.insert(String::new(), large.clone());
    probe.sources.insert(first, large);
    probe.certificates.insert(id.clone(), union_proof(&cold.resolved().nodes[&id].snapshot_hash, u64::MAX));
    let outcome = finalize_plan(keys, &probe, &Map::new(), &Pricing::default());
    assert!(outcome.unwrap_err().to_string().contains("row count overflow"));
    Ok(())
}

// Physical concurrency fences the
// selected executable even inside a loop, without changing semantic keys.
fn restricted_map(looped: bool, concurrency: &str) -> Result<PlanRequest> {
    let mut req = PlanRequest::default();
    req.graph.insert(numbers::input())?;
    let mut op = numbers::compute(ComputeShape::Map1To1);
    op.hints.insert("concurrency".into(), concurrency.into());
    let mut port = None;
    if looped {
        let mut body = DesiredGraph::default();
        let row = InputRef { node: body.insert(op)?, port, column: None };
        let export = LoopExport { columns: vec![row.at(0)], row };
        let bindings = LoopBindings { exports: Map::from([("0".into(), export)]), ..Default::default() };
        let max_iters = Some(3);
        op = OpNode {
            inputs: bindings.captures(&body),
            op_hash: bindings.hash(max_iters, None),
            kind: OpKind::Loop { body: Box::new(body), bindings, stop_cond: None, max_iters },
            outputs: Map::from([("0".into(), numbers::input().outputs.remove("").unwrap())]),
            ..numbers::input()
        };
        port = Some("0".into());
    }
    req.targets.push(TargetPort { node: req.graph.insert(op)?, port });
    Ok(req)
}

#[test]
fn physical_settings_of_a_body_fence_admission_without_changing_lineage() -> Result<()> {
    for looped in [false, true] {
        let base = Base::default();
        let before = restricted_map(looped, "8")?;
        let mut after = restricted_map(looped, "1")?;
        let (original, p) = plan(&before, &base, 0)?;
        let (changed, q) = plan(&after, &base, 0)?;
        assert_eq!(json!(p.targets()), json!(q.targets()));
        assert_eq!(json!(p.stages()), json!(q.stages()));
        let target = &p.targets()[0].node;
        assert_eq!(p.resolved().nodes[target].snapshot_hash, q.resolved().nodes[target].snapshot_hash);
        after.expected_plan_hash = Some(p.plan_hash().clone());
        assert_eq!(
            plan(&after, &base, 0).err(),
            Some(Error::PlanStale),
            "stale concurrency accepted, in a loop: {looped}"
        );
        assert_ne!(original.binding, changed.binding);
        assert_ne!(p.plan_hash(), q.plan_hash());
        after.expected_plan_hash = Some(q.plan_hash().clone());
        assert_eq!(plan(&after, &base, 0)?.1.plan_hash(), q.plan_hash());
    }
    Ok(())
}

#[test]
fn a_temporary_reader_can_stream_only_a_whole_refresh() -> Result<()> {
    use tl_graph::{InputOrder, PersistMode};
    use tl_plan::CacheRule;
    use tl_types::{MaskSpec, SliceAction, WorkVolume};

    let mut req = PlanRequest::default();
    req.graph.insert(numbers::input())?;
    let parent = req
        .graph
        .insert(OpNode { persist: PersistMode::Ephemeral, ..numbers::compute(ComputeShape::Map1To1) })?;
    let mut child = numbers::compute(ComputeShape::Reduce);
    for input in child.inputs.values_mut() {
        input.node.clone_from(&parent);
    }
    let OpKind::Compute { call, .. } = &mut child.kind else { panic!() };
    call.order = InputOrder::Ready;
    let target = req.graph.insert(child)?;
    req.targets.push(TargetPort { node: target.clone(), port: None });
    for predicate in [None, Some("TRUE"), Some("value > 0")] {
        req.cache = vec![CacheRule::Refresh(target.clone(), predicate.map(String::from))];
        let base = Base::default();
        let (_, pending) = plan(&req, &base, cases::EPOCH)?;
        assert!(pending.report().pending.contains(&target));
        let base = (&base).into();
        let (keys, spec) = derive_keys(&req, &base)?;
        let mut probe = sealed::seal(&spec, &Map::new(), cases::EPOCH);
        probe.observations.entry(target.clone()).or_default().order = Some("input".into());
        let p = finalize_plan(keys, &probe, &InputSnapshots::new(), &Pricing::default())?;
        let i = p.stages().iter().position(|s| s.node_id == target).unwrap();
        let assignment = p.stream_stage(i);
        if predicate.is_some() {
            assert!(assignment.is_none(), "must not broaden {predicate:?}");
        } else {
            let open = assignment.expect("temporary output needs a subscriber");
            assert!(matches!(open.mask, MaskSpec::None));
            assert!(
                matches!(open.volume, WorkVolume::Dynamic { blocked_by } if blocked_by == [parent.clone()])
            );
        }
        let MaskSpec::PushdownSql(actions) = &p.stages()[i].mask else { panic!("logical mask was lost") };
        assert_eq!(
            actions,
            &[predicate.map_or(SliceAction::Whole { undo: false }, |s| SliceAction::Refresh(s.into()))]
        );
        assert!(p.assignment_stage(i).is_err());
    }
    Ok(())
}
