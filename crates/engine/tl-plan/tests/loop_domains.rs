//! Count the work entering a loop stage separately from its body and output.
#[path = "../../../base/tl-graph/tests/support/numbers.rs"]
mod numbers;
mod support;

use support::Base;
use tl_core::{Map, Result};
use tl_graph::{
    ComputeShape, DesiredGraph, InputRef, InputSpec, LoopBindings, LoopExport, NodeId, OpKind, OpNode,
};
use tl_plan::ProbeResult;
use tl_plan::{Plan, PlanRequest, StageCompletion, derive_keys, finalize_plan};
use tl_types::{CasToken, CompletionProof, Coverage, TableHandle, WorkKind, WorkVolume};

fn source(graph: &mut DesiredGraph, name: &str, spec: InputSpec) -> Result<InputRef> {
    let node =
        graph.insert(OpNode { op_hash: name.into(), kind: OpKind::Input(spec), ..numbers::input() })?;
    Ok(InputRef { node, ..Default::default() })
}

fn inline(graph: &mut DesiredGraph, count: usize) -> Result<InputRef> {
    let rows = (0..count).map(|i| vec![i.to_string()]).collect::<Vec<_>>();
    source(graph, &format!("inline-{count}"), InputSpec::Inline(rows.into()))
}

fn file(graph: &mut DesiredGraph, name: &str) -> Result<InputRef> {
    source(graph, name, InputSpec::External { format: "jsonl".into(), uri: name.into() })
}

fn wrapped(graph: &mut DesiredGraph, body: DesiredGraph, bindings: LoopBindings) -> Result<InputRef> {
    let max_iters = Some(3);
    let node = graph.insert(OpNode {
        op_hash: bindings.hash(max_iters, None),
        inputs: bindings.captures(&body),
        kind: OpKind::Loop { body: Box::new(body), bindings, stop_cond: None, max_iters },
        outputs: Map::from([("0".into(), numbers::input().outputs.remove("").unwrap())]),
        ..numbers::input()
    })?;
    Ok(InputRef { node, port: Some("0".into()), column: None })
}

fn spread(graph: &mut DesiredGraph, mut body: DesiredGraph, rows: Vec<InputRef>) -> Result<InputRef> {
    let mut op = OpNode { op_hash: "spread".into(), kind: OpKind::Union, ..numbers::input() };
    for (i, row) in rows.into_iter().enumerate() {
        op.inputs.insert(format!("{i}.0"), row.at(0));
        op.inputs.insert(i.to_string(), row);
    }
    let row = InputRef { node: body.insert(op)?, ..Default::default() };
    let export = LoopExport { columns: vec![row.at(0)], row };
    let bindings = LoopBindings { exports: Map::from([("0".into(), export)]), ..Default::default() };
    wrapped(graph, body, bindings)
}

fn plan(graph: DesiredGraph, target: &InputRef, sources: Map<NodeId, TableHandle>) -> Result<Plan> {
    let req = PlanRequest { graph, targets: vec![target.target()], ..Default::default() };
    let owner = Base::default();
    let (keys, spec) = derive_keys(&req, &(&owner).into())?;
    let external_versions = spec.external.keys().map(|k| (k.clone(), format!("blob-{k}"))).collect();
    let external_etags = spec.external.values().map(|s| (s.uri.clone(), CasToken::default())).collect();
    let facts = ProbeResult {
        binding: spec.binding,
        external_versions,
        external_etags,
        sources,
        ..Default::default()
    };
    finalize_plan(keys, &facts, &Map::new(), &Default::default())
}

/// The loop's own stage. Iteration stages, including an export projection,
/// may follow it.
fn looped(p: &Plan) -> usize {
    let own = |s: &&tl_types::StageWork| {
        let op = &p.graph().nodes[&s.node_id];
        matches!(op.kind, OpKind::Loop { .. }) && op.loop_stage().is_none() && p.loop_run(&op.id).is_some()
    };
    let stage = p.stages().iter().rfind(own).unwrap();
    p.stages().iter().position(|s| s.node_id == stage.node_id).unwrap()
}

fn exact(p: &Plan, expected_chunks: u64, expected_rows: u64) {
    let stage = &p.stages()[looped(p)];
    assert!(matches!(stage.work, WorkKind::Loop));
    let WorkVolume::Exact { chunks, rows_upper_bound } = stage.volume else {
        panic!("expected known inputs")
    };
    assert_eq!((chunks, rows_upper_bound), (expected_chunks, expected_rows));
}

fn blocked(p: &Plan, stage: usize, expected: &[NodeId]) {
    let WorkVolume::Dynamic { blocked_by } = &p.stages()[stage].volume else {
        panic!("expected unknown inputs")
    };
    let mut blocked_by = blocked_by.clone();
    blocked_by.sort();
    assert_eq!(blocked_by, expected);
}

fn unresolved(p: &Plan, expected: &[NodeId]) {
    let stage = &p.stages()[looped(p)];
    let WorkVolume::Dynamic { blocked_by } = &stage.volume else {
        panic!("unknown file cardinality reported as exact")
    };
    assert_eq!(blocked_by, expected);
    if expected.is_empty() {
        assert!(matches!(stage.work, WorkKind::Loop));
    } else {
        assert!(matches!(stage.work, WorkKind::Dynamic));
    }
}

#[test]
fn all_captures_count_once_across_repeated_spreads() -> Result<()> {
    for left in [0, 2] {
        let mut graph = DesiredGraph::default();
        let a = inline(&mut graph, left)?;
        let b = inline(&mut graph, 5)?;
        for rows in [vec![a.clone(), b.clone(), a.clone()], vec![b.clone(), a.clone()]] {
            let mut graph = graph.clone();
            let target = spread(&mut graph, DesiredGraph::default(), rows)?;
            exact(&plan(graph, &target, Map::new())?, 2, left as u64 + 5);
        }
    }
    Ok(())
}

#[test]
fn independent_ports_retain_multiplicity_even_with_identical_roots() -> Result<()> {
    let mut graph = DesiredGraph::default();
    graph.insert(numbers::input())?;
    let mut split = numbers::compute(ComputeShape::Map1To1);
    let fields = split.outputs.remove("").unwrap();
    split.outputs = Map::from([("0".into(), fields.clone()), ("1".into(), fields)]);
    let id = graph.insert(split)?;
    let rows = ["0", "1"].map(|p| InputRef { node: id.clone(), port: Some(p.into()), column: None });
    let target = spread(&mut graph, DesiredGraph::default(), rows.into())?;
    exact(&plan(graph, &target, Map::new())?, 2, 4);
    Ok(())
}

#[test]
fn aligned_projected_fields_do_not_introduce_a_second_driver() -> Result<()> {
    let mut graph = DesiredGraph::default();
    let parent = graph.insert(numbers::input())?;
    let mapped = graph.insert(numbers::compute(ComputeShape::Map1To1))?;
    let row = InputRef { node: parent, ..Default::default() };
    let derived = InputRef { node: mapped, ..Default::default() };
    let export = LoopExport { row, columns: vec![derived.at(0)] };
    let bindings = LoopBindings { exports: Map::from([("0".into(), export)]), ..Default::default() };
    let target = wrapped(&mut graph, DesiredGraph::default(), bindings)?;
    exact(&plan(graph, &target, Map::new())?, 1, 2);
    Ok(())
}

#[test]
fn a_projection_alone_still_supplies_an_outer_domain() -> Result<()> {
    let mut graph = DesiredGraph::default();
    let seed = inline(&mut graph, 1)?;
    let mut body = DesiredGraph::default();
    let local = source(&mut body, "local", InputSpec::Inline(vec![vec!["5".into()]].into()))?;
    let export = LoopExport { row: local, columns: vec![seed.at(0)] };
    let bindings = LoopBindings { exports: Map::from([("0".into(), export)]), ..Default::default() };
    let target = wrapped(&mut graph, body, bindings)?;
    let captures = &graph.nodes[&target.node].inputs;
    assert_eq!(captures.values().collect::<Vec<_>>(), [&seed.at(0)]);
    exact(&plan(graph, &target, Map::new())?, 1, 1);
    Ok(())
}

fn root(rows: u64, blocks: u64) -> TableHandle {
    TableHandle {
        shape: Default::default(),
        content: "same".into(),
        row_ids: None,
        domain: "same".into(),
        columns: vec!["values".into()],
        rows,
        blocks,
    }
}

#[test]
fn equal_metadata_on_distinct_tables_is_counted_twice_with_checked_sums() -> Result<()> {
    let mut graph = DesiredGraph::default();
    let a = source(&mut graph, "left", InputSpec::Editable)?;
    let b = source(&mut graph, "right", InputSpec::Editable)?;
    let target = spread(&mut graph, DesiredGraph::default(), vec![a.clone(), b.clone()])?;
    let run = |r: TableHandle| {
        plan(graph.clone(), &target, Map::from([(a.node.clone(), r.clone()), (b.node.clone(), r)]))
    };
    exact(&run(root(50_000_000_000, 5_000_000_000))?, 10_000_000_000, 100_000_000_000);
    for (r, reason) in
        [(root(u64::MAX, 1), "row count overflow"), (root(u64::MAX, u64::MAX), "block count overflow")]
    {
        assert!(run(r).unwrap_err().to_string().contains(reason));
    }
    Ok(())
}

/// A body file is an ordinary source stage of its iteration. It never
/// blocks the loop's own stage, which reads only the captured inputs.
#[test]
fn a_file_in_a_body_is_its_own_unblocked_source() -> Result<()> {
    let mut graph = DesiredGraph::default();
    let mut body = DesiredGraph::default();
    let local = file(&mut body, "local.jsonl")?;
    let target = spread(&mut graph, body, vec![local])?;
    let p = plan(graph, &target, Map::new())?;
    let file = p.stages().iter().position(|s| p.graph().nodes[&s.node_id].op_hash == "local.jsonl").unwrap();
    assert!(matches!(p.stages()[file].work, WorkKind::Source));
    blocked(&p, file, &[]);
    let own = looped(&p);
    assert!(p.held(own) && matches!(p.stages()[own].volume, WorkVolume::Exact { .. }));
    Ok(())
}

#[test]
fn an_unknown_local_file_blocks_only_the_body_operation_reading_it() -> Result<()> {
    let mut graph = DesiredGraph::default();
    graph.insert(numbers::input())?;
    let mapped = graph.insert(numbers::compute(ComputeShape::Map1To1))?;
    let row = InputRef { node: mapped.clone(), ..Default::default() };
    let mut body = DesiredGraph::default();
    let local = file(&mut body, "local.jsonl")?;
    let target = spread(&mut graph, body, vec![local.clone(), row])?;
    let p = plan(graph, &target, Map::new())?;
    let spread = p.stages().iter().position(|s| p.graph().nodes[&s.node_id].op_hash == "spread").unwrap();
    let mut expected = vec![local.node, mapped.clone()];
    expected.sort();
    blocked(&p, spread, &expected);
    assert!(p.held(looped(&p)), "the loop waits for its last iteration");
    Ok(())
}

#[test]
fn completing_an_outer_file_recounts_all_inputs_and_preserves_local_uncertainty() -> Result<()> {
    for nested in [false, true] {
        let mut graph = DesiredGraph::default();
        let mut body = DesiredGraph::default();
        let pending = file(&mut graph, "outer.jsonl")?;
        let mut rows = vec![pending.clone(), inline(&mut graph, 2)?];
        if nested {
            rows.push(file(&mut body, "local.jsonl")?);
        }
        let target = spread(&mut graph, body, rows)?;
        let mut p = plan(graph, &target, Map::new())?;
        let id = pending.node;
        unresolved(&p, std::slice::from_ref(&id));
        let result = StageCompletion {
            plan_hash: p.plan_hash().clone(),
            stage: p.stages().iter().position(|s| s.node_id == id).unwrap(),
            changes: Map::new(),
            proof: CompletionProof {
                execution: "fetched".into(),
                dependencies: p.resolved().nodes[&id].snapshot_hash.clone(),
                checked_epoch: 0,
                overrides: false,
                available: [String::new()].into(),
                ports: Map::from([(String::new(), root(5, 2))]),
                coverage: Coverage {
                    root: "complete".into(),
                    order: "input".into(),
                    scopes: 5,
                    completed: 5,
                    ready: None,
                    routes: None,
                },
            },
        };
        let ready = p.complete_stage(result)?;
        // The body's spread is an ordinary stage. A local file in the body
        // still has an unknown cardinality, so the spread keeps waiting.
        let spread = p.stages().iter().position(|s| p.graph().nodes[&s.node_id].op_hash == "spread").unwrap();
        if nested {
            assert!(ready.is_empty(), "the spread still waits for its local file");
        } else {
            assert_eq!(ready, [spread]);
        }
        if !nested {
            exact(&p, 3, 7);
        }
    }
    Ok(())
}
