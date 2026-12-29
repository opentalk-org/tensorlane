//! Run with `cargo bench -p tl-plan --bench planning`. In-memory planning
//! only. Construction of the graph and sealed facts is outside the timer.
use std::{hint::black_box, time::Instant};
use tl_core::{Hash, Map};
use tl_graph::{
    Compilation, ComputeShape, DesiredGraph, Field, InputRef, InputSpec, OpKind, OpNode, PersistMode,
    PortRef, Runtime, SourceMap, TypeSpec,
};
use tl_plan::{BaseSnapshot, InputSnapshots, ProbeResult, ResolvedGraph};
use tl_plan::{PlanRequest, derive_keys, finalize_plan};
use tl_types::TableHandle;

#[path = "../tests/support/sealed.rs"]
mod sealed;

fn operation(name: &str, kind: OpKind) -> OpNode {
    OpNode {
        id: Default::default(),
        kind,
        inputs: Map::new(),
        actors: vec![],
        outputs: Map::from([(String::new(), vec![Field::new("x", TypeSpec::Int)])]),
        op_hash: name.into(),
        persist: PersistMode::Stored,
        hints: Map::new(),
    }
}

fn scenario(count: usize, chunks: u64, rows: u64, cache: Option<&str>) -> (PlanRequest, InputSnapshots) {
    let mut graph = DesiredGraph::default();
    let mut names = SourceMap::default();
    let root = graph.insert(operation("root", OpKind::Input(InputSpec::Editable))).unwrap();
    let mut paths = Vec::new();
    for i in 0..500 {
        let path = format!("p{}.tlane:t{i}", i / 5);
        let mut op = operation(
            &path,
            OpKind::Compute { shape: ComputeShape::Map1To1, runtime: Runtime::Python, call: Box::default() },
        );
        let input = InputRef { node: root.clone(), ..Default::default() };
        op.inputs.insert("pos:0".into(), input.at(0));
        op.inputs.insert("row".into(), input);
        let row = InputRef { node: graph.insert(op).unwrap(), ..Default::default() };
        names.tables.insert(path.clone(), PortRef { row, ..Default::default() });
        if i < count {
            paths.push(path);
        }
    }
    let req = PlanRequest::bind(Compilation { graph, names }, &paths, "main".into(), cache, None).unwrap();
    let versions = TableHandle {
        content: tl_core::digest("content", [chunks.to_le_bytes()]),
        row_ids: None,
        domain: tl_core::digest("domain", [chunks.to_le_bytes()]),
        blocks: chunks,
        rows,
        columns: vec![],
        shape: tl_core::digest("shape", [chunks.to_le_bytes()]),
    };
    (req, Map::from([(root, versions)]))
}

#[derive(Clone, Copy, PartialEq)]
enum State {
    Cold,
    Cached,
    Materialized,
}

fn run(name: &str, count: usize, chunks: u64, cache: Option<&str>, state: State) {
    measure(name, count, chunks, chunks * 1024, cache, state);
}

fn measure(name: &str, count: usize, chunks: u64, rows: u64, cache: Option<&str>, state: State) {
    let (req, inputs) = scenario(count, chunks, rows, cache);
    let id = Hash::new();
    let mut prior = ResolvedGraph::default();
    let empty = Map::new();
    let seed = BaseSnapshot {
        id: &id,
        destination: None,
        generation: 1,
        nodes: &empty,
        ops: &Map::new(),
        keep_map: &Map::new(),
        answers: &Map::new(),
        imports: None,
    };
    let warm = state != State::Cold;
    if warm {
        let (keys, spec) = derive_keys(&req, &seed).unwrap();
        let cold = ProbeResult { binding: spec.binding, ..Default::default() };
        prior = finalize_plan(keys, &cold, &inputs, &Default::default()).unwrap().resolved().clone();
    }
    if state == State::Materialized {
        for (id, node) in &mut prior.nodes {
            node.execution = Some(tl_core::digest("receipt-pages", [&id.0, &chunks.to_string()]));
        }
    }
    let base = BaseSnapshot { nodes: &prior.nodes, ..seed };
    let (_, spec) = derive_keys(&req, &base).unwrap();
    let mut facts = sealed::seal(&spec, &prior.nodes, 1);
    let mut bound = inputs;
    if warm {
        let root = bound.keys().next().unwrap().clone();
        facts.sources.insert(root.clone(), facts.certificates[&root].ports[""].clone());
        bound.clear();
    }
    if state == State::Materialized {
        facts.epoch = 2;
        for proof in facts.certificates.values_mut() {
            proof.checked_epoch = 2;
        }
    }
    let mut samples = vec![];
    for _ in 0..31 {
        let start = Instant::now();
        let (keys, spec) = derive_keys(black_box(&req), &base).unwrap();
        assert_eq!(spec.nodes.len(), count + 1);
        assert_eq!(spec.units.len(), if warm { count + 1 } else { 0 });
        let result = black_box(finalize_plan(keys, &facts, &bound, &Default::default()).unwrap());
        samples.push(start.elapsed());
        assert_eq!(result.stages().len(), if warm { 0 } else { count + 1 });
        if warm {
            assert_eq!(result.reuse().len(), count + 1);
            assert!(result.reuse().values().all(|seal| seal.coverage.completed == rows));
        }
    }
    samples.sort();
    println!("{name:22} median {:?}  p95 {:?}", samples[15], samples[29]);
}

#[path = "../tests/support/audio.rs"]
mod audio;
#[path = "../tests/support/edits.rs"]
mod edits;
#[path = "../tests/support/mod.rs"]
mod support;

fn edit_chain(stop: bool) {
    let (req, input, ids) = edits::chain();
    let (base, facts) = edits::edited(&req, &input, &ids, 1).unwrap();
    let mut samples = vec![];
    for _ in 0..101 {
        let mut plan = audio::plan(&req, &base, facts.clone()).unwrap();
        let start = Instant::now();
        for (i, id) in ids.iter().enumerate() {
            assert!(matches!(
                plan.stages()[i].volume,
                tl_types::WorkVolume::Exact { rows_upper_bound: 1, .. }
            ));
            let result = edits::finish(&plan, i, if stop { &id.0 } else { "new" });
            let ready = plan.complete_stage(black_box(result)).unwrap();
            if stop || i + 1 == ids.len() {
                assert!(ready.is_empty());
                break;
            }
            assert_eq!(ready, [i + 1]);
        }
        samples.push(start.elapsed());
        assert_eq!(plan.report().cached, if stop { 3 } else { 1 });
    }
    samples.sort();
    let name = if stop { "50B unchanged suffix" } else { "50B one row x 3" };
    println!("{name:22} median {:?}  p95 {:?}", samples[50], samples[95]);
}

fn main() {
    run("one of 500", 1, 1, None, State::Cold);
    run("cold 500", 500, 1, None, State::Cold);
    run("cached 500", 500, 1, None, State::Cached);
    run("cached 500 x 64", 500, 64, None, State::Cached);
    run("receipts 500 x 64", 500, 64, None, State::Materialized);
    run("receipts 500 x 1", 500, 1, None, State::Materialized);
    run("receipts 500 x 100", 500, 100, None, State::Materialized);
    for (name, rows) in [
        ("50M rows x 500", 50_000_000_u64),
        ("10B rows x 500", 10_000_000_000),
        ("50B rows x 500", 50_000_000_000),
    ] {
        measure(name, 500, rows.div_ceil(100_000), rows, None, State::Materialized);
    }
    run("clear 500", 500, 1, Some("UNREFRESH *"), State::Cached);
    edit_chain(false);
    edit_chain(true);
}
