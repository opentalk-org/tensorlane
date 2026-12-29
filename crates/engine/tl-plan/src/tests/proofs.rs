//! A result is reusable only when it covers every call and every output.
use crate::facts::proof::{proves, sealed};
use tl_core::Map;
use tl_graph::{
    CallSpec, ComputeShape, Field, InputRef, InvocationScope, LoopBindings, LoopExport, OpKind, OpNode,
    OutputDelivery, PersistMode, Runtime, TypeSpec,
};
use tl_types::{CompletionProof, Coverage, TableHandle};

fn operation(ports: [&str; 2], output: OutputDelivery) -> OpNode {
    let call = CallSpec { scope: InvocationScope::Global, output, ..Default::default() };
    OpNode {
        id: tl_graph::LineageId("lineage".into()),
        kind: OpKind::Compute {
            shape: ComputeShape::ManyToMany,
            runtime: Runtime::Python,
            call: Box::new(call),
        },
        op_hash: "code".into(),
        outputs: Map::from(ports.map(|p| (p.into(), vec![Field::new("x", TypeSpec::Int)]))),
        inputs: Map::new(),
        actors: vec![],
        persist: PersistMode::Stored,
        hints: Map::new(),
    }
}

fn proof(op: &OpNode) -> CompletionProof {
    let table = TableHandle { content: "empty".into(), domain: "parents".into(), ..Default::default() };
    CompletionProof {
        execution: "result".into(),
        dependencies: "inputs".into(),
        coverage: Coverage {
            root: "parent".into(),
            scopes: 1,
            completed: 1,
            order: "order".into(),
            ..Default::default()
        },
        ports: op.outputs.keys().map(|port| (port.clone(), table.clone())).collect(),
        ..Default::default()
    }
}

fn set_rows(proof: &mut CompletionProof, port: &str, rows: u64) {
    let table = proof.ports.get_mut(port).unwrap();
    (table.rows, table.blocks) = (rows, u64::from(rows > 0));
}

#[test]
fn empty_success_requires_every_port_and_every_call() {
    let op = operation(["0", "1"], OutputDelivery::Iterator);
    let mut p = proof(&op);
    assert!(proves(&p, &op));
    p.coverage.completed = 0;
    assert!(!proves(&p, &op));
    p.coverage.scopes = 0;
    assert!(!proves(&p, &op));
    (p.coverage.completed, p.coverage.scopes) = (1, 1);
    set_rows(&mut p, "0", 3);
    assert!(!proves(&p, &op), "aligned ports with different row counts");
    let independent = operation(["0", "1"], OutputDelivery::Independent);
    assert!(proves(&p, &independent));
    p.ports.remove("1");
    assert!(!proves(&p, &independent));
}

#[test]
fn a_proof_needs_an_execution_and_known_available_ports() {
    let op = operation(["0", "1"], OutputDelivery::Iterator);
    for damage in [
        (|p| p.execution.clear()) as fn(&mut CompletionProof),
        |p| p.dependencies.clear(),
        |p| p.coverage.order.clear(),
        |p| p.available = ["other".into()].into(),
    ] {
        let mut p = proof(&op);
        damage(&mut p);
        assert!(!sealed(&p) && !proves(&p, &op));
    }
}

#[test]
fn alternatives_require_routes_and_an_exact_count() {
    let op = operation(["A", "B"], OutputDelivery::Single);
    let mut p = proof(&op);
    set_rows(&mut p, "B", 1);
    assert!(!proves(&p, &op));
    p.coverage.routes = Some("B".into());
    assert!(proves(&p, &op));
    for rows in [1, u64::MAX] {
        set_rows(&mut p, "A", rows);
        assert!(!proves(&p, &op));
    }
}

#[test]
fn a_loop_closes_an_allowed_number_of_iterations() {
    let mut op = operation(["0", "1"], OutputDelivery::Independent);
    let mut p = proof(&op);
    // Exported row counts are independent of the iteration count.
    set_rows(&mut p, "1", 12);
    let overflow = u64::from(u32::MAX) + 1;
    // A loop without exports would be a stop decision, which has no iterations.
    let exports = Map::from([(String::new(), LoopExport { row: InputRef::default(), columns: vec![] })]);
    for (max_iters, until, accepted) in [
        (Some(8), false, vec![8]),
        (Some(8), true, vec![1, 7, 8]),
        (None, true, vec![1, 7, 8, 9, overflow - 1]),
        (None, false, vec![]),
        (Some(0), true, vec![]),
    ] {
        op.kind = OpKind::Loop {
            body: Default::default(),
            bindings: LoopBindings { exports: exports.clone(), ..Default::default() },
            max_iters,
            stop_cond: until.then(|| "stop".into()),
        };
        for n in [8, 7, 1, 0, 9, overflow - 1, overflow] {
            (p.coverage.scopes, p.coverage.completed) = (n, n);
            assert_eq!(proves(&p, &op), accepted.contains(&n), "{max_iters:?} until={until} scopes={n}");
        }
    }
}
