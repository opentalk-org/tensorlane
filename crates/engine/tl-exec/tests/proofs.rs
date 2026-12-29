//! Structural checks on receipts, checkpoints and units.
use tl_core::Map;
use tl_exec::{CheckpointRef, Cursor, PortReceipt, UnitReceipt, UnitRef};
use tl_graph::{
    ComputeShape, Field, InvocationScope, OpKind, OpNode, OutputDelivery, PersistMode, Runtime, TypeSpec,
};
use tl_run::ArtifactId;
use tl_types::Coverage;

fn operation(ports: [&str; 2], output: OutputDelivery) -> OpNode {
    let outputs = Map::from(ports.map(|p| (p.into(), vec![Field::new("x", TypeSpec::Int)])));
    let call = tl_graph::CallSpec { scope: InvocationScope::Global, output, ..Default::default() };
    OpNode {
        id: tl_graph::LineageId("lineage".into()),
        kind: OpKind::Compute {
            shape: ComputeShape::ManyToMany,
            runtime: Runtime::Python,
            call: Box::new(call),
        },
        op_hash: "code".into(),
        outputs,
        inputs: Map::from([("x".into(), Default::default()), ("y".into(), Default::default())]),
        actors: vec![],
        persist: PersistMode::Stored,
        hints: Map::new(),
    }
}
fn receipt(op: &OpNode) -> UnitReceipt {
    let ports = op
        .outputs
        .keys()
        .map(|key| {
            (
                key.clone(),
                PortReceipt {
                    artifact: ArtifactId(key.clone()),
                    offsets: "offsets".into(),
                    rows: 0,
                    blobs: None,
                },
            )
        })
        .collect();
    UnitReceipt {
        node: op.id.clone(),
        unit: UnitRef::Global,
        execution: "result".into(),
        dependencies: "inputs".into(),
        attempt: 2,
        coverage: Coverage {
            root: "parent".into(),
            scopes: 1,
            completed: 1,
            order: "order".into(),
            ready: None,
            routes: None,
        },
        ports,
    }
}

#[test]
fn empty_success_requires_a_full_bundle_and_sealed_prefix() {
    let op = operation(["0", "1"], OutputDelivery::Iterator);
    let mut r = receipt(&op);
    assert!(r.matches(&op, 2));
    assert!(!r.matches(&op, 1));
    r.coverage.completed = 0;
    assert!(!r.matches(&op, 2));
    r.coverage.scopes = 0;
    assert!(!r.matches(&op, 2));
    r.coverage.completed = 1;
    r.coverage.scopes = 1;
    r.ports.get_mut("0").unwrap().rows = 3;
    assert!(!r.matches(&op, 2));
    let independent = operation(["0", "1"], OutputDelivery::Independent);
    assert!(r.matches(&independent, 2));
    r.ports.remove("1");
    assert!(!r.matches(&independent, 2));
}

#[test]
fn alternatives_require_routes_and_exact_scalar_count() {
    let op = operation(["A", "B"], OutputDelivery::Single);
    let mut r = receipt(&op);
    r.ports.get_mut("B").unwrap().rows = 1;
    assert!(!r.matches(&op, 2));
    r.coverage.routes = Some("B".into());
    assert!(r.matches(&op, 2));
    r.ports.get_mut("A").unwrap().rows = 1;
    assert!(!r.matches(&op, 2));
    r.ports.get_mut("A").unwrap().rows = u64::MAX;
    assert!(!r.matches(&op, 2));
}

#[test]
fn resume_tracks_consumption_independently_and_never_rewinds() {
    let op = operation(["A", "B"], OutputDelivery::Iterator);
    let cursor = |position| Cursor { position, digest: format!("prefix-{position}"), closed: false };
    let prior = CheckpointRef {
        state: ArtifactId("state".into()),
        input_digest: "scope".into(),
        executable: "code".into(),
        sequence: 1,
        attempt: 7,
        context: "trace-and-samples".into(),
        consumed: Map::from([("x".into(), cursor(9)), ("y".into(), cursor(1))]),
        emitted: Map::from([("A".into(), cursor(2)), ("B".into(), cursor(1))]),
        routing: Some("ABA".into()),
    };
    assert!(prior.matches(&op, 7));
    assert!(!prior.matches(&op, 8));
    let mut next = prior.clone();
    assert!(!next.advances(&prior));
    next.sequence = 2;
    next.consumed.insert("y".into(), cursor(2));
    assert!(next.advances(&prior));
    next.attempt = 6;
    assert!(!next.advances(&prior));
    next.attempt = 8;
    assert!(next.advances(&prior));
    next.routing = Some("AAB".into());
    assert!(!next.advances(&prior));
    next.emitted.get_mut("B").unwrap().closed = true;
    assert!(!next.advances(&prior));
    next.routing = prior.routing.clone();
    next.consumed.insert("x".into(), cursor(8));
    assert!(!next.advances(&prior));
    next.consumed.insert("x".into(), cursor(9));
    next.emitted.get_mut("B").unwrap().digest = "different".into();
    assert!(!next.advances(&prior));
    next.emitted.remove("B");
    assert!(!next.matches(&op, 7));
    next.emitted = prior.emitted.clone();
    next.executable = "new-code".into();
    assert!(!next.matches(&op, 7));
    assert!(!next.advances(&prior));
}

#[test]
fn aligned_port_offsets_must_prove_the_same_parent_ranges() {
    let aligned = operation(["0", "1"], OutputDelivery::Iterator);
    let mut r = receipt(&aligned);
    r.ports.get_mut("1").unwrap().offsets = "other-parents".into();
    assert!(!r.matches(&aligned, 2));
    assert!(r.matches(&operation(["0", "1"], OutputDelivery::Independent), 2));
}

#[test]
fn blob_proofs_bind_only_the_correct_nonempty_port() {
    let mut op = operation(["0", "1"], OutputDelivery::Independent);
    op.outputs.get_mut("1").unwrap()[0].ty =
        TypeSpec::List(Box::new(TypeSpec::Nullable(Box::new(TypeSpec::Blob))));
    let mut r = receipt(&op);
    assert!(r.matches(&op, 2));
    r.ports.get_mut("1").unwrap().rows = 1;
    assert!(!r.matches(&op, 2), "accepted missing nested blob root");
    r.ports.get_mut("0").unwrap().blobs = Some("wrong".into());
    assert!(!r.matches(&op, 2));
    r.ports.get_mut("1").unwrap().blobs = Some("links".into());
    assert!(!r.matches(&op, 2), "accepted extraneous blob root");
    r.ports.get_mut("0").unwrap().blobs = None;
    assert!(r.matches(&op, 2));
}

#[test]
fn bucket_units_require_a_nonempty_grouping_definition() {
    let mut op = operation(["0", "1"], OutputDelivery::Single);
    let valid = UnitRef::Bucket("all".into());
    let rank = |count| InvocationScope::Ranks { count, assignment: tl_graph::RankAssignment::RoundRobinV1 };
    for (scope, accepted) in [
        (InvocationScope::Window { keys: 0, count: 2 }, true),
        (InvocationScope::Window { keys: 1, count: 0 }, false),
        (InvocationScope::Keyed { keys: 0 }, false),
        (InvocationScope::Keyed { keys: 1 }, true),
        (rank(0), false),
        (rank(5), true),
    ] {
        let OpKind::Compute { call, .. } = &mut op.kind else { panic!() };
        call.scope = scope;
        assert_eq!(valid.matches(&op), accepted, "{scope:?}");
        assert!(!UnitRef::Global.matches(&op));
    }
}

#[test]
fn feedback_closes_an_allowed_number_of_iterations() {
    let mut op = operation(["0", "1"], OutputDelivery::Independent);
    let mut receipt = receipt(&op);
    receipt.unit = UnitRef::Chunk("feedback".into());
    // Exported row counts are independent of iteration count.
    receipt.ports.get_mut("1").unwrap().rows = 12;
    // Without a body, an unbounded loop would describe its stop decision.
    let mut body = tl_graph::DesiredGraph::default();
    body.nodes.insert(op.id.clone(), op.clone());
    let overflow = u64::from(u32::MAX) + 1;
    for (max_iters, conditional, accepted) in [
        (Some(8), false, vec![8]),
        (Some(8), true, vec![1, 7, 8]),
        (None, true, vec![1, 7, 8, 9, overflow - 1]),
        (None, false, vec![]),
        (Some(0), true, vec![]),
    ] {
        op.kind = OpKind::Loop {
            body: Box::new(body.clone()),
            bindings: Default::default(),
            max_iters,
            stop_cond: conditional.then(|| "stop".into()),
        };
        for n in [8, 7, 1, 0, 9, overflow - 1, overflow] {
            receipt.coverage.scopes = n;
            receipt.coverage.completed = n;
            assert_eq!(
                receipt.matches(&op, 2),
                accepted.contains(&n),
                "max_iters={max_iters:?} conditional={conditional} scopes={n}"
            );
        }
    }
}

#[test]
fn units_remain_distinct_across_shapes() {
    use serde_json::{from_value, json, to_value};
    let units = [UnitRef::Chunk("x".into()), UnitRef::Bucket("x".into()), UnitRef::Global];
    let encoded = to_value(&units).unwrap();
    assert_eq!(encoded, json!([{"Chunk":"x"}, {"Bucket":"x"}, "Global"]));
    assert_eq!(from_value::<Vec<UnitRef>>(encoded).unwrap(), units);
}
