use tl_core::{Error, Map, Result};
use tl_graph::{
    DesiredGraph, Field, InputRef, InputSpec, NodeId, OpKind, OpNode, PersistMode, TypeSpec, lineage,
    same_outputs,
};
#[test]
fn lineage_is_framed_and_slot_tagged() {
    let input = InputRef::default();
    let hash = |name: &str, i| lineage("op", &Map::from([(name.to_owned(), i)]));
    assert_ne!(hash("kw:a", input.clone()), hash("pos:0", input.clone()));
    assert_ne!(hash("pos:0", input.at(0)), hash("pos:0", input.at(1)));
    assert_ne!(
        hash("pos:0", input),
        hash("pos:0", InputRef { port: Some("A".into()), ..Default::default() })
    );
}
#[test]
fn projected_names_can_change_but_keys_and_port_structure_cannot() {
    let outputs = |port: &str, name: &str, key| {
        Map::from([(port.to_owned(), vec![Field { name: name.to_owned(), ty: TypeSpec::Int, key }])])
    };
    let first = outputs("0", "before", false);
    assert!(same_outputs(&first, &outputs("0", "after", false)));
    assert!(!same_outputs(&first, &outputs("1", "before", false)));
    assert!(!same_outputs(&first, &outputs("0", "before", true)));
    assert!(!same_outputs(&first, &Map::new()));
}

#[test]
fn rejected_duplicate_does_not_change_persistence() -> Result<()> {
    let mut graph = DesiredGraph::default();
    let mut node = OpNode {
        id: NodeId::default(),
        kind: OpKind::Input(InputSpec::Editable),
        inputs: Map::new(),
        actors: vec![],
        outputs: Map::from([("".into(), vec![Field::new("x", TypeSpec::Int)])]),
        op_hash: "source".into(),
        persist: PersistMode::Ephemeral,
        hints: Map::new(),
    };
    let id = graph.insert(node.clone())?;
    node.persist = PersistMode::Stored;
    node.outputs.get_mut("").unwrap()[0].ty = TypeSpec::Str;
    assert!(matches!(graph.insert(node), Err(Error::Schema(_))));
    assert_eq!(graph.nodes[&id].persist, PersistMode::Ephemeral);
    Ok(())
}

#[test]
fn live_partition_needs_one_declared_domain_and_one_driver() {
    use tl_graph::{Arg, CallSpec, ComputeShape, Delivery, InvocationScope, Projection, Runtime};

    let source = InputRef::default();
    let parents = std::slice::from_ref(&source.node);
    let read = |slot: &str, domain: &str| Arg::Input {
        domain: domain.into(),
        delivery: Delivery::List,
        value: Projection::Slot(slot.into()),
    };
    let mut op = OpNode {
        id: lineage("sum", &Map::new()),
        kind: OpKind::Compute {
            runtime: Runtime::Python,
            shape: ComputeShape::Reduce,
            call: Box::new(CallSpec {
                scope: InvocationScope::Window { keys: 0, count: 2 },
                args: Map::from([
                    ("pos:0".into(), read("pos:0", "group:0")),
                    ("pos:1".into(), read("pos:1", "group:0")),
                ]),
                ..Default::default()
            }),
        },
        inputs: Map::from([("pos:0".into(), source.at(0)), ("pos:1".into(), source.at(1))]),
        actors: vec![],
        outputs: Map::from([("".into(), vec![Field::new("x", TypeSpec::Int)])]),
        op_hash: "sum".into(),
        persist: PersistMode::Stored,
        hints: Map::new(),
    };
    assert!(!op.pulls_from(parents));
    op.inputs.insert("group:0".into(), source.clone());
    assert!(op.pulls_from(parents));
    let OpKind::Compute { call, .. } = &mut op.kind else { unreachable!() };
    call.args.insert("pos:1".into(), read("pos:1", "group:1"));
    op.inputs.insert("group:1".into(), source.clone());
    assert!(!op.pulls_from(parents));
}

#[test]
fn maps_of_every_output_shape_select_rows() {
    use tl_graph::{CallSpec, ComputeShape, InputOrder, InvocationScope, Runtime};

    let ports = |names: &[&str]| -> Map<String, Vec<Field>> {
        names.iter().map(|name| (name.to_string(), vec![Field::new("x", TypeSpec::Int)])).collect()
    };
    let map = |outputs| OpNode {
        id: NodeId::default(),
        kind: OpKind::Compute {
            runtime: Runtime::Python,
            shape: ComputeShape::Map1To1,
            call: Box::new(CallSpec {
                scope: InvocationScope::Row,
                order: InputOrder::Input,
                ..Default::default()
            }),
        },
        inputs: Map::from([("row".into(), InputRef::default())]),
        actors: vec![],
        outputs,
        op_hash: "split".into(),
        persist: PersistMode::Stored,
        hints: Map::new(),
    };
    // A routed union writes child offsets, so a selected splice can replay it.
    assert_eq!(map(ports(&["A", "B"])).selection_slot(), Some("row"));
    // A tuple patches the same page of its source in every port.
    assert_eq!(map(ports(&["0", "1"])).selection_slot(), Some("row"));
    assert_eq!(map(ports(&["0", "1"])).projection_slot(), None);
    // A single result patches a page of its source in place.
    assert_eq!(map(ports(&[""])).selection_slot(), Some("row"));
}
