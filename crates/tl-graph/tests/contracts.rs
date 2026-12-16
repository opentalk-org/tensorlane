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
