use tl_core::*;
#[test]
fn lineage_is_framed_and_slot_tagged() {
    assert_ne!(digest("a", ["bc", ""]), digest("a", ["b", "c"]));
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
fn manifests_round_trip_with_compound_keys() {
    let mut m = CommitManifest::default();
    m.nodes
        .entry(LineageId("x".into()))
        .or_default()
        .ready
        .insert((Some("A".into()), UnitKey::Chunk("y".into())), ArtifactId("z".into()));
    let bytes = serde_json::to_vec(&m).unwrap();
    let decoded: CommitManifest = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
}
#[test]
fn rejects_host_and_parent_paths() {
    for p in ["../bad", "a/../b", "./b", "/etc/shadow", "a//b", "C:\\bad", ".git/index"] {
        assert!(repo_path(p).is_err());
    }
    assert!(repo_path("@dep/a.py").is_ok());
}

#[test]
fn duplicate_units_are_not_silently_overwritten() {
    let mut value = serde_json::to_value(ResolvedNode::default()).unwrap();
    value["ready"] = serde_json::json!([[[null, "Global"], "first"], [[null, "Global"], "second"]]);
    let err = serde_json::from_value::<ResolvedNode>(value).unwrap_err();
    assert!(err.to_string().contains("duplicate"));
}

#[test]
fn adapter_diagnostics_publish_only_safe_context() {
    for detail in [
        "read /home/me/private",
        r"open C:\Users\me\private",
        "invalid value\nprivate",
        "file:///tmp/private",
    ] {
        let error = Error::PermissionDenied(detail.into()).context("jobs/main.tlane:score");
        let text = error.to_string();
        let data = serde_json::to_value(&error).unwrap();
        assert_eq!(data["PermissionDenied"], text);
        assert!(text.contains("jobs/main.tlane:score"));
        assert!(!text.contains("private"));
    }
    assert_eq!(Error::PlanStale.context("input"), Error::PlanStale);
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
