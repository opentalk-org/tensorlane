mod support;
use support::Base;
use tl_core::{Error, Hash, Map, Result};
use tl_graph::{
    ComputeShape, Field, InputRef, InputSpec, LineageId, NodeId, OpKind, OpNode, PersistMode, Runtime,
    SqlSpec, TargetPort, TypeSpec, lineage,
};
use tl_plan::{BaseSnapshot, Pricing, ProbeResult};
use tl_plan::{PlanRequest, derive_keys, finalize_plan};
use tl_types::TableHandle;
#[path = "support/pinned.rs"]
mod pinned;
use pinned::pinned;

fn node(kind: OpKind, op_hash: Hash) -> OpNode {
    OpNode {
        id: NodeId::default(),
        kind,
        inputs: Map::new(),
        actors: vec![],
        outputs: Map::from([("".into(), vec![Field::new("value", TypeSpec::Int)])]),
        op_hash,
        persist: PersistMode::Stored,
        hints: Map::new(),
    }
}
fn version(req: &mut PlanRequest, source: TargetPort) -> NodeId {
    let hash = source.version_hash("v1");
    let kind = OpKind::Input(InputSpec::Version { source, reference: "v1".into() });
    let id = req.graph.insert(node(kind, hash)).unwrap();
    req.targets.push(TargetPort { node: id.clone(), port: None });
    id
}
fn historical(port: &str, writer: &str) -> (tl_graph::Schema, TableHandle) {
    (
        vec![Field::new("value", TypeSpec::Int)],
        TableHandle {
            shape: Default::default(),
            content: tl_core::digest("projection", [port, writer]),
            row_ids: None,
            domain: "selection".into(),
            columns: vec![port.into()],
            rows: 1,
            blocks: 1,
        },
    )
}

#[test]
fn selected_ports_are_probed_and_projected_independently() -> Result<()> {
    let mut req = PlanRequest::default();
    let mut probe = ProbeResult::default();
    let prior = pinned("commit", ["0", "1"].map(|p| (p.to_string(), historical(p, "writer"))).into());
    let mut wanted = Map::new();
    for p in ["0", "1"] {
        let src = TargetPort { node: LineageId("loop".into()), port: Some(p.into()) };
        let id = version(&mut req, src.clone());
        probe.versions.insert(id.clone(), prior.clone());
        wanted.insert(id, (src, "v1".to_string()));
    }
    let base = Base::default();
    let (keys, spec) = derive_keys(&req, &BaseSnapshot::from(&base))?;
    assert_eq!(spec.versions.len(), 2);
    assert_eq!(spec.versions, wanted);
    probe.binding = spec.binding;
    let plan = finalize_plan(keys, &probe, &Map::new(), &Pricing::default())?;
    assert!(plan.stages().is_empty());
    for (id, (src, _)) in wanted {
        let port = src.port.unwrap();
        let state = &plan.resolved().nodes[&id];
        assert_eq!(state.tables.len(), 1);
        assert_eq!(state.tables[""].root.as_ref(), Some(&prior.proof.ports[&port]));
        assert_eq!(state.execution.as_ref(), Some(&prior.proof.execution));
    }
    for version in probe.versions.values_mut() {
        version.proof.available.remove("1");
    }
    let run = |request| {
        let (keys, spec) = derive_keys(&request, &BaseSnapshot::from(&base))?;
        let probe = ProbeResult { binding: spec.binding, ..probe.clone() };
        finalize_plan(keys, &probe, &Map::new(), &Pricing::default())
    };
    assert!(matches!(run(req.clone()), Err(Error::VersionGone(_))));
    req.targets.pop();
    assert!(run(req.clone())?.stages().is_empty());
    let id = &req.targets[0].node;
    probe.versions.get_mut(id).unwrap().proof.ports.get_mut("1").unwrap().domain.clear();
    let (keys, spec) = derive_keys(&req, &BaseSnapshot::from(&base))?;
    probe.binding = spec.binding;
    assert!(matches!(
        finalize_plan(keys, &probe, &Map::new(), &Pricing::default()),
        Err(Error::VersionGone(_))
    ));
    Ok(())
}

#[test]
fn changed_writer_invalidates_sql_even_with_identical_bytes() -> Result<()> {
    let mut req = PlanRequest::default();
    let src = version(&mut req, TargetPort { node: LineageId("union".into()), port: None });
    let mut sql = node(
        OpKind::Sql(SqlSpec {
            provenance: Default::default(),
            volatile: false,
            system_inputs: ["t".to_string()].into(),
            query: "SELECT _source FROM t".into(),
            columns: vec![vec![]],
            incremental: true,
            computed_filter: false,
            mask: false,
            aligned: false,
        }),
        "sql".into(),
    );
    sql.inputs.insert("t".into(), InputRef { node: src.clone(), ..Default::default() });
    let view = req.graph.insert(sql)?;
    req.targets = vec![TargetPort { node: view.clone(), port: None }];
    let mut base = Base::default();
    for (commit, writer, stages) in [("c1", "a", 1), ("c2", "a", 0), ("c3", "b", 1), ("c4", "b", 0)] {
        let (keys, spec) = derive_keys(&req, &BaseSnapshot::from(&base))?;
        let mut probe = sealed::seal(&spec, &base.nodes, 0);
        let prior = pinned(commit, Map::from([("".into(), historical("same", writer))]));
        probe.versions.insert(src.clone(), prior);
        let p = finalize_plan(keys, &probe, &Map::new(), &Pricing::default())?;
        assert_eq!(p.stages().len(), stages);
        assert!(p.stages().iter().all(|s| s.node_id == view));
        base.nodes = p.resolved().nodes.clone();
    }
    Ok(())
}

#[test]
fn keep_projects_the_same_historical_port_after_rekeying() -> Result<()> {
    let mut req = PlanRequest::default();
    let mut producer = node(
        OpKind::Compute { shape: ComputeShape::ManyToMany, runtime: Runtime::Python, call: Box::default() },
        "current".into(),
    );
    let schema = producer.outputs.remove("").unwrap();
    producer.outputs = Map::from([("left".into(), schema.clone()), ("right".into(), schema)]);
    let id = req.graph.insert(producer)?;
    let source = TargetPort { node: id, port: Some("right".into()) };
    version(&mut req, source);
    let mut base = Base::default();
    base.keep_map.insert("current".into(), "prior".into());
    let (_, spec) = derive_keys(&req, &BaseSnapshot::from(&base))?;
    let port = TargetPort { node: lineage("prior", &Map::new()), port: Some("right".into()) };
    let historical = lineage(&port.version_hash("v1"), &Map::new());
    assert_eq!(spec.versions, Map::from([(historical, (port, "v1".into()))]));
    Ok(())
}

#[path = "support/sealed.rs"]
mod sealed;
// Version projections may widen a stored source after a type edit.
#[test]
fn historical_widening_cannot_replay_an_integer_probe() -> Result<()> {
    let source = TargetPort { node: LineageId("flow.tlane:editable".into()), port: None };
    let mut before = PlanRequest::default();
    let id = version(&mut before, source);
    let mut renamed = before.clone();
    renamed.graph.nodes.get_mut(&id).unwrap().outputs.get_mut("").unwrap()[0].name = "shown".into();
    let mut after = before.clone();
    after.graph.nodes.get_mut(&id).unwrap().outputs.get_mut("").unwrap()[0].ty = TypeSpec::Float;
    let owner = Base::default();
    let base = (&owner).into();
    let (keys, spec) = derive_keys(&before, &base)?;
    let (renamed_keys, names) = derive_keys(&renamed, &base)?;
    let (new_keys, current) = derive_keys(&after, &base)?;
    assert_eq!(spec.binding, names.binding, "display rename changed version binding");
    assert_eq!(spec.versions, current.versions, "a type edit changed the underlying historical source");
    let values = Map::from([("".into(), historical("projection", "source"))]);
    let facts = ProbeResult {
        binding: spec.binding,
        versions: Map::from([(id.clone(), pinned("commit", values))]),
        ..Default::default()
    };
    let finish = |keys, facts| finalize_plan(keys, facts, &Map::new(), &Pricing::default());
    let original = finish(keys, &facts)?;
    let display = finish(renamed_keys, &facts)?;
    assert_eq!(original.plan_hash(), display.plan_hash());
    assert!(original.stages().is_empty());
    let fresh = ProbeResult { binding: current.binding, ..facts.clone() };
    let widened = finish(new_keys, &fresh)?;
    assert!(widened.stages().is_empty());
    assert_eq!(widened.resolved().nodes[&id].tables[""].schema[0].ty, TypeSpec::Float);
    let (again, _) = derive_keys(&after, &base)?;
    assert!(matches!(finish(again, &facts), Err(Error::PlanStale)), "historical schema replay succeeded");
    assert_ne!(original.plan_hash(), widened.plan_hash());
    Ok(())
}

#[test]
fn archived_ports_are_bound_before_the_probe_and_fenced_by_commit() -> Result<()> {
    use tl_graph::SourceMap;
    let mut request = PlanRequest::default();
    let source = TargetPort { node: LineageId("current".into()), port: None };
    let slot = version(&mut request, source);
    let archived = TargetPort { node: LineageId("old".into()), port: None };
    let id = lineage(&archived.version_hash("v1"), &Map::new());
    let bound = |commit: &str| {
        request
            .clone()
            .bind_versions(
                SourceMap::default(),
                Map::from([(slot.clone(), (archived.clone(), commit.into()))]),
            )
            .map(|bound| PlanRequest {
                graph: bound.graph,
                targets: vec![TargetPort { node: id.clone(), port: None }],
                ..Default::default()
            })
    };
    let old = bound("old-commit")?;
    let new = bound("new-commit")?;
    let owner = Base::default();
    let base = (&owner).into();
    let (_, first) = derive_keys(&old, &base)?;
    let (keys, spec) = derive_keys(&new, &base)?;
    assert_ne!(first.binding, spec.binding, "commits shared the same probe");
    assert_eq!(spec.versions[&id], (archived.clone(), "new-commit".into()));
    let response = |commit: &str| ProbeResult {
        binding: spec.binding.clone(),
        versions: Map::from([(
            id.clone(),
            pinned(commit, Map::from([("".into(), historical("projection", "source"))])),
        )]),
        ..Default::default()
    };
    let finish = |k, commit: &str| finalize_plan(k, &response(commit), &Map::new(), &Pricing::default());
    assert!(
        matches!(finish(keys, "old-commit"), Err(Error::PlanStale)),
        "accepted an archived proof for another commit"
    );
    let (keys, _) = derive_keys(&new, &base)?;
    let plan = finish(keys, "new-commit")?;
    assert!(plan.stages().is_empty());
    assert_eq!(plan.resolved().nodes[&id].tables[""].root, Some(historical("projection", "source").1));
    Ok(())
}

#[test]
fn proposal_slots_cannot_reach_the_store_or_probe() -> Result<()> {
    let source = TargetPort { node: LineageId("current".into()), port: None };
    let kind = OpKind::Input(InputSpec::Version { source, reference: "v1".into() });
    let mut request = PlanRequest::default();
    let slot = request.graph.insert(node(kind, "unresolved occurrence".into()))?;
    request.targets.push(TargetPort { node: slot.clone(), port: None });
    let owner = Base::default();
    let base = (&owner).into();
    assert_eq!(request.selected_versions()?.references["v1"][0].0, slot);
    assert!(
        matches!(request.clone().bind_versions(Default::default(), Map::new()), Err(Error::PlanStale)),
        "dropped an unresolved reference"
    );
    assert!(matches!(request.base_nodes(), Err(Error::PlanStale)), "slot sent to the store");
    assert!(matches!(derive_keys(&request, &base), Err(Error::PlanStale)), "slot sent to probe");
    Ok(())
}

#[test]
fn an_unselected_alias_cannot_install_an_archived_binding() -> Result<()> {
    let source = TargetPort { node: LineageId("current".into()), port: None };
    let mut request = PlanRequest::default();
    let mut pins = Map::new();
    for label in ["first", "other"] {
        let version = OpKind::Input(InputSpec::Version { source: source.clone(), reference: "v1".into() });
        let slot = request.graph.insert(node(version, label.into()))?;
        if label == "first" {
            request.targets.push(TargetPort { node: slot.clone(), port: None });
        }
        let archived = TargetPort { node: LineageId(label.into()), port: None };
        pins.insert(slot, (archived, "commit".into()));
    }
    assert_eq!(request.selected_versions()?.references["v1"].len(), 1);
    assert!(
        matches!(request.bind_versions(Default::default(), pins), Err(Error::PlanStale)),
        "unselected alias installed a binding"
    );
    Ok(())
}

// Two occurrences may alias today even though the archive chose another producer.
fn proposal() -> Result<tl_graph::Compilation> {
    use tl_graph::{DesiredGraph, PortRef, SourceMap};
    let mut graph = DesiredGraph::default();
    let mut names = SourceMap::default();
    let compute = |shape| OpKind::Compute { shape, runtime: Runtime::Python, call: Box::default() };
    let current = graph.insert(node(compute(ComputeShape::Source), "current".into()))?;
    let source = TargetPort { node: current, port: None };
    let slot = graph.insert(node(
        OpKind::Input(InputSpec::Version { source, reference: "v1".into() }),
        tl_core::digest("unbound-version", ["0"]),
    ))?;
    names.historical.entry(slot.clone()).or_default().insert("main.tlane:data".into());
    let mut consumer = node(compute(ComputeShape::Map1To1), "score".into());
    consumer.inputs.insert("row".into(), InputRef { node: slot.clone(), ..Default::default() });
    for (name, id) in [("before", slot), ("out", graph.insert(consumer)?)] {
        let row = InputRef { node: id, ..Default::default() };
        names.tables.insert(format!("main.tlane:{name}"), PortRef { row, ..Default::default() });
    }
    Ok(tl_graph::Compilation { graph, names })
}

#[test]
fn historical_rekey_requires_restored_occurrences() -> Result<()> {
    let owner = Base::default();
    let base = (&owner).into();
    let mut raw = proposal()?;
    let original = raw.names.tables["main.tlane:before"].row.clone();
    assert!(matches!(tl_plan::resolve_historical(&base, &raw.graph, &mut raw.names), Err(Error::PlanStale)));
    assert_eq!(raw.names.tables["main.tlane:before"].row, original);
    let archived = TargetPort { node: LineageId("different".into()), port: None };
    let expected = lineage(&archived.version_hash("v1"), &Map::new());
    let mut saved = tl_plan::restore_versions(raw, &Map::from([(0, (archived, "commit".into()))]))?;
    tl_plan::resolve_historical(&base, &saved.graph, &mut saved.names)?;
    assert_eq!(saved.names.tables["main.tlane:before"].row.node, expected);
    Ok(())
}

#[test]
fn keep_cannot_turn_a_proposal_slot_into_a_stored_key() -> Result<()> {
    let mut owner = Base::default();
    owner.keep_map.insert("current".into(), "prior".into());
    let base = (&owner).into();
    let request = PlanRequest::bind(proposal()?, &["main.tlane:out".into()], "main".into(), None, None)?;
    assert!(matches!(request.additional_nodes(&base), Err(Error::PlanStale)));
    assert!(matches!(derive_keys(&request, &base), Err(Error::PlanStale)));
    Ok(())
}

#[test]
fn keep_requires_restored_consumers_even_without_prior_aliases() -> Result<()> {
    let owner = Base::default();
    let base = (&owner).into();
    let current = proposal()?;
    let bind = |prior: &tl_graph::Compilation| {
        PlanRequest::bind(
            current.clone(),
            &["main.tlane:out".into()],
            "main".into(),
            Some("KEEP main.tlane:out"),
            Some((prior, &base)),
        )
    };
    assert!(matches!(bind(&current), Err(Error::PlanStale)));
    let archived = TargetPort { node: LineageId("prior".into()), port: None };
    let prior = tl_plan::restore_versions(current.clone(), &Map::from([(0, (archived, "commit".into()))]))?;
    let request = bind(&prior)?;
    let [tl_plan::CacheRule::Keep { base: previous, .. }] = request.cache.as_slice() else { panic!() };
    assert_eq!(previous, &prior.names.tables["main.tlane:out"].row.node);
    assert_ne!(previous, &current.names.tables["main.tlane:out"].row.node);
    Ok(())
}
