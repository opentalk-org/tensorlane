mod support;

use support::Base;
use tl_core::{Error, Map, Result};
use tl_graph::{
    ComputeShape, Field, InputRef, InputSpec, LineageId, NodeId, OpKind, OpNode, PersistMode, Runtime,
    SqlSpec, TargetPort, TypeSpec,
};
use tl_plan::{CacheRule, Plan, PlanRequest, derive_keys, finalize_plan};
use tl_plan::{InputSnapshots, NodePlanState, ProbeResult, Reason, Recovery, ResolvedNode, ResolvedTable};
use tl_types::{MaskSpec, TableChanges, TableHandle, WorkIndex, WorkKind, WorkVolume};
#[path = "support/pinned.rs"]
mod pinned;
#[path = "support/sealed.rs"]
mod sealed;
use pinned::pinned;

fn op(label: &str, kind: OpKind) -> OpNode {
    OpNode {
        id: NodeId::default(),
        kind,
        op_hash: label.into(),
        inputs: Map::new(),
        actors: vec![],
        hints: Map::new(),
        persist: PersistMode::Stored,
        outputs: Map::from([("".into(), vec![Field::new("x", TypeSpec::Int)])]),
    }
}

fn target(id: &NodeId) -> TargetPort {
    TargetPort { node: id.clone(), port: None }
}

fn step(req: &mut PlanRequest, name: &str, parent: &NodeId) -> NodeId {
    let kind =
        OpKind::Compute { shape: ComputeShape::Map1To1, runtime: Runtime::Python, call: Box::default() };
    let mut node = op(name, kind);
    let row = InputRef { node: parent.clone(), ..Default::default() };
    node.inputs.insert("pos:0".into(), row.at(0));
    node.inputs.insert("row".into(), row);
    let id = req.graph.insert(node).unwrap();
    req.targets = vec![target(&id)];
    id
}

fn plan(req: &PlanRequest, base: &Base, probe: &ProbeResult, inputs: &InputSnapshots) -> Result<Plan> {
    let (keys, spec) = derive_keys(req, &base.into())?;
    let probe = ProbeResult { binding: spec.binding, ..probe.clone() };
    finalize_plan(keys, &probe, inputs, &Default::default())
}

fn root(hash: &str, rows: u64) -> TableHandle {
    TableHandle { domain: hash.into(), content: hash.into(), rows, blocks: 1, ..Default::default() }
}
fn append(old: &str, new: &str, rows: u64) -> TableChanges {
    TableChanges {
        columns: Default::default(),
        previous: old.into(),
        current: new.into(),
        selection: WorkIndex { root: "tail".into(), generation: 2, rows, units: 1 },
    }
}
fn completed(node: &mut ResolvedNode) {
    node.execution = Some("ready".into());
}

#[test]
fn append_propagates_through_two_cached_maps() -> Result<()> {
    let mut req = PlanRequest::default();
    let source = req.graph.insert(op("input", OpKind::Input(InputSpec::Editable)))?;
    let first = step(&mut req, "step1", &source);
    let second = step(&mut req, "step2", &first);
    let mut inputs = Map::from([(source.clone(), root("old", 2))]);
    let mut base = Base::default();
    let facts = ProbeResult::default();
    base.nodes = plan(&req, &base, &facts, &inputs)?.resolved().nodes.clone();
    for id in [&first, &second] {
        let node = base.nodes.get_mut(id).unwrap();
        completed(node);
    }
    inputs.insert(source.clone(), TableHandle { blocks: 2, ..root("full", 7) });
    let (_, spec) = derive_keys(&req, &(&base).into())?;
    let mut facts = sealed::seal(&spec, &base.nodes, 0);
    facts.appends.insert(source, append("old", "full", 5));
    let p = plan(&req, &base, &facts, &inputs)?;
    for id in [first, second] {
        let stage = p.stages().iter().find(|s| s.node_id == id).unwrap();
        assert!(matches!(stage.volume, WorkVolume::Exact { chunks: 1, rows_upper_bound: 5 }));
        assert!(matches!(&stage.mask,MaskSpec::Pages(index) if index.root=="tail"));
        assert_eq!(p.reuse()[&id].execution, "ready");
        assert_eq!(p.reuse()[&id].ports[""].rows, 2);
    }
    Ok(())
}

#[test]
fn union_and_sql_count_each_driving_slot_once_in_numeric_order() -> Result<()> {
    for union in [true, false] {
        let mut req = PlanRequest::default();
        let kind = if union {
            OpKind::Union
        } else {
            OpKind::Sql(SqlSpec {
                provenance: Default::default(),
                volatile: false,
                system_inputs: Default::default(),
                query: (0..12)
                    .map(|i| format!(r#"SELECT x FROM "$in{i}""#))
                    .collect::<Vec<_>>()
                    .join(" UNION ALL "),
                incremental: false,
                mask: false,
                computed_filter: false,
                aligned: false,
                columns: vec![],
            })
        };
        let mut node = op("combine", kind);
        let mut inputs = InputSnapshots::new();
        for i in 0..12 {
            let hash = format!("source{i}");
            let id = req.graph.insert(op(&hash, OpKind::Input(InputSpec::Editable)))?;
            inputs.insert(id.clone(), root(&hash, i + 1));
            let row = InputRef { node: id, ..Default::default() };
            let slot = if union { i.to_string() } else { format!("$in{i}") };
            node.inputs.insert(format!("{slot}.0"), row.at(0));
            node.inputs.insert(slot, row);
        }
        let id = req.graph.insert(node)?;
        req.targets.push(target(&id));
        let p = plan(&req, &Base::default(), &ProbeResult::default(), &inputs)?;
        let stage = p.stages().last().unwrap();
        assert!(matches!(stage.volume, WorkVolume::Exact { chunks: 12, rows_upper_bound: 78 }));
        let WorkKind::Blocks(chunks) = &stage.work else { panic!() };
        for (i, c) in chunks.iter().enumerate() {
            assert_eq!(c, &format!("source{i}"));
        }
    }
    Ok(())
}

fn version(req: &mut PlanRequest) -> NodeId {
    let source = target(&LineageId("upstream".into()));
    let hash = source.version_hash("stable");
    let kind = OpKind::Input(InputSpec::Version { source, reference: "stable".into() });
    req.graph.insert(op(&hash, kind)).unwrap()
}

#[test]
fn changed_selection_on_the_same_historical_chunk_must_execute() -> Result<()> {
    let mut req = PlanRequest::default();
    let id = version(&mut req);
    let map = step(&mut req, "step", &id);
    let mut base = Base::default();
    for selection in [1, 2] {
        let ordered = format!("same-chunk-mask-{selection}");
        let mut probe = ProbeResult::default();
        let data = (req.graph.nodes[&id].outputs[""].clone(), root(&ordered, 3));
        probe.versions.insert(id.clone(), pinned("commit", Map::from([(String::new(), data)])));
        let p = plan(&req, &base, &probe, &Map::new())?;
        let WorkKind::Blocks(chunks) = &p.stages()[0].work else { panic!() };
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0], ordered);
        base.nodes = p.resolved().nodes.clone();
        completed(base.nodes.get_mut(&map).unwrap());
    }
    Ok(())
}

#[test]
fn historical_aliases_reject_explicit_cache_mutations() {
    let mut req = PlanRequest::default();
    let id = version(&mut req);
    req.targets = vec![target(&id)];
    for rule in [CacheRule::Refresh(id.clone(), None), CacheRule::Unrefresh(id, None)] {
        req.cache = vec![rule];
        assert!(derive_keys(&req, &(&Base::default()).into()).is_err());
    }
}

#[test]
fn evicted_receipts_and_checkpoints_are_never_reused() -> Result<()> {
    let mut req = PlanRequest::default();
    let source = req.graph.insert(op("input", OpKind::Input(InputSpec::Editable)))?;
    let id = step(&mut req, "step", &source);
    let mut base = Base::default();
    let inputs = Map::from([(source, root("old", 3))]);
    base.nodes = plan(&req, &base, &ProbeResult::default(), &inputs)?.resolved().nodes.clone();
    let node = base.nodes.get_mut(&id).unwrap();
    completed(node);
    let saved = Recovery {
        lineage: id.clone(),
        executable: "step".into(),
        dependencies: node.snapshot_hash.clone(),
        execution: "old-progress".into(),
        remaining: WorkIndex { root: "cursors".into(), units: 1, rows: 1, generation: 2 },
        checked_epoch: 1,
    };
    let mut facts = ProbeResult { epoch: 1, ..Default::default() };
    facts.recovered.insert(id.clone(), saved);
    let p = plan(&req, &base, &facts, &inputs)?;
    assert_eq!(p.resolved().nodes[&id].execution.as_deref(), Some("old-progress"));
    facts.epoch = 2;
    assert!(plan(&req, &base, &facts, &inputs).is_err());
    facts.recovered.clear();
    let p = plan(&req, &base, &facts, &inputs)?;
    assert!(p.stages().iter().all(|s| matches!(s.mask, MaskSpec::None)));
    assert!(p.resolved().nodes[&id].execution.is_none());
    Ok(())
}

#[test]
fn unlocated_failure_cannot_disappear_behind_a_completed_chunk() -> Result<()> {
    let mut req = PlanRequest::default();
    let source = req.graph.insert(op("source", OpKind::Input(InputSpec::Editable)))?;
    let id = step(&mut req, "step", &source);
    let inputs = Map::from([(source, root("old", 3))]);
    let mut base = Base::default();
    let probe = ProbeResult::default();
    base.nodes = plan(&req, &base, &probe, &inputs)?.resolved().nodes.clone();
    let node = base.nodes.get_mut(&id).unwrap();
    completed(node);
    node.state = NodePlanState::Partial(vec![Reason::PriorFailures]);
    let p = plan(&req, &base, &probe, &inputs)?;
    assert!(matches!(p.stages()[0].volume, WorkVolume::Exact { chunks: 1, .. }));
    Ok(())
}

#[test]
fn a_recovered_record_cannot_claim_a_different_lineage() -> Result<()> {
    let mut req = PlanRequest::default();
    let source = req.graph.insert(op("root", OpKind::Input(InputSpec::Editable)))?;
    req.targets.push(target(&source));
    let mut probe = ProbeResult::default();
    probe.sources.insert(source.clone(), root("old", 1));
    probe.recovered.insert(
        source,
        Recovery {
            lineage: LineageId("other".into()),
            executable: "root".into(),
            dependencies: "old".into(),
            execution: "prior".into(),
            checked_epoch: 0,
            remaining: WorkIndex { root: "mask".into(), units: 1, rows: 1, generation: 1 },
        },
    );
    assert!(matches!(plan(&req, &Base::default(), &probe, &Map::new()), Err(Error::Planning(_))));
    Ok(())
}

#[test]
fn wildcard_clear_leaves_read_only_snapshots_intact() -> Result<()> {
    use tl_plan::BaseSnapshot;
    let mut req = PlanRequest::default();
    let history = version(&mut req);
    let imported = req.graph.insert(op("dependency", OpKind::Input(InputSpec::Editable)))?;
    req.targets = vec![target(&history), target(&imported)];
    let schema = req.graph.nodes[&history].outputs[""].clone();
    let overlay = root("with-overlay", 2);
    let table = ResolvedTable { ready: None, root: Some(overlay.clone()), schema: schema.clone() };
    let mut data = ResolvedNode {
        snapshot_hash: "source".into(),
        execution: Some("execution-commit".into()),
        overrides: true,
        ..Default::default()
    };
    data.tables.insert("".into(), table);
    let mut probe = ProbeResult::default();
    let mut version = pinned("commit", Map::from([("".into(), (schema, overlay.clone()))]));
    version.proof.overrides = true;
    probe.certificates.insert(imported.clone(), version.proof.clone());
    probe.versions.insert(history.clone(), version);
    data.origin =
        Some(tl_plan::ImportOrigin { store: tl_run::StoreId("upstream".into()), commit: "commit".into() });
    let imports = Map::from([(imported.clone(), data)]);
    let base = Base::default();
    let base = BaseSnapshot { imports: Some(&imports), ..(&base).into() };
    req.cache = vec![CacheRule::UnrefreshAll];
    let (keys, spec) = derive_keys(&req, &base)?;
    assert!(spec.units.contains_key(&imported));
    probe.binding = spec.binding;
    let result = finalize_plan(keys, &probe, &Map::new(), &Default::default())?;
    assert!(result.stages().is_empty());
    for id in [&history, &imported] {
        assert!(result.resolved().nodes[id].overrides);
        assert_eq!(result.resolved().nodes[id].tables[""].root.as_ref(), Some(&overlay));
    }
    req.cache = vec![CacheRule::Refresh(imported, None)];
    assert!(derive_keys(&req, &base).is_err());
    Ok(())
}

#[test]
fn an_append_cannot_hide_a_replacement_since_the_last_map_run() -> Result<()> {
    let mut req = PlanRequest::default();
    let source = req.graph.insert(op("source", OpKind::Input(InputSpec::Editable)))?;
    let id = step(&mut req, "step", &source);
    let mut inputs = Map::from([(source.clone(), root("old", 3))]);
    let mut base = Base::default();
    let probe = ProbeResult::default();
    base.nodes = plan(&req, &base, &probe, &inputs)?.resolved().nodes.clone();
    completed(base.nodes.get_mut(&id).unwrap());

    // A separate run only updated the root. The consumer still has a receipt
    // for the original selection of the same physical chunk.
    inputs.insert(source.clone(), TableHandle { domain: "selection".into(), ..root("masked", 3) });
    let mut root_request = req.clone();
    root_request.targets = vec![target(&source)];
    base.nodes.extend(plan(&root_request, &base, &probe, &inputs)?.resolved().nodes.clone());
    inputs.insert(source.clone(), TableHandle { blocks: 2, ..root("full", 4) });
    let (_, spec) = derive_keys(&req, &(&base).into())?;
    let mut probe = sealed::seal(&spec, &base.nodes, 0);
    probe.appends.insert(source, append("masked", "full", 1));
    let p = plan(&req, &base, &probe, &inputs)?;
    let stage = p.stages().iter().find(|s| s.node_id == id).unwrap();
    assert!(matches!(stage.volume, WorkVolume::Exact { chunks: 2, .. }));
    Ok(())
}

#[test]
fn a_cached_source_can_supply_append_work_but_expansion_breaks_alignment() -> Result<()> {
    let mut req = PlanRequest::default();
    let input = req.graph.insert(op("input", OpKind::Input(InputSpec::Editable)))?;
    let expand = step(&mut req, "split", &input);
    let OpKind::Compute { shape, call, .. } = &mut req.graph.nodes.get_mut(&expand).unwrap().kind else {
        unreachable!()
    };
    *shape = ComputeShape::Expand1ToN;
    call.output = tl_graph::OutputDelivery::Iterator;
    let out = step(&mut req, "next", &expand);
    let inputs = Map::from([(input.clone(), root("old", 2))]);
    let mut base = Base::default();
    base.nodes = plan(&req, &base, &ProbeResult::default(), &inputs)?.resolved().nodes.clone();
    let (_, spec) = derive_keys(&req, &(&base).into())?;
    let mut facts = sealed::seal(&spec, &base.nodes, 0);
    let current = root("appended", 5);
    let input_seal = facts.certificates.get_mut(&input).unwrap();
    input_seal.dependencies.clone_from(&current.content);
    input_seal.ports.insert(String::new(), current.clone());
    input_seal.coverage.scopes = 5;
    input_seal.coverage.completed = 5;
    facts.sources.insert(input.clone(), current);
    facts.appends.insert(input, append("old", "appended", 3));
    let p = plan(&req, &base, &facts, &Map::new())?;
    assert_eq!(p.stages().len(), 2);
    assert_eq!(p.stages()[0].node_id, expand);
    assert!(matches!(&p.stages()[0].mask,MaskSpec::Pages(index) if index.rows==3));
    assert_eq!(p.stages()[1].node_id, out);
    assert!(matches!(&p.stages()[1].volume, WorkVolume::Dynamic { .. }));
    assert!(matches!(&p.stages()[1].mask, MaskSpec::None));
    assert!(!p.reuse().contains_key(&out));
    Ok(())
}

#[test]
fn a_filter_receives_an_appended_input_tail_as_a_page_selection() -> Result<()> {
    let mut req = PlanRequest::default();
    let source = req.graph.insert(op("input", OpKind::Input(InputSpec::Editable)))?;
    let mut node = op(
        "filter",
        OpKind::Sql(SqlSpec {
            provenance: Default::default(),
            query: r#"SELECT x FROM "$in0" WHERE x > 0"#.into(),
            incremental: true,
            volatile: false,
            mask: false,
            computed_filter: true,
            aligned: false,
            columns: vec![vec!["x".into()]],
            system_inputs: Default::default(),
        }),
    );
    node.inputs.insert("$in0".into(), InputRef { node: source.clone(), ..Default::default() });
    let filter = req.graph.insert(node)?;
    req.targets = vec![target(&filter)];
    assert_eq!(req.graph.nodes[&filter].selection_slot(), Some("$in0"));
    let mut inputs = Map::from([(source.clone(), root("old", 2))]);
    let mut base = Base::default();
    base.nodes = plan(&req, &base, &ProbeResult::default(), &inputs)?.resolved().nodes.clone();
    completed(base.nodes.get_mut(&filter).unwrap());
    inputs.insert(source.clone(), TableHandle { blocks: 2, ..root("full", 7) });
    let (_, spec) = derive_keys(&req, &(&base).into())?;
    let mut facts = sealed::seal(&spec, &base.nodes, 0);
    facts.appends.insert(source, append("old", "full", 5));
    let p = plan(&req, &base, &facts, &inputs)?;
    let stage = p.stages().iter().find(|s| s.node_id == filter).unwrap();
    assert!(matches!(&stage.mask, MaskSpec::Pages(index) if index.rows == 5), "{:?}", stage.mask);
    Ok(())
}
