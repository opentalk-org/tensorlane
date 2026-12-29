//! A metadata response belongs to one source schema even when lineage is stable.
//! Keep the type edit independent of field renames, the destination and file contents.
#[path = "support/sealed.rs"]
mod sealed;
mod support;
use support::Base;
use tl_core::{Error, Map, Result};
use tl_graph::{Field, InputSpec, NodeId, OpKind, OpNode, PersistMode, TargetPort, TypeSpec};
use tl_plan::ProbeResult;
use tl_plan::{PlanRequest, derive_keys, finalize_plan};
use tl_types::{CasToken, TableHandle};

/// The version of the only file that these requests read.
fn etags(etag: &str) -> Map<String, CasToken> {
    Map::from([("rows.jsonl".into(), CasToken { etag: etag.into(), provider_gen: None })])
}

fn request(source: InputSpec, name: &str, ty: TypeSpec, key: bool) -> PlanRequest {
    let mut req = PlanRequest::default();
    let mut field = Field::new(name, ty);
    field.key = key;
    // Editable roots identify the repository path and binding. A file input
    // identifies its format and URI. Neither one contains the field name.
    let identity = match &source {
        InputSpec::Editable => "entry.tlane:rows",
        InputSpec::External { .. } => "jsonl:rows.jsonl",
        _ => unreachable!(),
    };
    let id = req
        .graph
        .insert(OpNode {
            id: NodeId::default(),
            kind: OpKind::Input(source),
            inputs: Map::new(),
            actors: vec![],
            outputs: Map::from([(String::new(), vec![field])]),
            op_hash: identity.into(),
            persist: PersistMode::Stored,
            hints: Map::new(),
        })
        .unwrap();
    req.targets.push(TargetPort { node: id, port: None });
    req
}

fn replay(input: InputSpec, ty: TypeSpec, key: bool) -> Result<()> {
    let old = request(input.clone(), "amount", TypeSpec::Int, false);
    let renamed = request(input.clone(), "display", TypeSpec::Int, false);
    let changed = request(input.clone(), "amount", ty, key);
    let owner = Base::default();
    let base = (&owner).into();
    let (keys, spec) = derive_keys(&old, &base)?;
    let (_, names) = derive_keys(&renamed, &base)?;
    assert_eq!(spec.binding, names.binding, "display rename changed binding");
    let (updated, current) = derive_keys(&changed, &base)?;
    let id = old.targets[0].node.clone();
    assert_eq!(id, changed.targets[0].node);
    let mut facts = ProbeResult { binding: spec.binding, ..Default::default() };
    match input {
        InputSpec::Editable => {
            assert_ne!(spec.editable[&id], current.editable[&id]);
            facts.sources.insert(
                id,
                TableHandle {
                    shape: Default::default(),
                    content: "sealed-empty-integer".into(),
                    row_ids: None,
                    domain: "empty".into(),
                    columns: vec!["empty-amount".into()],
                    rows: 0,
                    blocks: 0,
                },
            );
        }
        InputSpec::External { .. } => {
            assert_ne!(spec.external[&id].schema_hash, current.external[&id].schema_hash);
            facts.external_versions.insert(id, "git-blob-as-integer".into());
            facts.external_etags = etags("v1");
        }
        _ => unreachable!(),
    }
    // A real success on the original request is part of the oracle.
    finalize_plan(keys, &facts, &Map::new(), &Default::default())?;
    let result = finalize_plan(updated, &facts, &Map::new(), &Default::default());
    assert!(matches!(result, Err(Error::PlanStale)), "accepted a probe from the old source schema");
    Ok(())
}

#[test]
fn editable_key_change_rejects_replayed_probe() -> Result<()> {
    replay(InputSpec::Editable, TypeSpec::Int, true)
}
#[test]
fn editable_type_change_rejects_replayed_probe() -> Result<()> {
    replay(InputSpec::Editable, TypeSpec::Str, false)
}
#[test]
fn file_type_change_rejects_replayed_probe() -> Result<()> {
    replay(InputSpec::External { format: "jsonl".into(), uri: "rows.jsonl".into() }, TypeSpec::Str, false)
}

fn published_root() -> TableHandle {
    TableHandle {
        shape: Default::default(),
        content: "unchanged-input".into(),
        row_ids: None,
        domain: "two-rows".into(),
        columns: vec!["integers-17-23".into()],
        rows: 2,
        blocks: 1,
    }
}

#[test]
fn widening_an_existing_editable_source_also_fences_its_probe() -> Result<()> {
    use tl_plan::{NodePlanState, ResolvedNode, ResolvedTable};

    let original = request(InputSpec::Editable, "amount", TypeSpec::Int, false);
    let renamed = request(InputSpec::Editable, "display", TypeSpec::Int, false);
    let widened = request(InputSpec::Editable, "amount", TypeSpec::Float, false);
    let id = original.targets[0].node.clone();
    assert_eq!(id, widened.targets[0].node);
    let table = ResolvedTable {
        ready: None,
        root: Some(published_root()),
        schema: vec![Field::new("amount", TypeSpec::Int)],
    };
    let prior = ResolvedNode {
        canonical_op_hash: "entry.tlane:rows".into(),
        snapshot_hash: published_root().content,
        state: NodePlanState::Completed,
        tables: Map::from([(String::new(), table)]),
        ..Default::default()
    };
    let owner =
        Base { id: "published".into(), nodes: Map::from([(id.clone(), prior)]), ..Default::default() };
    let base = (&owner).into();
    let (keys, first) = derive_keys(&original, &base)?;
    let (fresh, second) = derive_keys(&widened, &base)?;
    let (_, names) = derive_keys(&renamed, &base)?;
    assert_eq!(first.binding, names.binding, "display rename changed binding");
    assert_eq!(first.units, second.units, "published versions differ");
    assert_eq!(first.units[&id].0, tl_core::digest("unit-v1", [&id.0, &published_root().content]));
    let mut facts = ProbeResult {
        binding: first.binding.clone(),
        sources: Map::from([(id.clone(), published_root())]),
        ..Default::default()
    };
    let before = finalize_plan(keys, &facts, &Map::new(), &Default::default())?;
    assert_eq!(before.resolved().nodes[&id].tables[""].schema[0].ty, TypeSpec::Int);
    facts.binding = second.binding.clone();
    let after = finalize_plan(fresh, &facts, &Map::new(), &Default::default())?;
    assert_eq!(after.resolved().nodes[&id].tables[""].schema[0].ty, TypeSpec::Float);
    facts.binding = first.binding;
    let (current, _) = derive_keys(&widened, &base)?;
    let result = finalize_plan(current, &facts, &Map::new(), &Default::default());
    assert!(matches!(result, Err(Error::PlanStale)), "widened root accepted prior probe");
    assert_ne!(before.plan_hash(), after.plan_hash(), "same plan for distinct output schemas");
    Ok(())
}

#[test]
fn an_unselected_schema_never_enters_the_selected_probe() -> Result<()> {
    let source = InputSpec::External { format: "jsonl".into(), uri: "rows.jsonl".into() };
    let owner = Base::default();
    let base = (&owner).into();
    let mut selected = request(InputSpec::Editable, "amount", TypeSpec::Int, false);
    let (_, first) = derive_keys(&selected, &base)?;
    for ty in [TypeSpec::Int, TypeSpec::Float, TypeSpec::Str] {
        let other = request(source.clone(), "unrelated", ty, false);
        selected.graph.nodes.extend(other.graph.nodes);
        let (_, updated) = derive_keys(&selected, &base)?;
        assert_eq!(first.binding, updated.binding, "an unselected input changed the request");
        assert_eq!(first.nodes, updated.nodes);
        assert!(updated.external.is_empty());
    }
    Ok(())
}

fn loop_file(ty: TypeSpec) -> Result<PlanRequest> {
    use tl_graph::{InputRef, LoopBindings, LoopExport};
    let file = request(
        InputSpec::External { format: "jsonl".into(), uri: "rows.jsonl".into() },
        "amount",
        ty,
        false,
    );
    let id = file.targets[0].node.clone();
    let row = InputRef { node: id.clone(), ..Default::default() };
    let export = LoopExport { row: row.clone(), columns: vec![row.at(0)] };
    let bindings = LoopBindings { exports: Map::from([("0".into(), export)]), ..Default::default() };
    let mut outer = PlanRequest::default();
    let max_iters = Some(2);
    let loop_node = OpNode {
        id: NodeId::default(),
        op_hash: bindings.hash(max_iters, None),
        inputs: bindings.captures(&file.graph),
        outputs: Map::from([("0".into(), file.graph.nodes[&id].outputs[""].clone())]),
        kind: OpKind::Loop { body: Box::new(file.graph), bindings, stop_cond: None, max_iters },
        actors: vec![],
        persist: PersistMode::Stored,
        hints: Map::new(),
    };
    let node = outer.graph.insert(loop_node)?;
    outer.targets.push(TargetPort { node, port: Some("0".into()) });
    Ok(outer)
}

#[test]
fn replay_cannot_change_the_schema_of_a_file_inside_a_loop() -> Result<()> {
    let owner = Base::default();
    let base = (&owner).into();
    let old = loop_file(TypeSpec::Int)?;
    let new = loop_file(TypeSpec::Nullable(Box::new(TypeSpec::Int)))?;
    assert_eq!(old.targets, new.targets);
    let (keys, first) = derive_keys(&old, &base)?;
    let (next, second) = derive_keys(&new, &base)?;
    assert_eq!(first.external.len(), 1);
    let id = first.external.keys().next().unwrap();
    // The body's file is an ordinary operation of the first iteration.
    assert!(first.nodes.contains(id));
    assert_ne!(first.external[id].schema_hash, second.external[id].schema_hash);
    let mut facts = ProbeResult {
        binding: first.binding.clone(),
        external_versions: Map::from([(id.clone(), "file-version".into())]),
        external_etags: etags("v1"),
        ..Default::default()
    };
    let before = finalize_plan(keys, &facts, &Map::new(), &Default::default())?;
    let replay = finalize_plan(next, &facts, &Map::new(), &Default::default());
    assert!(matches!(replay, Err(Error::PlanStale)), "accepted a probe with a stale nested schema");
    let (fresh, _) = derive_keys(&new, &base)?;
    facts.binding = second.binding;
    let after = finalize_plan(fresh, &facts, &Map::new(), &Default::default())?;
    assert_ne!(before.plan_hash(), after.plan_hash());
    Ok(())
}

#[test]
fn a_changed_file_inside_a_loop_reruns_the_published_loop() -> Result<()> {
    let req = loop_file(TypeSpec::Int)?;
    let looped = &req.targets[0].node;
    let plan = |base: &Base, version: &str, sealed: bool| -> Result<tl_plan::Plan> {
        let (keys, spec) = derive_keys(&req, &base.into())?;
        let mut facts = if sealed { sealed::seal(&spec, &base.nodes, 0) } else { ProbeResult::default() };
        facts.binding = spec.binding.clone();
        facts.external_versions = spec.external.keys().map(|id| (id.clone(), version.into())).collect();
        facts.external_etags = etags(version);
        if let Some(proof) = facts.certificates.get_mut(looped) {
            // A loop's coverage counts its iterations.
            (proof.coverage.scopes, proof.coverage.completed) = (2, 2);
        }
        finalize_plan(keys, &facts, &Map::new(), &Default::default())
    };
    let cold = plan(&Base::default(), "v1", false)?;
    let base = Base { nodes: cold.resolved().nodes.clone(), ..Default::default() };
    let warm = plan(&base, "v1", true)?;
    assert!(warm.stages().is_empty() && warm.reuse().contains_key(looped), "{:?}", warm.stages());
    let edited = plan(&base, "v2", true)?;
    assert!(edited.stages().iter().any(|s| s.node_id == *looped), "the loop hid the new contents");
    assert!(!edited.reuse().contains_key(looped));
    let snapshot = |p: &tl_plan::Plan| p.resolved().nodes[looped].snapshot_hash.clone();
    assert_ne!(snapshot(&edited), snapshot(&warm));
    Ok(())
}

#[test]
fn file_record_contract_retains_framing_and_excludes_the_projection_alias() -> Result<()> {
    use TypeSpec::{Int, List, Nullable, Record, Tensor};
    let fields = vec![
        Field { name: "n".into(), key: true, ty: Int },
        Field::new("v", Tensor(vec!["f32".into(), "2".into(), "2".into()])),
    ];
    let item = Nullable(Box::new(Record("Child".into(), fields)));
    let ty = Nullable(Box::new(List(Box::new(item))));
    let file = InputSpec::External { format: "jsonl".into(), uri: "rows.jsonl".into() };
    let a = request(file.clone(), "items", ty.clone(), false);
    let b = request(file, "shown", ty, false);
    let owner = Base::default();
    let base = (&owner).into();
    let (_, before) = derive_keys(&a, &base)?;
    let (_, after) = derive_keys(&b, &base)?;
    assert_eq!(before.binding, after.binding);
    // Source metadata used this exact framing before graph and planner shared it.
    let parts: &[&[u8]] = &[
        b"false",
        b"nullable",
        b"list",
        b"nullable",
        b"record",
        b"Child",
        &2u64.to_le_bytes(),
        b"n",
        b"true",
        b"int",
        b"v",
        b"false",
        b"tensor",
        &3u64.to_le_bytes(),
        b"f32",
        b"2",
        b"2",
    ];
    assert_eq!(before.external[&a.targets[0].node].schema_hash, tl_core::digest("source-types", parts));
    Ok(())
}
