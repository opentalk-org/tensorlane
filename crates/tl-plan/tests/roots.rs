//! Catalog contracts use independently supplied roots. Nothing here opens
//! a file or infers completion from the planner's own predicted output.
mod support;
use support::Base;
use tl_catalog::{BaseSnapshot, Changes, Observations, ProbeResult, ResolvedNode, TableRoot};
use tl_core::{Error, Map, Result, Set};
use tl_graph::{Arg, Delivery, InputOrder, OpKind, Projection, TargetPort};
use tl_plan::{CacheRule, derive_keys, finalize_plan};
use tl_work::{MaskSpec, WorkIndex, WorkVolume};
#[path = "support/audio.rs"]
mod audio;
use audio::{clips, map, plan, proof, root, source};
#[test]
fn label_edit_preserves_audio_and_sparse_replacement_selects_one_position() -> Result<()> {
    let (req, input, id) = clips();
    let mut base = Base::default();
    let first = plan(&req, &base, source(&input, "a", "pcm", "old"))?;
    base.nodes = first.resolved.nodes;
    let original = base.nodes[&id].snapshot_hash.clone();
    let (_, spec) = derive_keys(&req, &(&base).into())?;
    assert_eq!(spec.columns[&input][""], Set::from([0]));
    let text = proof(&original, root("text", &["transcript"]));
    let mut changed = source(&input, "b", "pcm", "new");
    changed.certificates.insert(id.clone(), text.clone());
    let p = plan(&req, &base, changed)?;
    assert!(p.stages.is_empty());
    assert_eq!(p.reuse[&id].execution, text.execution);

    let mut facts = source(&input, "c", "edited", "new");
    facts.certificates.insert(id.clone(), text);
    let full = plan(&req, &base, facts.clone())?;
    assert_eq!(full.stages.len(), 1);
    let current = full.resolved.nodes[&id].snapshot_hash.clone();
    assert_ne!(original, current);
    let edit = WorkIndex { root: "bit-8".into(), generation: 1, units: 1, rows: 1 };
    facts.changes.insert(
        id.clone(),
        Changes { columns: Default::default(), previous: original, current, selection: edit },
    );
    let sparse = plan(&req, &base, facts.clone())?;
    let stage = &sparse.stages[0];
    assert!(matches!(stage.volume, WorkVolume::Exact { chunks: 1, rows_upper_bound: 1 }));
    assert!(matches!(&stage.mask,MaskSpec::Pages(index) if index.root=="bit-8"));
    assert_ne!(full.plan_hash, sparse.plan_hash);
    facts.changes.get_mut(&id).unwrap().current = "another-edit".into();
    assert!(matches!(plan(&req, &base, facts), Err(Error::PlanStale)));
    Ok(())
}

#[test]
fn retained_descendant_survives_eviction_but_forced_or_direct_work_runs() -> Result<()> {
    let (mut req, input, mid) = clips();
    let out = map(&mut req, &mid, "clean");
    let base = Base::default();
    let mut facts = source(&input, "a", "pcm", "one");
    let first = plan(&req, &base, facts.clone())?;
    let mut middle = proof(&first.resolved.nodes[&mid].snapshot_hash, root("text", &["same"]));
    middle.available.clear();
    facts.certificates.insert(mid.clone(), middle);
    let second = plan(&req, &base, facts.clone())?;
    assert_eq!(second.stages.len(), 2);
    facts
        .certificates
        .insert(out.clone(), proof(&second.resolved.nodes[&out].snapshot_hash, root("clean", &["final"])));
    let hit = plan(&req, &base, facts.clone())?;
    assert!(hit.stages.is_empty());
    assert!(hit.report.pruned.contains(&mid));
    assert!(!hit.reuse.contains_key(&mid));
    assert!(hit.reuse.contains_key(&out));
    req.targets.push(TargetPort { node: mid.clone(), port: None });
    // Its rows may come out different, so the stored reader waits for them and
    // is reused only if they are the same.
    let published = Base { nodes: hit.resolved.nodes.clone(), ..Default::default() };
    let direct = plan(&req, &published, facts.clone())?;
    let stages = direct.stages.iter().map(|stage| &stage.node_id).collect::<Vec<_>>();
    assert_eq!(stages, [&mid, &out]);
    assert!(direct.reuse.contains_key(&out));
    req.targets.pop();
    req.cache.push(CacheRule::Refresh(mid.clone(), None));
    assert_eq!(plan(&req, &base, facts)?.stages.len(), 2);
    Ok(())
}

#[test]
fn equal_producer_content_rebinds_downstream_after_an_edit() -> Result<()> {
    let (mut req, input, mid) = clips();
    let out = map(&mut req, &mid, "clean");
    let base = Base::default();
    let mut saved = None;
    for audio in ["one", "two"] {
        let mut facts = source(&input, audio, audio, "label");
        let p = plan(&req, &base, facts.clone())?;
        let text = proof(&p.resolved.nodes[&mid].snapshot_hash, root("text", &["identical"]));
        facts.certificates.insert(mid.clone(), text);
        if let Some(previous) = saved.take() {
            facts.certificates.insert(out.clone(), previous);
            assert!(plan(&req, &base, facts)?.stages.is_empty());
        } else {
            let p = plan(&req, &base, facts)?;
            saved = Some(proof(&p.resolved.nodes[&out].snapshot_hash, root("clean", &["result"])));
        }
    }
    Ok(())
}

#[test]
fn unresolved_order_or_sample_never_satisfies_a_hit() -> Result<()> {
    let (mut req, input, id) = clips();
    let node = req.graph.nodes.get_mut(&id).unwrap();
    let OpKind::Compute { call, .. } = &mut node.kind else { unreachable!() };
    call.order = InputOrder::Ready;
    let slot = "side:pos:1".to_string();
    call.args.insert(
        "pos:1".into(),
        Arg::Input {
            domain: slot.clone(),
            value: Projection::Slot("pos:1".into()),
            delivery: Delivery::Latest,
        },
    );
    node.inputs.insert(slot.clone(), node.inputs["row"].clone());
    node.inputs.insert("pos:1".into(), node.inputs["pos:0"].clone());
    let base = Base::default();
    let mut facts = source(&input, "source", "audio", "label");
    let observed = Observations {
        files: Map::new(),
        order: Some("permutation".into()),
        samples: Map::from([(slot.clone(), "model".into())]),
    };
    facts.observations.insert(id.clone(), observed.clone());
    let first = plan(&req, &base, facts.clone())?;
    facts
        .certificates
        .insert(id.clone(), proof(&first.resolved.nodes[&id].snapshot_hash, root("text", &["result"])));
    assert!(plan(&req, &base, facts.clone())?.stages.is_empty());
    for (order, sample, pending) in [
        (None, Some("model"), true),
        (Some("permutation"), None, true),
        (Some("other"), Some("model"), false),
        (Some("permutation"), Some("other"), false),
    ] {
        let observation = Observations {
            files: Map::new(),
            order: order.map(String::from),
            samples: sample.into_iter().map(|s| (slot.clone(), s.into())).collect(),
        };
        facts.observations.insert(id.clone(), observation);
        let p = plan(&req, &base, facts.clone())?;
        assert_eq!(p.stages.len(), 1);
        assert_eq!(p.report.pending.contains(&id), pending);
    }
    Ok(())
}

#[test]
fn zero_rows_are_complete_only_with_every_port_sealed() -> Result<()> {
    let (mut req, input, id) = clips();
    let node = req.graph.nodes.get_mut(&id).unwrap();
    let schema = node.outputs.remove("").unwrap();
    node.outputs = Map::from([("A".into(), schema.clone()), ("B".into(), schema)]);
    req.targets[0].port = Some("A".into());
    let base = Base::default();
    let mut facts = source(&input, "source", "audio", "label");
    let first = plan(&req, &base, facts.clone())?;
    let mut result = proof(&first.resolved.nodes[&id].snapshot_hash, root("unselected", &["b"]));
    result.coverage.routes = Some("tags".into());
    let b = result.ports.remove("").unwrap();
    result.available = Set::from(["A".into()]);
    result.ports.insert("A".into(), TableRoot { rows: 0, blocks: 0, ..root("empty", &["empty"]) });
    facts.certificates.insert(id.clone(), result);
    assert_eq!(plan(&req, &base, facts.clone())?.stages.len(), 1);
    facts.certificates.get_mut(&id).unwrap().ports.insert("B".into(), b);
    assert!(plan(&req, &base, facts.clone())?.stages.is_empty());
    req.targets[0].port = Some("B".into());
    assert_eq!(plan(&req, &base, facts)?.stages.len(), 1);
    Ok(())
}

#[test]
fn generation_and_probe_binding_guard_absent_and_recreated_heads() -> Result<()> {
    let (mut req, input, _) = clips();
    for destination in [None, Some(&"A".to_string())] {
        let base = Base::default();
        let seed = BaseSnapshot { destination, generation: 4, ..(&base).into() };
        let moved = BaseSnapshot { generation: 6, ..seed };
        let (keys, spec) = derive_keys(&req, &seed)?;
        let facts = ProbeResult { binding: spec.binding, ..source(&input, "a", "pcm", "one") };
        let p = finalize_plan(keys, &facts, &Map::new(), &Default::default())?;
        let (keys, spec) = derive_keys(&req, &moved)?;
        assert!(matches!(
            finalize_plan(keys, &facts, &Map::new(), &Default::default()),
            Err(Error::PlanStale)
        ));
        req.expected_plan_hash = Some(p.plan_hash);
        let newer = ProbeResult { binding: spec.binding, ..facts };
        let (keys, _) = derive_keys(&req, &moved)?;
        assert!(matches!(
            finalize_plan(keys, &newer, &Map::new(), &Default::default()),
            Err(Error::PlanStale)
        ));
        req.expected_plan_hash = None;
    }
    Ok(())
}

#[test]
fn metadata_work_is_bounded_even_with_expanded_history_and_unrelated_eviction() -> Result<()> {
    let (req, input, id) = clips();
    let mut facts = source(&input, "source", "audio", "label");
    let p = plan(&req, &Base::default(), facts.clone())?;
    facts
        .certificates
        .insert(id.clone(), proof(&p.resolved.nodes[&id].snapshot_hash, root("result", &["text"])));
    let mut bindings = Set::new();
    for size in [10, 1000] {
        let mut base = Base { nodes: p.resolved.nodes.clone(), ..Default::default() };
        let node = base.nodes.get_mut(&id).unwrap();
        node.execution = Some(format!("historical-index-{size}"));
        facts.epoch = size;
        for cert in facts.certificates.values_mut() {
            cert.checked_epoch = size;
        }
        let (_, spec) = derive_keys(&req, &(&base).into())?;
        assert_eq!(spec.roots.len(), 2);
        bindings.insert(spec.binding);
        let hit = plan(&req, &base, facts.clone())?;
        assert!(hit.stages.is_empty());
        assert_eq!(hit.resolved.nodes[&id].execution.as_ref(), Some(&facts.certificates[&id].execution));
        assert_eq!(
            hit.resolved.nodes[&id].tables[""].root.as_ref(),
            Some(&facts.certificates[&id].ports[""])
        );
    }
    assert_eq!(bindings.len(), 1);
    Ok(())
}

#[test]
fn prior_plans_and_partial_records_are_not_completion_proofs() -> Result<()> {
    let (req, input, id) = clips();
    let facts = source(&input, "source", "audio", "label");
    let first = plan(&req, &Base::default(), facts.clone())?;
    let mut base = Base { nodes: first.resolved.nodes, ..Default::default() };
    assert_eq!(plan(&req, &base, facts.clone())?.stages.len(), 1);
    let mut recovery =
        ResolvedNode { snapshot_hash: base.nodes[&id].snapshot_hash.clone(), ..Default::default() };
    recovery.state = tl_catalog::NodePlanState::Partial(vec![tl_catalog::Reason::PriorFailures]);
    base.nodes.insert(id.clone(), recovery);
    let mut copy = facts;
    copy.certificates.insert(id.clone(), proof(&base.nodes[&id].snapshot_hash, root("stale", &["text"])));
    assert_eq!(plan(&req, &base, copy)?.stages.len(), 1);
    Ok(())
}

#[test]
fn tuple_coverage_must_align_but_independent_lists_can_differ() -> Result<()> {
    let (mut req, input, id) = clips();
    let node = req.graph.nodes.get_mut(&id).unwrap();
    let schema = node.outputs.remove("").unwrap();
    node.outputs = Map::from([("0".into(), schema.clone()), ("1".into(), schema)]);
    req.targets[0].port = Some("0".into());
    let base = Base::default();
    let mut facts = source(&input, "a", "pcm", "one");
    let cold = plan(&req, &base, facts.clone())?;
    let mut seal = proof(&cold.resolved.nodes[&id].snapshot_hash, root("left", &["a"]));
    let first = seal.ports.remove("").unwrap();
    seal.ports.insert("0".into(), first);
    seal.ports.insert("1".into(), TableRoot { rows: 1, ..root("right", &["b"]) });
    seal.available = Set::from(["0".into(), "1".into()]);
    facts.certificates.insert(id.clone(), seal);
    assert_eq!(plan(&req, &base, facts.clone())?.stages.len(), 1);
    let OpKind::Compute { call, .. } = &mut req.graph.nodes.get_mut(&id).unwrap().kind else {
        unreachable!()
    };
    call.output = tl_graph::OutputDelivery::Independent;
    assert!(plan(&req, &base, facts)?.stages.is_empty());
    Ok(())
}

#[test]
fn compact_overrides_restore_bases_and_never_resume_prior_code() -> Result<()> {
    use tl_catalog::Recovery;
    use tl_work::SliceAction;
    let (mut req, input, id) = clips();
    let mut facts = source(&input, "a", "pcm", "one");
    let mut base = Base::default();
    base.nodes = plan(&req, &base, facts.clone())?.resolved.nodes;
    let prior = base.nodes.get_mut(&id).unwrap();
    let saved = Recovery {
        lineage: id.clone(),
        executable: "prior".into(),
        dependencies: prior.snapshot_hash.clone(),
        execution: "prior".into(),
        checked_epoch: 0,
        remaining: WorkIndex { root: "prefix".into(), units: 1, rows: 1, generation: 2 },
    };
    let mut record = proof(&prior.snapshot_hash, root("replaced", &["value"]));
    record.overrides = true;
    facts.certificates.insert(id.clone(), record);
    req.cache.push(CacheRule::UnrefreshAll);
    let result = plan(&req, &base, facts.clone())?;
    let stage = &result.stages[0];
    assert!(matches!(&stage.mask,MaskSpec::PushdownSql(a) if a==&[SliceAction::Whole { undo: true }]));
    assert!(stage.checkpoints.is_empty());
    req.cache.clear();
    facts.certificates.remove(&id);
    facts.recovered.insert(id.clone(), saved);
    base.ops.insert(id.clone(), "different".into());
    let p = plan(&req, &base, facts.clone())?;
    assert!(p.resolved.nodes[&id].execution.is_none());
    assert!(matches!(p.stages[0].mask, MaskSpec::None));
    assert!(plan(&req, &base, facts)?.stages[0].checkpoints.is_empty());
    Ok(())
}

#[test]
fn stale_epoch_or_two_versions_of_a_source_fail_closed() -> Result<()> {
    let (req, input, _) = clips();
    let base = Base::default();
    let mut facts = source(&input, "a", "pcm", "one");
    facts.epoch = 5;
    assert!(matches!(plan(&req, &base, facts.clone()), Err(Error::PlanStale)));
    facts.epoch = 0;
    let (keys, spec) = derive_keys(&req, &(&base).into())?;
    facts.binding = spec.binding;
    let conflicting = Map::from([(input, root("other", &["pcm", "other"]))]);
    assert!(finalize_plan(keys, &facts, &conflicting, &Default::default()).is_err());
    Ok(())
}

#[test]
fn logical_counts_exceed_u32_without_expanding_work() -> Result<()> {
    let (req, input, _) = clips();
    let mut facts = source(&input, "a", "pcm", "one");
    let table = facts.sources.get_mut(&input).unwrap();
    table.rows = 50_000_000_000;
    table.blocks = 5_000_000_000;
    facts.certificates.insert(input, proof("a", table.clone()));
    let p = plan(&req, &Base::default(), facts)?;
    assert!(matches!(
        p.stages[0].volume,
        WorkVolume::Exact { chunks: 5_000_000_000, rows_upper_bound: 50_000_000_000 }
    ));
    assert!(matches!(&p.stages[0].work, tl_work::WorkKind::Blocks(roots) if roots == &["ordered-clips"]));
    Ok(())
}

#[test]
fn auto_storage_uses_distinct_selected_consumers_and_commit_barriers() -> Result<()> {
    use tl_graph::{PersistMode, SqlSpec};
    let (mut req, input, mid) = clips();
    let node = req.graph.nodes.get_mut(&mid).unwrap();
    node.persist = PersistMode::Auto;
    let mode = |req: &tl_plan::PlanRequest| -> Result<_> {
        let p = plan(req, &Base::default(), source(&input, "a", "pcm", "old"))?;
        Ok(p.graph.nodes[&mid].persist)
    };
    assert_eq!(mode(&req)?, PersistMode::Stored);
    let sibling = map(&mut req, &mid, "sibling");
    let out = map(&mut req, &mid, "out");
    assert_eq!(mode(&req)?, PersistMode::Auto);
    req.graph.nodes.get_mut(&mid).unwrap().persist = PersistMode::Disk;
    assert_eq!(mode(&req)?, PersistMode::Disk);
    req.graph.nodes.get_mut(&mid).unwrap().persist = PersistMode::Auto;
    req.targets.push(TargetPort { node: sibling, port: None });
    assert_eq!(mode(&req)?, PersistMode::Stored);
    req.targets.pop();
    let node = req.graph.nodes.get_mut(&out).unwrap();
    let OpKind::Compute { call, .. } = &mut node.kind else { unreachable!() };
    let slot = "side:pos:1";
    call.args.insert(
        "pos:1".into(),
        Arg::Input {
            domain: slot.into(),
            value: Projection::Slot("pos:1".into()),
            delivery: Delivery::Latest,
        },
    );
    node.inputs.insert(slot.into(), node.inputs["row"].clone());
    node.inputs.insert("pos:1".into(), node.inputs["pos:0"].clone());
    assert_eq!(mode(&req)?, PersistMode::Stored);
    req.graph.nodes.get_mut(&out).unwrap().kind = OpKind::Sql(SqlSpec {
        query: "SELECT value FROM input".into(),
        incremental: false,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: vec![],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Set::new(),
    });
    assert_eq!(mode(&req)?, PersistMode::Stored);
    Ok(())
}
