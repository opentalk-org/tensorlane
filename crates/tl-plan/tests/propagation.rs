#[path = "support/audio.rs"]
mod audio;
#[path = "support/edits.rs"]
mod edits;
mod support;

use audio::{map, plan};
use edits::{ROWS, chain, delta, edited, finish};
use tl_catalog::NodePlanState;
use tl_core::{Error, Result};
use tl_graph::{Arg, ComputeShape, Delivery, InputRef, InvocationScope, OpKind, Projection, TargetPort};
use tl_plan::{CacheRule, ExecutionPlan};
use tl_work::{MaskSpec, WorkKind, WorkVolume};

fn sparse(p: &ExecutionPlan, stage: usize, rows: u64, root: &str) {
    let s = &p.stages[stage];
    assert!(
        matches!(s.volume, WorkVolume::Exact { chunks: 1, rows_upper_bound } if rows_upper_bound == rows)
    );
    assert!(matches!(&s.mask, MaskSpec::Pages(i) if i.root == root && i.rows == rows));
}

#[test]
fn one_of_fifty_billion_stays_one_across_three_maps() -> Result<()> {
    let (req, input, ids) = chain();
    let (base, facts) = edited(&req, &input, &ids, 1)?;
    let mut p = plan(&req, &base, facts)?;
    let hash = p.plan_hash.clone();
    assert_eq!(p.stages.len(), 3);
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(p.stages[i].node_id, *id);
        sparse(&p, i, 1, "positions-edited");
        for j in i + 1..3 {
            assert!(matches!(&p.stages[j].volume,
                WorkVolume::Dynamic {blocked_by} if blocked_by == &[ids[j - 1].clone()]));
        }
        let done = finish(&p, i, &format!("changed-{i}"));
        let ready = p.complete_stage(done)?;
        assert_eq!(ready, if i < 2 { vec![i + 1] } else { vec![] });
        assert_eq!(p.resolved.nodes[id].state, NodePlanState::Completed);
        assert_ne!(p.resolved.nodes[id].snapshot_hash, base.nodes[id].snapshot_hash);
        assert_eq!(p.plan_hash, hash);
    }
    assert!(serde_json::to_vec(&p.stages).unwrap().len() < 4096);
    Ok(())
}

#[test]
fn smaller_output_mask_then_equal_values_stop_the_chain() -> Result<()> {
    let (req, input, ids) = chain();
    let (base, facts) = edited(&req, &input, &ids, 7)?;
    let mut p = plan(&req, &base, facts)?;
    sparse(&p, 0, 7, "positions-edited");
    let mut result = finish(&p, 0, "one");
    result.changes.insert(String::new(), delta(&ids[0].0, "one", 1));
    assert_eq!(p.complete_stage(result)?, [1]);
    sparse(&p, 1, 1, "positions-one");
    let same = finish(&p, 1, &ids[1].0);
    assert!(p.complete_stage(same)?.is_empty());
    assert_eq!(p.report.cached, 2);
    assert_eq!(p.resolved.nodes[&ids[2]].state, NodePlanState::Cached);
    assert_eq!(p.resolved.nodes[&ids[2]].execution, base.nodes[&ids[2]].execution);
    Ok(())
}

#[test]
fn equal_projection_skips_the_whole_suffix_but_refresh_still_runs() -> Result<()> {
    let (mut req, input, ids) = chain();
    let (base, facts) = edited(&req, &input, &ids, 1)?;
    for refresh in [false, true] {
        if refresh {
            req.cache.push(CacheRule::Refresh(ids[2].clone(), None));
        }
        let mut p = plan(&req, &base, facts.clone())?;
        let mut output = finish(&p, 0, "other-content");
        output.proof.ports.get_mut("").unwrap().columns[0].clone_from(&ids[0].0);
        let ready = p.complete_stage(output)?;
        assert_eq!(p.resolved.nodes[&ids[1]].state, NodePlanState::Cached);
        if refresh {
            assert_eq!(ready, [2]);
            assert!(matches!(p.stages[2].mask, MaskSpec::PushdownSql(_)));
        } else {
            assert!(ready.is_empty());
            assert_eq!(p.report.cached, 3);
            assert_eq!(p.resolved.nodes[&ids[2]].state, NodePlanState::Cached);
        }
    }
    Ok(())
}

#[test]
fn consumer_specific_index_works_without_a_source_delta() -> Result<()> {
    let (req, input, ids) = chain();
    let (base, mut facts) = edited(&req, &input, &ids, 1)?;
    facts.changes.clear();
    let full = plan(&req, &base, facts.clone())?;
    let first = &ids[0];
    facts.changes.insert(
        first.clone(),
        delta(&base.nodes[first].snapshot_hash, &full.resolved.nodes[first].snapshot_hash, 1),
    );
    let mut p = plan(&req, &base, facts)?;
    let mut output = finish(&p, 0, "exact");
    output.changes.insert(String::new(), delta(&first.0, "exact", 1));
    assert_eq!(p.complete_stage(output)?, [1]);
    sparse(&p, 1, 1, "positions-exact");
    Ok(())
}

#[test]
fn stale_or_partial_evidence_cannot_advance_or_reopen_work() -> Result<()> {
    let (req, input, ids) = chain();
    let (base, mut facts) = edited(&req, &input, &ids, 2)?;
    let mut p = plan(&req, &base, facts.clone())?;
    facts.changes.get_mut(&input).unwrap().previous = "another-base".into();
    assert!(matches!(plan(&req, &base, facts), Err(Error::PlanStale)));
    let mut valid = finish(&p, 0, "new");
    valid.changes.insert(String::new(), delta(&ids[0].0, "new", 1));
    for case in 0..14 {
        let mut bad = valid.clone();
        let change = bad.changes.get_mut("").unwrap();
        match case {
            0 => bad.plan_hash.clear(),
            1 => bad.stage = 1,
            2 => bad.proof.checked_epoch += 1,
            3 => bad.proof.dependencies.clear(),
            4 => bad.proof.coverage.completed -= 1,
            5 => bad.proof.available.clear(),
            6 => bad.proof.ports.get_mut("").unwrap().domain = "other".into(),
            7 => change.previous.clear(),
            8 => change.current.clear(),
            9 => change.selection.generation = 0,
            10 => change.selection.rows = 0,
            11 => change.selection.rows = ROWS + 1,
            12 => change.selection.rows = 3,
            _ => {
                bad.changes.insert("wrong-port".into(), delta("a", "b", 1));
            }
        }
        assert!(p.complete_stage(bad).is_err(), "case {case}");
        assert!(p.resolved.nodes[&ids[0]].execution.is_none());
        assert!(matches!(p.stages[1].work, WorkKind::Dynamic));
    }
    assert_eq!(p.complete_stage(valid.clone())?, [1]);
    assert!(p.complete_stage(valid).is_err());
    Ok(())
}

#[test]
fn a_consumer_that_missed_an_earlier_replacement_needs_full_work() -> Result<()> {
    let (req, input, ids) = chain();
    let (mut base, mut facts) = edited(&req, &input, &ids, 1)?;
    let old = &ids[1];
    let earlier = "inputs-before-producer-only-run".to_owned();
    base.nodes.get_mut(old).unwrap().snapshot_hash.clone_from(&earlier);
    facts.certificates.get_mut(old).unwrap().dependencies = earlier;
    let mut p = plan(&req, &base, facts)?;
    let changed = finish(&p, 0, "changed");
    assert_eq!(p.complete_stage(changed)?, [1]);
    assert!(matches!(p.stages[1].mask, MaskSpec::None));
    assert!(matches!(p.stages[1].volume, WorkVolume::Exact { rows_upper_bound: ROWS, .. }));
    Ok(())
}

#[test]
fn row_positions_do_not_become_group_or_window_ids() -> Result<()> {
    let (mut req, input, ids) = chain();
    let node = req.graph.nodes.get_mut(&ids[1]).unwrap();
    let OpKind::Compute { call, shape, .. } = &mut node.kind else { panic!() };
    *shape = ComputeShape::Reduce;
    call.scope = InvocationScope::Keyed { keys: 1 };
    let Arg::Input { domain, delivery, .. } = call.args.get_mut("pos:0").unwrap() else { panic!() };
    *domain = "group:0".into();
    *delivery = Delivery::List;
    let row = node.inputs.remove("row").unwrap();
    node.inputs.insert("group:0.by:0".into(), row.at(0));
    node.inputs.insert("group:0".into(), row);
    let (base, facts) = edited(&req, &input, &ids, 1)?;
    let mut p = plan(&req, &base, facts)?;
    let done = finish(&p, 0, "changed");
    assert_eq!(p.complete_stage(done)?, [1]);
    assert!(matches!(p.stages[1].mask, MaskSpec::None));
    assert!(matches!(p.stages[1].work, WorkKind::Bucketed));
    Ok(())
}

#[test]
fn fan_in_waits_for_both_sides_and_combines_only_identical_positions() -> Result<()> {
    let (mut req, input, mut ids) = chain();
    let right = map(&mut req, &input, "alternative");
    req.targets = vec![TargetPort { node: ids[2].clone(), port: None }];
    let node = req.graph.nodes.get_mut(&ids[1]).unwrap();
    let OpKind::Compute { call, .. } = &mut node.kind else { panic!() };
    call.args.insert(
        "pos:1".into(),
        Arg::Input { domain: "row".into(), value: Projection::Slot("pos:1".into()), delivery: Delivery::Row },
    );
    node.inputs.insert("pos:1".into(), InputRef { node: right.clone(), ..Default::default() }.at(0));
    ids.insert(1, right);
    let (base, facts) = edited(&req, &input, &ids, 2)?;
    for shared in [true, false] {
        let mut p = plan(&req, &base, facts.clone())?;
        for i in [1, 0] {
            sparse(&p, i, 2, "positions-edited");
            let mut done = finish(&p, i, "updated");
            if i == 1 && !shared {
                done.changes.insert(String::new(), delta(&p.stages[i].node_id.0, "updated", 1));
            }
            let ready = p.complete_stage(done)?;
            assert_eq!(ready, if i == 1 { vec![] } else { vec![2] });
        }
        if shared {
            sparse(&p, 2, 2, "positions-edited");
        } else {
            assert!(matches!(p.stages[2].mask, MaskSpec::None));
        }
    }
    Ok(())
}

#[test]
fn shared_values_are_compared_but_never_supply_row_positions() -> Result<()> {
    for column in [0, 1] {
        let (mut req, input, ids) = chain();
        let node = req.graph.nodes.get_mut(&ids[0]).unwrap();
        let OpKind::Compute { call, .. } = &mut node.kind else { panic!() };
        let row = node.inputs["row"].clone();
        node.inputs.insert("pos:1".into(), row.at(column));
        node.inputs.insert("side:pos:1".into(), row);
        call.args.insert(
            "pos:1".into(),
            Arg::Input {
                domain: "side:pos:1".into(),
                value: Projection::Slot("pos:1".into()),
                delivery: Delivery::Broadcast,
            },
        );
        let (base, facts) = edited(&req, &input, &ids, 1)?;
        let p = plan(&req, &base, facts)?;
        if column == 0 {
            assert!(matches!(p.stages[0].mask, MaskSpec::None));
            assert!(matches!(p.stages[0].volume, WorkVolume::Exact { rows_upper_bound: ROWS, .. }));
        } else {
            sparse(&p, 0, 1, "positions-edited");
        }
    }
    Ok(())
}

#[test]
fn a_missing_comparison_certificate_requires_full_input() -> Result<()> {
    let (req, input, ids) = chain();
    let (base, mut facts) = edited(&req, &input, &ids, 1)?;
    facts.certificates.get_mut(&ids[1]).unwrap().available.clear();
    let mut p = plan(&req, &base, facts)?;
    let output = finish(&p, 0, &ids[0].0);
    assert_eq!(p.complete_stage(output)?, [1]);
    assert!(matches!(p.stages[1].mask, MaskSpec::None));
    assert!(matches!(p.stages[1].volume, WorkVolume::Exact { rows_upper_bound: ROWS, .. }));
    Ok(())
}

#[test]
fn rejected_column_masks_leave_the_same_frontier_retryable() -> Result<()> {
    let (req, input, ids) = chain();
    let (base, mut facts) = edited(&req, &input, &ids, 4)?;
    facts.epoch = 1;
    for proof in facts.certificates.values_mut() {
        proof.checked_epoch = facts.epoch;
    }
    let mut p = plan(&req, &base, facts)?;
    let mut valid = finish(&p, 0, "new");
    valid.proof.checked_epoch = 1;
    valid.changes.insert(String::new(), delta(&ids[0].0, "new", 3));
    for case in 0..8 {
        let mut bad = valid.clone();
        let change = bad.changes.get_mut("").unwrap();
        let mut fields = vec![0];
        let mut index = delta("old", "mask", 1).selection;
        match case {
            0 => fields.clear(),
            1 => fields.push(0),
            2 => fields[0] = 9,
            3 => index.generation += 1,
            4 => index.rows = 0,
            5 => index.rows = 3,
            6 => index.units = 2,
            _ => index.root.clone_from(&change.selection.root),
        }
        change.columns.insert(fields, index);
        assert!(matches!(p.complete_stage(bad), Err(Error::PlanStale)), "case {case}");
        assert!(p.resolved.nodes[&ids[0]].execution.is_none());
        assert!(matches!(p.stages[1].work, WorkKind::Dynamic));
    }
    assert_eq!(p.complete_stage(valid)?, [1]);
    sparse(&p, 1, 3, "positions-new");
    Ok(())
}

#[test]
fn fresh_retained_rows_can_stream_without_replacing_the_closed_assignment() -> Result<()> {
    let (req, input, ids) = chain();
    let facts = audio::source(&input, "original", "audio", "label");
    let mut p = plan(&req, &support::Base::default(), facts)?;
    let admitted = p.plan_hash.clone();
    let live = p.stream_stage(1).expect("known length, producer still open");
    assert!(matches!(live.work, WorkKind::Dynamic));
    assert!(matches!(live.volume, WorkVolume::Dynamic { blocked_by } if blocked_by == ids[..1]));
    assert!(matches!(p.stages[1].volume, WorkVolume::Exact { rows_upper_bound: 50000, .. }));
    assert!(p.assignment_stage(1).is_err());
    let mut done = finish(&p, 0, "fresh");
    done.proof = audio::proof(&p.resolved.nodes[&ids[0]].snapshot_hash, audio::root("fresh", &["value"]));
    assert!(p.complete_stage(done)?.is_empty());
    assert!(p.stream_stage(1).is_none());
    let closed = p.assignment_stage(1)?;
    assert!(
        matches!(closed.work, WorkKind::Chunked(ref parts) if parts.len() == 1 && parts[0].rows == 50000)
    );
    assert_eq!(live.lineage_hash, closed.lineage_hash);
    assert_eq!(p.plan_hash, admitted);
    Ok(())
}

#[test]
fn retained_row_streams_wait_for_reuse_selection_and_retry_constraints() -> Result<()> {
    let (req, input, ids) = chain();
    let facts = audio::source(&input, "original", "audio", "label");
    let mut p = plan(&req, &support::Base::default(), facts)?;
    assert!(p.stream_stage(1).is_some());
    p.stages[1].value_policy =
        Some(tl_work::ValuePolicy { probe: tl_work::ValueMode::Force, fill: tl_work::ValueMode::Force });
    // Value reuse streams fresh rows as they are emitted (docs: deliver values immediately).
    assert!(p.stream_stage(1).is_some());
    p.stages[1].value_policy = None;
    p.stages[1].row_filter = tl_work::RowFilter::OnlyFailedRows;
    assert!(p.stream_stage(1).is_none());
    p.stages[1].row_filter = tl_work::RowFilter::All;
    p.stages[1].mask = MaskSpec::Pages(delta("old", "new", 1).selection);
    assert!(p.stream_stage(1).is_none());
    let (base, changed) = edited(&req, &input, &ids, 1)?;
    let mut p = plan(&req, &base, changed)?;
    assert!(p.reuse.contains_key(&ids[1]));
    assert!(p.stream_stage(1).is_none());
    let same = finish(&p, 0, &ids[0].0);
    assert!(p.complete_stage(same)?.is_empty());
    assert_eq!(p.resolved.nodes[&ids[1]].state, NodePlanState::Cached);
    Ok(())
}

#[test]
fn a_map_gathering_a_filters_ancestor_waits_for_the_filter_to_seal() -> Result<()> {
    use tl_graph::SqlSpec;
    let (mut req, clips, _) = audio::clips();
    let mut filter = audio::op(
        "picked",
        OpKind::Sql(SqlSpec {
            query: r#"SELECT value FROM "$in0" WHERE label > 'b'"#.into(),
            incremental: true,
            volatile: false,
            mask: false,
            computed_filter: true,
            aligned: false,
            columns: vec![vec!["value".into()]],
            system_inputs: Default::default(),
            provenance: Default::default(),
        }),
    );
    filter.inputs.insert("$in0".into(), InputRef { node: clips.clone(), ..Default::default() });
    let picked = req.graph.insert(filter)?;
    // Same row set as the open filter: the map streams.
    let same = map(&mut req, &picked, "same");
    // `combine(clips.label, picked.value)`: the ancestor cell is gathered
    // by the filter's surviving positions, which only its seal provides.
    let mut node = req.graph.nodes[&same].clone();
    node.op_hash = "combine".into();
    let OpKind::Compute { call, .. } = &mut node.kind else { panic!() };
    call.args.insert(
        "pos:1".into(),
        Arg::Input { domain: "row".into(), value: Projection::Slot("pos:1".into()), delivery: Delivery::Row },
    );
    node.inputs.insert("pos:1".into(), InputRef { node: clips.clone(), ..Default::default() }.at(1));
    let combine = req.graph.insert(node)?;
    req.targets = [&same, &combine].map(|id| tl_graph::TargetPort { node: id.clone(), port: None }).into();
    let p = plan(&req, &support::Base::default(), audio::source(&clips, "original", "audio", "label"))?;
    let index = |id: &tl_graph::NodeId| p.stages.iter().position(|s| &s.node_id == id).unwrap();
    let live = p.stream_stage(index(&same)).expect("a map of the open filter streams");
    assert!(matches!(live.volume, WorkVolume::Dynamic { blocked_by } if blocked_by == [picked.clone()]));
    assert!(p.stream_stage(index(&combine)).is_none());
    Ok(())
}
