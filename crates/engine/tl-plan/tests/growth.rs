#[path = "support/audio.rs"]
mod audio;
#[path = "support/edits.rs"]
mod edits;
mod support;

use audio::{plan, proof};
use edits::{ROWS, chain, delta, edited, finish};
use support::Base;
use tl_core::{Error, Result};
use tl_graph::NodeId;
use tl_plan::ProbeResult;
use tl_plan::{Plan, PlanRequest, StageCompletion};
use tl_types::{MaskSpec, TableHandle, WorkVolume};

fn grow(t: &mut TableHandle) {
    t.rows += 4;
    t.blocks += 2;
    t.domain = "extended".into();
}

fn fixture(req: &PlanRequest, input: &NodeId, maps: &[NodeId]) -> Result<(Base, ProbeResult)> {
    let (base, mut facts) = edited(req, input, maps, 2)?;
    facts.changes.clear();
    let before = base.nodes[input].tables[""].root.clone().unwrap();
    let after = facts.sources.get_mut(input).unwrap();
    grow(after);
    facts.certificates.insert(input.clone(), proof(&after.content, after.clone()));
    facts.epoch = 1;
    for seal in facts.certificates.values_mut() {
        seal.checked_epoch = 1;
    }
    let mut mask = delta("original", "mixed", 6).selection;
    mask.units = 3;
    facts.accumulated.insert(maps[0].clone(), (input.clone(), before, mask));
    Ok((base, facts))
}

fn completed(p: &Plan, index: usize, name: &str, rows: u64, units: u64) -> StageCompletion {
    let mut r = finish(p, index, name);
    let id = &p.stages()[index].node_id;
    let prior = &p.reuse()[id].ports[""];
    grow(r.proof.ports.get_mut("").unwrap());
    r.proof.coverage.scopes += 4;
    r.proof.coverage.completed += 4;
    r.proof.checked_epoch = 1;
    if rows > 0 {
        let mut change = delta(&prior.content, name, rows);
        change.selection.units = units;
        r.changes.insert(String::new(), change);
    }
    r
}

fn selected(p: &Plan, index: usize, units: u64, rows: u64) {
    let stage = &p.stages()[index];
    assert!(
        matches!(&stage.mask, MaskSpec::Pages(i) if (i.units, i.rows) == (units, rows)),
        "wrong growth selection {index}"
    );
    assert!(
        matches!(stage.volume, WorkVolume::Exact {chunks, rows_upper_bound} if (chunks, rows_upper_bound) == (units, rows))
    );
    assert_eq!(p.reuse()[&stage.node_id].ports[""].rows, ROWS);
}

#[test]
fn mixed_growth_waits_for_exact_output_positions_and_skips_equal_prefixes() -> Result<()> {
    let (req, input, maps) = chain();
    let (base, facts) = fixture(&req, &input, &maps)?;
    let mut p = plan(&req, &base, facts)?;
    selected(&p, 0, 3, 6);
    assert!(p.assignment_stage(1).is_err());
    let hash = p.plan_hash().clone();
    assert_eq!(p.complete_stage(completed(&p, 0, "fresh", 5, 3))?, [1]);
    selected(&p, 1, 3, 5);
    assert_eq!(p.complete_stage(completed(&p, 1, "equal-prefix", 4, 2))?, [2]);
    selected(&p, 2, 2, 4);
    assert!(p.complete_stage(completed(&p, 2, "done", 0, 0))?.is_empty());
    assert_eq!(p.plan_hash(), &hash);
    Ok(())
}

#[test]
fn repeated_append_without_prefix_changes_propagates_the_whole_new_suffix() -> Result<()> {
    let (req, input, maps) = chain();
    let (base, mut facts) = fixture(&req, &input, &maps)?;
    let (_, _, index) = facts.accumulated.get_mut(&maps[0]).unwrap();
    index.rows = 4;
    index.units = 2;
    let mut p = plan(&req, &base, facts)?;
    for i in 0..3 {
        selected(&p, i, 2, 4);
        p.complete_stage(completed(&p, i, &format!("stage-{i}"), 0, 0))?;
    }
    Ok(())
}

#[test]
fn unrelated_or_incomplete_accumulated_proof_never_drops_prefix_work() -> Result<()> {
    let (req, input, maps) = chain();
    let (base, valid) = fixture(&req, &input, &maps)?;
    for case in ["source", "older", "epoch", "domain", "tail", "missing", "extra", "scope"] {
        let mut facts = valid.clone();
        let (source, before, index) = facts.accumulated.get_mut(&maps[0]).unwrap();
        match case {
            "source" => *source = maps[1].clone(),
            "older" => before.columns[0] = "unrelated".into(),
            "epoch" => index.generation += 1,
            "domain" => before.domain = "other".into(),
            "tail" => index.rows = 3,
            "missing" => index.units = 1,
            "extra" => index.units = 7,
            _ => {
                facts.certificates.get_mut(&maps[0]).unwrap().ports.get_mut("").unwrap().domain =
                    "other".into()
            }
        }
        let p = plan(&req, &base, facts)?;
        assert!(matches!(p.stages()[0].mask, MaskSpec::None), "accepted stale {case}");
    }
    Ok(())
}

#[test]
fn wrong_growth_changes_do_not_release_descendants() -> Result<()> {
    let (req, input, maps) = chain();
    let (base, facts) = fixture(&req, &input, &maps)?;
    let mut p = plan(&req, &base, facts)?;
    selected(&p, 0, 3, 6);
    for (rows, units) in [(3, 2), (4, 1), (4, 3), (5, 4), (7, 3)] {
        let r = completed(&p, 0, "incorrect", rows, units);
        assert!(matches!(p.complete_stage(r), Err(Error::PlanStale)), "accepted stale output {rows}/{units}");
        assert!(p.assignment_stage(1).is_err());
    }
    for case in ["input", "output", "epoch"] {
        let mut r = completed(&p, 0, "incorrect", 4, 2);
        let change = r.changes.get_mut("").unwrap();
        match case {
            "input" => change.previous = "stale".into(),
            "output" => change.current = "unrelated".into(),
            _ => change.selection.generation += 1,
        }
        assert!(matches!(p.complete_stage(r), Err(Error::PlanStale)), "accepted wrong {case} link");
        assert!(p.assignment_stage(1).is_err());
    }
    assert_eq!(p.complete_stage(completed(&p, 0, "correct", 4, 2))?, [1]);
    selected(&p, 1, 2, 4);
    Ok(())
}

/// A tuple map writes every port aligned to its parent, so an edit selects
/// the same pages for all of them as for a map with a single output.
#[test]
fn an_edited_tuple_map_selects_the_pages_of_its_edit() -> Result<()> {
    for ports in [&[""][..], &["0", "1"]] {
        let (mut req, input, _) = audio::clips();
        // Reuse the single-port map's inputs; the template stays untargeted.
        let template = audio::map(&mut req, &input, "template");
        let mut node = req.graph.nodes[&template].clone();
        node.op_hash = "tuple".into();
        node.outputs = ports.iter().map(|p| (p.to_string(), node.outputs[""].clone())).collect();
        let id = req.graph.insert(node)?;
        req.targets = ports
            .iter()
            .map(|p| tl_graph::TargetPort { node: id.clone(), port: (!p.is_empty()).then(|| p.to_string()) })
            .collect();
        let mut facts = audio::source(&input, "original", "audio", "label");
        let original = facts.sources.get_mut(&input).unwrap();
        (original.rows, original.blocks) = (ROWS, ROWS / 100_000);
        facts.certificates.insert(input.clone(), proof("original", original.clone()));
        let warm = plan(&req, &Base::default(), facts.clone())?;
        let mut sealed = proof(&warm.resolved().nodes[&id].snapshot_hash, edits::table("split"));
        let result = sealed.ports.remove("").unwrap();
        sealed.ports = ports.iter().map(|p| (p.to_string(), result.clone())).collect();
        sealed.available = ports.iter().map(|p| p.to_string()).collect();
        facts.certificates.insert(id.clone(), sealed);
        let warm = plan(&req, &Base::default(), facts.clone())?;
        assert!(
            warm.stages().iter().all(|s| s.node_id != id),
            "{ports:?}: the sealed map is cached: {:?}",
            warm.resolved().nodes[&id]
        );
        let base = Base { nodes: warm.resolved().nodes.clone(), ..Default::default() };
        let edit = facts.sources.get_mut(&input).unwrap();
        edit.content = "edited".into();
        edit.columns[0] = "changed".into();
        facts.certificates.insert(input.clone(), proof("edited", edit.clone()));
        facts.changes.insert(input.clone(), delta("original", "edited", 2));
        let p = plan(&req, &base, facts)?;
        let stage = p.stages().iter().find(|s| s.node_id == id).unwrap();
        assert!(
            matches!(&stage.mask, MaskSpec::Pages(index) if index.rows == 2),
            "{ports:?}: {:?}",
            stage.mask
        );
    }
    Ok(())
}

#[test]
fn aligned_sql_streams_live_from_exact_volume_map() -> Result<()> {
    use tl_graph::{InputRef, OpKind, SqlSpec};
    use tl_types::{WorkKind, WorkVolume};
    let (mut req, clips, _) = audio::clips();
    let mapped = audio::map(&mut req, &clips, "mapped");
    let mut sql = audio::op(
        "projected",
        OpKind::Sql(SqlSpec {
            provenance: Default::default(),
            query: r#"SELECT value * 2 AS y FROM "$in0""#.into(),
            incremental: true,
            volatile: false,
            mask: false,
            computed_filter: false,
            aligned: true,
            columns: vec![vec!["value".into()]],
            system_inputs: Default::default(),
        }),
    );
    sql.inputs.insert("$in0".into(), InputRef { node: mapped.clone(), ..Default::default() });
    sql.inputs.insert("$in0.0".into(), InputRef { node: mapped.clone(), ..Default::default() }.at(0));
    let projected = req.graph.insert(sql)?;
    req.targets = vec![tl_graph::TargetPort { node: projected.clone(), port: None }];
    let p = plan(&req, &Base::default(), audio::source(&clips, "original", "audio", "label"))?;
    let idx = p.stages().iter().position(|s| s.node_id == projected).unwrap();
    assert!(matches!(p.stages()[idx].volume, WorkVolume::Exact { .. }));
    let live = p.stream_stage(idx).expect("aligned SQL over Exact Map1To1 should stream live");
    assert!(matches!(live.volume, WorkVolume::Dynamic { blocked_by } if blocked_by == [mapped.clone()]));
    assert!(matches!(live.work, WorkKind::Dynamic));
    Ok(())
}
