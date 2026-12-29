#[path = "support/audio.rs"]
mod audio;
#[path = "support/edits.rs"]
mod edits;
mod support;

use audio::{clips, map, op, plan, proof, source};
use edits::{ROWS, chain, delta, edited, finish};
use support::Base;
use tl_core::{Map, Result, digest};
use tl_graph::{InputSpec, OpKind};
use tl_plan::ProbeResult;
use tl_plan::{CacheRule, Plan, PlanRequest, StageCompletion};
use tl_types::{MaskSpec, WorkKind, WorkVolume};

fn dense(rows: u64, blocks: u64, domain: &str) -> Result<Plan> {
    let (request, source_id, _) = clips();
    let mut facts = source(&source_id, "values", "audio", "label");
    let input = facts.sources.get_mut(&source_id).unwrap();
    input.rows = rows;
    input.blocks = blocks;
    input.domain = domain.into();
    facts.certificates.insert(source_id, proof("values", input.clone()));
    plan(&request, &Base::default(), facts)
}

fn assigned(plan: &Plan, index: usize, rows: u64) -> Result<String> {
    let stage = plan.assignment_stage(index)?;
    assert!(matches!(stage.mask, MaskSpec::None));
    let WorkKind::Chunk { key, rows: assigned } = stage.work else { panic!("unresolved map assignment") };
    assert_eq!(assigned, rows);
    assert!(matches!(stage.volume,
        WorkVolume::Exact { chunks: 1, rows_upper_bound } if rows_upper_bound == rows));
    Ok(key)
}

#[test]
fn dense_domain_has_one_streaming_assignment_and_no_block_inventory() -> Result<()> {
    for (rows, blocks) in [(0, 0), (0, 3), (1, 1), (2048, 1), (2049, 2), (ROWS, 1 << 35)] {
        let p = dense(rows, blocks, "ordered-clips")?;
        let key = assigned(&p, 0, rows)?;
        assert_eq!(key, digest("assigned-block", ["ordered-clips", "0"]), "key bound to layout");
        assert!(matches!(p.stages()[0].volume,
            WorkVolume::Exact { chunks, rows_upper_bound } if chunks == blocks && rows_upper_bound == rows));
        assert!(matches!(&p.stages()[0].work, WorkKind::Blocks(roots) if roots == &["ordered-clips"]));
    }
    let key = assigned(&dense(2049, 2, "one")?, 0, 2049)?;
    assert_eq!(key, assigned(&dense(2049, 8, "one")?, 0, 2049)?);
    assert_ne!(key, assigned(&dense(2049, 2, "two")?, 0, 2049)?, "ignored domain");
    Ok(())
}

#[test]
fn inline_and_retained_domains_have_the_same_logical_unit() -> Result<()> {
    for rows in [0, 1, 2049] {
        let mut request = PlanRequest::default();
        let values = vec![vec!["7".into()]; rows];
        let input = request.graph.insert(op("inline", OpKind::Input(InputSpec::Inline(values.into()))))?;
        map(&mut request, &input, "transform");
        let mut facts = ProbeResult::default();
        let cold = plan(&request, &Base::default(), facts.clone())?;
        let rows = rows as u64;
        let root = cold.resolved().nodes[&input].tables[""].root.clone().unwrap();
        facts.certificates.insert(input, proof(&root.content, root.clone()));
        let retained = plan(&request, &Base::default(), facts)?;
        assert_eq!(retained.stages().len(), 1);
        assert_eq!(assigned(&cold, 1, rows)?, assigned(&retained, 0, rows)?, "inline key changed");
    }
    Ok(())
}

#[test]
fn only_resolved_unmasked_domains_form_dense_assignments() -> Result<()> {
    let (mut req, source, ids) = chain();
    let (base, facts) = edited(&req, &source, &ids, 1)?;
    let mut p = plan(&req, &base, facts.clone())?;
    let selected = p.assignment_stage(0)?;
    assert!(
        matches!(selected.mask, MaskSpec::Pages(_)) && matches!(selected.work, WorkKind::Blocks(_)),
        "lost selection"
    );
    req.cache = vec![CacheRule::Refresh(ids[0].clone(), None)];
    p = plan(&req, &base, facts.clone())?;
    assert!(p.assignment_stage(1).is_err());
    let hash = p.plan_hash().clone();
    p.complete_stage(finish(&p, 0, "fresh"))?;
    assigned(&p, 1, ROWS)?;
    assert_eq!(p.plan_hash(), &hash);
    // The edit changed the refreshed node's inputs, so its previous output
    // is no starting view for a predicate: every parent executes, exactly
    // like a whole refresh, instead of keeping an unresolvable mask.
    for predicate in [None, Some("value IS NULL".to_owned())] {
        req.cache = vec![CacheRule::Refresh(ids[0].clone(), predicate.clone())];
        let refreshed = plan(&req, &base, facts.clone())?;
        assert!(!refreshed.reuse().contains_key(&ids[0]), "{predicate:?}");
        assigned(&refreshed, 0, ROWS)?;
    }
    Ok(())
}

#[test]
fn a_whole_refresh_behind_a_partial_change_covers_every_row() -> Result<()> {
    let (mut req, source, ids) = chain();
    let (base, facts) = edited(&req, &source, &ids, 1)?;
    req.cache = vec![CacheRule::Refresh(ids[1].clone(), None)];
    let mut p = plan(&req, &base, facts)?;
    let changes = Map::from([(String::new(), delta(&ids[0].0, "fresh", 1))]);
    p.complete_stage(StageCompletion { changes, ..finish(&p, 0, "fresh") })?;
    assigned(&p, 1, ROWS)?;
    Ok(())
}
