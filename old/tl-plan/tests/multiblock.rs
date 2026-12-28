#[path = "support/audio.rs"]
mod audio;
#[path = "support/edits.rs"]
mod edits;
mod support;

use audio::{clips, map, op, plan, proof, source};
use edits::{ROWS, chain, edited, finish};
use support::Base;
use tl_catalog::{ProbeResult, TableRoot};
use tl_core::{Error, Result, digest};
use tl_graph::{InputSpec, OpKind};
use tl_plan::{CacheRule, ExecutionPlan, PlanRequest};
use tl_work::{MaskSpec, WorkKind, WorkVolume};

fn dense(rows: u64, blocks: u64, domain: &str) -> Result<ExecutionPlan> {
    let (request, source_id, _) = clips();
    let mut facts = source(&source_id, "values", "audio", "label");
    let input = facts.sources.get_mut(&source_id).unwrap();
    input.rows = rows;
    input.blocks = blocks;
    input.domain = domain.into();
    facts.certificates.insert(source_id, proof("values", input.clone()));
    plan(&request, &Base::default(), facts)
}

fn assigned(plan: &ExecutionPlan, index: usize, rows: u64) -> Result<String> {
    let stage = plan.assignment_stage(index)?;
    assert!(matches!(stage.mask, MaskSpec::None));
    let WorkKind::Chunked(chunks) = stage.work else { panic!("unresolved map assignment") };
    let [chunk] = &chunks[..] else { panic!("expected one logical domain") };
    assert_eq!(chunk.rows, rows);
    assert!(matches!(stage.volume,
        WorkVolume::Exact { chunks: 1, rows_upper_bound } if rows_upper_bound == rows));
    Ok(chunk.hash.clone())
}

#[test]
fn dense_domain_has_one_streaming_assignment_and_no_block_inventory() -> Result<()> {
    for (rows, blocks) in [(0, 0), (0, 3), (1, 1), (2048, 1), (2049, 2), (ROWS, 1 << 35)] {
        let p = dense(rows, blocks, "ordered-clips")?;
        let key = assigned(&p, 0, rows)?;
        assert_eq!(key, digest("assigned-block", ["ordered-clips", "0"]), "key bound to layout");
        assert!(matches!(p.stages[0].volume,
            WorkVolume::Exact { chunks, rows_upper_bound } if chunks == blocks && rows_upper_bound == rows));
        assert!(matches!(&p.stages[0].work, WorkKind::Blocks(roots) if roots == &["ordered-clips"]));
    }
    let key = assigned(&dense(2049, 2, "one")?, 0, 2049)?;
    assert_eq!(key, assigned(&dense(2049, 8, "one")?, 0, 2049)?);
    assert_ne!(key, assigned(&dense(2049, 2, "two")?, 0, 2049)?, "ignored domain");
    Ok(())
}

#[test]
fn mismatched_driver_cannot_replace_the_admitted_domain() -> Result<()> {
    for field in ["rows", "blocks", "domain", "missing"] {
        let mut p = dense(2049, 2, "admitted")?;
        let row = &p.graph.nodes[&p.stages[0].node_id].inputs["row"];
        let table = p.resolved.nodes.get_mut(&row.node).unwrap().tables.get_mut("").unwrap();
        let root = table.root.as_mut().unwrap();
        match field {
            "rows" => root.rows += 1,
            "blocks" => root.blocks += 1,
            "domain" => root.domain = "replacement".into(),
            _ => table.root = None,
        }
        assert!(matches!(p.assignment_stage(0), Err(Error::PlanStale)), "accepted wrong {field}");
    }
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
        let root = TableRoot::literal(&request.graph.nodes[&input])?;
        facts.certificates.insert(input, proof(&root.content, root.clone()));
        let retained = plan(&request, &Base::default(), facts)?;
        assert_eq!(retained.stages.len(), 1);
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
    let hash = p.plan_hash.clone();
    p.complete_stage(finish(&p, 0, "fresh"))?;
    assigned(&p, 1, ROWS)?;
    assert_eq!(p.plan_hash, hash);
    // The edit changed the refreshed node's inputs, so its previous output
    // is no starting view for a predicate: every parent executes, exactly
    // like a whole refresh, instead of keeping an unresolvable mask.
    for predicate in [None, Some("value IS NULL".to_owned())] {
        req.cache = vec![CacheRule::Refresh(ids[0].clone(), predicate.clone())];
        let refreshed = plan(&req, &base, facts.clone())?;
        assert!(!refreshed.reuse.contains_key(&ids[0]), "{predicate:?}");
        assigned(&refreshed, 0, ROWS)?;
    }
    Ok(())
}
