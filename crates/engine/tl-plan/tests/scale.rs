//! Synthetic sealed summaries. These cases measure the size of the logical
//! plan and exercise the real planning transitions without reading payloads.
#[path = "support/audio.rs"]
mod audio;
mod support;

use audio::{clips, plan, proof, root, source};
use support::Base;
use tl_core::{Error, Map, Result};
use tl_plan::{BaseSnapshot, Recovery};
use tl_plan::{CacheRule, derive_keys, finalize_plan};
use tl_types::{MaskSpec, TableChanges, WorkIndex, WorkVolume};

#[test]
fn the_same_graph_has_bounded_hit_edit_and_recovery_metadata() -> Result<()> {
    let (req, input, id) = clips();
    for rows in [50_000_000_u64, 10_000_000_000, 50_000_000_000] {
        let blocks = rows.div_ceil(100_000);
        let mut facts = source(&input, "old", "audio", "labels");
        let table = facts.sources.get_mut(&input).unwrap();
        table.rows = rows;
        table.blocks = blocks;
        facts.certificates.insert(input.clone(), proof("old", table.clone()));
        let mut base = Base::default();
        let cold = plan(&req, &base, facts.clone())?;
        assert_eq!(cold.stages().len(), 1);
        assert!(matches!(cold.stages()[0].volume,
            WorkVolume::Exact {chunks,rows_upper_bound} if chunks == blocks && rows_upper_bound == rows));
        base.nodes = cold.resolved().nodes.clone();
        let previous = base.nodes[&id].snapshot_hash.clone();
        let result = tl_types::TableHandle { rows, blocks, ..root("text", &["transcript"]) };
        facts.certificates.insert(id.clone(), proof(&previous, result));
        let hit = plan(&req, &base, facts.clone())?;
        assert!(hit.stages().is_empty());
        assert_eq!(hit.reuse()[&id].coverage.completed, rows);
        assert!(format!("{:?}", hit.resolved()).len() < 4096);
        base.nodes = hit.resolved().nodes.clone();

        let table = facts.sources.get_mut(&input).unwrap();
        table.content = "edited".into();
        table.columns[0] = "one changed cell".into();
        facts.certificates.insert(input.clone(), proof("edited", table.clone()));
        let full = plan(&req, &base, facts.clone())?;
        let current = full.resolved().nodes[&id].snapshot_hash.clone();
        let selection = WorkIndex { root: "last-position".into(), generation: 1, units: 1, rows: 1 };
        facts.changes.insert(
            id.clone(),
            TableChanges { columns: Default::default(), previous, current: current.clone(), selection },
        );
        let sparse = plan(&req, &base, facts.clone())?;
        assert_eq!(sparse.stages().len(), 1);
        assert!(matches!(sparse.stages()[0].volume, WorkVolume::Exact { chunks: 1, rows_upper_bound: 1 }));
        assert_ne!(sparse.plan_hash(), full.plan_hash());
        assert!(serde_json::to_vec(&sparse.stages()).unwrap().len() < 1024);
        facts.changes.get_mut(&id).unwrap().selection.generation += 1;
        assert_ne!(sparse.plan_hash(), plan(&req, &base, facts.clone())?.plan_hash());

        facts.changes.clear();
        let remaining = WorkIndex { root: "unfinished".into(), generation: 2, units: blocks, rows };
        facts.recovered.insert(
            id.clone(),
            Recovery {
                lineage: id.clone(),
                executable: req.graph.nodes[&id].op_hash.clone(),
                dependencies: current,
                checked_epoch: 0,
                execution: "verified-prefix".into(),
                remaining: remaining.clone(),
            },
        );
        let retry = plan(&req, &base, facts)?;
        assert_eq!(retry.resolved().nodes[&id].execution.as_deref(), Some("verified-prefix"));
        assert!(matches!(&retry.stages()[0].mask, MaskSpec::Pages(index) if *index == remaining));
        assert!(serde_json::to_vec(&retry.stages()).unwrap().len() < 1024);
    }
    Ok(())
}

#[test]
fn facts_read_for_another_head_never_admit_work() -> Result<()> {
    let (req, input, _) = clips();
    let base = Base::default();
    let original = BaseSnapshot::from(&base);
    let (_, spec) = derive_keys(&req, &original)?;
    let mut facts = source(&input, "a", "pcm", "label");
    facts.binding = spec.binding;
    let head = "other".to_owned();
    for changed in
        [BaseSnapshot { destination: Some(&head), ..original }, BaseSnapshot { generation: 7, ..original }]
    {
        let (keys, _) = derive_keys(&req, &changed)?;
        assert!(matches!(
            finalize_plan(keys, &facts, &Map::new(), &Default::default()),
            Err(Error::PlanStale)
        ));
    }
    Ok(())
}

#[test]
fn equal_counts_do_not_prove_row_alignment_or_a_rollback_base() -> Result<()> {
    let (mut req, input, id) = clips();
    let mut base = Base::default();
    let mut facts = source(&input, "old", "audio", "label");
    base.nodes = plan(&req, &base, facts.clone())?.resolved().nodes.clone();
    let mut result = root("text", &["transcript"]);
    result.domain = "reordered".into();
    let seal = proof(&base.nodes[&id].snapshot_hash, result);
    facts.certificates.insert(id.clone(), seal);
    assert_eq!(plan(&req, &base, facts.clone())?.stages().len(), 1);
    let node = base.nodes.get_mut(&id).unwrap();
    node.overrides = true;
    node.execution = Some("original".into());
    req.cache.push(CacheRule::UnrefreshAll);
    assert!(matches!(plan(&req, &base, facts.clone()), Err(Error::VersionGone(_))));
    facts.certificates.get_mut(&id).unwrap().overrides = true;
    assert!(matches!(plan(&req, &base, facts), Err(Error::VersionGone(_))));
    Ok(())
}

#[test]
fn linked_retry_keeps_the_original_inputs_and_execution() -> Result<()> {
    let (mut req, input, id) = clips();
    let base = Base::default();
    let mut facts = source(&input, "v1", "audio", "labels");
    let cold = plan(&req, &base, facts.clone())?;
    let saved = Recovery {
        lineage: id.clone(),
        executable: req.graph.nodes[&id].op_hash.clone(),
        dependencies: cold.resolved().nodes[&id].snapshot_hash.clone(),
        checked_epoch: 0,
        execution: "verified-prefix".into(),
        remaining: WorkIndex { root: "remaining".into(), units: 1, rows: 1, generation: 1 },
    };
    facts.recovered.insert(id.clone(), saved.clone());
    req.retry = Some(tl_plan::RetrySpec { run_id: "failed".into(), ..Default::default() });
    let (_, spec) = derive_keys(&req, &(&base).into())?;
    assert_eq!(spec.retry.as_deref(), Some("failed"));
    let p = plan(&req, &base, facts)?;
    assert_eq!(p.resolved().nodes[&id].execution.as_deref(), Some("verified-prefix"));

    let mut edited = source(&input, "v2", "different-audio", "labels");
    edited.recovered.insert(id.clone(), saved);
    assert!(matches!(plan(&req, &base, edited.clone()), Err(Error::PlanStale)));
    req.retry = None;
    let fresh = plan(&req, &base, edited)?;
    assert!(fresh.resolved().nodes[&id].execution.is_none());
    Ok(())
}
