#[path = "../../tl-plan/tests/support/audio.rs"]
mod audio;
#[path = "../../tl-plan/tests/support/edits.rs"]
mod edits;
#[path = "../../tl-plan/tests/support/mod.rs"]
mod support;

use audio::plan;
use edits::{chain, delta, edited, finish};
use tl_coord::WorkCursor;
use tl_core::{Error, Map, Result, Set};
use tl_job::{Execution, JobInput};
use tl_work::{ChangedUnit, UnitKey, WorkVolume};

#[test]
fn assignments_follow_refined_roots_and_reject_pages_from_different_results() -> Result<()> {
    let (req, input, ids) = chain();
    let (base, facts) = edited(&req, &input, &ids, 8)?;
    let admitted = plan(&req, &base, facts)?;
    assert!(WorkCursor::open(&admitted, 1, 1, 1024).is_err());
    let mut previous = Set::<String>::new();
    let mut earlier = None;
    for (generation, positions, value) in
        [(1, "a", "new"), (2, "a", "new"), (2, "b", "new"), (2, "b", "other")]
    {
        let mut p = admitted.clone();
        let mut done = finish(&p, 0, value);
        let mut change = delta(&ids[0].0, value, 1);
        change.selection.generation = generation;
        change.selection.root = positions.into();
        done.changes.insert(String::new(), change);
        assert_eq!(p.complete_stage(done)?, [1]);
        assert!(WorkCursor::open(&p, 0, 1, 1024).is_err());
        let mut cursor = WorkCursor::open(&p, 1, 1, 1024)?;
        let token = cursor.next_request().unwrap().0.to_owned();
        let unit = UnitKey::Chunk("499999".into());
        let page = [(ChangedUnit { unit: unit.clone(), positions: "bit-99999".into(), rows: 1 }, None)];
        for stale in &previous {
            assert!(matches!(cursor.accept(&p, stale, page.clone()), Err(Error::PlanStale)));
        }
        if let Some(old) = earlier.replace(p.clone()) {
            assert!(matches!(cursor.accept(&old, &token, page.clone()), Err(Error::PlanStale)));
        }
        let stage = cursor.accept(&p, &token, page)?;
        assert!(previous.insert(token));
        assert!(cursor.next_request().is_none());
        assert!(matches!(stage.volume, WorkVolume::Exact { chunks: 1, rows_upper_bound: 1 }));
        let operation = p.graph.nodes[&ids[1]].clone();
        let inputs = operation
            .inputs
            .keys()
            .map(|slot| (slot.clone(), JobInput::Peer { worker: Default::default(), stream: "row".into() }))
            .collect::<Map<_, _>>();
        Execution {
            binaries: Default::default(),
            stage,
            operation,
            inputs,
            units: Set::from([unit]),
            execution: "embed".into(),
            dependencies: p.resolved.nodes[&ids[1]].snapshot_hash.clone(),
            auto_pricing: None,
        }
        .validate()?;
        let same = finish(&p, 1, &ids[1].0);
        assert!(p.complete_stage(same)?.is_empty());
        assert!(WorkCursor::open(&p, 2, 1, 1024).is_err());
    }
    Ok(())
}

#[test]
fn an_outstanding_page_does_not_block_independent_completions() -> Result<()> {
    let (mut req, input, mut ids) = chain();
    let target = req.targets[0].clone();
    let sibling = audio::map(&mut req, &input, "independent");
    req.targets.push(target);
    ids.push(sibling.clone());
    let (base, facts) = edited(&req, &input, &ids, 1)?;
    let mut p = plan(&req, &base, facts)?;
    let position = |id| p.stages.iter().position(|stage| &stage.node_id == id).unwrap();
    let branch = position(&sibling);
    let first = position(&ids[0]);
    let mut cursor = WorkCursor::open(&p, branch, 1, 1024)?;
    let token = cursor.next_request().unwrap().0.to_owned();
    let same = finish(&p, first, &ids[0].0);
    assert!(p.complete_stage(same)?.is_empty());
    let page = [(ChangedUnit { unit: UnitKey::Chunk("row".into()), positions: "bit".into(), rows: 1 }, None)];
    let job = cursor.accept(&p, &token, page)?;
    assert_eq!(job.node_id, sibling);
    Ok(())
}
