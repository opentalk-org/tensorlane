//! Synthetic sealed summaries with real planner dependencies. No input or
//! output payload is needed to exercise a change through a chain of maps.
use super::audio::{clips, map, plan, proof, root, source};
use super::support::Base;
use tl_core::{Map, Result};
use tl_graph::NodeId;
use tl_plan::ProbeResult;
use tl_plan::{Plan, PlanRequest, StageCompletion};
use tl_types::{TableChanges, TableHandle, WorkIndex};

pub const ROWS: u64 = 50_000_000_000;

pub fn table(name: &str) -> TableHandle {
    TableHandle { rows: ROWS, blocks: ROWS / 100_000, ..root(name, &[name]) }
}

pub fn delta(old: &str, new: &str, rows: u64) -> TableChanges {
    TableChanges {
        columns: Default::default(),
        previous: old.into(),
        current: new.into(),
        selection: WorkIndex { root: format!("positions-{new}"), generation: 1, units: 1, rows },
    }
}

pub fn chain() -> (PlanRequest, NodeId, Vec<NodeId>) {
    let (mut req, source, first) = clips();
    let second = map(&mut req, &first, "embed");
    let third = map(&mut req, &second, "classify");
    (req, source, vec![first, second, third])
}

pub fn edited(
    req: &PlanRequest,
    input: &NodeId,
    operations: &[NodeId],
    rows: u64,
) -> Result<(Base, ProbeResult)> {
    let mut facts = source(input, "original", "audio", "label");
    let mut base = Base::default();
    let original = facts.sources.get_mut(input).unwrap();
    original.rows = ROWS;
    original.blocks = ROWS / 100_000;
    facts.certificates.insert(input.clone(), proof("original", original.clone()));
    for id in operations {
        let p = plan(req, &base, facts.clone())?;
        let old = proof(&p.resolved().nodes[id].snapshot_hash, table(&id.0));
        facts.certificates.insert(id.clone(), old);
    }
    let warm = plan(req, &base, facts.clone())?;
    assert!(warm.stages().is_empty());
    base.nodes = warm.resolved().nodes.clone();
    let edit = facts.sources.get_mut(input).unwrap();
    edit.content = "edited".into();
    edit.columns[0] = "changed".into();
    facts.certificates.insert(input.clone(), proof("edited", edit.clone()));
    facts.changes.insert(input.clone(), delta("original", "edited", rows));
    Ok((base, facts))
}

pub fn finish(p: &Plan, stage: usize, output: &str) -> StageCompletion {
    let node = &p.stages()[stage].node_id;
    StageCompletion {
        stage,
        plan_hash: p.plan_hash().clone(),
        proof: proof(&p.resolved().nodes[node].snapshot_hash, table(output)),
        changes: Map::new(),
    }
}
