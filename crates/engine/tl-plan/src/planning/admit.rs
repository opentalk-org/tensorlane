//! Stages added during execution: a loop's next iteration.
use super::propagation::{Frontier, Release};
use crate::Plan;
use crate::facts::Projection;
use tl_core::{Error, Map, Result};

/// Resolve a stage added during execution whose parents have all sealed.
/// It has no earlier result, so it is always runnable.
pub(crate) fn admit(plan: &mut Plan, index: usize) -> Result<()> {
    let producer = plan.stages[index].node_id.clone();
    let (changes, mut next) = (Map::new(), Release::default());
    let frontier = Frontier { plan, producer: &producer, changes: &changes, sealed: Map::new() };
    if frontier.resolve(index, &mut next)?.is_some() || !next.rebound.is_empty() {
        return Err(Error::PlanStale);
    }
    for (i, snapshot, stage) in next.ready {
        plan.resolved.nodes.get_mut(&stage.node_id).ok_or(Error::PlanStale)?.snapshot_hash = snapshot;
        plan.stages[i] = stage;
    }
    Ok(())
}

/// The predicted dependency version of a stage added during execution
/// whose parents are still open, as planning predicts it for any stage. A
/// live reader issued with its producer carries it; the sealed parents
/// replace it at release.
pub(crate) fn predict(plan: &mut Plan, index: usize) -> Result<()> {
    let id = plan.stages[index].node_id.clone();
    let node = &plan.graph.nodes[&id];
    let snapshot = super::versions::snapshot(
        node,
        |slot, parent, port| {
            let parent = plan.resolved.nodes.get(parent)?;
            if tl_graph::is_actor_slot(slot) {
                let state =
                    parent.actors.as_ref().or(parent.execution.as_ref()).unwrap_or(&parent.snapshot_hash);
                return Some(Projection::state(state));
            }
            let table = parent.tables.get(port)?;
            Some(Projection {
                snapshot: &parent.snapshot_hash,
                root: table.root.as_ref(),
                ready: table.ready.as_ref(),
            })
        },
        plan.observations.get(&id),
        |source| plan.resolved.nodes.get(source).map(|node| &node.snapshot_hash),
    )?;
    plan.resolved.nodes.get_mut(&id).ok_or(Error::PlanStale)?.snapshot_hash = snapshot;
    Ok(())
}
