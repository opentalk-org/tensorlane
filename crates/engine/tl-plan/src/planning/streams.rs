//! Which stages can read their inputs from a producer that is still running.
use super::decisions::Decisions;
use super::{domains, versions};
use crate::{NodePlanState, Plan};
use tl_core::{Error, Result, Set};
use tl_graph::{InvocationScope, NodeId, OpKind, OpNode, PersistMode};
use tl_types::{MaskSpec, RowFilter, StageWork, WorkKind, WorkVolume};

/// Whether readers can take this output only from its running producer.
pub(super) fn only_live(node: &OpNode, decisions: &Decisions<'_>) -> bool {
    let ports: Set<_> = node.outputs.keys().map(String::as_str).collect();
    node.persist == PersistMode::Ephemeral && !decisions[&node.id].hit(&ports)
}

impl Plan {
    /// Rows outside a selection keep their stored results, but a temporary
    /// input is only ever delivered whole and once.
    pub fn check_selections(&self) -> Result<()> {
        for (index, stage) in self.stages.iter().enumerate() {
            let id = &stage.node_id;
            let live = |id: &NodeId| {
                self.graph.nodes[id].persist == PersistMode::Ephemeral
                    && !matches!(self.resolved.nodes[id].state, NodePlanState::Cached)
            };
            let MaskSpec::PushdownSql(actions) = &stage.mask else { continue };
            let selects = actions.iter().any(|a| a.predicate().is_some() && !a.undo());
            // An actor's own stage repeats the mask of its first call.
            if !matches!(stage.work, WorkKind::Actor(_))
                && (selects || !versions::rolls_back(&stage.mask))
                && !self.whole_refresh(index)
                && let Some(input) = self.graph.nodes[id].inputs.values().find(|r| live(&r.node))
            {
                return Err(Error::Planning(format!(
                    "{id} cannot refresh selected rows because its input {} is temporary",
                    input.node
                )));
            }
        }
        Ok(())
    }

    /// Reused readers of temporary outputs are attached provisionally too.
    /// Their execution must wait for the reuse decision at producer closure.
    pub fn stream_stage(&self, index: usize) -> Option<StageWork> {
        let stage = self.stages.get(index)?;
        let id = &stage.node_id;
        let op = &self.graph.nodes[id];
        let masked = !matches!(stage.mask, MaskSpec::None);
        if self.report.pending.contains(id) {
            return None;
        }
        // A whole-scope refresh consumes every member. A temporary parent
        // must still have a subscriber. Preserve the logical mask on the plan
        // so propagation cannot reuse the previous child at producer seal.
        if masked && (!self.whole_refresh(index) || !matches!(op.kind, OpKind::Compute { .. })) {
            return None;
        }
        // Length blockers and open producers differ: an inline input can
        // supply a logical length before its physical rows exist. A sealed
        // input is read from storage beside the remaining live inputs.
        let blocked_by = op
            .inputs
            .values()
            .map(|r| &r.node)
            .filter(|id| {
                !matches!(self.resolved.nodes[*id].state, NodePlanState::Cached | NodePlanState::Completed)
            })
            .cloned()
            .collect::<Set<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let ephemeral = blocked_by.iter().any(|id| self.graph.nodes[id].persist == PersistMode::Ephemeral);
        if domains::order_barrier(self, op, &blocked_by) {
            return None;
        }
        if self.graph.gathers_ancestor(op) {
            return None;
        }
        if !ephemeral {
            let completion = (op.ready_scope().is_some()
                || matches!(&op.kind,OpKind::Compute { call, .. }
                if call.scope == InvocationScope::Global))
                && blocked_by.iter().any(|id| self.graph.nodes[id].concurrent_map());
            // Knowing the row count does not mean the producer's payload is
            // available. Forward fresh, complete row maps even when retained.
            // Value reuse streams fresh rows as they are emitted.
            let rows = op.stream_driver().is_some() && matches!(stage.row_filter, RowFilter::All);
            let auto_stream = blocked_by.iter().any(|id| self.auto_pricing.contains_key(id));
            if masked
                || self.reuse.contains_key(id)
                || matches!(stage.volume, WorkVolume::Exact { .. })
                    && !op.has_side_inputs()
                    && !completion
                    && !rows
                    && !auto_stream
            {
                return None;
            }
        }
        // An actor steps over stored rows. Only a temporary parent, which is
        // never stored, has to reach it live.
        if !op.actors.is_empty() && !ephemeral || !op.pulls_from(&blocked_by) {
            return None;
        }
        let mut provisional = stage.clone();
        provisional.mask = MaskSpec::None;
        provisional.volume = WorkVolume::Dynamic { blocked_by };
        provisional.work = if op.stream_driver().is_some() || matches!(op.kind, OpKind::Union) {
            WorkKind::Dynamic
        } else if matches!(&op.kind, OpKind::Compute { call, .. } if call.scope == InvocationScope::Once) {
            WorkKind::Source
        } else {
            WorkKind::Bucketed
        };
        Some(provisional)
    }
}
