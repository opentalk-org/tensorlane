//! Which groups or windows of an earlier result a stage may keep.
use crate::facts::Projection;
use crate::{Plan, refresh};
use tl_core::{Hash, Map};
use tl_graph::{ComputeShape, InputOrder, OpKind, OutputDelivery};
use tl_types::{CompletionProof, MaskSpec, WorkIndex};

impl Plan {
    /// The earlier execution a job replaces, and whether by a whole REFRESH.
    /// Kept groups can come from a refresh too, which stays undoable.
    pub fn replaces(&self, stage: usize) -> Option<(Hash, bool)> {
        let refreshed = self.execution.propagation.replaces.get(&stage).map(|before| (before.clone(), true));
        refreshed.or_else(|| Some((self.grouped_reuse(stage)?.0.execution.clone(), false)))
    }

    /// The result whose groups or windows may still hold for the new input. An
    /// edit that names its changed groups does not have to compare any rows.
    pub fn compared(&self, stage: usize) -> Option<&CompletionProof> {
        let work = self.stages.get(stage)?;
        let node = self.graph.nodes.get(&work.node_id)?;
        let known = matches!(work.mask, MaskSpec::None | MaskSpec::Pages(_))
            && !self.whole_refresh(stage)
            && !refresh::cache_targets_node(&self.cache, node)
            && work.canonical_op_hash == node.op_hash
            && self.grouped_reuse(stage).is_none();
        (known && node.keeps_scopes()).then(|| self.reuse.get(&node.id))?.filter(|prior| !prior.overrides)
    }

    /// The stored tables that a grouped or windowed call reads, by slot.
    pub fn collected_tables(&self, stage: usize) -> Map<String, Hash> {
        let node = &self.graph.nodes[&self.stages[stage].node_id];
        let OpKind::Compute { call, .. } = &node.kind else { return Default::default() };
        if !node.keeps_scopes() {
            return Default::default();
        }
        let table = |slot: String| {
            let input = node.inputs.get(&slot)?;
            let parent = self.resolved.nodes.get(&input.node)?;
            let root = parent.tables.get(input.port.as_deref().unwrap_or_default())?.root.as_ref()?;
            let stored = self.graph.nodes.get(&input.node).is_some_and(|parent| parent.persist.durable());
            stored.then(|| (slot, root.content.clone()))
        };
        call.collected().into_values().flatten().filter_map(table).collect()
    }

    /// Retain the verified logical bucket mask when the scheduler assigns
    /// the complete ordered input. Every current key still defines a scope.
    pub fn grouped_reuse(&self, stage: usize) -> Option<(&CompletionProof, &WorkIndex)> {
        let stage = self.stages.get(stage)?;
        let MaskSpec::Pages(index) = &stage.mask else { return None };
        let node = self.graph.nodes.get(&stage.node_id)?;
        let OpKind::Compute { shape: ComputeShape::Reduce, call, .. } = &node.kind else { return None };
        Projection::groupings(node)?;
        let prior = self.reuse.get(&node.id)?;
        let table = prior.ports.get("")?;
        if prior.overrides
            || prior.ports.len() != 1
            || index.units > 4096
            || index.units >= table.rows
            || table.rows > 65_536
            || table.rows != prior.coverage.scopes
            || table.blocks > 128
            || refresh::cache_targets_node(&self.cache, node)
            || !node.actors.is_empty()
            || call.output != OutputDelivery::Single
            || call.order != InputOrder::Input
            || node.outputs[""].iter().any(|f| f.ty.contains_blob())
        {
            return None;
        }
        Some((prior, index))
    }
}
