//! Which ready stages may be sealed from an equal earlier result.
//!
//! Value reuse is automatic for eligible operations (docs/requirements.md):
//! not actors, not secret readers, not ready-ordered, not temporary, and not
//! a forced recomputation (failures, refresh, volatile SQL). A stage that only
//! recomputes part of a node (a selection or a refresh mask) is checked by
//! lineage, because its result is a patch, not a whole scope.
use crate::{CacheRule, ExecutionPlan};
use tl_catalog::{Answers, NodePlanState, Reason};
use tl_core::{Hash, Result};
use tl_graph::NodeId;
use tl_work::{MaskSpec, WorkKind};

impl ExecutionPlan {
    /// Mark what this run computes with its own name. Two runs over the same
    /// inputs can answer differently, also when one of them never publishes.
    /// `indexed` tells that its workers store single answers: without them a
    /// later run could not tell which rows a selection has repeated.
    pub fn name_answers(&mut self, run: &str, indexed: bool) {
        let nodes = self.resolved.nodes.values_mut().map(|node| &mut node.answers);
        for answers in nodes.chain(self.waiting.values_mut()) {
            if !indexed && answers.renewed() {
                answers.renew();
            }
            Answers::name(&mut answers.marks, run);
            Answers::name(&mut answers.below, run);
        }
        for marks in self.answers.values_mut() {
            if !indexed && Answers::is_new(marks) {
                marks.truncate(1);
            }
            Answers::name(marks, run);
        }
        for stage in &mut self.stages {
            if !stage.answers.is_empty() {
                stage.answers.clone_from(&self.resolved.nodes[&stage.node_id].answers.marks);
            }
        }
    }

    pub fn value_key(&self, stage: usize) -> Result<Option<Hash>> {
        let work = &self.stages[stage];
        let id = &work.node_id;
        let node = &self.graph.nodes[id];
        let recomputed = match &self.resolved.nodes[id].state {
            NodePlanState::New => true,
            NodePlanState::Stale(reasons) => reasons.iter().all(|r| {
                matches!(r, Reason::OpCodeChanged | Reason::ArgsOrSqlChanged | Reason::UpstreamChanged)
            }),
            _ => false,
        };
        if !recomputed
            || !matches!(work.mask, MaskSpec::None)
            || !matches!(work.work, WorkKind::Chunked(_) | WorkKind::Blocks(_) | WorkKind::Bucketed)
            || !node.secret_names().is_empty()
            || node.persist == tl_graph::PersistMode::Ephemeral
            || self.cache.iter().any(|rule| overrides(rule, id))
        {
            return Ok(None);
        }
        let key = tl_catalog::value_key(node, |input, port| {
            self.resolved.nodes.get(input)?.tables.get(port)?.root.as_ref()
        })?;
        // A result of other answers is not this one, even over equal inputs.
        let marks = &self.resolved.nodes[id].answers.marks;
        Ok(key.map(|key| match marks.as_slice() {
            [] => key,
            marks => tl_core::digest("value-answers-v1", std::iter::once(&key).chain(marks)),
        }))
    }
}

/// Explicit cache statements are honored as written: KEEP binds a prior
/// result and refresh forces a recomputation, so neither takes the value path.
fn overrides(rule: &CacheRule, id: &NodeId) -> bool {
    match rule {
        CacheRule::Keep { node, .. } | CacheRule::Port { node, .. } => node == id,
        CacheRule::Refresh(node, _) | CacheRule::Unrefresh(node, _) => node == id,
        CacheRule::Unkeep(_) | CacheRule::UnrefreshAll => true,
    }
}
