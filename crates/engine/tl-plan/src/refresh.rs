//! What the ordered cache statements select for each operation.
use tl_core::Map;
use tl_graph::{NodeId, OpNode};
use tl_types::{Answers, MaskSpec, SliceAction};

use crate::CacheRule;

/// Retain only the ordered actions after the last whole-table rollback.
#[derive(Clone, Default)]
pub(crate) struct Slices {
    pub(crate) clear: bool,
    pub(crate) conditional: bool,
    actions: Vec<SliceAction>,
}

impl Slices {
    /// A whole-table UNREFRESH and nothing after it.
    pub(crate) fn undoes(&self) -> bool {
        self.clear && self.actions.is_empty()
    }

    /// Put the marks of what this run computes in front of the earlier ones.
    /// `all` tells that every call runs, whatever was selected.
    pub(crate) fn mark(&self, answers: &mut Answers, all: bool) {
        let whole = |a: &SliceAction| matches!(a, SliceAction::Whole { undo: false });
        if self.clear {
            answers.marks.clone_from(&answers.below);
        }
        // Restored rows are not computed, so nothing marks which they are.
        if all || self.actions.iter().any(|a| a.undo() || whole(a)) {
            answers.renew();
        } else if !self.actions.is_empty() {
            answers.extend();
        }
    }

    pub(crate) fn mask(mut self, restore_base: bool) -> MaskSpec {
        if restore_base {
            self.actions.insert(0, SliceAction::Whole { undo: true });
        }
        if self.actions.is_empty() { MaskSpec::None } else { MaskSpec::PushdownSql(self.actions) }
    }
}

#[derive(Default)]
pub(crate) struct Refreshes {
    clear_all: bool,
    nodes: Map<NodeId, Slices>,
}

impl Refreshes {
    pub(crate) fn new(cache: &[CacheRule]) -> Self {
        let mut index = Self::default();
        for rule in cache {
            match rule {
                CacheRule::UnrefreshAll => {
                    index.clear_all = true;
                    index.nodes.clear();
                }
                CacheRule::Port { node, port, predicate, fields, undo } => {
                    let slices = index.nodes.entry(node.clone()).or_default();
                    slices.conditional = true;
                    slices.actions.push(SliceAction::Port {
                        port: port.clone(),
                        predicate: predicate.clone(),
                        fields: fields.clone(),
                        undo: *undo,
                    });
                }
                CacheRule::Refresh(id, predicate) => {
                    let slices = index.nodes.entry(id.clone()).or_default();
                    slices.conditional |= predicate.is_some();
                    slices.actions.push(
                        predicate
                            .clone()
                            .map(SliceAction::Refresh)
                            .unwrap_or(SliceAction::Whole { undo: false }),
                    );
                }
                CacheRule::Unrefresh(id, Some(sql)) => {
                    let slices = index.nodes.entry(id.clone()).or_default();
                    slices.conditional = true;
                    slices.actions.push(SliceAction::Unrefresh(sql.clone()));
                }
                CacheRule::Unrefresh(id, None) => {
                    index.nodes.insert(id.clone(), Slices { clear: true, ..Slices::default() });
                }
                _ => {}
            }
        }
        index
    }

    pub(crate) fn take(&mut self, id: &NodeId) -> Slices {
        let mut slices = self.nodes.remove(id).unwrap_or_default();
        slices.clear |= self.clear_all;
        slices
    }
}

pub(crate) fn cache_targets_node(cache: &[CacheRule], node: &OpNode) -> bool {
    cache.iter().any(|rule| match rule {
        CacheRule::Keep { node: target, .. }
        | CacheRule::Refresh(target, _)
        | CacheRule::Unrefresh(target, _)
        | CacheRule::Port { node: target, .. } => target == &node.id,
        CacheRule::Unkeep(hash) => hash == &node.op_hash,
        CacheRule::UnrefreshAll => false,
    })
}
