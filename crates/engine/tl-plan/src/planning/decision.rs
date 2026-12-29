//! What the planner knows about one operation before any work starts.
use crate::facts::Projection;
use crate::{Reason, Recovery, ResolvedNode};
use tl_core::{Hash, Map, Set};
use tl_graph::PortId;
use tl_types::{Answers, CompletionProof, MaskSpec, TableChanges, TableHandle, WorkIndex};

#[derive(Default)]
pub(super) struct Decision<'a> {
    pub snapshot: Hash,
    pub previous: Option<&'a ResolvedNode>,
    pub(super) before: Option<&'a TableHandle>,
    pub immutable: Option<ResolvedNode>,
    pub source: Option<TableHandle>,
    pub seal: Option<&'a CompletionProof>,
    pub reuse: Option<&'a CompletionProof>,
    pub recovery: Option<&'a Recovery>,
    pub reasons: Vec<Reason>,
    pub mask: MaskSpec,
    pub whole_refresh: bool,
    pub answers: Answers,
    /// The execution that a whole refresh replaces as a whole.
    pub replaces: Option<&'a Hash>,
    pub pending: bool,
    pub forced: bool,
    pub append: Option<&'a WorkIndex>,
    pub(super) edit: Option<&'a WorkIndex>,
    /// Changed positions of a result that an earlier attempt accepted.
    pub(super) patched: Map<PortId, TableChanges>,
}

impl Decision<'_> {
    pub(super) fn projection(&self, port: &str) -> Projection<'_> {
        let root = self
            .source
            .as_ref()
            .or_else(|| self.seal?.ports.get(port))
            .or_else(|| self.immutable.as_ref()?.tables.get(port)?.root.as_ref());
        let ready = self
            .seal
            .and_then(|proof| proof.coverage.ready.as_ref())
            .or_else(|| self.immutable.as_ref()?.tables.get(port)?.ready.as_ref());
        Projection { ready, snapshot: &self.snapshot, root }
    }

    /// The version that later calls of the same actors depend on.
    pub(super) fn state(&self) -> &str {
        let copied = self.immutable.as_ref().and_then(|node| node.actors.as_ref());
        copied.unwrap_or_else(|| self.seal.map_or(&self.snapshot, |proof| &proof.execution))
    }

    pub(super) fn unknown(&self) -> bool {
        self.forced
            || self.pending
            || (self.seal.is_none() && self.source.is_none() && self.immutable.is_none())
    }

    pub fn hit(&self, ports: &Set<&str>) -> bool {
        self.immutable.is_some()
            || self
                .seal
                .is_some_and(|c| !c.available.is_empty() && ports.iter().all(|p| c.available.contains(*p)))
    }
}
