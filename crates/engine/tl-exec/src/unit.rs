//! The logical units of a task, and the positions reached inside them.
//! Structural checks only. The host authenticates every referenced page.
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map};
use tl_graph::{InvocationScope, OpKind, OpNode, PortId};
use tl_run::ArtifactId;

pub type BucketKey = String;
/// Argument slot to the consumed logical row count and observed EOF.
/// The enclosing task binds the ordered input versions.
pub type IteratorPositions = Map<String, (u64, bool)>;

/// One range of driving rows. `tl_types::UnitKey` instead names the cached
/// result of a stage or partition.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum UnitRef {
    Chunk(Hash),
    Global,
    Bucket(BucketKey),
}

/// A unit in driving order. Its length is known unless a producer is still
/// writing it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AssignedUnit {
    pub unit: UnitRef,
    pub rows: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cursor {
    pub position: u64,
    /// Input prefix, or output prefix including its emission keys.
    pub digest: Hash,
    pub closed: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointRef {
    pub state: ArtifactId,
    pub input_digest: Hash,
    pub executable: Hash,
    pub sequence: u64,
    pub attempt: u64,
    /// Root of the ordered trace, samples, codec, iteration and RNG/actor state.
    pub context: Hash,
    pub consumed: Map<String, Cursor>,
    pub emitted: Map<PortId, Cursor>,
    pub routing: Option<Hash>,
}

impl UnitRef {
    pub fn matches(&self, op: &OpNode) -> bool {
        if self.key().is_empty() {
            return false;
        }
        let OpKind::Compute { call, .. } = &op.kind else { return matches!(self, Self::Chunk(_)) };
        match call.scope {
            InvocationScope::Once | InvocationScope::Global => matches!(self, Self::Global),
            InvocationScope::Row => matches!(self, Self::Chunk(_)),
            InvocationScope::Keyed { keys } => keys > 0 && matches!(self, Self::Bucket(_)),
            InvocationScope::Window { count, .. } | InvocationScope::Ranks { count, .. } => {
                count > 0 && matches!(self, Self::Bucket(_))
            }
        }
    }

    /// Scope-local checkpoint key. Each operation has one kind of unit.
    pub fn key(&self) -> &str {
        match self {
            Self::Global => "global",
            Self::Chunk(key) | Self::Bucket(key) => key,
        }
    }
}

/// Routes are recorded exactly when the operation chooses between its ports.
pub(crate) fn routing(op: &OpNode, routes: Option<&Hash>) -> bool {
    match routes {
        Some(root) => op.routes_alternatives() && !root.is_empty(),
        None => !op.routes_alternatives(),
    }
}

impl CheckpointRef {
    pub fn matches(&self, op: &OpNode, attempt: u64) -> bool {
        self.attempt == attempt
            && self.sequence > 0
            && self.executable == op.op_hash
            && !self.state.0.is_empty()
            && !self.context.is_empty()
            && !self.input_digest.is_empty()
            && routing(op, self.routing.as_ref())
            && self.consumed.keys().eq(op.inputs.keys())
            && self.emitted.keys().eq(op.outputs.keys())
            && self.consumed.values().chain(self.emitted.values()).all(|c| !c.digest.is_empty())
    }

    pub fn advances(&self, old: &Self) -> bool {
        self.sequence > old.sequence
            && self.attempt >= old.attempt
            && self.executable == old.executable
            && self.input_digest == old.input_digest
            && progresses(&old.consumed, &self.consumed)
            && progresses(&old.emitted, &self.emitted)
            && (self.routing == old.routing
                || self.emitted.iter().any(|(port, c)| c.position > old.emitted[port].position))
    }
}

fn progresses(prior: &Map<String, Cursor>, next: &Map<String, Cursor>) -> bool {
    prior.len() == next.len()
        && prior.iter().all(|(slot, a)| {
            next.get(slot).is_some_and(|b| {
                if a.closed {
                    a == b
                } else {
                    b.position > a.position || (b.position == a.position && b.digest == a.digest)
                }
            })
        })
}
