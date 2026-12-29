//! What seals a result, and what changed between two of them.
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map, Set};
use tl_graph::PortId;

use crate::handle::TableHandle;

/// Immutable index of changed or unfinished work. The root binds the
/// selected units, masks and verified prefixes. No per-row data.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkIndex {
    pub root: Hash,
    pub units: u64,
    pub rows: u64,
    /// Reclamation epoch at which the index was built.
    pub generation: u64,
}

/// Root of the parent completion bits, exceptions and per-port offsets.
/// A verified prefix is never interchangeable with a sealed bundle.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Coverage {
    pub root: Hash,
    pub scopes: u64,
    pub completed: u64,
    pub order: Hash,
    pub routes: Option<Hash>,
    /// A sparse permutation over the canonical producer rows, only when
    /// subscribers observed a different order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready: Option<Hash>,
}

/// One sealed execution, including *every* output, even empty alternatives.
/// A port whose data is gone can still contribute its logical table.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompletionProof {
    pub execution: Hash,
    pub dependencies: Hash,
    pub coverage: Coverage,
    pub ports: Map<PortId, TableHandle>,
    pub available: Set<PortId>,
    /// Base rows or parent ranges are pinned underneath visible replacements.
    pub overrides: bool,
    /// Reclamation epoch at which availability and permissions were checked.
    pub checked_epoch: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableChanges {
    pub previous: Hash,
    pub current: Hash,
    pub selection: WorkIndex,
    /// Optional narrower positions indexed by sorted changed field ordinals.
    /// Omission always leaves the aggregate selection valid.
    #[serde(with = "pairs")]
    pub columns: Map<Vec<usize>, WorkIndex>,
}

/// Actual replay facts, scoped to one probe. Each sample is a version over
/// the invocations of one `latest()` slot, never a worker-local index.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observations {
    pub order: Option<Hash>,
    pub samples: Map<String, Hash>,
}

/// Records have string keys only, so field ordinals are stored as pairs.
mod pairs {
    use super::{Deserialize, Map, Serialize, WorkIndex};
    use serde::{Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(
        columns: &Map<Vec<usize>, WorkIndex>,
        out: S,
    ) -> Result<S::Ok, S::Error> {
        columns.iter().collect::<Vec<_>>().serialize(out)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        from: D,
    ) -> Result<Map<Vec<usize>, WorkIndex>, D::Error> {
        Vec::deserialize(from).map(|pairs| pairs.into_iter().collect())
    }
}
