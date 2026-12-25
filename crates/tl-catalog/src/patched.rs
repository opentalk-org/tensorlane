//! What a sealed result changed in the result it was made from. A linked retry
//! needs it to select the readers of a call that an earlier attempt finished.
use crate::Changes;
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map};
use tl_graph::PortId;
use tl_work::WorkIndex;

/// An accepted result that replaced only some rows of `before`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Patched {
    /// Execution of the patched result.
    pub before: Hash,
    /// The rows an edit selected. A refresh selects by predicate and has only
    /// its exact changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mask: Option<WorkIndex>,
    /// Exact changed positions, where the writer compared the values.
    pub changes: Map<PortId, Changes>,
}

/// Records have string keys only, so field ordinals are stored as pairs.
pub(crate) mod pairs {
    use super::{Deserialize, Map, Serialize, WorkIndex};
    use serde::{Deserializer, Serializer};

    pub(crate) fn serialize<S: Serializer>(
        columns: &Map<Vec<usize>, WorkIndex>,
        out: S,
    ) -> Result<S::Ok, S::Error> {
        columns.iter().collect::<Vec<_>>().serialize(out)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        from: D,
    ) -> Result<Map<Vec<usize>, WorkIndex>, D::Error> {
        Vec::deserialize(from).map(|pairs| pairs.into_iter().collect())
    }
}
