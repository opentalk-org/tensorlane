//! One immutable logical table version, independent of how its pages are stored.
use serde::{Deserialize, Serialize};
use tl_core::Hash;

/// A logical table version. The domain covers membership and observable order.
/// Empty columns indicate that only a conservative whole-table version is known.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableHandle {
    /// Version of the entire visible table, including overlays. For an editable
    /// source this is the version that `ReadSet::inputs` compares at publication.
    pub content: Hash,
    pub domain: Hash,
    /// Ordered row identities when aligned tuple ports have their own keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_ids: Option<Hash>,
    pub columns: Vec<Hash>,
    pub rows: u64,
    pub blocks: u64,
    /// Namespace-free membership: with `columns`, the values (empty: unknown).
    #[serde(default, skip_serializing_if = "Hash::is_empty")]
    pub shape: Hash,
}
