use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map};
use tl_graph::{NodeId, PortId, Schema, TargetPort};
use tl_run::{CommitId, GitRun, RunId};

use crate::answers::Answers;
use crate::exec::LoopCheckpoint;
use crate::storage::{CasToken, Extent, OriginId, OriginStore, PagePtr, bytes, optional_bytes};

/// Executable hash to the executable whose results it continues.
pub type KeepMap = Map<Hash, Hash>;

/// Ordered map key identifying a logical `(node, port)` table target.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetKey {
    pub node: NodeId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<PortId>,
}

impl From<TargetPort> for TargetKey {
    fn from(target: TargetPort) -> Self {
        Self { node: target.node, port: target.port }
    }
}

impl From<&TargetPort> for TargetKey {
    fn from(target: &TargetPort) -> Self {
        Self { node: target.node.clone(), port: target.port.clone() }
    }
}

/// Per-block row visibility mask (`Bitmap` for `>= 5%` live, `Sparse` for `< 5%`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum VisibilityMask {
    #[default]
    Dense,
    Bitmap(#[serde(serialize_with = "bytes")] Vec<u8>),
    Sparse(Vec<u16>),
}

impl VisibilityMask {
    fn is_dense(&self) -> bool {
        *self == Self::Dense
    }
}

/// Flat slice descriptor for edits and `KEEP`/`REFRESH`/`UNREFRESH` overlays.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OverlaySlice {
    pub base_block: u64,
    pub start_row: u64,
    pub len: u64,
    /// Which of these `len` rows change. `replacement` holds only those.
    #[serde(default, skip_serializing_if = "VisibilityMask::is_dense")]
    pub rows: VisibilityMask,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacement: Option<Extent>,
    /// Tags of the column chunks that `replacement` holds values for. A chunk keeps its tag when columns
    /// are projected or moved, so a reader of other columns can leave the replacement alone.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<u64>,
}

/// Bounded root pointers for one columnar CoW B+Tree table (inlined when `<= 4 KiB`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableRoot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_tree_root: Option<PagePtr>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub col_tree_roots: Map<usize, PagePtr>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub blob_refs_roots: Map<usize, PagePtr>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_tree_root: Option<PagePtr>,
    /// Column that `key_tree_root` indexes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_column: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_base_root: Option<PagePtr>,
    #[serde(default, serialize_with = "optional_bytes", skip_serializing_if = "Option::is_none")]
    pub inline_manifest: Option<Vec<u8>>,
    pub rows: u64,
}

/// Persisted record of an `auto`-tier intermediate intentionally dropped at write time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AutoDropRecord {
    pub node: NodeId,
    /// The dropped executable. A retry repeats the drop only for the same code.
    pub op_hash: Hash,
    pub port: PortId,
    pub reason: String,
    pub estimated_bytes: u64,
}

/// Watermark tracking folded `inbox/` fallback entries for one peer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InboxWatermark {
    pub peer_id: String,
    pub seq: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub accepted_runs: Vec<RunId>,
}

/// Immutable content-addressed commit persisted at `commits/<commit_hash>.cbor`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Commit {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<CommitId>,
    /// The parent, if this commit is that same revision with its data repacked. Collection may then drop
    /// what only the parent refers to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compacted_from: Option<CommitId>,
    pub git: GitRun,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub origins: Map<OriginId, OriginStore>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub origin_table: Vec<OriginId>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub names: Map<String, TargetKey>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub tables: Map<TargetKey, TableRoot>,
    /// Declared columns of `tables`.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub schemas: Map<TargetKey, Schema>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub keep_map: KeepMap,
    /// Whose answers the result of each node shows, where a REFRESH left marks.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub answers: Map<NodeId, Answers>,
    /// The newest marks of each refreshed executable, for its calls without an earlier result here.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub op_answers: Map<Hash, Vec<Hash>>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub loop_checkpoints: Map<NodeId, Vec<LoopCheckpoint>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub auto_drops: Vec<AutoDropRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inbox_watermarks: Vec<InboxWatermark>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub sys_tables: Map<String, TableRoot>,
    /// The `CommitMeta` of this commit. Origin 0 is the first entry of `origin_table`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta_extent: Option<Extent>,
    pub created_ms: u64,
}

/// Optimistic concurrency preconditions validated before advancing a branch head.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadSet {
    pub branch: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_head: Option<CommitId>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub inputs: Map<TargetKey, Hash>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub external_etags: Map<String, CasToken>,
}
