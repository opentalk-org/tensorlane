use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map};
use tl_graph::{LineageId, NodeId, PortId, TargetPort};
use tl_run::{CommitId, GitRun, RunId};

use crate::exec::LoopCheckpoint;
use crate::storage::{CasToken, Extent, OriginId, OriginStore, PagePtr};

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

/// Logical handle carried during planning and cache validation.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableHandle {
    pub lineage: LineageId,
    pub domain: Hash,
    pub row_ids: Hash,
    pub col_hashes: Map<usize, Hash>,
    pub rows: u64,
}

/// Per-block row visibility mask (`Bitmap` for `>= 5%` live, `Sparse` for `< 5%`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum VisibilityMask {
    #[default]
    Dense,
    Bitmap(Vec<u8>),
    Sparse(Vec<u16>),
}

/// Flat slice descriptor for edits and `KEEP`/`REFRESH`/`UNREFRESH` overlays.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OverlaySlice {
    pub base_block: u64,
    pub start_row: u64,
    pub len: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacement: Option<Extent>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_base_root: Option<PagePtr>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inline_manifest: Option<Vec<u8>>,
    pub rows: u64,
}

/// Persisted record of an `auto`-tier intermediate intentionally dropped at write time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AutoDropRecord {
    pub node: NodeId,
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
    pub git: GitRun,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub origins: Map<OriginId, OriginStore>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub origin_table: Vec<OriginId>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub names: Map<String, TargetKey>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub tables: Map<TargetKey, TableRoot>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub keep_map: Map<NodeId, NodeId>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub loop_checkpoints: Map<NodeId, Vec<LoopCheckpoint>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub auto_drops: Vec<AutoDropRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inbox_watermarks: Vec<InboxWatermark>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub sys_tables: Map<String, TableRoot>,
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
