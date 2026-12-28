use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map};
use tl_graph::{ActorId, NodeId, PersistMode, PortId};
use tl_run::{CommitId, RunId};

use crate::storage::{Extent, PackId};
use crate::table::{AutoDropRecord, ReadSet, TableRoot, TargetKey};

/// Deterministic stage/unit cache key derived from operation semantics and input versions.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct UnitKey(pub Hash);

pub type StageId = String;
pub type PeerId = String;

/// One dispatchable partition of work sent from a per-run owner to a peer worker.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkUnit {
    pub run_id: RunId,
    pub stage: StageId,
    pub node: NodeId,
    pub partition: u32,
    pub attempt: u32,
    pub unit_key: UnitKey,
    pub persist: PersistMode,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inputs: Vec<Extent>,
    /// Optional parent row subset for `1->N` partial retries or sliced `REFRESH`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_parents: Option<Vec<u64>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prefer_peers: Vec<PeerId>,
}

/// Per-parent child range emitted by an expanding `1->N` invocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParentOffset {
    pub parent_row: u64,
    pub child_start: u64,
    pub child_len: u64,
    pub completed: bool,
}

/// Worker acknowledgement emitted once an immutable pack finishes uploading (or streams for `temp`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PackReceipt {
    pub run_id: RunId,
    pub stage: StageId,
    pub partition: u32,
    pub attempt: u32,
    pub pack_id: PackId,
    pub scope: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extents: Vec<Extent>,
    pub rows: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parent_offsets: Vec<ParentOffset>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub union_routes: Map<PortId, u64>,
    pub durable: bool,
}

/// Sealed output table for one port of a multi-port invocation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortCompletion {
    pub port: PortId,
    pub table: TableRoot,
    pub rows: u64,
}

/// Atomic multi-port completion sealed by `fold_receipts` before cache insertion.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Completion {
    pub unit_key: UnitKey,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ports: Vec<PortCompletion>,
    pub scopes: u64,
    pub completed: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parent_offsets: Vec<ParentOffset>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub union_routes: Map<PortId, Vec<u64>>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub observations: Map<String, String>,
}

impl Completion {
    /// Only 100% completed invocations are eligible to enter the unit cache.
    pub fn is_complete(&self) -> bool {
        self.completed == self.scopes && self.parent_offsets.iter().all(|p| p.completed)
    }
}

/// Ordered cache program statement bound to anonymous node/target identities.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum CacheProgramRule {
    Keep { node: NodeId, base: NodeId, wildcard: bool },
    Unkeep(NodeId),
    Refresh { target: TargetKey, predicate: Option<String> },
    Unrefresh { target: TargetKey, predicate: Option<String> },
    UnrefreshAll,
}

/// Lifecycle state stored in `refs/runs/<run_id>` and returned by `tl-engine`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    #[default]
    Active,
    Cancelling,
    Succeeded,
    Partial,
    Failed,
    Cancelled,
}

/// Active-run checkpoint stored in `refs/runs/<run_id>`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunRecord {
    pub run_id: RunId,
    pub branch: String,
    pub owner_peer_id: PeerId,
    pub owner_addr: String,
    pub run_epoch: u64,
    pub heartbeat_ms: u64,
    pub status: RunStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial_commit: Option<CommitId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub auto_drops: Vec<AutoDropRecord>,
    pub cancel_requested: bool,
}

/// Salvaged partial progress stored in `refs/failed/<run_id>` for `tl retry`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailedRunRecord {
    pub run_id: RunId,
    pub branch: String,
    pub partial_commit: CommitId,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub auto_drops: Vec<AutoDropRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed_nodes: Vec<NodeId>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub failed_parents: Map<NodeId, Vec<u64>>,
    pub failed_ms: u64,
}

/// Conflict-free fallback candidate commit written to `inbox/<branch_hash>/<peer>-<seq>.cbor`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InboxEntry {
    pub branch: String,
    pub peer_id: PeerId,
    pub seq: u64,
    pub run_id: RunId,
    pub commit: CommitId,
    pub read_set: ReadSet,
}

/// Epoch-fenced stateful actor tip stored in `refs/actors/<lifetime>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActorCheckpoint {
    pub actor: ActorId,
    pub lifetime: String,
    pub epoch: u64,
    pub seq: u64,
    pub state_extent: Extent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub journal_extent: Option<Extent>,
    pub updated_ms: u64,
}

/// Persisted iteration checkpoint for a `loop` node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoopCheckpoint {
    pub loop_node: NodeId,
    pub iter: u32,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub outputs: Map<PortId, TableRoot>,
    pub stopped: bool,
}

/// Self-contained chosen-data share rooted at `shared/<share_id>/` and `refs/shares/<share_id>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShareSpec {
    pub share_id: String,
    pub source_commit: CommitId,
    pub target: TargetKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_sql: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
    pub share_commit: CommitId,
    pub created_ms: u64,
}

/// Peer node advertisement stored in `refs/peers/<peer_id>`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerInfo {
    pub peer_id: PeerId,
    pub addr: String,
    pub region: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
    pub cpu_millis: u32,
    pub ram_bytes: u64,
    pub gpu_millis: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vram_bytes: Option<u64>,
    pub free_disk_bytes: u64,
    pub heartbeat_ms: u64,
}

/// Supported fenced TTL garbage-collection modes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GcMode {
    Manual,
    Auto,
    Compact,
    Full,
}

/// Summary produced by fenced TTL GC across local (`origin_idx == 0`) objects.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GcReport {
    pub mode: GcMode,
    pub dry_run: bool,
    pub epoch: u64,
    pub server_time_ms: u64,
    pub deleted_objects: u64,
    pub deleted_bytes: u64,
    pub compacted_packs: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub released_git_runs: Vec<RunId>,
    pub reaped_tombstones: u64,
}
