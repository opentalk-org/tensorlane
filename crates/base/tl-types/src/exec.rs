use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map};
use tl_graph::{ActorId, NodeId, PersistMode, PortId};
use tl_run::{CommitId, GitRun, RunId};

use crate::block::BlockMeta;
use crate::meta::Emitted;
use crate::proof::CompletionProof;
use crate::storage::{BlobExtent, BlobKey, Extent, PackId, bytes};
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

/// Consecutive rows of one port in the emission order of a routed union, counted over all of its ports.
/// `A,B,A` gives port `A` the runs `0..1` and `2..3`, and `A,A,B` gives it `0..2`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteRun {
    pub start: u64,
    pub len: u64,
}

/// How the rows of one of several ports relate to their parents and to the other ports.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortRoutes {
    /// Ranges of rows of this port alone. Every port lists the same parents in the same order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parent_offsets: Vec<ParentOffset>,
    /// Only for a routed union: a tuple has every row on every port.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub runs: Vec<RouteRun>,
}

/// What one of several ports delivered.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortOutput {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extents: Vec<Extent>,
    /// The blocks behind `extents`, if the writer describes them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocks: Vec<BlockMeta>,
    pub rows: u64,
    pub routes: PortRoutes,
}

/// One line that user code wrote.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogLine {
    pub process: String,
    pub stream: String,
    pub line: String,
    pub time_ms: u64,
}

/// Actor states, one per line: the one before the unit, then one for each call.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Journal {
    Inline(#[serde(serialize_with = "bytes")] Vec<u8>),
    /// Too large for a message.
    Stored(Extent),
}

/// What a unit took. `None` stands for what nobody measured, which is not the same as nothing.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UnitUsage {
    /// Microseconds that the unit ran, and that it waited for its resources before.
    pub worker_us: Option<u64>,
    pub wait_us: Option<u64>,
    /// Microseconds of reading and writing blobs, and of moving rows. Those of concurrent requests add up.
    pub blob_us: Option<u64>,
    pub transfer_us: Option<u64>,
    /// Decoded rows that it read, and encoded chunks that it wrote.
    pub bytes_in: Option<u64>,
    pub bytes_out: Option<u64>,
    /// Rows that it took from earlier results instead of computing them.
    pub rows_cached: Option<u64>,
    /// The most that one of its worker processes held, with all descendants.
    pub peak_ram_bytes: Option<u64>,
    pub peak_vram_bytes: Option<u64>,
}

/// What a unit left besides its rows.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnitDetails {
    /// Parent rows without a result, and why. The receipt marks the same rows as incomplete.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<(u64, String)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub journal: Option<Journal>,
    /// Places of the blobs that the unit wrote. The table of its output has to list them.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub blobs: Map<BlobKey, BlobExtent>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub logs: Vec<LogLine>,
    /// Only for a unit whose single call failed: what that took and delivered. `failures` tells why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub emitted: Option<Emitted>,
    /// Beside `emitted`: more than the call failed, as `Gaps::fatal` says.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fatal: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<UnitUsage>,
}

impl UnitDetails {
    fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// Worker acknowledgement emitted once an immutable pack finishes uploading (or streams for `temp`).
///
/// An operation with a single output describes it in `extents`, `blocks` and `parent_offsets`. With several ports
/// all of these stay empty and `union_routes` has every port, also those without rows.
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
    /// The blocks behind `extents`, if the writer describes them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocks: Vec<BlockMeta>,
    /// Stored rows over all ports.
    pub rows: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parent_offsets: Vec<ParentOffset>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub union_routes: Map<PortId, PortOutput>,
    pub durable: bool,
    #[serde(default, skip_serializing_if = "UnitDetails::is_empty")]
    pub details: UnitDetails,
}

/// Sealed output table for one port of a multi-port invocation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortCompletion {
    pub port: PortId,
    pub table: TableRoot,
    pub rows: u64,
}

/// Atomic multi-port completion sealed by `fold_receipts` before cache insertion. As in `PackReceipt`,
/// `parent_offsets` is for a single output and `union_routes` for several ports.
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
    pub union_routes: Map<PortId, PortRoutes>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub observations: Map<String, String>,
    /// What the result was computed from, if a cache is to find it again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proof: Option<CompletionProof>,
    /// As in `NodeResult::counts`.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub counts: Map<PortId, TableRoot>,
    /// As in `NodeResult::routes`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routes: Option<TableRoot>,
    /// When it entered the cache.
    #[serde(default)]
    pub created_ms: u64,
    /// Since when nobody may use it, because its data goes soon.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expired_ms: Option<u64>,
    /// The operation that computed it. Entries from before this was recorded do not say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub op_hash: Option<Hash>,
}

impl Completion {
    /// Only 100% completed invocations are eligible to enter the unit cache.
    pub fn is_complete(&self) -> bool {
        let ports = self.union_routes.values().flat_map(|routes| &routes.parent_offsets);
        self.completed == self.scopes && self.parent_offsets.iter().chain(ports).all(|p| p.completed)
    }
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
    /// What the run was asked for, as `jobs` shows it while the run is active.
    #[serde(default)]
    pub name: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub targets: Vec<TargetKey>,
    #[serde(default)]
    pub git: GitRun,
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
    /// Differs between two starts of one peer, even at the same address. 0 is unknown.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub incarnation: u64,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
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
    /// Failed runs whose time is over.
    #[serde(default)]
    pub expired_failures: u64,
    /// Deleted versions that were history until the policy gave them up, and all that only they had. A
    /// collection that gives up very many at once can say less.
    #[serde(default)]
    pub evicted_commits: u64,
    #[serde(default)]
    pub evicted_bytes: u64,
}
