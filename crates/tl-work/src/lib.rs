//! Logical data versions and work descriptions. Independent of worker placement.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map, Set};
use tl_graph::{ActorId, LineageId, NodeId, Schema, TargetPort};
use tl_run::{ArtifactId, CommitId};

mod resolved;
pub use resolved::{
    KeepMap, NodePlanState, Reason, ResolvedGraph, ResolvedNode, ResolvedTable, ResolvedUnits,
};

pub type BucketKey = String;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum UnitKey {
    Chunk(Hash),
    Global,
    Bucket(BucketKey),
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChunkVersion {
    pub artifact: Option<ArtifactId>,
    pub writer: Option<LineageId>,
    pub selection: Vec<u8>,
    pub hash: Hash,
    pub rows: u64,
    pub mask: Option<ArtifactId>,
    pub overlay: Option<RefreshOverlay>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RefreshOverlay {
    pub mask: ArtifactId,
    pub delta: ArtifactId,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointRef {
    pub state: ArtifactId,
    pub input_digest: Hash,
    pub position: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WorkKind {
    Chunked(Vec<ChunkVersion>),
    Dynamic,
    Source,
    Bucketed,
    Loop,
    Actor(ActorId),
    LiveStream,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum WorkVolume {
    Exact { chunks: u32, rows_upper_bound: u64 },
    Dynamic { blocked_by: Vec<NodeId> },
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub enum MaskSpec {
    #[default]
    None,
    Hash(Hash),
    /// Apply in statement order. The last matching action wins for each row.
    PushdownSql(Vec<SliceAction>),
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SliceAction {
    Refresh(String),
    Unrefresh(String),
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum RowFilter {
    #[default]
    All,
    OnlyFailedRows,
    RetrySql {
        predicate: String,
        only_errors: bool,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageWork {
    pub node_id: NodeId,
    pub lineage_hash: Hash,
    pub canonical_op_hash: Hash,
    pub work: WorkKind,
    pub volume: WorkVolume,
    pub mask: MaskSpec,
    pub row_filter: RowFilter,
    pub checkpoints: Map<BucketKey, CheckpointRef>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TelemetrySnapshot {
    pub rows: u64,
    pub worker_s: f64,
    pub bytes: u64,
    pub usd: f64,
}
impl TelemetrySnapshot {
    pub fn break_even_days(&self, storage_usd_per_gb_day: f64) -> f64 {
        if self.bytes == 0 || storage_usd_per_gb_day <= 0.0 {
            return f64::INFINITY;
        }
        self.usd * 1e9 / self.bytes as f64 / storage_usd_per_gb_day
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnitReceipt {
    pub output: TargetPort,
    pub unit: UnitKey,
    pub artifact: ArtifactId,
    pub rows: u64,
    pub blob_refs: Set<ArtifactId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalSource {
    pub format: String,
    pub uri: String,
}

/// One metadata request for the entire selected closure.
#[derive(Default, Debug)]
pub struct ProbeSpec {
    pub units: Set<ArtifactId>,
    pub external: Map<NodeId, ExternalSource>,
    pub versions: Map<NodeId, (TargetPort, String)>,
    pub nodes: Set<NodeId>,
}
#[derive(Default, Debug)]
pub struct ProbeResult {
    pub epoch: u64,
    pub evicted: Set<ArtifactId>,
    pub recovered: Map<NodeId, ResolvedNode>,
    pub hits: Map<NodeId, ResolvedNode>,
    pub versions: Map<NodeId, (CommitId, ResolvedNode)>,
}
pub type InputSnapshots = Map<NodeId, Vec<ChunkVersion>>;

/// Borrow the four manifest fields inspected by the planner. The run journal,
/// Git provenance, blob inventory, metrics and storage policy stay with the owner.
///
/// ```compile_fail,E0609
/// fn revision(base: tl_work::BaseSnapshot<'_>) {
///     let _ = base.git;
/// }
/// ```
#[derive(Clone, Copy, Debug)]
pub struct BaseSnapshot<'a> {
    pub id: &'a CommitId,
    /// Expected destination head. A new branch has no head, even with --from.
    pub destination: Option<&'a CommitId>,
    pub nodes: &'a Map<NodeId, ResolvedNode>,
    pub ops: &'a Map<NodeId, Hash>,
    pub keep_map: &'a KeepMap,
    /// Optional read-only dependency snapshots, keyed by their local graph IDs.
    pub imports: Option<&'a Map<NodeId, ResolvedNode>>,
}

#[derive(Default, Debug)]
pub struct Pricing {
    pub history: Map<Hash, TelemetrySnapshot>,
    pub cross_region: Vec<String>,
}

pub struct Scan<'a> {
    pub artifacts: &'a [ArtifactId],
    pub projection: &'a [usize],
    pub schema: &'a Schema,
    pub mask: Option<&'a ArtifactId>,
}

pub struct Destination {
    pub output: TargetPort,
    pub unit: UnitKey,
}

impl Destination {
    pub fn matches(&self, receipt: &UnitReceipt) -> bool {
        self.output == receipt.output && self.unit == receipt.unit
    }
}
