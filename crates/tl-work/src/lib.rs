//! Logical data versions and work descriptions. Independent of worker placement.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map};
use tl_graph::{ActorId, LineageId, NodeId};
use tl_run::ArtifactId;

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
