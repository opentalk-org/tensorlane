//! Logical units, stage descriptions and receipts.
//! Data only. No storage or worker handles.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map};
use tl_graph::{ActorId, LineageId, NodeId, PortId, Schema, TargetPort};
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
    pub executable: Hash,
    pub sequence: u64,
    pub attempt: u64,
    /// Root of the ordered trace, samples, codec, iteration and RNG/actor state.
    pub context: Hash,
    pub consumed: Map<String, Cursor>,
    pub emitted: Map<PortId, Cursor>,
    pub routing: Option<Hash>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cursor {
    pub position: u64,
    /// Input prefix or output prefix including its emission keys.
    pub digest: Hash,
    pub closed: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WorkKind {
    Chunked(Vec<ChunkVersion>),
    /// Ordered driving roots. The owner resolves ranges under these roots
    /// into concrete units before leasing work to a node.
    Blocks(Vec<Hash>),
    Selected,
    Dynamic,
    Source,
    Bucketed,
    Loop,
    Actor(ActorId),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum WorkVolume {
    Exact { chunks: u64, rows_upper_bound: u64 },
    Dynamic { blocked_by: Vec<NodeId> },
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub enum MaskSpec {
    #[default]
    None,
    Hash(Hash),
    /// Only the owner can expand a page selection into an assigned mask.
    Pages(WorkIndex),
    /// Concrete units for one bounded assignment.
    Changes(Vec<ChangedUnit>),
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_policy: Option<ValuePolicy>,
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
    pub node: NodeId,
    pub unit: UnitKey,
    pub execution: Hash,
    pub dependencies: Hash,
    pub attempt: u64,
    pub coverage: Coverage,
    pub ports: Map<PortId, PortReceipt>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortReceipt {
    pub rows: u64,
    pub artifact: ArtifactId,
    /// Ordered child ranges, including successful empty parents.
    pub offsets: Hash,
    pub blobs: Option<Hash>,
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
}

mod proof;

/// Logical unit and a reference to its selected positions. No per-row data.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangedUnit {
    pub unit: UnitKey,
    pub positions: Hash,
    pub rows: u64,
}

/// Immutable index of changed or unfinished work. The root binds the
/// selected units, masks, verified prefixes and any saved checkpoints.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkIndex {
    pub root: Hash,
    pub units: u64,
    pub rows: u64,
    pub generation: u64,
}

pub struct Scan<'a> {
    pub root: &'a Hash,
    /// Empty selects cardinality only. Preserve row counts in zero-column batches.
    /// When the bound schema ends with the optional tl_graph::ROW_COLUMNS
    /// suffix, those two ordinals select stored positions and IDs.
    pub projection: &'a [usize],
    pub schema: &'a Schema,
}

pub struct Destination {
    pub output: TargetPort,
    pub unit: UnitKey,
}

/// A single leaf of the retained unit index, never part of a planning snapshot.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnitPage {
    #[serde(with = "pairs")]
    pub ready: Map<(Option<PortId>, UnitKey), ArtifactId>,
}
mod pairs;
type ResolvedUnits = Map<(Option<PortId>, UnitKey), ArtifactId>;

/// Owner authorization for exact value reuse at one pure executable version.
/// Absence of a policy disables hashing, probing and filling.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ValuePolicy {
    pub probe: ValueMode,
    pub fill: ValueMode,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ValueMode {
    Auto,
    Off,
    Force,
}
