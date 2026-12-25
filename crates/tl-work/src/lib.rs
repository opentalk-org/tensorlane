//! Logical units, stage descriptions and receipts.
//! Data only. No storage or worker handles.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map};
use tl_graph::{ActorId, LineageId, NodeId, PortId, Schema, SlotKey, TargetPort};
use tl_run::ArtifactId;

pub type BucketKey = String;
/// Argument slot to the consumed logical row count and observed EOF.
/// The enclosing assignment binds the ordered input versions.
pub type IteratorPositions = Map<String, (u64, bool)>;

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
    Port {
        port: PortId,
        predicate: String,
        fields: Map<String, usize>,
        undo: bool,
    },
    /// Unlike WHERE TRUE, this reaches parents with no visible children.
    Whole {
        undo: bool,
    },
}
impl SliceAction {
    pub fn predicate(&self) -> Option<(&str, &str)> {
        match self {
            Self::Refresh(sql) | Self::Unrefresh(sql) => Some(("", sql)),
            Self::Port { port, predicate, .. } => Some((port, predicate)),
            Self::Whole { .. } => None,
        }
    }
    pub fn undo(&self) -> bool {
        matches!(self, Self::Unrefresh(_) | Self::Port { undo: true, .. } | Self::Whole { undo: true })
    }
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
    Map(Box<RetryMap>),
}

/// Bound against a single archived assignment. Only failed ordinals have
/// diagnostics and may participate in this execution-time intersection.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryMap {
    pub job: String,
    pub predicate: String,
    pub columns: Map<SlotKey, tl_graph::Field>,
    pub failures: Map<u32, (String, String)>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageWork {
    /// Populated at admission, after the selected parents have sealed.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub provenance: Map<SlotKey, RowProvenance>,
    /// Permit exact reuse of complete SQL key partitions on this worker.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sql_partitions: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_policy: Option<ValuePolicy>,
    /// The answers that value reuse may find, newest first (tl-catalog
    /// `Answers`). Computed rows are stored under the first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub answers: Vec<Hash>,
    pub node_id: NodeId,
    pub lineage_hash: Hash,
    pub canonical_op_hash: Hash,
    pub work: WorkKind,
    pub volume: WorkVolume,
    pub mask: MaskSpec,
    pub row_filter: RowFilter,
    pub checkpoints: Map<BucketKey, CheckpointRef>,
}

/// A bounded diagnostic prefix for an opted-in, non-confidential assignment.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LogLine {
    /// Set from the accepted lease by the owner.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub worker: String,
    pub process: u32,
    pub stderr: bool,
    pub line: String,
    pub time: u64,
    pub truncated: bool,
}

impl LogLine {
    pub const LINES: usize = 32;
    pub const BYTES: usize = 512;
}

/// Identity of one owner-issued assignment. A multi-unit summary cannot
/// identify a particular call, so its call field remains absent.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CallInfo {
    pub id: Hash,
    pub key: Hash,
    pub op_hash: Hash,
    pub worker: String,
    pub attempt: u64,
    pub rows_in: Option<u64>,
    pub error_type: Option<String>,
    pub whole: bool,
}

/// Sampled process peaks and cumulative worker I/O. Input wait time can
/// overlap across streams. Byte counts describe Arrow values, not capacity.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CallActivity {
    pub bytes_in: u64,
    pub bytes_out: Option<u64>,
    pub wait_ns: u64,
    pub transfer_ns: u64,
    pub blob_ns: u64,
    pub peak_ram_bytes: Option<u64>,
    pub peak_vram_bytes: Option<u64>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TelemetrySnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity: Option<CallActivity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call: Option<CallInfo>,
    #[serde(default, skip_serializing_if = "zero_cached")]
    pub rows_cached: u64,
    /// Accepted output rows and seconds per worker within this operation.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub placements: Map<String, (u64, f64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub logs: Vec<LogLine>,
    pub rows: u64,
    pub worker_s: f64,
    pub bytes: u64,
    pub usd: f64,
    #[serde(default, skip_serializing_if = "zero_f64")]
    pub upload_s: f64,
    #[serde(default, skip_serializing_if = "zero_cached")]
    pub upload_bytes: u64,
}
fn zero_cached(n: &u64) -> bool {
    *n == 0
}
fn zero_f64(n: &f64) -> bool {
    *n == 0.0
}
impl TelemetrySnapshot {
    pub fn cost_sample(&self) -> tl_run::CostSample {
        tl_run::CostSample {
            rows: self.rows,
            rows_cached: self.rows_cached,
            worker_s: self.worker_s,
            bytes: self.bytes,
            usd: self.usd,
            upload_s: self.upload_s,
            upload_bytes: self.upload_bytes,
        }
    }

    pub fn break_even_days(&self, storage_usd_per_gb_day: f64) -> f64 {
        tl_run::CostPricing { storage_usd_per_gb_day, ..Default::default() }
            .break_even_days(&self.cost_sample())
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
    /// A sparse permutation over the canonical producer rows, only when
    /// subscribers observed a different order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready: Option<Hash>,
}

mod proof;

/// Logical unit and a reference to its selected positions. No per-row data.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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

/// Proof of the immediate parent for explicit SQL provenance projections.
/// Expansion ranges use exclusive emission ends. Union IDs follow numeric
/// slot order, preserving repeated occurrences.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RowParents {
    Independent,
    Inherited,
    Emitted(Vec<(u64, String)>),
    Union(Vec<String>),
}

pub type Writer = (u64, String, Option<String>, Option<String>);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RowProvenance {
    pub writers: Vec<Writer>,
    pub parents: Option<RowParents>,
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
mod binding;
mod pairs;
mod prune;
pub use binding::ReadBinding;
pub use prune::Prune;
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
