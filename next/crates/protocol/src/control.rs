//! Control and wire types (spec 3.23, 3.31, 3.32, 3.35). JSON header only: every binary
//! field is a `BodyIdx` row of the message's control body.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, LargeBinaryArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use fg_core::{Error, Key, Result};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};

// ---- control body (spec 3.23)

/// Row index into the body's `b` column.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct BodyIdx(pub u32);

/// The body of a control message: one batch, one column `b: LargeBinary`.
#[derive(Clone, Debug)]
pub struct Body {
    batch: RecordBatch,
}

fn body_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new(
        "b",
        DataType::LargeBinary,
        false,
    )]))
}

impl Body {
    /// Row i's bytes.
    pub fn get(&self, i: BodyIdx) -> Result<&[u8]> {
        let n = self.batch.num_rows();
        if i.0 as usize >= n {
            return Err(Error::Protocol(format!(
                "control body has {n} rows, asked {}",
                i.0
            )));
        }
        let col = self
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .ok_or_else(|| Error::Protocol("control body column is not LargeBinary".into()))?;
        if col.is_null(i.0 as usize) {
            return Err(Error::Protocol(format!("control body row {} is null", i.0)));
        }
        Ok(col.value(i.0 as usize))
    }

    pub fn builder() -> BodyBuilder {
        BodyBuilder { rows: Vec::new() }
    }

    /// Wraps a received frame body.
    pub fn from_batch(batch: RecordBatch) -> Result<Body> {
        let ok = batch.num_columns() == 1
            && batch.schema().field(0).name() == "b"
            && batch.column(0).data_type() == &DataType::LargeBinary
            && batch.column(0).null_count() == 0;
        if !ok {
            return Err(Error::Protocol(
                "control body is not one non-null column b: LargeBinary".into(),
            ));
        }
        Ok(Body { batch })
    }

    /// The batch to put in a Frame.
    pub fn into_batch(self) -> RecordBatch {
        self.batch
    }

    pub fn empty() -> Body {
        Body::builder().finish()
    }
}

/// Rows pushed so far.
pub struct BodyBuilder {
    rows: Vec<Bytes>,
}

impl BodyBuilder {
    /// Adds a row; returns its index.
    pub fn push(&mut self, bytes: impl Into<Bytes>) -> BodyIdx {
        self.rows.push(bytes.into());
        BodyIdx((self.rows.len() - 1) as u32)
    }

    pub fn finish(self) -> Body {
        let col: ArrayRef = Arc::new(LargeBinaryArray::from_iter_values(
            self.rows.iter().map(|b| &b[..]),
        ));
        let batch = RecordBatch::try_new(body_schema(), vec![col]).expect("one LargeBinary column");
        Body { batch }
    }
}

// ---- publish (spec 3.27, 3.31)

/// A node's publish. Part identity: (generation, table, Part.seq); a generation names one
/// lease of one job (spec 6.26). The Published reply is matched by the stream key.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Publish {
    pub job: String,
    pub generation: u64,
    pub node: String,
    pub parts: Vec<Part>,
    /// `_pos` ranges this publish completes, gaps included.
    pub ranges: Vec<ProducerRange>,
    /// Calls that ended; recorded after their parts commit.
    pub calls: Vec<CallRecord>,
    /// Coverage rows of fragments this node finished.
    pub covered: Vec<Covered>,
    /// The node's last publish for this lease.
    pub lease_done: bool,
    /// Set by Idle, Cancelled, ReaderWaits and flush(): start a cycle at once.
    pub now: bool,
    /// Lease-level failure: the job fails after the parts before it commit.
    pub error: Option<WireError>,
    /// Per op: the first failed row's type and message (6.40).
    pub first_errors: Vec<FirstError>,
    /// The answer to this lease's `Shrink` (6.31).
    #[serde(default)]
    pub shrunk: Option<ShrunkUnits>,
}

/// Per op the first failed row's type and message, message ≤ 1 KB (spec 6.40).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct FirstError {
    pub op: String,
    pub error_type: String,
    pub message: String,
}

/// One part (spec 3.31).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Part {
    pub table: String,
    /// Per (generation, table), from 1, no gaps, publish order.
    pub seq: u64,
    pub kind: PartKind,
    /// Files the node PUT, under the table's data/.
    pub files: Vec<FileRef>,
    /// Rows as an Arrow IPC stream (part < 256 KiB); blobs.lance: 5.37.
    pub inline: Option<BodyIdx>,
    /// Blob pack name chosen by the node (UUID); DependsOn::BlobPack names it.
    pub pack: Option<String>,
    /// Rows removed by `_pos` range, resolved at take (6.12).
    pub deletes: Vec<PosRange>,
    /// Rows that bring `_id` by value: Arrow IPC with columns file: UInt16 (index into files,
    /// 0 for inline rows), _id: Utf8, _pos: UInt64, _parent: Utf8 (nullable), in file row
    /// order. None when every `_id` is derived (cells, `_parent:index`, `_call:index`).
    pub ids: Option<Ids>,
    /// Arrow IPC schema of the files when any column differs from LeaseSpec.outputs[table] at
    /// schema_version; None when they follow it.
    pub schema: Option<BodyIdx>,
    pub schema_version: u64,
    pub depends_on: Vec<DependsOn>,
    /// Blob hashes the rows name that are not in this publish's packs: sorted 32 B keys, zstd.
    pub known: Option<BodyIdx>,
}

/// A body row, or `_fg/ids/<uuid>.arrow` under the table when over 4 MiB (spec 3.27).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum Ids {
    Inline(BodyIdx),
    File(String),
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum PartKind {
    /// New fragments: every file (base and op files) of each new fragment.
    Append,
    /// Op files for fragments with an id, or made by an Append of this job (FragmentRef::Job).
    OpFiles,
    /// Deletes only.
    Delete,
    /// Deletes and the rows that replace them.
    Update,
}

/// Files of one fragment; pos: first and last `_pos` of a base file, None for op files.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct FileRef {
    pub files: Vec<WireDataFile>,
    pub rows: u64,
    pub fragment: FragmentRef,
    pub pos: Option<(Vec<i64>, Vec<i64>)>,
}

/// lance-table DataFile field for field; fields/column_indices empty from the node, filled at
/// take (spec 5.11). The conversions are two free functions in fg-store (the orphan rule
/// forbids `From` impls here).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct WireDataFile {
    pub path: String,
    pub fields: Vec<i32>,
    pub column_indices: Vec<i32>,
    /// Top-level column names in file order.
    pub columns: Vec<String>,
    pub file_major_version: u32,
    pub file_minor_version: u32,
    /// Always set.
    pub file_size_bytes: u64,
    pub base_id: Option<u32>,
}

/// A fragment of a committed version, or one a lease made: Job{g, n} has base file
/// `data/g<g>-n<n>-<uuid>.lance` (spec 5.1, 6.8).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum FragmentRef {
    Id(u64),
    Job { generation: u64, n: u32 },
}

/// Rows with lo ≤ `_pos` < hi (lexicographic list<int64>) and `_call` = call when set.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct PosRange {
    pub lo: Vec<i64>,
    pub hi: Vec<i64>,
    pub call: Option<String>,
}

/// A producer's top-level `_pos` interval [lo, hi) in a table (spec 3.35).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ProducerRange {
    pub table: String,
    pub producer: String,
    pub lo: u64,
    pub hi: u64,
}

/// A fragment's consumer cells current under `base` while its files hash to `digest`;
/// fragment resolved when it applies (spec 5.36); spec: the JSON of
/// `fg_store::coverage::Spec`, carried as a JSON value.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Covered {
    pub table: String,
    pub consumer: String,
    pub fragment: FragmentRef,
    pub base: String,
    pub digest: String,
    /// The table version the digest was taken at: a row replaces only an older one.
    pub version: u64,
    pub spec: serde_json::Value,
}

/// What a part waits for (spec 3.31, 6.15).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum DependsOn {
    /// The blobs.lance version holding the pack committed.
    BlobPack { pack: String },
    /// Every row of this job in table at positions ≤ pos committed.
    Rows {
        table: String,
        producer: String,
        pos: u64,
    },
    /// The call's record committed.
    Call { call: String },
    /// These fragments' column files committed.
    Cells {
        table: String,
        column: String,
        fragments: Vec<FragmentRef>,
    },
}

/// The `Published` reply (spec 3.31).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct PublishAck {
    /// Per part: the version that took it; None = dropped (6.27).
    pub versions: Vec<Option<u64>>,
    /// Coordinator inline budget full: write inline parts as files (6.9).
    pub budget_full: bool,
    /// Per part: TypeConflict (5.17), BlobGone (5.41), DuplicateId (5.18).
    pub errors: Vec<Option<WireError>>,
}

// ---- node control (spec 3.30, 3.31, 3.36)

/// Pushed after each commit (spec 6.14). Header only: fragments and rows None.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Committed {
    pub project: String,
    pub table: String,
    pub version: u64,
    pub ranges: Vec<ProducerRange>,
    /// Jobs whose parts this version took (5.49 `fg.jobs`).
    pub jobs: Vec<String>,
    /// zstd `pb::ManifestDelta`; None past 256 KiB (the reader asks head) and in test mode.
    pub fragments: Option<BodyIdx>,
    /// New rows ≤ 256 KiB (follow edits); for system/calls_recent.lance its pending records.
    pub rows: Option<BodyIdx>,
    /// (IPC schema, schema_version), set when this version changed the schema.
    pub schema: Option<(BodyIdx, u64)>,
    /// fg.calls / fg.errors / fg.logs, only to nodes that read the table live (3.38): the rows
    /// this version added; None for a version that added none (maintenance).
    #[serde(default)]
    pub added: Option<Added>,
}

/// Rows a system-table version added (3.38): inline when they total ≤ 256 KiB, else the Lance
/// ids of the fragments its Append parts made, read in full by the reader.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Added {
    pub rows: Option<BodyIdx>,
    pub fragments: Vec<u64>,
}

/// One node's lease of one job (spec 3.31, sizes 3.30). The node holds the graph by
/// `graph_hash` beside the plan.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct LeaseSpec {
    pub project: String,
    pub store: String,
    pub job: String,
    pub generation: u64,
    /// ≤ 16 KB; holds no graph.
    pub plan: Box<crate::JobPlan>,
    /// Hash of GraphSpec + CodeRef.
    pub graph_hash: Key,
    /// Only when the node lacks graph_hash (6.37).
    pub graph: Option<Box<crate::GraphSpec>>,
    /// Code bundle, same condition (6.37); may pass 256 KiB → bulk.
    pub bundle: Option<BodyIdx>,
    /// Pickled call sites (`plan.code.entry`), sent inline so nodes need no store GET on start.
    #[serde(default)]
    pub entry: Option<BodyIdx>,
    /// Every stage set of the job placed on this node (6.26).
    pub sets: Vec<LeasedSet>,
    /// P: the project's partition count (6.30).
    pub partitions: u32,
    /// Every running lease of the job, this one included (7.8).
    pub routes: Vec<LeaseRoute>,
    /// Per input table: version, filtered manifest.
    pub inputs: BTreeMap<String, InputHead>,
    /// Per output table: stored schema.
    pub outputs: BTreeMap<String, OutputHead>,
    /// Op files of leased fragments.
    pub files: BTreeMap<String, Vec<WireDataFile>>,
    /// ≤ 48 KB.
    pub caches: BTreeMap<String, CacheHead>,
    /// Uncovered fragments per (table, consumer).
    pub coverage: BTreeMap<String, Vec<u64>>,
    /// Per output table: `_pos` ranges with producer ids.
    pub positions: BTreeMap<String, Vec<LeasedRange>>,
    /// An earlier generation of this job ran (5.19).
    pub rerun: bool,
    /// Per 1→N op: fragments whose parents had it computed before (5.19).
    pub replace_children: BTreeMap<String, Vec<u64>>,
    pub placement: Vec<Placement>,
    pub credentials: Option<BTreeMap<String, String>>,
    /// Per-store-root credentials for extra `store=` roots touched by this lease.
    #[serde(default)]
    pub store_credentials: BTreeMap<String, BTreeMap<String, String>>,
    /// Sealed to this node.
    pub secrets: BTreeMap<String, Sealed>,
    /// Result-blob hash of each Value the job reads.
    pub values: BTreeMap<String, Key>,
    /// Blobs the rows name that the node may lack: prefetch.
    pub blobs: Vec<Key>,
    /// 1→N child tables whose parent had a Delete/Update since the last orphan check (7.2).
    pub orphans: BTreeSet<String>,
}

/// One stage set of the job on this lease; its id is the graph node id of its first stage in
/// GraphSpec order; its partition range is this lease's entry in `routes` (spec 3.31).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct LeasedSet {
    pub set: String,
    /// Graph nodes whose stages run here.
    pub stages: Vec<String>,
    pub mode: SplitMode,
    /// Fragment mode: leased fragments per input table.
    pub fragments: BTreeMap<String, Vec<u64>>,
}

/// How a stage set is split (spec 6.30).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum SplitMode {
    Home,
    Fragments,
    Rows,
}

/// One running lease as others address it; home sets hold [0, P − 1] (spec 3.31, 7.8).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct LeaseRoute {
    pub node: String,
    pub generation: u64,
    pub address: String,
    pub sets: Vec<SetRange>,
}

/// Partitions [lo, hi] of one stage set; after: a row-mode rebalance lease holds only rows
/// with `_pos` > after (spec 6.31).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct SetRange {
    pub set: String,
    pub lo: u32,
    pub hi: u32,
    pub after: Option<Vec<i64>>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub row_mode: bool,
}

/// A leased `_pos` range with the producer id it is published under; committed: prefix end.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct LeasedRange {
    pub producer: String,
    pub range: Range<u64>,
    pub committed: u64,
}

/// In Hello.leases when the same node process reconnects to the same coordinator process (6.29).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct LeaseReport {
    pub job: String,
    pub generation: u64,
}

/// The job's whole route table; replaces the one the node holds (spec 6.29, 6.31).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Peers {
    pub job: String,
    pub routes: Vec<LeaseRoute>,
}

/// What `Publish.shrunk` gives back (spec 6.31): partitions [lo, hi] of one set, and in row
/// mode the last `_pos` the holder's reader handed on; range None = nothing given.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct ShrunkUnits {
    pub set: String,
    pub range: Option<(u32, u32)>,
    pub after: Option<Vec<i64>>,
}

/// A secret sealed with the node's `seal_key` by `fg_core::seal` (spec 6.47), a body row.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Sealed(pub BodyIdx);

/// manifest: zstd pb::Manifest with only the leased fragments, None in test mode = "use the
/// shared head" (3.36); manifest_size: know_size before open; index_section: manifest bytes
/// from index_section to end; rows: coordinator-written uncovered rows (6.35).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct InputHead {
    pub version: u64,
    pub manifest: Option<BodyIdx>,
    pub manifest_size: u64,
    pub index_section: Option<BodyIdx>,
    pub rows: Option<BodyIdx>,
}

/// Stored Arrow IPC schema (empty for a new table) and the version of its last change.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct OutputHead {
    pub schema: BodyIdx,
    pub schema_version: u64,
}

/// manifest_size: know_size, no GET to open (spec 3.31).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct CacheHead {
    pub version: u64,
    pub manifest_size: u64,
    pub unindexed: Vec<u64>,
    pub tail: Vec<TailKeys>,
    #[serde(default)]
    pub manifest: Option<BodyIdx>,
}

/// Sorted 16 B keys of one fragment, zstd.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct TailKeys {
    pub fragment: u64,
    pub keys: BodyIdx,
}

/// page_lookup.lance of one index segment, zstd.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct IndexPages {
    pub segment: String,
    pub lookup: BodyIdx,
}

/// Where a blob sits in a pack; pack: object path.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct BlobLoc {
    pub pack: String,
    pub offset: u64,
    pub len: u64,
}

/// The `declare` reply: kind None = editable, else "op"/"view" (spec 3.31, 3.33).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Declared {
    pub kind: Option<String>,
    pub disk_cache: bool,
}

// ---- shared wire types (fg-graph and fg-store re-export them, spec §3)

/// `FOR VERSION AS OF` targets and `head(at)`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum VersionRef {
    Version(u64),
    Job(String),
    Call(String),
    Tag(String),
}

/// Last committed yield of a call per bucket; fragment: its manifest entry row.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct YieldPoint {
    pub call: String,
    pub bucket: u32,
    pub pos: u64,
    pub yields_version: u64,
    pub fragment: Option<BodyIdx>,
}

/// One edge of the graph between two stages, for one table.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EdgeId {
    pub from: String,
    pub to: String,
    pub table: String,
}

/// Kinds of an edge message (spec 3.31). `Settled(version)`: the follow settle marker;
/// `ParentEnded`: a childless parent for a streaming LEFT JOIN on `_parent`; `Cells` and
/// `FragmentEnd`: cells to a fragment's writer and its close (5.9); `Blobs`: (hash, bytes)
/// rows (3.26).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum RowKind {
    Fresh,
    Replayed,
    Deleted,
    Settled(u64),
    ParentEnded { call: String },
    Cells { fragment: FragmentRef },
    FragmentEnd { fragment: FragmentRef, rows: u64 },
    Blobs,
}

/// One frame of a split message.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Chunk {
    pub pipe: u64,
    pub key: u64,
    pub index: u16,
    pub count: u16,
}

/// SQL parameters as JSON values; fg-store turns each into a DataFusion literal when it binds.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum Params {
    Positional(Vec<serde_json::Value>),
    Named(BTreeMap<String, serde_json::Value>),
}

/// An edge message: rows and their kind, and the fragment they belong to.
#[derive(Clone, Debug)]
pub struct Msg {
    pub batch: RecordBatch,
    pub kind: RowKind,
    pub fragment: Option<FragmentRef>,
}

// ---- kept types (spec 3.31)

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CallStatus {
    Running,
    Succeeded,
    Failed,
    /// Stopped early by `limit=`: not a cache hit for a full run.
    Partial,
    Cancelled,
}

impl CallStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            CallStatus::Running => "running",
            CallStatus::Succeeded => "succeeded",
            CallStatus::Failed => "failed",
            CallStatus::Partial => "partial",
            CallStatus::Cancelled => "cancelled",
        }
    }
    pub fn parse(s: &str) -> CallStatus {
        match s {
            "succeeded" => CallStatus::Succeeded,
            "failed" => CallStatus::Failed,
            "partial" => CallStatus::Partial,
            "cancelled" => CallStatus::Cancelled,
            _ => CallStatus::Running,
        }
    }
}

/// One streaming, source or set-based call: one record per call (never per row) so the next
/// run can find it by call key.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CallRecord {
    pub id: String,
    pub job_id: String,
    pub op: String,
    pub call_key: Key,
    pub table: Option<String>,
    pub status: CallStatus,
    pub rows_out: u64,
    /// Blob hash of the Arrow IPC encoding of the return value (`.result`).
    pub result_blob: Option<String>,
    /// JSON of the final read positions.
    pub cursor: Option<String>,
    /// The call site (`CallPlan::base`).
    #[serde(default)]
    pub base: Option<Key>,
    #[serde(default)]
    pub rows_cached: u64,
    #[serde(default)]
    pub gpu_seconds: f64,
}

/// Cumulative counts of one op in one lease, and the microseconds its stage waited
/// (`fg.edges`): for input, for its own capacity, and for room downstream.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Progress {
    pub rows_in: u64,
    pub done: u64,
    pub cached: u64,
    pub failed: u64,
    #[serde(default)]
    pub starved_us: u64,
    #[serde(default)]
    pub saturated_us: u64,
    #[serde(default)]
    pub blocked_us: u64,
    /// Rows its stage read from storage (`fg.edges.read`).
    #[serde(default)]
    pub read: u64,
}

impl std::ops::AddAssign for Progress {
    fn add_assign(&mut self, d: Progress) {
        self.rows_in += d.rows_in;
        self.done += d.done;
        self.cached += d.cached;
        self.failed += d.failed;
        self.starved_us += d.starved_us;
        self.saturated_us += d.saturated_us;
        self.blocked_us += d.blocked_us;
        self.read += d.read;
    }
}

/// Where the processes of one worker definition run in a job: `count` processes on node
/// `node`, reachable by peers at `addr`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Placement {
    pub worker: String,
    pub node: String,
    pub host: String,
    pub addr: Option<String>,
    pub count: u32,
    /// Why no node can hold the worker (then `count` is 0 and `node` empty).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unplaced: Option<String>,
    /// Build the env and spawn at lease arrival, else at the first probe miss (6.39, 7.21).
    #[serde(default)]
    pub start: bool,
    /// GPU indexes for CUDA_VISIBLE_DEVICES.
    #[serde(default)]
    pub devices: Vec<u32>,
}

/// A per-row or lease-level failure, and the one wire form of an `fg_core::Error` (spec 2.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WireError {
    pub row: u32,
    pub attempt: u32,
    pub error_type: String,
    pub message: String,
    pub traceback: String,
    pub out_of_memory: bool,
    #[serde(default)]
    pub ids: Option<Vec<String>>,
}

/// At most this many ids travel with an error (spec 2.1, 3.34).
const MAX_IDS: usize = 10;

fn transient_io_kind_str(kind: std::io::ErrorKind) -> Option<&'static str> {
    use std::io::ErrorKind;
    match kind {
        ErrorKind::ConnectionReset => Some("ConnectionReset"),
        ErrorKind::ConnectionAborted => Some("ConnectionAborted"),
        ErrorKind::BrokenPipe => Some("BrokenPipe"),
        ErrorKind::UnexpectedEof => Some("UnexpectedEof"),
        ErrorKind::NotConnected => Some("NotConnected"),
        ErrorKind::TimedOut => Some("TimedOut"),
        _ => None,
    }
}

fn parse_io_kind(s: &str) -> Option<std::io::ErrorKind> {
    use std::io::ErrorKind;
    match s {
        "ConnectionReset" => Some(ErrorKind::ConnectionReset),
        "ConnectionAborted" => Some(ErrorKind::ConnectionAborted),
        "BrokenPipe" => Some(ErrorKind::BrokenPipe),
        "UnexpectedEof" => Some(ErrorKind::UnexpectedEof),
        "NotConnected" => Some(ErrorKind::NotConnected),
        "TimedOut" => Some(ErrorKind::TimedOut),
        _ => None,
    }
}

impl From<&Error> for WireError {
    fn from(e: &Error) -> WireError {
        let ids = match e {
            Error::DuplicateId { ids, .. } | Error::BlobGone { ids } => {
                Some(ids.iter().take(MAX_IDS).cloned().collect())
            }
            Error::BundleMissing { hash } => Some(vec![hash.to_hex()]),
            Error::TypeConflict { table, column, .. } => Some(vec![table.clone(), column.clone()]),
            Error::SecretRevoked(name) => Some(vec![name.clone()]),
            Error::Transient {
                status: Some(code), ..
            } => Some(vec![code.to_string()]),
            Error::Io(io) => transient_io_kind_str(io.kind()).map(|k| vec![k.to_string()]),
            _ => None,
        };
        WireError {
            row: 0,
            attempt: 0,
            error_type: e.kind().to_string(),
            message: e.text(),
            traceback: String::new(),
            out_of_memory: false,
            ids,
        }
    }
}

impl WireError {
    /// Rebuilds the Error from error_type, message and ids; no field is parsed out of the
    /// message. An unknown kind → Worker(message) for a row error (row > 0 or traceback set),
    /// else Protocol(message).
    pub fn to_error(&self) -> Error {
        let t = self.message.clone();
        let ids = self.ids.clone().unwrap_or_default();
        let id = |i: usize| ids.get(i).cloned().unwrap_or_default();
        match self.error_type.as_str() {
            "RecipeConflict" => Error::RecipeConflict(t),
            "VersionGone" => Error::VersionGone(t),
            "PermissionDenied" => Error::PermissionDenied(t),
            "Definition" => Error::Definition(t),
            "Planning" => Error::Planning(t),
            "NotFound" => Error::NotFound(t),
            "Storage" => Error::Storage(t),
            "Catalog" => Error::Catalog(t),
            "Sql" => Error::Sql(t),
            "Worker" => Error::Worker(t),
            "Protocol" => Error::Protocol(t),
            "Cancelled" => Error::Cancelled,
            "Io" => {
                let kind = ids
                    .first()
                    .and_then(|s| parse_io_kind(s))
                    .unwrap_or(std::io::ErrorKind::Other);
                Error::Io(std::io::Error::new(kind, t))
            }
            "Fenced" => Error::Fenced,
            "DuplicateId" => Error::DuplicateId {
                table: t,
                ids: ids.clone(),
            },
            "PublishBufferFull" => Error::PublishBufferFull,
            "SecretRevoked" => Error::SecretRevoked(if ids.is_empty() { t } else { id(0) }),
            "TypeConflict" => Error::TypeConflict {
                table: id(0),
                column: id(1),
                detail: t,
            },
            "BlobGone" => Error::BlobGone { ids: ids.clone() },
            "BundleMissing" => match Key::from_hex(&id(0)) {
                Some(hash) => Error::BundleMissing { hash },
                None => Error::Protocol(format!("BundleMissing without a hash: {t}")),
            },
            "Transient" => Error::Transient {
                status: ids.first().and_then(|s| s.parse::<u16>().ok()),
                message: t,
            },
            _ if self.row > 0 || !self.traceback.is_empty() => Error::Worker(t),
            _ => Error::Protocol(t),
        }
    }
}

/// Process resources announced in `Hello` (a node: what the machine has; a worker: what it
/// was started with).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Resources {
    pub cpu: f64,
    pub gpu: f64,
    pub memory_bytes: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gpus: Vec<GpuDevice>,
}

/// One GPU of a node (spec 3.31, 6.39); memory_free from the node's own nvidia-smi query.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct GpuDevice {
    pub index: u32,
    pub memory_total: u64,
    pub memory_free: u64,
}

/// What a batch asks a worker to do with its rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchMode {
    /// 1→1: one value per row.
    Rows,
    /// 1→N: the yields of each row's call.
    Expand,
    /// Start a source call (no rows); its yields are pulled with `Read`.
    Source,
    /// `Batch(cost=fn)`: the cost of each row (column `cost`).
    Costs,
    /// Start a call that reads streams; its yields are pulled with `Read`, its stream rows
    /// asked with `Read`.
    Stream,
}

/// How a `Stream` or `Source` batch starts. A `Stream` body has one row with a struct
/// column for each of `row`, `values` and `resume` that is present.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StreamStart {
    pub call_id: String,
    /// The worker seeds the generators the call may draw from with this, before it starts.
    pub seed: u64,
    /// `(param, pass, offset)` where each stream parameter continues.
    pub starts: Vec<(String, u64, u64)>,
    pub rank: u32,
    pub ranks: u32,
    /// Where the rank runs in its DDP group (with more than one rank).
    pub group: Option<RankPlace>,
}

/// A DDP rank's place: the host of rank 0 (the rendezvous), and the rank's index and the
/// group's process count on its own machine.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RankPlace {
    pub master: String,
    pub local_rank: u32,
    pub local_ranks: u32,
}

// ---- ControlPlane (spec 3.32)

/// One notice type for every sender and receiver of `Committed`; the body holds its BodyIdx
/// rows (None for header-only).
pub type Notice = Arc<(Committed, Option<Body>)>;

/// The node runtime's only path to the coordinator: ProjectHost in test mode, CoordLink on a
/// cluster.
pub trait ControlPlane: Send + Sync {
    /// inline: per part its rows (None for file parts); body: `ids`, `schema`, `known` rows.
    /// Only CoordLink encodes inline batches into body rows (and sets Part.inline); test mode
    /// passes them as they are. Resolves with the `Published` ack. E: Fenced; Transient only
    /// past the deadline.
    fn publish(
        &self,
        p: Publish,
        inline: Vec<Option<RecordBatch>>,
        body: Body,
    ) -> BoxFuture<'_, Result<PublishAck>>;
    /// Cumulative totals of one op in this lease ("" = the lease total); the latest replaces
    /// the earlier one.
    fn progress(&self, job: &str, generation: u64, op: &str, p: Progress);
    /// In node-control order.
    fn committed(&self) -> tokio::sync::broadcast::Receiver<Notice>;
    /// Head of a table at a version or job ref (spec 3.33 `head`, 6.19). E: VersionGone, NotFound.
    fn head(
        &self,
        table: &str,
        at: Option<&VersionRef>,
    ) -> BoxFuture<'_, Result<(InputHead, Body)>>;
    /// A job's status string, None for an unknown job.
    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>>;
    /// Result blob key of an op's call in `job` (None while still running; Err if failed).
    fn job_call_blob(&self, _job: &str, _op: &str) -> BoxFuture<'_, Result<Option<fg_core::Key>>> {
        Box::pin(async { Ok(None) })
    }
    /// Whether an op's call in `job` has finished (succeeded or failed).
    fn job_call_done(&self, _job: &str, _op: &str) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async { Ok(false) })
    }
    fn is_cancelled(&self, job: &str) -> tokio::sync::watch::Receiver<bool>;
}
