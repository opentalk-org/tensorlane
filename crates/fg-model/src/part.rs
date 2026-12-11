//! What a writer publishes on `publish/<gen>/<table>`: parts, their `_id` hashes, late landings,
//! and the chain, link, parent and value records of stateful calls.

use crate::formats::{Loc, Row};
use crate::ids::{FileId, GenId, Key, Pos, TableId};
use crate::record::{ChainKind, ChainStatus};
use crate::wire::empty;
use arrow_array::RecordBatch;
use serde::{Deserialize, Serialize};
use std::ops::Range;

/// One part of the publish stream `(generation, table)`, identified by `seq` alone.
#[derive(Clone, PartialEq, Debug, Default, Serialize, Deserialize)]
pub struct Part {
    pub generation: GenId,
    pub table: TableId,
    pub seq: u64,
    pub cells: Vec<CellFile>,
    /// Data files (fragments) written.
    pub files: Vec<DataFile>,
    /// Retracted rows, resolved by the node: `(fragment, offsets)`.
    pub voids: Vec<(FileId, Vec<u32>)>,
    /// Files read live that the last notice had not shown committed.
    pub deps: Vec<FileId>,
    pub round: Round,
    /// Fragments of `fg.errors` written (failure records, `Lease::errors`).
    pub errors: Vec<DataFile>,
    /// Blob packs written; `bundle` is the run's bundle among them (`Carried::Put`), a client pack.
    pub packs: Vec<PackFile>,
    #[serde(default)]
    pub bundle: Option<FileId>,
    pub chains: Vec<ChainRecord>,
    pub links: Vec<LinkRecord>,
    pub parents: Vec<ParentRecord>,
    /// Input fragments a 1→N op expanded whole: the coordinator records their coverage.
    #[serde(default)]
    pub expanded: Vec<Expanded>,
    pub values: Vec<ValueRecord>,
    /// Provenance of a `limit=` run.
    pub sample: Option<String>,
    /// Files named here whose PUT has not landed (O-R9); `Landed` names them later.
    pub pending: Vec<FileId>,
    /// `Some(n)`: one of the lease's `n` final parts, one per stream; a round takes them all or none,
    /// and the round committing every lease's final parts writes the job's end in its manifest.
    #[serde(default)]
    pub last: Option<u32>,
    /// What each input table of the part's table took since the last part (`fg.edges`).
    #[serde(default)]
    pub edges: Vec<EdgeTime>,
}

/// One input edge of a lease: rows taken (`read`: from the store) and µs spent waiting for input
/// (`starved`), for an execution lane (`saturated`) and on readers' credit (`blocked`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct EdgeTime {
    pub upstream: TableId,
    pub rows_in: u64,
    pub read: u64,
    pub starved_us: u64,
    pub saturated_us: u64,
    pub blocked_us: u64,
}

impl EdgeTime {
    pub fn new(upstream: TableId) -> EdgeTime {
        EdgeTime { upstream, rows_in: 0, read: 0, starved_us: 0, saturated_us: 0, blocked_us: 0 }
    }

    pub fn add(&mut self, o: &EdgeTime) {
        (self.rows_in, self.read) = (self.rows_in + o.rows_in, self.read + o.read);
        self.starved_us += o.starved_us;
        self.saturated_us += o.saturated_us;
        self.blocked_us += o.blocked_us;
    }
}

/// Cell run `c<id>`; `value_type` is its Arrow field as JSON, `tail` the bytes of its key-map run.
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct CellFile {
    pub id: FileId,
    pub fragment: FileId,
    pub column: String,
    pub op_key: Key,
    pub value_type: String,
    pub rows: u64,
    pub failed: u64,
    pub size: u64,
    pub tail: Range<u64>,
    pub recipe: Key,
    /// Entries stored as references to other runs (hits).
    pub refs: u64,
    /// The lease's last run of `fragment`, every row of which got a cell that did not fail.
    pub whole: bool,
    /// The fragment and cell runs read: `coverage.files_read`.
    pub reads: Vec<FileId>,
    pub extra: Vec<TailRun>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stats: Vec<(String, u64, u64)>,
}

/// A written fragment `f<id>`; `columns` are its fields' names and Arrow fields as JSON.
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct DataFile {
    pub id: FileId,
    pub rows: u64,
    pub size: u64,
    pub tail: Range<u64>,
    pub columns: Vec<(String, String)>,
    pub extra: Vec<TailRun>,
    /// Its first and last `_pos` (its rows are in `_pos` order): readers order fragments unopened.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span: Option<(Pos, Pos)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stats: Vec<(String, u64, u64)>,
}

/// When a part wants its round.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub enum Round {
    #[default]
    Interval,
    /// The writer's upload window is full, its job ended, or this is its first part (O-D4).
    Now,
}

/// The time to the next instant `offset` past a wall-clock multiple of `interval`. Every lease
/// publishes on that grid and the coordinator's interval rounds run half an interval past it, so
/// the parts each lease publishes at one tick, a follower's too, commit in one round.
pub fn till_tick(interval: std::time::Duration, offset: std::time::Duration) -> std::time::Duration {
    let (i, now) = (interval.as_nanos().max(1), std::time::UNIX_EPOCH.elapsed().unwrap_or_default());
    std::time::Duration::from_nanos((i - (now.as_nanos() + i - offset.as_nanos() % i) % i) as u64)
}

/// Before `Part{seq}`, body `ids::ids_schema`: its sorted unique `_id` hashes; `probed`: `_id` runs' version.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct Ids {
    pub seq: u64,
    pub probed: u64,
    #[serde(skip, default = "empty")]
    pub body: RecordBatch,
}

/// The PUTs of `files`, named pending by part `seq`, landed (O-R9).
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Landed {
    pub seq: u64,
    pub files: Vec<FileId>,
}

/// An extra key-map run in a file's tail.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct TailRun {
    pub map: MapKind,
    pub range: Range<u64>,
}

/// A key map: `id:<t>`, `cache:<op>`, `blob` or `index:<t>.<col>`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum MapKind {
    Id(TableId),
    Cache(Key),
    Blob,
    Index {
        table: TableId,
        column: String,
    },
    /// Content-addressed group hash (`groups/<key>.lance`) recorded on a fragment file.
    Group(Key),
    /// Content-addressed cell edge `(edge, group)` (`edges/<edge>/<group>.lance`) on a cell file.
    Edge {
        edge: Key,
        group: Key,
    },
    /// Provenance (and optional zero-copy virtual forwarding) of a `Writer` fragment.
    SourceRef(SourceRef),
}

/// One `(rank, source_name)` wrapping step applied lazily when reading a virtual `Writer` fragment.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct VirtualStep {
    pub rank: i64,
    pub source_name: String,
}

/// Provenance (and optional zero-copy virtual forwarding) of a `Writer`-produced fragment.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct SourceRef {
    pub source_table: TableId,
    pub source_file: FileId,
    pub source_group: Key,
    #[serde(default)]
    pub source_version: u64,
    pub rank: i64,
    pub source_name: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub virtual_copy: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<VirtualStep>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ext_parquet_json: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ext_parquet_fid: Option<FileId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_offsets: Option<Vec<u32>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub proj_cols: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_pos_prefix: Option<i64>,
}

/// A blob pack `p<id>`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct PackFile {
    pub id: FileId,
    pub size: u64,
    pub tail: Range<u64>,
}

/// One stateful call (catalog `chains`).
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct ChainRecord {
    pub call_key: Key,
    pub op_key: Key,
    pub block: i64,
    pub kind: ChainKind,
    pub status: ChainStatus,
    pub links: u64,
    pub seed: u64,
}

/// One checkpoint of a chain (catalog `links`).
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct LinkRecord {
    pub call_key: Key,
    pub k: u64,
    pub key: Key,
    pub prev_state: Key,
    /// The checkpoint blob hash.
    pub state: Option<String>,
    /// Where the checkpoint sits (`formats::blob_at`): a restart reads it with no lookup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_at: Option<[u8; 16]>,
    pub input_digest: Key,
    pub read_version: u64,
    pub reads: Vec<ReadSpan>,
    pub rows: Vec<Loc>,
}

/// What a link read of one producer: positions `lo..=hi`, and whether it reached its end.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct ReadSpan {
    pub producer: u32,
    pub lo: Option<Pos>,
    pub hi: Option<Pos>,
    pub end: bool,
}

/// Fragments of input `table` at Lance `version` whose every row 1→N op `name` (its derived Rows
/// name) expanded whole under `recipe`: `coverage(table, fragment, name)` with `files_read = v<version>`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Expanded {
    pub table: TableId,
    pub version: u64,
    pub name: String,
    pub op_key: Key,
    pub recipe: Key,
    pub fragments: Vec<FileId>,
}

/// A 1→N parent row: done after `Done(n)` children, or `Partial(n)` so far.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct ParentRecord {
    pub call_key: Key,
    pub parent: Row,
    pub status: ParentStatus,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum ParentStatus {
    Partial(u64),
    Done(u64),
}

/// A Value result: its Arrow IPC bytes.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct ValueRecord {
    pub name: String,
    pub op_key: Key,
    pub call_key: Key,
    pub value: ValueAt,
}

/// Where a value's IPC bytes are: inline up to `ValueAt::INLINE` (no pack), else a blob.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum ValueAt {
    Blob(String),
    Inline(crate::lease::Base64),
}

impl ValueAt {
    pub const INLINE: usize = 4 << 10;
}
