//! What a writer publishes on `publish/<gen>/<table>`: parts, their `_id` hashes, late landings,
//! and the chain, link, parent and value records of stateful calls.

use crate::formats::{Loc, Row};
use crate::ids::{FileId, Key, Pos, TableId};
use crate::record::{ChainKind, ChainStatus};
use crate::wire::empty;
use arrow_array::RecordBatch;
use serde::{Deserialize, Serialize};
use std::ops::Range;

/// One part of the publish stream `(generation, table)`, identified by `seq` alone.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct Part {
    pub generation: crate::ids::GenId,
    pub table: TableId,
    pub seq: u64,
    pub cells: Vec<CellFile>,
    /// Data files (fragments) written.
    pub files: Vec<DataFile>,
    /// Replaced by `Msg::Ids` before the part; removed when the coordinator switches.
    pub ids: Vec<IdRow>,
    /// Retracted rows, resolved by the node: `(fragment, offsets)`.
    pub voids: Vec<(FileId, Vec<u32>)>,
    /// Files read live that the last notice had not shown committed.
    pub deps: Vec<FileId>,
    pub round: Round,
    /// Failure records: `_id`, `column`, `error_type`, `message`, `traceback` (+ `op`, `call`,
    /// `attempts`, `time` from MVP 3).
    #[serde(skip, default = "empty")]
    pub errors: RecordBatch,
    /// Blob packs written.
    pub packs: Vec<PackFile>,
    pub chains: Vec<ChainRecord>,
    pub links: Vec<LinkRecord>,
    pub parents: Vec<ParentRecord>,
    pub values: Vec<ValueRecord>,
    /// Provenance of a `limit=` run.
    pub sample: Option<String>,
    /// Files named here whose PUT has not landed (O-R9); `Landed` names them later.
    pub pending: Vec<FileId>,
}

impl Default for Part {
    fn default() -> Part {
        let (generation, table, round, errors) = (crate::ids::GenId(0), TableId(0), Round::Interval, empty());
        let (cells, files, ids, voids, deps, packs) = (vec![], vec![], vec![], vec![], vec![], vec![]);
        let (chains, links, parents, values, sample, pending) =
            (vec![], vec![], vec![], vec![], None, vec![]);
        let seq = 0;
        Part {
            generation,
            table,
            seq,
            cells,
            files,
            ids,
            voids,
            deps,
            round,
            errors,
            packs,
            chains,
            links,
            parents,
            values,
            sample,
            pending,
        }
    }
}

/// A written cell run `c<id>`: `column` under `op_key` on `fragment`; `value_type` is the Arrow
/// type's text form and `tail` the bytes of its key-map run.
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
    /// The fragment and cell runs read: `coverage.files_read`.
    pub reads: Vec<FileId>,
    pub extra: Vec<TailRun>,
}

/// A written fragment `f<id>`; `columns` are its fields' names and Arrow type text forms.
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct DataFile {
    pub id: FileId,
    pub rows: u64,
    pub size: u64,
    pub tail: Range<u64>,
    pub columns: Vec<(String, String)>,
    pub extra: Vec<TailRun>,
}

/// One new row's `_id` hash, its position and its address.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct IdRow {
    pub id: Key,
    pub pos: Pos,
    pub at: Row,
}

/// When a part wants its round.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Round {
    Interval,
    /// The writer's upload window is full, its job ended, or this is its first part (O-D4).
    Now,
}

/// Sent just before `Part{seq}`. Body (`formats::ids_schema`): the part's `_id` hashes, sorted
/// and deduplicated; `probed` is the version of the `_id` runs the writer probed.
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
    Index { table: TableId, column: String },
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

/// A Value result, stored as a blob.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct ValueRecord {
    pub name: String,
    pub op_key: Key,
    pub call_key: Key,
    pub blob: String,
}
