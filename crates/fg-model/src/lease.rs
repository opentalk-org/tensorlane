//! Node ↔ coordinator messages: what a lease carries, how it ends, notices, liveness and the
//! followers of a written table (O-D5). Streams `node`, `lease/<gen>` and `notice`.

use crate::ids::{FileId, GenId, JobId, Key, Pos, TableId};
use crate::record::{Coverage, File, JobState, Recipe};
use serde::{Deserialize, Serialize};
use std::ops::Range;

/// One generation's lease: the graph nodes it runs, which all write `table`.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct Lease {
    pub job: JobId,
    pub generation: GenId,
    pub table: TableId,
    pub work: Work,
    /// The lease version V of each existing input: its name, id and catalog version.
    pub heads: Vec<(String, TableId, Option<u64>)>,
    /// The Lance version under each V (O-D1).
    pub lance: Vec<(TableId, u64)>,
    /// What the stages read from the catalog at V; nodes have no catalog access.
    pub state: LeaseState,
    /// Who follows `table` now (O-D5).
    pub followers: Vec<Follower>,
    /// `[block, i]` position blocks of `table`, persisted before the grant; `Ack` refills.
    pub blocks: Range<i64>,
    /// The generation's first file-id block.
    pub ids: Range<u64>,
    /// The system datasets this gen writes records to (`fg.errors`, `fg.calls`): name, table and
    /// a `[block, i]` block of it, persisted first.
    pub system: Vec<(String, TableId, i64)>,
    pub region: Region,
    pub options: LeaseOptions,
    pub inputs: Vec<LiveInput>,
    pub env: Env,
    pub ttl_ms: u64,
}

impl Lease {
    /// A lease with no catalog state, followers, region, options, live inputs or environment.
    pub fn new(job: JobId, generation: GenId, table: TableId, work: Work, ids: Range<u64>) -> Lease {
        let (heads, lance, state, followers, blocks, system, region, options, inputs, env, ttl_ms) =
            Default::default();
        Lease {
            job,
            generation,
            table,
            work,
            heads,
            lance,
            state,
            followers,
            blocks,
            ids,
            system,
            region,
            options,
            inputs,
            env,
            ttl_ms,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Work {
    /// fg-logic's canonical `LeaseIr` bytes.
    Graph(Vec<u8>),
    System(SystemOp),
}

#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct Region {
    pub fragments: Option<Vec<FileId>>,
    pub bucket: Option<(u32, u32)>,
    pub rank: Option<(u32, u32)>,
    /// With `rank`: every rank's node data address, by rank (`PEERS`), fresh at each relet.
    pub peers: Vec<String>,
    pub session: Option<String>,
    pub only: Option<String>, // a spill-run path, for `fg retry`
    /// With `rank`, a rows op's group spread over nodes: every rank's gen and node, by rank. Rank 0
    /// reads the input and deals row j to rank `j mod N` over `edge/`; the others read only that.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deal: Vec<Follower>,
}

#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct LeaseOptions {
    pub follow: bool,
    pub limit: Option<u64>,
    pub keep: Vec<(Key, Vec<Key>)>,
    pub refresh: Vec<Key>,
    pub slice: Vec<(Key, Vec<String>)>,
    /// Ops whose `slice` is all they run (`SliceRows::Only`).
    #[serde(default)]
    pub only: Vec<Key>,
    pub sample: Option<String>,
    pub index: Vec<String>,
    /// The leased table's `disk_cache=`: the node keeps its uploads of it on disk.
    pub disk_cache: bool,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct LiveInput {
    pub table: TableId,
    pub ordered: bool,
    /// Producer generations and their nodes' data addresses.
    pub producers: Vec<(GenId, String)>,
}

#[derive(Clone, PartialEq, Debug, Default, Serialize, Deserialize)]
pub struct Env {
    pub bundle: Option<String>,
    /// Where the bundle blob sits (`formats::blob_at`), so the node reads it in one ranged GET.
    pub bundle_at: Option<[u8; 16]>,
    /// The bundle's bytes when the coordinator holds them: the node then reads no store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bundle_bytes: Option<Base64>,
    pub lock: Option<Key>,
    pub workers: Vec<crate::rpc::WorkerDef>,
    pub seed_ranks: bool,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum SystemOp {
    Compact { fragments: Vec<FileId> },
    MergeRuns { map: String, runs: Vec<FileId> },
    BuildIndex { column: String },
    Sweep { before: u64 },
}

/// The catalog rows a lease's stages read at V, from one batched read at planning.
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct LeaseState {
    /// `files` rows of every input table at V: fragments and cell runs with tails.
    pub files: Vec<File>,
    /// Current recipes of the input tables: the overlay mask.
    pub recipes: Vec<Recipe>,
    /// Coverage of each `(table, column, recipe)` this lease writes.
    pub coverage: Vec<Coverage>,
    /// Per op key the lease runs (and each kept key): its `cache:<op>` key-map runs.
    pub cache: Vec<(Key, Vec<RunRef>)>,
    /// `_id` runs of `table` at V, for the node's probe.
    pub id_runs: Vec<RunRef>,
    pub keeps: Vec<(Key, Vec<Key>)>,
    /// Where each stored chain restarts; a call absent here starts fresh under a `Lease.blocks` block.
    pub chains: Vec<ChainStart>,
    /// Stored chains on the tables the lease writes of its ops' names under code it no longer
    /// runs, with their rows: the lease voids those rows and records each chain emptied, so a code
    /// change replaces a stateful output.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stale: Vec<(crate::part::ChainRecord, Vec<crate::formats::Loc>)>,
    /// The tables placed in a store of their own (`store=`), with its location.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stores: Vec<(TableId, String)>,
    /// The `fg.secret(name)` values the lease's ops take, opened by the coordinator: they cross the
    /// link and live in node memory only, never in a store, a record or a key.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secrets: Vec<(String, String)>,
    /// The manifest files of the Lance versions under V the coordinator holds, as Lance writes
    /// them, so a node opens those versions with no request.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub manifests: Vec<(TableId, u64, Base64)>,
    /// Per input table, the field each computed column's op declares (`Op.returns`), by column:
    /// its type before any cell of it is stored.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub declared: Vec<(TableId, String, String)>,
}

/// Bytes that cross a link as base64 text in a message's JSON head.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Base64(pub Vec<u8>);

impl Serialize for Base64 {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use base64::Engine;
        s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(&self.0))
    }
}

impl<'de> Deserialize<'de> for Base64 {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Base64, D::Error> {
        use base64::Engine;
        let text = String::deserialize(d)?;
        base64::engine::general_purpose::STANDARD.decode(text).map(Base64).map_err(serde::de::Error::custom)
    }
}

/// A chain's restart point: decide's `From(from)`; `links` are all its stored links.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct ChainStart {
    pub call_key: Key,
    pub block: i64,
    pub from: u64,
    pub links: Vec<crate::part::LinkRecord>,
    /// Where each link's state sits, as `Env.bundle_at`: a call restarts from any hit link's state.
    pub state_at: Vec<Option<[u8; 16]>>,
}

/// A key-map run: the tail bytes of a file, its size (a read needs no HEAD), its rows and, for a
/// cell run, its value field (`File::value_type`: a hit no one reads is a null of it).
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct RunRef {
    pub table: TableId,
    pub file: FileId,
    pub tail: Range<u64>,
    #[serde(default)]
    pub size: u64,
    #[serde(default)]
    pub value_type: Option<String>,
    pub rows: u64,
}

impl RunRef {
    /// The run in the tail of file `f`.
    pub fn of(f: &File) -> RunRef {
        let (tail, value_type) = (f.tail_start..f.tail_end, f.value_type.clone());
        RunRef { table: f.table_id, file: f.id, tail, size: f.size, value_type, rows: f.rows }
    }
}

/// The lease ended after publishing `last` parts on each table's stream.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Ended {
    pub generation: GenId,
    pub last: Vec<(TableId, u64)>,
    pub outcome: Outcome,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Outcome {
    Done,
    Failed(crate::wire::Failure),
}

/// Stop the generation. `frontier: None` cancels; otherwise the gen keeps what it published up
/// to the frontier of each table.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Fence {
    pub generation: GenId,
    pub frontier: Option<Vec<(TableId, u64)>>,
}

/// Shrink a lease: give up `take`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Steal {
    pub generation: GenId,
    pub take: Region,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Stolen {
    pub generation: GenId,
    pub gave: Region,
    pub read_to: Vec<(TableId, Pos)>,
}

/// The intake refused part `seq`: `Transient` means write it again, any other kind rejects it.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Refused {
    pub seq: u64,
    pub kind: crate::wire::ErrorKind,
    pub why: String,
    /// The stored types of a transient refusal's narrower columns: the writer casts them up.
    #[serde(default)]
    pub cast: Vec<(String, String)>,
}

/// Empty lists mean all.
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct Subscribe {
    pub from_round: u64,
    pub tables: Vec<TableId>,
    pub jobs: Vec<JobId>,
}

/// A committed round: versions and file refs, never rows.
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct Notice {
    pub round: u64,
    /// `(table, catalog version)`.
    pub heads: Vec<(TableId, u64)>,
    pub committed: Vec<Committed>,
    pub jobs: Vec<(JobId, JobState)>,
    pub fences: Vec<Fence>,
    /// `(table, Lance version)` under each head (O-D1).
    pub lance: Vec<(TableId, u64)>,
    /// The manifest files of the new Lance versions of followed tables (`tables::manifest_files`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub manifests: Vec<(TableId, u64, Base64)>,
    /// Fragments of a followed table's append, written and not yet committed, with their sizes:
    /// its follow leases read them while the commit runs (`Shared::append`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub accepted: Vec<(TableId, Vec<(FileId, u64)>)>,
}

/// Parts of `(generation, table)` committed: up to `seq`, or `low` and the ones `above`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Committed {
    pub generation: GenId,
    pub table: TableId,
    pub seq: u64,
    pub low: Option<u64>,
    pub above: Vec<u64>,
}

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct Hello {
    pub node: String,
    pub host: String,
    pub version: String,
    pub labels: Vec<String>,
    pub cpu: f64,
    pub gpu: f64,
    pub memory: u64,
    pub budget: u64,
    /// The data endpoint peers dial.
    pub data: String,
    pub runtime: String,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Welcome {
    pub node: String,
    pub cluster_version: String,
    pub commit_interval_ms: u64,
    pub beat_ms: u64,
    pub lease_ttl_ms: u64,
    pub stores: Vec<StoreCreds>,
}

/// A store a node writes to: the `stores` catalog row with its secret unsealed. Nodes only;
/// clients get presigned URLs (`WriteGrant`).
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct StoreCreds {
    pub target: String,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub access_key: Option<String>,
    pub secret: Option<String>,
    pub allow_http: bool,
}

#[derive(Clone, PartialEq, Debug, Default, Serialize, Deserialize)]
pub struct Beat {
    pub load: NodeLoad,
    pub leases: Vec<LeaseLoad>,
    pub workers: Vec<WorkerState>,
}

#[derive(Clone, Copy, PartialEq, Debug, Default, Serialize, Deserialize)]
pub struct NodeLoad {
    pub cpu: f64,
    pub gpu: f64,
    pub memory: u64,
    pub budget_used: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct LeaseLoad {
    pub generation: GenId,
    pub rows: u64,
    pub queued: u64,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct WorkerState {
    pub name: String,
    pub process: u32,
    pub alive: bool,
    pub status: String,
    /// The op the process serves, for a worker with no definition (an actor, an implicit `profile=` worker).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ops: Vec<String>,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Drain {
    pub node: String,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Scale {
    pub worker: String,
    pub count: u32,
}

/// A generation that reads a table live, and its node's data address.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Follower {
    pub generation: GenId,
    pub node: String,
    pub addr: String,
}

/// The followers of `table` changed; on `lease/<gen>`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Followers {
    pub table: TableId,
    pub followers: Vec<Follower>,
}
