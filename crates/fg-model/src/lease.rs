//! Node ↔ coordinator messages: leases, endings, notices, liveness, and followers (`node`, `lease/<gen>`, `notice`).

use crate::ids::{FileId, GenId, JobId, Key, Pos, TableId};
use crate::record::{Coverage, File, JobState, Recipe};
use base64::Engine;
use serde::{Deserialize, Serialize};
use std::ops::Range;

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct Lease {
    pub job: JobId,
    pub generation: GenId,
    pub table: TableId,
    pub work: Work,
    pub heads: Vec<(String, TableId, Option<u64>)>,
    pub lance: Vec<(TableId, u64)>,
    pub state: LeaseState,
    pub followers: Vec<Follower>,
    pub blocks: Range<i64>,
    pub ids: Range<u64>,
    pub system: Vec<(String, TableId, i64)>,
    pub region: Region,
    pub options: LeaseOptions,
    pub inputs: Vec<LiveInput>,
    pub env: Env,
    pub ttl_ms: u64,
}

impl Lease {
    pub fn new(job: JobId, generation: GenId, table: TableId, work: Work, ids: Range<u64>) -> Lease {
        Lease {
            job,
            generation,
            table,
            work,
            ids,
            heads: vec![],
            lance: vec![],
            state: Default::default(),
            followers: vec![],
            blocks: 0..0,
            system: vec![],
            region: Default::default(),
            options: Default::default(),
            inputs: vec![],
            env: Default::default(),
            ttl_ms: 0,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Work {
    Graph(Vec<u8>),
    System(SystemOp),
}

#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct Region {
    pub fragments: Option<Vec<FileId>>,
    pub bucket: Option<(u32, u32)>,
    pub rank: Option<(u32, u32)>,
    pub peers: Vec<String>,
    pub session: Option<String>,
    pub only: Option<String>,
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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub slice_predicates: Vec<(Key, String)>,
    #[serde(default)]
    pub only: Vec<Key>,
    pub sample: Option<String>,
    pub index: Vec<String>,
    pub disk_cache: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub live: Vec<TableId>,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct LiveInput {
    pub table: TableId,
    pub ordered: bool,
    pub producers: Vec<(GenId, String)>,
}

#[derive(Clone, PartialEq, Debug, Default, Serialize, Deserialize)]
pub struct Env {
    pub bundle: Option<String>,
    pub bundle_at: Option<[u8; 16]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bundle_bytes: Option<Carried>,
    pub lock: Option<Key>,
    pub workers: Vec<crate::rpc::WorkerDef>,
    pub seed_ranks: bool,
}

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub enum Carried {
    Read(Base64),
    Put(Base64),
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum SystemOp {
    Compact { fragments: Vec<FileId> },
    MergeRuns { map: String, runs: Vec<FileId> },
    BuildIndex { column: String },
    Sweep { before: u64 },
}

#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct LeaseState {
    pub files: Vec<File>,
    pub recipes: Vec<Recipe>,
    pub coverage: Vec<Coverage>,
    pub cache: Vec<(Key, Vec<RunRef>)>,
    pub id_runs: Vec<RunRef>,
    pub keeps: Vec<(Key, Vec<Key>)>,
    pub chains: Vec<ChainStart>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stale: Vec<(TableId, crate::part::ChainRecord, Vec<crate::formats::Loc>)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stores: Vec<(TableId, String)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secrets: Vec<(String, String)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub manifests: Vec<(TableId, u64, Base64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub declared: Vec<(TableId, String, String)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub view_since: Vec<(TableId, u64, u64)>,
    /// 2-level index root fence blocks (`<= 64 KiB` each) carried in coordinator grants.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub root_fences: Vec<(String, Vec<u8>)>,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Base64(pub Vec<u8>);

impl Serialize for Base64 {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(&self.0))
    }
}

impl<'de> Deserialize<'de> for Base64 {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Base64, D::Error> {
        let text = String::deserialize(d)?;
        base64::engine::general_purpose::STANDARD.decode(text).map(Base64).map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct ChainStart {
    pub call_key: Key,
    pub block: i64,
    pub from: u64,
    pub links: Vec<crate::part::LinkRecord>,
}

#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RunRef {
    pub table: TableId,
    pub file: FileId,
    pub tail: Range<u64>,
    pub size: u64,
    pub value_type: Option<String>,
    pub rows: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_hash: Option<Key>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edge_keys: Option<(Key, Key)>,
}

impl RunRef {
    pub fn of(f: &File) -> RunRef {
        let (tail, value_type, group_hash, edge_keys) =
            (f.tail_start..f.tail_end, f.value_type.clone(), f.group_hash(), f.edge_keys());
        RunRef {
            table: f.table_id,
            file: f.id,
            tail,
            size: f.size,
            value_type,
            rows: f.rows,
            group_hash,
            edge_keys,
        }
    }
}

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

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Fence {
    pub generation: GenId,
    pub frontier: Option<Vec<(TableId, u64)>>,
}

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

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Refused {
    pub seq: u64,
    pub kind: crate::wire::ErrorKind,
    pub why: String,
    #[serde(default)]
    pub cast: Vec<(String, String)>,
}

#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct Subscribe {
    pub from_round: u64,
    pub tables: Vec<TableId>,
    pub jobs: Vec<JobId>,
}

#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct Notice {
    pub round: u64,
    pub heads: Vec<(TableId, u64)>,
    pub committed: Vec<Committed>,
    pub jobs: Vec<(JobId, JobState)>,
    pub fences: Vec<Fence>,
    pub lance: Vec<(TableId, u64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub manifests: Vec<(TableId, u64, Base64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub accepted: Vec<(TableId, Vec<(FileId, u64)>)>,
}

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

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Follower {
    pub generation: GenId,
    pub node: String,
    pub addr: String,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Followers {
    pub table: TableId,
    pub followers: Vec<Follower>,
}
