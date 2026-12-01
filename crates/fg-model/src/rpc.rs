//! Client requests on `rpc/<n>`: one variant per `_native` method and CLI command (`TABLE`).
//! Request rows (and bodies: a secret's value, a store's key) follow as `Batch` messages; results
//! come back as `Reply`, then `Batch`* and `Mark::End`. Option and listing types are never keyed.

use crate::ids::{GenId, JobId, Key, TableId};
use crate::lease::Follower;
use crate::record::JobState;
use serde::{Deserialize, Serialize};
use std::ops::Range;

/// Schema metadata key that marks a request batch of blobs (`hash` utf8, `bytes` large_binary):
/// the files a run's bundle or an edit's `Path` values name, sent apart from the edit's rows.
pub const BLOBS: &str = "fg.blobs";

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub enum Rpc {
    Define { table: String, options: TableOptions },
    Append { table: String },
    Update { table: String, id: String },
    Delete { table: String, ids: Vec<String> },
    Run(Box<Submit>),
    Wait { job: JobId, timeout_ms: Option<u64> },
    Sql { query: String, params: String, ir: Option<Vec<u8>> },
    Get { table: String, column: String, ir: Option<Vec<u8>> },
    Open { project: String, store: Option<String> },
    Declare { table: String, options: TableOptions },
    DefineWriter { table: String, source: String, column: Option<String>, options: TableOptions },
    DefineView { name: String, sql: String, params: String },
    DeleteRecipe { table: String, column: String },
    RenameColumn { table: String, old: String, new: String },
    Rename { old: String, new: String },
    Drop { name: String },
    Status { job: JobId },
    Cancel { job: JobId },
    Pin { job: JobId },
    GetValue { name: String, fields: Vec<String> },
    GetBlob { hash: String },
    Logs { job: JobId, op: Option<String>, follow: bool },
    ActorOpen { name: String, ir: Vec<u8>, idle_s: Option<u64>, bundle: Option<String> },
    ActorStop { name: String },
    TokenCreate { kind: TokenKind, org: Option<String>, hosts: Vec<String>, policy: Option<String> },
    TokenRevoke { id: String },
    SecretSet { name: String },
    SecretRm { name: String },
    StoreSet { target: String, org: Option<String>, opts: StoreOptions },
    StoreLs { org: Option<String> },
    StoreUnset { target: String, org: Option<String> },
    ProjectRm { project: String },
    WorkerStop { name: String },
    Upgrade { version: String },
    Gc { target: Option<String> },
    Diagram { ir: Vec<u8> },
    Progress { job: JobId },
    Retry { job: JobId, only_errors: bool, workers: Option<u32>, filter: Option<String> },
    Doctor,
    CacheGc,
    WorkerScale { name: String, count: u32 },
    ClusterRm { node: String },
    ClusterToken,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Reply {
    Done,
    Job(JobId),
    State(JobState),
    Opened { project: u64 },
    Status { state: JobState, error: Option<String> },
    Write(WriteGrant),
    Blob(crate::wire::BlobInfo),
    Token { id: String, secret: String },
    Actor(ActorRoute),
    Gc(GcReport),
    Diagram(String),
    Doctor(Vec<Check>),
    Json(String),
}

#[derive(Clone, PartialEq, Debug, Default, Serialize, Deserialize)]
pub struct Submit {
    pub ir: Vec<u8>,
    pub options: RunOptions,
    pub workers: Vec<WorkerDef>,
    pub meta: JobMeta,
}

#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct RunOptions {
    pub follow: bool,
    pub refresh: Vec<String>,
    pub slices: Vec<Slice>,
    pub keep: Vec<String>,
    pub limit: Option<u64>,
    pub name: Option<String>,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Slice {
    pub op: String,
    pub sql: String,
    pub params: String,
    /// Whether the slice's rows are all its op runs (`fg retry`) or run again besides the rest.
    #[serde(default)]
    pub rows: SliceRows,
}

/// What a `Slice` selects: rows run again besides the job's other work (`refresh={op: view}`), or
/// the only rows its op runs (`fg retry --only-errors` and `--filter`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub enum SliceRows {
    #[default]
    Also,
    Only,
}

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct WorkerDef {
    pub name: String,
    pub ops: Vec<Listing>,
    pub env: Option<String>,
    pub cpu: f64,
    pub gpu: f64,
    pub memory: String,
    pub count: u32,
    pub hosts: Vec<String>,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Listing {
    pub op: String,
    pub graph: Option<String>,
}

#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct JobMeta {
    pub bundle: Option<String>,
    pub lock: Option<Key>,
    pub git_commit: Option<String>,
    pub git_dirty_hash: Option<String>,
    pub client_host: Option<String>,
    pub targets: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ops: Vec<crate::fleet::Op>,
}

#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct TableOptions {
    pub store: Option<String>,
    pub index: Vec<String>,
    pub doc: Option<String>,
    pub disk_cache: Option<bool>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TokenKind {
    Client,
    Node,
    Owner,
}

/// `fg store set` options; the secret key travels as the body.
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct StoreOptions {
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub access_key: Option<String>,
    pub allow_http: bool,
    pub default: bool,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct ActorRoute {
    pub node: String,
    pub addr: String,
    pub generation: GenId,
    pub ticket: String,
}

/// The answer to `Append` (O-D5, O-D7): `puts` holds one presigned PUT URL (local mode: a path)
/// per file name `f<id>` and `p<id>` of `ids`; no store credentials (docs/contracts.md §2.4).
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct WriteGrant {
    pub table: TableId,
    pub generation: GenId,
    pub blocks: Range<i64>,
    pub ids: Range<u64>,
    pub followers: Vec<Follower>,
    pub puts: Vec<(String, String)>,
}

#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct GcReport {
    pub jobs_collected: u64,
    pub jobs_forgotten: u64,
    pub versions_removed: u64,
    pub bytes_removed: u64,
    pub cache_entries_removed: u64,
    pub blobs_removed: u64,
    pub copies_removed: u64,
    pub workers_removed: u64,
    pub columns_dropped: Vec<String>,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Check {
    pub name: String,
    pub ok: bool,
    pub detail: String,
}

/// K4: a join URI is `fg-join:` + base64url(serde_json(JoinToken)).
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct JoinToken {
    pub server: String,
    pub ca_spki_sha256: String,
    pub token: String,
    pub sealed_key: Option<String>,
}

impl JoinToken {
    pub fn uri(&self) -> String {
        use base64::Engine;
        let json = serde_json::to_vec(self).expect("tokens serialize");
        format!("fg-join:{}", base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json))
    }
    pub fn parse(uri: &str) -> crate::Result<JoinToken> {
        use base64::Engine;
        let bad = |e: &dyn std::fmt::Display| crate::Error::Invalid(format!("join URI: {e}"));
        let b64 = uri.strip_prefix("fg-join:").ok_or_else(|| bad(&"no fg-join: prefix"))?;
        let json = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(b64).map_err(|e| bad(&e))?;
        serde_json::from_slice(&json).map_err(|e| bad(&e))
    }
}

/// One request: its `Rpc` variant, `_native` method and CLI command. The CLI and `_native` stubs
/// are generated from `TABLE`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RpcInfo {
    pub variant: &'static str,
    pub py: Option<&'static str>,
    pub cli: Option<&'static str>,
    pub help: &'static str,
}

macro_rules! table {
    ($($v:literal $py:tt $cli:tt $help:literal;)+) => {
        pub const TABLE: &[RpcInfo] = &[$(RpcInfo { variant: $v, py: table!(@ $py), cli: table!(@ $cli), help: $help }),+];
    };
    (@ -) => { None };
    (@ $s:literal) => { Some($s) };
}

table! {
    "Define" "sync" - "Define or sync a literal table";
    "Append" "append" - "Append rows";
    "Update" "update" - "Update a row";
    "Delete" "delete" - "Delete rows";
    "Run" "run" - "Submit a graph";
    "Wait" "wait" "wait" "Wait for a job";
    "Sql" "sql" "sql" "Run SQL";
    "Get" "get_column" - "Read a column";
    "Open" "open" - "Open a project";
    "Declare" "declare" - "Declare a table";
    "DefineWriter" "define_writer" - "Define a writer";
    "DefineView" "define_view" - "Define a view";
    "DeleteRecipe" "delete_recipe" - "Delete a column recipe";
    "RenameColumn" "rename_column" - "Rename a column";
    "Rename" "rename" - "Rename a table";
    "Drop" "drop" - "Drop a table, view, cache or job";
    "Status" "job_status" "status" "Show a job's state";
    "Cancel" "cancel" "cancel" "Cancel a job";
    "Pin" "pin" - "Protect a job from GC";
    "GetValue" "get_value" - "Read a value";
    "GetBlob" "get_blob" - "Locate a blob";
    "Logs" "logs" - "Show a job's logs";
    "ActorOpen" "actor_call" - "Open an actor session";
    "ActorStop" "actor_stop" - "Stop an actor";
    "TokenCreate" - "token create" "Create a token";
    "TokenRevoke" - "token revoke" "Revoke a token";
    "SecretSet" - "secret set" "Set a secret";
    "SecretRm" - "secret rm" "Remove a secret";
    "StoreSet" - "store set" "Set a store";
    "StoreLs" - "store ls" "List stores";
    "StoreUnset" - "store unset" "Unset a store";
    "ProjectRm" - "project rm" "Remove a project";
    "WorkerStop" - "worker stop" "Stop a worker";
    "Upgrade" - "update" "Update the cluster";
    "Gc" "gc" "gc" "Collect garbage";
    "Diagram" "diagram" - "Draw a graph";
    "Progress" "progress" - "Show a job's progress";
    "Retry" - "retry" "Retry a job's failures";
    "Doctor" - "doctor" "Check the cluster";
    "CacheGc" - "cache gc" "Collect a node's cache";
    "WorkerScale" - "worker scale" "Scale a worker";
    "ClusterRm" - "cluster rm" "Remove a node";
    "ClusterToken" - "cluster token" "Print a join token";
}
