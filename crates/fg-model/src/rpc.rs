//! Client requests on `rpc/<n>`: one variant per `_native` method (`TABLE`) and CLI command (fg `cli::Cmd`).
//! Request rows (and bodies: a secret's value, a store's key) follow as `Batch` messages; results
//! come back as `Reply`, then `Batch`* and `Mark::End`. Option and listing types are never keyed.

use crate::ids::{GenId, JobId, Key, TableId};
use crate::lease::Follower;
use crate::record::JobState;
use serde::{Deserialize, Serialize};
use std::ops::Range;

/// Marks a request batch of blobs (`hash` utf8, `bytes` large_binary): bundle or `Path` files.
pub const BLOBS: &str = "fg.blobs";

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub enum Rpc {
    Define {
        table: String,
        options: TableOptions,
    },
    Append {
        table: String,
    },
    Update {
        table: String,
        id: String,
    },
    Delete {
        table: String,
        ids: Vec<String>,
    },
    Run(Box<Submit>),
    Wait {
        job: JobId,
        timeout_ms: Option<u64>,
    },
    Sql {
        query: String,
        params: String,
        ir: Option<Vec<u8>>,
    },
    Get {
        table: String,
        column: String,
        ir: Option<Vec<u8>>,
    },
    Open {
        project: String,
        store: Option<String>,
    },
    Declare {
        table: String,
        options: TableOptions,
    },
    DefineWriter {
        table: String,
        source: String,
        column: Option<String>,
        options: TableOptions,
        ir: Vec<u8>,
    },
    DefineView {
        name: String,
        sql: String,
        params: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ir: Option<Vec<u8>>,
    },
    DeleteRecipe {
        table: String,
        column: String,
    },
    RenameColumn {
        table: String,
        old: String,
        new: String,
    },
    Rename {
        old: String,
        new: String,
    },
    Drop {
        name: String,
    },
    Status {
        job: JobId,
    },
    Cancel {
        job: JobId,
    },
    Pin {
        job: JobId,
    },
    GetValue {
        name: String,
        fields: Vec<String>,
    },
    GetBlob {
        hash: String,
    },
    Logs {
        job: JobId,
        op: Option<String>,
        follow: bool,
    },
    ActorOpen {
        name: String,
        ir: Vec<u8>,
        idle_s: Option<u64>,
        bundle: Option<String>,
        workers: Workers,
    },
    ActorStop {
        name: String,
    },
    TokenCreate {
        kind: TokenKind,
        org: Option<String>,
        hosts: Vec<String>,
        policy: Option<String>,
    },
    TokenRevoke {
        id: String,
    },
    SecretSet {
        name: String,
    },
    SecretRm {
        name: String,
    },
    StoreSet {
        target: String,
        org: Option<String>,
        opts: StoreOptions,
    },
    StoreLs {
        org: Option<String>,
    },
    StoreUnset {
        target: String,
        org: Option<String>,
    },
    ProjectRm {
        project: String,
    },
    WorkerStop {
        name: String,
    },
    Upgrade {
        version: String,
    },
    Gc {
        target: Option<String>,
    },
    Diagram {
        ir: Vec<u8>,
    },
    Check {
        ir: Vec<u8>,
    },
    Progress {
        job: JobId,
    },
    Retry {
        job: JobId,
        only_errors: bool,
        workers: Option<u32>,
        filter: Option<String>,
    },
    Doctor,
    CacheGc,
    WorkerScale {
        name: String,
        count: u32,
    },
    ClusterRm {
        node: String,
    },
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
    Actor(Vec<ActorRoute>),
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
    #[serde(default)]
    pub rows: SliceRows,
}

/// A `Slice`'s rows: run again (`refresh={op: view}`) or the only ones run (`fg retry --only-errors`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub enum SliceRows {
    #[default]
    Also,
    Only,
}

/// A handle's worker definitions, sent with each run and actor open (`workers` there).
pub type Workers = Vec<WorkerDef>;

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
    /// The bundle of each table whose saved writer a run reopened: its leases run that code.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub bundles: std::collections::BTreeMap<String, String>,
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

/// Where one rank of an actor session serves (`Reply::Actor` lists them by rank).
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct ActorRoute {
    pub node: String,
    pub addr: String,
    pub generation: GenId,
    pub ticket: String,
}

/// `Append`'s answer (O-D5, O-D7): a presigned PUT URL per `f<id>`/`p<id>`, no credentials (§2.4).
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

/// One request: its `Rpc` variant and `_native` method (the stubs follow `TABLE`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RpcInfo {
    pub variant: &'static str,
    pub py: Option<&'static str>,
}

macro_rules! table {
    ($($v:literal $py:tt;)+) => {
        pub const TABLE: &[RpcInfo] = &[$(RpcInfo { variant: $v, py: table!(@ $py) }),+];
    };
    (@ -) => { None };
    (@ $s:literal) => { Some($s) };
}

table! {
    "Define" "sync"; "Append" "append";
    "Update" "update"; "Delete" "delete";
    "Run" "run"; "Wait" "wait";
    "Sql" "sql"; "Get" "get_column";
    "Open" "open"; "Declare" "declare";
    "DefineWriter" "define_writer"; "DefineView" "define_view";
    "DeleteRecipe" "delete_recipe"; "RenameColumn" "rename_column";
    "Rename" "rename"; "Drop" "drop";
    "Status" "job_status"; "Cancel" "cancel";
    "Pin" "pin"; "GetValue" "get_value";
    "GetBlob" "get_blob"; "Logs" "logs";
    "ActorOpen" "actor_call"; "ActorStop" "actor_stop";
    "TokenCreate" -; "TokenRevoke" -;
    "SecretSet" -; "SecretRm" -;
    "StoreSet" -; "StoreLs" -;
    "StoreUnset" -; "ProjectRm" -;
    "WorkerStop" -; "Upgrade" -;
    "Gc" "gc"; "Diagram" "diagram";
    "Progress" "progress"; "Retry" -;
    "Doctor" -; "CacheGc" -;
    "WorkerScale" -; "ClusterRm" -;
    "ClusterToken" -;
}
