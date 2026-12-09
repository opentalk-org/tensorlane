//! Catalog rows added after MVP 1: projects, ops, keeps, writers, chains and links, values, packs,
//! key-map runs, and the fleet (nodes, workers, tokens, secrets, stores, edges, meta). Same rules
//! as `record.rs`: text ids and keys, times in µs, unsigned columns read through `i64`.

use crate::ids::{FileId, JobId, Key, TableId};
use crate::record::{ChainKind, ChainStatus, Record, Time, records};
use serde::{Deserialize, Serialize};

#[derive(Clone, PartialEq, Eq, Debug, sqlx::FromRow)]
pub struct Project {
    pub id: i64,
    pub org: String,
    pub name: String,
    pub store: String,
    pub created: Time,
    pub opened: Option<Time>,
}

/// An op definition; `packages`, `reaches`, `init`, `args` and `returns` (its declared field) are JSON.
#[derive(Clone, PartialEq, Eq, Debug, sqlx::FromRow, serde::Serialize, serde::Deserialize)]
pub struct Op {
    pub op_key: Key,
    pub name: String,
    pub code_hash: String,
    pub packages: Option<String>,
    pub reaches: Option<String>,
    pub init: Option<String>,
    pub args: Option<String>,
    pub defined_in_job: Option<JobId>,
    pub doc: Option<String>,
    pub returns: Option<String>,
    pub defined: Time,
}

#[derive(Clone, PartialEq, Eq, Debug, sqlx::FromRow)]
pub struct Keep {
    pub op_key: Key,
    pub kept_key: Key,
    pub defined: Time,
}

/// `rank` is unique per table and never reused.
#[derive(Clone, PartialEq, Eq, Debug, sqlx::FromRow)]
pub struct Writer {
    pub table_id: TableId,
    pub name: String,
    pub rank: i64,
    pub source: String,
    pub column_name: Option<String>,
    pub defined: Time,
    pub dropped: Option<Time>,
    /// The graph that makes `source` (`DefineWriter`), reopened to run it from any process.
    pub ir: Option<String>,
    /// The hash of the code bundle `ir`'s ops run with (none for a copy of stored rows).
    pub bundle: Option<String>,
}

#[derive(Clone, PartialEq, Eq, Debug, sqlx::FromRow)]
pub struct Chain {
    pub call_key: Key,
    pub table_id: TableId,
    pub op_key: Key,
    pub block: i64,
    pub kind: ChainKind,
    pub status: ChainStatus,
    #[sqlx(try_from = "i64")]
    pub links: u64,
    pub job: JobId,
    pub seed: i64,
}

/// One checkpoint; JSON `reads` `[{producer, lo, hi, end}]` and `rows` `[{file, row, n}]`; F4's `read_end`.
#[derive(Clone, PartialEq, Eq, Debug, sqlx::FromRow)]
pub struct LinkRow {
    pub call_key: Key,
    #[sqlx(try_from = "i64")]
    pub k: u64,
    pub key: Key,
    pub prev_state: Key,
    pub state: Option<String>,
    pub state_at: Option<Key>,
    pub input_digest: Key,
    #[sqlx(try_from = "i64")]
    pub read_version: u64,
    pub read_end: String,
    pub reads: String,
    pub rows: String,
    pub job: JobId,
    pub committed: Time,
}

#[derive(Clone, PartialEq, Eq, Debug, sqlx::FromRow)]
pub struct ValueRow {
    pub project_id: i64,
    pub name: String,
    pub op_key: Key,
    pub call_key: Key,
    /// `ValueAt`: exactly one of `blob` and `inline` is set (the table checks it).
    pub blob: Option<String>,
    pub inline: Option<Vec<u8>>,
    pub job: JobId,
    pub committed: Time,
}

#[derive(Clone, PartialEq, Eq, Debug, sqlx::FromRow, serde::Serialize, serde::Deserialize)]
pub struct Pack {
    pub id: FileId,
    pub table_id: Option<TableId>,
    #[sqlx(try_from = "i64")]
    pub size: u64,
    #[sqlx(try_from = "i64")]
    pub tail_start: u64,
    #[sqlx(try_from = "i64")]
    pub tail_end: u64,
    #[sqlx(try_from = "i64")]
    pub version: u64,
}

/// A key-map run of `map` (`id:<t>`, `cache:<op>`, `blob`, `index:<t>.<col>`).
#[derive(Clone, PartialEq, Eq, Debug, sqlx::FromRow)]
pub struct Run {
    pub map: String,
    pub id: FileId,
    pub tier: i64,
    #[sqlx(try_from = "i64")]
    pub keys: u64,
    #[sqlx(try_from = "i64")]
    pub tail_start: u64,
    #[sqlx(try_from = "i64")]
    pub tail_end: u64,
    pub retired: Option<i64>,
}

#[derive(Clone, PartialEq, Debug, sqlx::FromRow)]
pub struct Node {
    pub id: String,
    pub host: String,
    pub labels: String,
    pub cpu: f64,
    pub gpu: f64,
    pub memory: String,
    pub budget: String,
    pub version: String,
    pub token: String,
    pub started: Time,
    pub seen: Time,
    pub alive: bool,
}

#[derive(Clone, PartialEq, Debug, Default, sqlx::FromRow)]
pub struct Worker {
    pub node_id: String,
    pub process: i64,
    pub name: String,
    pub env: Option<String>,
    pub cpu: f64,
    pub gpu: f64,
    pub memory: String,
    pub ops: String,
    pub transport: String,
    pub started: Time,
    pub alive: bool,
    pub status: String,
    pub reason: Option<String>,
}

/// `kind`: client, node or owner; `hosts` JSON.
#[derive(Clone, PartialEq, Eq, Debug, sqlx::FromRow, serde::Serialize, serde::Deserialize)]
pub struct Token {
    pub id: String,
    pub kind: String,
    pub org: Option<String>,
    pub hosts: String,
    pub policy: Option<String>,
    pub secret_hash: String,
    pub created: Time,
    pub revoked: Option<Time>,
}

#[derive(Clone, PartialEq, Eq, Debug, sqlx::FromRow, serde::Serialize, serde::Deserialize)]
pub struct Secret {
    pub org: String,
    pub name: String,
    pub sealed: Vec<u8>,
    pub version: i64,
    pub created: Time,
}

#[derive(Clone, PartialEq, Eq, Debug, sqlx::FromRow, serde::Serialize, serde::Deserialize)]
pub struct StoreRow {
    pub org: String,
    pub target: String,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub access_key: Option<String>,
    pub secret_sealed: Option<Vec<u8>>,
    pub allow_http: bool,
    pub is_default: bool,
}

#[derive(Clone, PartialEq, Debug, sqlx::FromRow, serde::Serialize, serde::Deserialize)]
pub struct Edge {
    pub job: JobId,
    pub upstream: String,
    pub downstream: String,
    pub op: Option<String>,
    pub label: String,
    pub rows_in: i64,
    pub queued: i64,
    pub read: i64,
    pub starved_s: f64,
    pub saturated_s: f64,
    pub blocked_s: f64,
}

/// Snapshot seq, owner id, cluster version.
#[derive(Clone, PartialEq, Eq, Debug, sqlx::FromRow)]
pub struct Meta {
    pub key: String,
    pub value: String,
}

records! {
    Project: "projects" ["id"];
    Op: "ops" ["op_key", "name"];
    Keep: "keeps" ["op_key", "kept_key"];
    Writer: "writers" ["table_id", "name"];
    Chain: "chains" ["call_key"];
    LinkRow: "links" ["call_key", "k"];
    ValueRow: "values" ["project_id", "name"];
    Pack: "packs" ["id"];
    Run: "lsm_runs" ["map", "id"];
    Node: "nodes" ["id"];
    Worker: "workers" ["node_id", "process"];
    Token: "tokens" ["id"];
    Secret: "secrets" ["org", "name"];
    StoreRow: "stores" ["org", "target"];
    Edge: "edges" ["job", "upstream", "downstream"];
    Meta: "meta" ["key"];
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
