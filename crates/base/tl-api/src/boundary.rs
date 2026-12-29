//! Pure types for outer-boundary extensions: schema discovery, changefeeds,
//! direct blob uploads/media signing, scoped apps, continuous runs, online
//! actors, and telemetry snapshots.
use serde::{Deserialize, Serialize};
use tl_core::Map;
use tl_run::{CommitId, RunId, StoreId};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaColumn {
    pub name: String,
    pub ty: String,
    pub nullable: bool,
    pub is_key: bool,
    pub is_media: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaTable {
    pub target: String,
    pub external: bool,
    pub columns: Vec<SchemaColumn>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaActor {
    pub target: String,
    pub methods: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaApp {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<String>,
    pub read: Vec<String>,
    pub write: Vec<String>,
    pub actors: Vec<String>,
    pub secrets: Vec<String>,
    pub allowed_origins: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectSchema {
    pub branch: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<CommitId>,
    pub branches: Vec<String>,
    pub tables: Vec<SchemaTable>,
    pub actors: Vec<SchemaActor>,
    #[serde(default)]
    pub apps: Vec<SchemaApp>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscribeRequest {
    pub branch: String,
    pub table: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<CommitId>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitDelta {
    pub commit_id: CommitId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_commit_id: Option<CommitId>,
    pub table: String,
    pub rows_added: u64,
    pub rows_updated: u64,
    pub rows_deleted: u64,
    #[serde(default)]
    pub lagged: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlobPutRequest {
    pub length: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_s: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobReceipt {
    pub descriptor: Vec<u8>,
    pub hash: String,
    pub length: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobUploadGrant {
    pub url: String,
    #[serde(default)]
    pub headers: Map<String, String>,
    pub token: String,
    pub expires_at_s: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlobSignRequest {
    pub descriptor: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_s: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedMedia {
    pub ticket: String,
    pub length: u64,
    pub expires_at_s: u64,
}

/// Give a running app its token, and start its gateways, for as long as the
/// request stays open.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppRequest {
    pub name: String,
    pub access: crate::Access,
    pub branch: String,
    /// The app's token from an owner before this one.
    pub token: Option<String>,
    pub gateways: GatewayConfig,
}

/// Where an app finds its project, and its only credential.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppAccess {
    pub url: String,
    pub project: String,
    pub token: String,
}

/// Open protocol gateways served beside an app.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatewayConfig {
    pub sql: Option<String>,
    pub metrics: Option<String>,
    pub otlp: Option<String>,
    /// Admits full SQL access and `/metrics`.
    pub token: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContinuousOptions {
    pub debounce_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_ttl_s: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContinuousRun<S = tl_run::Preview> {
    #[serde(bound(deserialize = "S: Deserialize<'de> + Default"))]
    pub run: crate::Run<S>,
    pub options: ContinuousOptions,
}

impl<S> ContinuousRun<S> {
    pub fn with<T>(self, change: impl FnOnce(S) -> T) -> ContinuousRun<T> {
        ContinuousRun { run: self.run.with(change), options: self.options }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShadowLogConfig {
    pub target_table: String,
    pub branch: String,
    pub flush_interval_ms: u64,
    pub max_batch_rows: usize,
    pub ring_capacity: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OnlineServiceConfig {
    pub actor_name: String,
    pub pool_label: String,
    pub replicas: u32,
    pub max_qps: u32,
    pub max_in_flight: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shadow_log: Option<ShadowLogConfig>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OnlineServiceStats {
    pub name: String,
    pub pool_label: String,
    pub replicas: u32,
    pub active_sessions: u32,
    pub in_flight: u32,
    pub retained_bytes: u64,
    pub total_calls: u64,
    pub qps: f64,
    pub p50_ms: f64,
    pub p99_ms: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shadow_target: Option<String>,
    pub shadow_buffered: u64,
    pub shadow_flushed: u64,
    pub shadow_dropped: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LoopMetricPoint {
    pub project: String,
    pub branch: String,
    pub run_id: RunId,
    pub op: String,
    pub iteration: u32,
    pub timestamp_ms: u64,
    pub metrics: Map<String, f64>,
}

/// What a worker did since it started.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerStats {
    pub active_units: u32,
    pub completed_units: u64,
    pub failed_units: u64,
    /// Physical calls of operators, and those that failed.
    pub calls: u64,
    pub call_errors: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub spilled_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TelemetryReport {
    pub store: StoreId,
    pub owner_term: u64,
    pub active_runs: u32,
    pub active_queries: u32,
    pub total_commits: u64,
    pub last_commit_age_s: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub gc_reclaimed_bytes: u64,
    pub pending_uploads: u64,
    #[serde(default)]
    pub services: Vec<OnlineServiceStats>,
    #[serde(default)]
    pub recent_loop_metrics: Vec<LoopMetricPoint>,
    /// The worker in the process that reports, if it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<WorkerStats>,
}
