//! Single orchestration door wiring `lang/`, `kernel/`, `tl-tables`, and `tl-mesh` for local CLI and stateless `tl-server`.
#![forbid(unsafe_code)]

mod access;
mod actor;
mod archive;
mod data;
mod engine;
mod inbox;
mod meter;
mod migrate;
mod peer;
mod plan;
mod publish;
mod rows;
mod run;
mod seams;
mod sql;
mod state;
mod stores;
mod transfer;

use std::path::PathBuf;

use async_trait::async_trait;
use tl_api::{PlanSummary, Query};
use tl_core::{Hash, Result};
use tl_graph::{ActorId, Compilation};
use tl_refs::RefsBackend;
use tl_run::{Caller, CommitId, GcPolicy, GitRun, RunId, StoreId};
use tl_tables::{BatchStream, EditOp, ShareRequest};
use tl_types::{
    ActorCheckpoint, AutoDropRecord, GcMode, GcReport, OriginId, ReadSet, RunStatus, ShareSpec, TargetKey,
    UnitKey, WorkUnit,
};

pub use archive::GitArchive;
pub use engine::{EngineBuilder, LocalEngine};
pub use seams::{
    ActorOutcome, ActorTurn, MigratableRefs, RefsOpener, RemoteOpener, RemoteStore, RunArchive, SourcePack,
    UnitExecutor, UnitInput, UnitRequest,
};
pub use sql::RowLabels;
pub use stores::{EngineStores, StoresConfig};

/// Engine runtime configuration shared by local in-process runs and `tl-server`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineConfig {
    pub store_id: StoreId,
    pub refs_backend: RefsBackend,
    pub local_socket_dir: PathBuf,
}

/// Result of pure planning + batched `Refs::batch_get` cache probe (zero internal payload I/O).
#[derive(Clone, Debug)]
pub struct PlanOutcome {
    pub summary: PlanSummary,
    pub plan_hash: Hash,
    pub unit_keys: Vec<UnitKey>,
    pub read_set: ReadSet,
}

/// Authorized run submission reaching `tl-engine` identically locally and via `tl-server`.
#[derive(Clone)]
pub struct RunSubmission {
    pub caller: Caller,
    pub branch: String,
    pub targets: Vec<TargetKey>,
    pub git: GitRun,
    /// One ordered `--cache` program, as in [`tl_api::Selection`]. Planning binds its names.
    pub cache: Option<String>,
    pub expected_plan_hash: Option<Hash>,
    pub detach: bool,
    pub force_commit_on_hit: bool,
}

/// Terminal or detached outcome of a submitted run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunOutcome {
    pub run_id: RunId,
    pub status: RunStatus,
    pub commit: Option<CommitId>,
    pub failed_commit: Option<CommitId>,
    pub auto_drops: Vec<AutoDropRecord>,
    pub dispatched_units: u64,
    pub payload_gets: u64,
    pub payload_puts: u64,
}

/// Retry request resuming salvaged progress from `refs/failed/<run_id>`.
#[derive(Clone)]
pub struct RetryRequest {
    pub caller: Caller,
    pub branch: String,
    pub run_id: RunId,
    pub only_errors: bool,
    pub filter: Option<String>,
}

/// Stateful actor invocation routed to an epoch-fenced actor lifetime.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorInvoke {
    pub actor: ActorId,
    pub lifetime: String,
    pub method: String,
    pub payload: Vec<u8>,
}

/// Reply returned by a stateful actor invocation alongside its durable checkpoint tip.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorReply {
    pub seq: u64,
    pub checkpoint: ActorCheckpoint,
    pub payload: Vec<u8>,
}

/// Multi-bucket transfer request (`fetch`, `pull`, or `push`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferRequest {
    pub remote: String,
    pub remote_url: String,
    pub branch: String,
    pub slice_sql: Option<String>,
}

/// Result of a `fetch`, `pull`, or `push` transfer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferOutcome {
    pub origin: OriginId,
    pub commit: CommitId,
    pub objects_copied: u64,
}

/// Result of a write-fenced `ObjectRefs <-> PostgresRefs` cutover (zero payload rewrites).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MigrateRefsResult {
    pub from: RefsBackend,
    pub to: RefsBackend,
    pub refs_copied: u64,
    pub commits_mirrored: u64,
}

/// Single authorized orchestration surface exposed to `tl-server`, `tl-gateway`, and local `tl-cli`.
#[async_trait]
pub trait Engine: Send + Sync {
    async fn plan(
        &self,
        caller: &Caller,
        compilation: &Compilation,
        branch: &str,
        targets: &[TargetKey],
        cache: Option<&str>,
    ) -> Result<PlanOutcome>;

    async fn run(&self, sub: RunSubmission, compilation: &Compilation) -> Result<RunOutcome>;
    async fn retry(&self, req: RetryRequest, compilation: &Compilation) -> Result<RunOutcome>;
    async fn cancel(&self, caller: &Caller, run_id: &str) -> Result<bool>;

    async fn edit(
        &self,
        caller: &Caller,
        branch: &str,
        target: &TargetKey,
        ops: &[EditOp],
    ) -> Result<CommitId>;

    async fn sql(&self, caller: &Caller, branch: &str, query: &Query) -> Result<BatchStream>;
    async fn invoke_actor(&self, caller: &Caller, req: ActorInvoke) -> Result<ActorReply>;

    async fn share(&self, caller: &Caller, req: ShareRequest) -> Result<ShareSpec>;
    async fn revoke_share(&self, caller: &Caller, share_id: &str) -> Result<bool>;

    async fn fetch(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome>;
    async fn pull(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome>;
    async fn push(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome>;

    async fn gc(&self, caller: &Caller, mode: GcMode, dry_run: bool, policy: &GcPolicy) -> Result<GcReport>;

    async fn migrate_refs(&self, caller: &Caller, target: RefsBackend) -> Result<MigrateRefsResult>;

    async fn handle_peer_crash(&self, peer_id: &str) -> Result<Vec<WorkUnit>>;
}
