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
mod refs;
mod rows;
mod run;
mod seams;
mod sql;
mod state;
mod stores;
mod transfer;

use std::path::PathBuf;

use async_trait::async_trait;
use tl_api::{
    BranchChange, BranchHead, BranchSummary, FailurePage, HistoryEntry, PlanSummary, Query, RunInfo,
    TagChange, TagPage,
};
use tl_core::{Error, Hash, Map, Result, invalid};
use tl_graph::{ActorId, Compilation, Schema, SourceMap};
use tl_run::{Caller, CommitId, GcCandidate, GcPolicy, GitRun, RunId, StoreId};
use tl_types::{
    ActorCheckpoint, AutoDropRecord, GcMode, GcReport, OriginId, ReadSet, RunStatus, ShareSpec, TargetKey,
    UnitKey, WorkUnit,
};

pub use archive::{GitArchive, archived_source, source_pins};
pub use engine::{EngineBuilder, LocalEngine};
pub use seams::{
    ActorOutcome, ActorTurn, CheckpointKey, MigratableRefs, RefsOpener, RemoteOpener, RemoteStore,
    RunArchive, SecretGrant, SecretGrants, SourcePack, UnitEvidence, UnitExecutor, UnitInput, UnitLogs,
    UnitRequest,
};
pub use sql::RowLabels;
pub use stores::{
    Bucket, BucketKeys, BucketService, Census, Document, EngineStores, InputPlace, ObjectStream, Place,
    ProjectStore, StoreHost, StoreUse, StoresConfig, input_files,
};

// Types of other crates that the methods of `Engine` take and return.
pub use tl_refs::RefsBackend;
pub use tl_tables::{BatchStream, EditOp, PinKind, PinRef};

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
    /// Values of the secrets that the targets declare. A run that lacks one fails before anything starts.
    pub secrets: SecretGrants,
}

/// A table whose rows can be edited, as the code declares it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditSource {
    pub name: String,
    pub target: TargetKey,
    pub schema: Schema,
}

impl EditSource {
    pub fn find(names: &SourceMap, name: &str) -> Result<Self> {
        let table = names.tables.get(name).ok_or_else(|| Error::NotFound(format!("no table {name}")))?;
        if !names.editable.contains(name) {
            return Err(invalid(format!("{name} is computed. Only sources can be edited")));
        }
        let (target, schema) = (TargetKey::from(table.row.target()), table.schema.clone());
        Ok(Self { name: name.to_owned(), target, schema })
    }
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
    /// ID of the new run, or nothing for a new one.
    pub new_run: Option<RunId>,
    /// As in [`RunSubmission`].
    pub secrets: SecretGrants,
}

/// Stateful actor invocation routed to an epoch-fenced actor lifetime.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorInvoke {
    pub actor: ActorId,
    pub lifetime: String,
    pub method: String,
    pub payload: Vec<u8>,
    /// Values of the secrets that the actor declares.
    pub secrets: SecretGrants,
    /// Encrypts the states of an actor that reads secrets. With another key than before, it starts anew.
    pub checkpoint_key: Option<CheckpointKey>,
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

/// One table of a version, to be copied into a share of its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShareRequest {
    pub share_id: String,
    /// A branch, a tag or a commit.
    pub reference: String,
    pub table: String,
    /// All, if empty.
    pub columns: Vec<String>,
    pub filter_sql: Option<String>,
}

/// A run in progress.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveRun {
    pub run_id: RunId,
    pub branch: String,
    /// `Active` or `Cancelling`.
    pub status: RunStatus,
}

/// What is known about a run. `status` is exact, and `info` says the same as clients read it.
#[derive(Clone, Debug)]
pub struct RunDetails {
    pub status: RunStatus,
    pub info: RunInfo,
}

/// A table whose rows differ between two versions. `None` stands for one that does not have it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableDiff {
    pub name: String,
    pub target: TargetKey,
    pub before: Option<Hash>,
    pub after: Option<Hash>,
}

/// Result of a write-fenced `ObjectRefs <-> PostgresRefs` cutover (zero payload rewrites).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MigrateRefsResult {
    pub from: RefsBackend,
    pub to: RefsBackend,
    pub refs_copied: u64,
    pub commits_mirrored: u64,
}

/// Single authorized orchestration surface exposed to `tl-server`, `tl-gateway`, and local `tl-cli`. No answer
/// has anything about branches, tables or runs that the caller may not see.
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

    /// With [`Caller::once`], the same request has the same run on every replica and after a restart. A repeated
    /// one gets the outcome of the first, which is `Active` as long as that goes on.
    async fn run(&self, sub: RunSubmission, compilation: &Compilation) -> Result<RunOutcome>;
    async fn retry(&self, req: RetryRequest, compilation: &Compilation) -> Result<RunOutcome>;
    /// Whether the recent history of a branch has this commit, or without one a run of this source.
    async fn ran(&self, caller: &Caller, branch: &str, git: &GitRun, commit: Option<&str>) -> Result<bool>;
    /// Returns whether the run was in progress. An unknown run is not.
    async fn cancel(&self, caller: &Caller, run_id: &str) -> Result<bool>;
    /// A run of a branch, or without an ID the latest one that the caller may know of.
    async fn run_info(
        &self,
        caller: &Caller,
        branch: &str,
        run_id: Option<&str>,
    ) -> Result<Option<RunDetails>>;
    async fn active_runs(&self, caller: &Caller) -> Result<Vec<ActiveRun>>;
    /// Runs of a branch that did not succeed, the newest first. `after` is the `next` of the page before.
    async fn failures(
        &self,
        caller: &Caller,
        branch: &str,
        prefix: &str,
        after: Option<&(RunId, String)>,
        limit: usize,
    ) -> Result<FailurePage>;

    /// The tables of the scope limit this too. With [`Caller::once`], the same edit happens once. The first edit of
    /// a source creates its table.
    async fn edit(
        &self,
        caller: &Caller,
        branch: &str,
        source: &EditSource,
        ops: &[EditOp],
    ) -> Result<CommitId>;

    /// `reference` is a branch, a tag or a commit ID. The first batch always comes, even without rows, because
    /// it has the columns.
    async fn sql(&self, caller: &Caller, reference: &str, query: &Query) -> Result<BatchStream>;
    async fn invoke_actor(&self, caller: &Caller, req: ActorInvoke) -> Result<ActorReply>;

    async fn share(&self, caller: &Caller, req: ShareRequest) -> Result<ShareSpec>;
    async fn revoke_share(&self, caller: &Caller, share_id: &str) -> Result<bool>;

    /// Protect a branch, tag or commit as it is now, or one table or column of it. Returns the pin and its ID.
    async fn pin(&self, caller: &Caller, reference: &str, table: Option<&str>) -> Result<(String, PinRef)>;
    async fn unpin(&self, caller: &Caller, id: &str) -> Result<bool>;
    /// Every pin by its ID.
    async fn pins(&self, caller: &Caller) -> Result<Vec<(String, PinRef)>>;

    /// Every branch that has a version.
    async fn branches(&self, caller: &Caller) -> Result<Vec<BranchHead>>;
    /// Every branch, compared with `selected`.
    async fn branch_heads(&self, caller: &Caller, selected: &str) -> Result<Vec<BranchSummary>>;
    /// Tables of a version by their name.
    async fn tables(&self, caller: &Caller, reference: &str) -> Result<Map<String, TargetKey>>;
    /// Up to `limit` versions behind a reference, the newest first.
    async fn log(&self, caller: &Caller, reference: &str, limit: usize) -> Result<Vec<HistoryEntry>>;
    async fn diff(&self, caller: &Caller, before: &str, after: &str) -> Result<Vec<TableDiff>>;
    /// Tags by name, after the one called `after`.
    async fn tags(&self, caller: &Caller, after: Option<&str>, limit: usize) -> Result<TagPage>;

    /// Returns where the branch is afterwards, or nothing for a deleted one.
    async fn change_branch(
        &self,
        caller: &Caller,
        branch: &str,
        change: &BranchChange,
    ) -> Result<Option<CommitId>>;
    /// Whether the branch refuses to be deleted or moved back.
    async fn protected(&self, caller: &Caller, branch: &str) -> Result<bool>;
    /// Create a tag on the successful result of a run, or remove the one that is there. A removal names the
    /// version of the page that listed the tag.
    async fn change_tag(
        &self,
        caller: &Caller,
        name: &str,
        commit: &CommitId,
        change: &TagChange,
    ) -> Result<()>;

    async fn fetch(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome>;
    async fn pull(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome>;
    async fn push(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome>;

    /// Changes with every branch, tag and pin, so that collection can tell whether a dry run still holds.
    async fn gc_stamp(&self, caller: &Caller) -> Result<u64>;
    /// Stored results in the history of a branch that its code no longer has.
    async fn leftovers(&self, caller: &Caller, branch: &str, policy: &GcPolicy) -> Result<Vec<GcCandidate>>;
    async fn gc(&self, caller: &Caller, mode: GcMode, dry_run: bool, policy: &GcPolicy) -> Result<GcReport>;

    async fn migrate_refs(&self, caller: &Caller, target: RefsBackend) -> Result<MigrateRefsResult>;

    async fn handle_peer_crash(&self, peer_id: &str) -> Result<Vec<WorkUnit>>;
}
