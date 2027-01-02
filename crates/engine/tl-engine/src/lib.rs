//! Single orchestration door wiring `lang/`, `kernel/`, `tl-tables`, and `tl-mesh` for local CLI and stateless `tl-server`.
#![forbid(unsafe_code)]

mod access;
mod actor;
mod archive;
mod data;
mod engine;
mod files;
mod inbox;
mod meter;
mod migrate;
mod peer;
mod plan;
mod progress;
mod publish;
mod refs;
mod report;
mod requests;
mod rows;
mod run;
mod seams;
mod sql;
mod state;
mod stores;
mod transfer;
mod withdraw;

use std::ops::Range;
use std::path::PathBuf;

use async_trait::async_trait;
use bytes::Bytes;
use tl_api::{
    BranchChange, BranchHead, BranchSummary, FailurePage, HistoryEntry, Inspection, Query, Snapshot,
    TagChange, TagPage,
};
use tl_core::{Map, Result, invalid};
use tl_graph::Compilation;
use tl_run::{Caller, CommitId, GcCandidate, GcPolicy, GitRun, RunId, StoreId};
use tl_types::{GcMode, GcReport, ShareSpec, TargetKey, WorkUnit};

pub use archive::{GitArchive, archived_source, source_pins, unpack_run};
pub use engine::{EngineBuilder, LocalEngine};
pub use files::with_files;
pub use plan::resolve as resolve_target;
pub use progress::RunEvents;
pub use report::{
    Collection, CommitComparison, EvictedOutput, Keeper, OutputChange, OutputSize, StorageBreakdown,
    StorageCachedOp, StorageIntermediate, StorageOther, StoredTable, StoredVersion, gc_mode,
};
pub use requests::{
    ActiveRun, ActorInvoke, ActorReply, EditSource, MigrateRefsResult, PlanOutcome, RetryRequest, RunDetails,
    RunOptions, RunOutcome, RunSubmission, ShareRequest, TableDiff, TransferOutcome, TransferRequest,
    Withdrawn,
};
pub use seams::{
    ActorOutcome, ActorTurn, CheckpointKey, EarlierPort, EarlierResult, MigratableRefs, RefsOpener,
    RemoteOpener, RemoteStore, RunArchive, SecretGrant, SecretGrants, SourcePack, UnitEvidence, UnitExecutor,
    UnitInput, UnitLogs, UnitRequest,
};
pub use sql::RowLabels;
pub use stores::{
    Bucket, BucketKeys, BucketService, Census, Document, EngineStores, InputPlace, ObjectStream, Place,
    ProjectStore, StoreHost, StoreUse, StoresConfig, input_files, is_upstream,
};

// Types of other crates that the methods of `Engine` take and return.
pub use tl_exec::Feed;
pub use tl_objects::{ByteStream, Objects};
pub use tl_refs::{Refs, RefsBackend};
pub use tl_tables::{BatchStream, EditOp, PinKind, PinRef};

/// Engine runtime configuration shared by local in-process runs and `tl-server`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineConfig {
    pub store_id: StoreId,
    pub refs_backend: RefsBackend,
    pub local_socket_dir: PathBuf,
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
    /// Start from another version, or try a few rows. The branch of a try is the one that it leaves alone.
    async fn run_with(
        &self,
        sub: RunSubmission,
        options: RunOptions,
        compilation: &Compilation,
    ) -> Result<RunOutcome> {
        match options {
            RunOptions { from: None, trial: None } => self.run(sub, compilation).await,
            _ => Err(invalid("this engine starts runs only from the head of their branch")),
        }
    }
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
    /// The same for one version named by `read`, which also selects one block or one row of the only table in the
    /// query. Returns where the rows are, and the rows. A limited caller does not learn who ran what.
    async fn inspect(
        &self,
        _caller: &Caller,
        _branch: &str,
        _query: &Query,
        _read: &Inspection,
    ) -> Result<(Snapshot, BatchStream)> {
        Err(invalid("this engine cannot inspect tables"))
    }
    /// Where the row at `position` of a table came from, or its value in `column`.
    async fn trace(
        &self,
        _caller: &Caller,
        _reference: &str,
        _table: &str,
        _position: u64,
        _column: Option<&str>,
    ) -> Result<Snapshot> {
        Err(invalid("this engine cannot trace rows"))
    }

    /// Store a file, which stays for `ttl_s` seconds without a row that refers to it. Returns its descriptor, for
    /// [`with_files`].
    async fn put_blob(&self, _caller: &Caller, _data: Bytes, _ttl_s: u64) -> Result<[u8; 52]> {
        Err(invalid("this engine takes no files"))
    }
    /// Bytes of a file in a table of a version.
    async fn read_blob(
        &self,
        _caller: &Caller,
        _reference: &str,
        _descriptor: &[u8; 52],
        _range: Option<Range<u64>>,
    ) -> Result<ByteStream> {
        Err(invalid("this engine reads no files"))
    }

    async fn invoke_actor(&self, caller: &Caller, req: ActorInvoke) -> Result<ActorReply>;
    /// Do the same while the values of one argument arrive. The reader of the feed gets what the method yields
    /// before the next state is stored. If either end of the feed fails, the actor keeps the state that it had.
    async fn feed_actor(&self, _caller: &Caller, _req: ActorInvoke, _feed: Feed) -> Result<ActorReply> {
        Err(invalid("this engine takes no streamed arguments"))
    }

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
    /// Give up a computed table or column of a branch. Its operation runs again once somebody needs the rows.
    async fn withdraw(
        &self,
        _caller: &Caller,
        _branch: &str,
        _table: &str,
        _dry_run: bool,
        _policy: &GcPolicy,
    ) -> Result<Withdrawn> {
        Err(invalid("this engine cannot withdraw tables"))
    }

    async fn migrate_refs(&self, caller: &Caller, target: RefsBackend) -> Result<MigrateRefsResult>;

    async fn handle_peer_crash(&self, peer_id: &str) -> Result<Vec<WorkUnit>>;
}
