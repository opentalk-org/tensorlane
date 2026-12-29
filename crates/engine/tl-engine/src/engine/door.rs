//! The methods of `Engine` for `LocalEngine`.
use std::ops::Range;

use async_trait::async_trait;
use bytes::Bytes;
use tl_api::{
    BranchChange, BranchHead, BranchSummary, FailurePage, HistoryEntry, Inspection, Permission, Query,
    Snapshot, TagChange, TagPage,
};
use tl_core::{Map, Result};
use tl_graph::Compilation;
use tl_mesh::RunOwner;
use tl_refs::RefsBackend;
use tl_run::{Caller, CommitId, GcCandidate, GcPolicy, GitRun, RunId};
use tl_tables::{BatchStream, EditOp, PinRef};
use tl_types::{GcMode, GcReport, ShareSpec, TargetKey, WorkUnit};

use super::LocalEngine;
use crate::plan::Order;
use crate::{
    ActiveRun, ActorInvoke, ActorReply, ByteStream, EditSource, Engine, Feed, MigrateRefsResult, PlanOutcome,
    RetryRequest, RunDetails, RunOptions, RunOutcome, RunSubmission, ShareRequest, TableDiff,
    TransferOutcome, TransferRequest, Withdrawn, access,
};

/// The work of an operation is in the module that it belongs to, under the same name.
#[async_trait]
impl Engine for LocalEngine {
    async fn plan(
        &self,
        caller: &Caller,
        compilation: &Compilation,
        branch: &str,
        targets: &[TargetKey],
        cache: Option<&str>,
    ) -> Result<PlanOutcome> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        access.branch(branch)?;
        let order = Order {
            access: &access,
            compilation,
            branch,
            targets,
            cache,
            from: None,
            replaces: false,
            expected: None,
            retry: None,
        };
        let prepared = self.prepare(order).await?;
        // A caller limited to some tables plans only those. A whole file is more than that.
        access.selects(&prepared.paths)?;
        prepared.outcome(branch)
    }

    async fn run(&self, sub: RunSubmission, compilation: &Compilation) -> Result<RunOutcome> {
        Self::run_with(self, sub, RunOptions::default(), compilation).await
    }

    async fn run_with(
        &self,
        sub: RunSubmission,
        options: RunOptions,
        compilation: &Compilation,
    ) -> Result<RunOutcome> {
        Self::run_with(self, sub, options, compilation).await
    }

    async fn retry(&self, req: RetryRequest, compilation: &Compilation) -> Result<RunOutcome> {
        Self::retry(self, req, compilation).await
    }

    async fn ran(&self, caller: &Caller, branch: &str, git: &GitRun, commit: Option<&str>) -> Result<bool> {
        access::enter(&self.config().store_id, caller, Permission::Call)?.branch(branch)?;
        self.has_run(&self.head(branch).await?, git, commit).await
    }

    async fn cancel(&self, caller: &Caller, run_id: &str) -> Result<bool> {
        Self::cancel(self, caller, run_id).await
    }

    async fn run_info(
        &self,
        caller: &Caller,
        branch: &str,
        run_id: Option<&str>,
    ) -> Result<Option<RunDetails>> {
        Self::run_info(self, caller, branch, run_id).await
    }

    async fn active_runs(&self, caller: &Caller) -> Result<Vec<ActiveRun>> {
        Self::active_runs(self, caller).await
    }

    async fn failures(
        &self,
        caller: &Caller,
        branch: &str,
        prefix: &str,
        after: Option<&(RunId, String)>,
        limit: usize,
    ) -> Result<FailurePage> {
        Self::failures(self, caller, branch, prefix, after, limit).await
    }

    async fn edit(
        &self,
        caller: &Caller,
        branch: &str,
        source: &EditSource,
        ops: &[EditOp],
    ) -> Result<CommitId> {
        Self::edit(self, caller, branch, source, ops).await
    }

    async fn sql(&self, caller: &Caller, branch: &str, query: &Query) -> Result<BatchStream> {
        Self::sql(self, caller, branch, query).await
    }

    async fn invoke_actor(&self, caller: &Caller, req: ActorInvoke) -> Result<ActorReply> {
        self.call_actor(caller, req, None).await
    }

    async fn feed_actor(&self, caller: &Caller, req: ActorInvoke, feed: Feed) -> Result<ActorReply> {
        self.call_actor(caller, req, Some(feed)).await
    }

    async fn inspect(
        &self,
        caller: &Caller,
        branch: &str,
        query: &Query,
        read: &Inspection,
    ) -> Result<(Snapshot, BatchStream)> {
        Self::inspect(self, caller, branch, query, read).await
    }

    async fn trace(
        &self,
        caller: &Caller,
        reference: &str,
        table: &str,
        position: u64,
        column: Option<&str>,
    ) -> Result<Snapshot> {
        Self::trace_row(self, caller, reference, table, position, column).await
    }

    async fn put_blob(&self, caller: &Caller, data: Bytes, ttl_s: u64) -> Result<[u8; 52]> {
        Self::put_blob(self, caller, data, ttl_s).await
    }

    async fn read_blob(
        &self,
        caller: &Caller,
        reference: &str,
        descriptor: &[u8; 52],
        range: Option<Range<u64>>,
    ) -> Result<ByteStream> {
        Self::read_blob(self, caller, reference, descriptor, range).await
    }

    async fn share(&self, caller: &Caller, req: ShareRequest) -> Result<ShareSpec> {
        Self::share(self, caller, req).await
    }

    async fn revoke_share(&self, caller: &Caller, share_id: &str) -> Result<bool> {
        Self::revoke_share(self, caller, share_id).await
    }

    async fn pin(&self, caller: &Caller, reference: &str, table: Option<&str>) -> Result<(String, PinRef)> {
        Self::pin(self, caller, reference, table).await
    }

    async fn unpin(&self, caller: &Caller, id: &str) -> Result<bool> {
        Self::unpin(self, caller, id).await
    }

    async fn pins(&self, caller: &Caller) -> Result<Vec<(String, PinRef)>> {
        Self::pins(self, caller).await
    }

    async fn branches(&self, caller: &Caller) -> Result<Vec<BranchHead>> {
        Self::branches(self, caller).await
    }

    async fn branch_heads(&self, caller: &Caller, selected: &str) -> Result<Vec<BranchSummary>> {
        Self::branch_heads(self, caller, selected).await
    }

    async fn tables(&self, caller: &Caller, reference: &str) -> Result<Map<String, TargetKey>> {
        Self::tables(self, caller, reference).await
    }

    async fn log(&self, caller: &Caller, reference: &str, limit: usize) -> Result<Vec<HistoryEntry>> {
        Self::log(self, caller, reference, limit).await
    }

    async fn diff(&self, caller: &Caller, before: &str, after: &str) -> Result<Vec<TableDiff>> {
        Self::diff(self, caller, before, after).await
    }

    async fn tags(&self, caller: &Caller, after: Option<&str>, limit: usize) -> Result<TagPage> {
        Self::tags(self, caller, after, limit).await
    }

    async fn change_branch(
        &self,
        caller: &Caller,
        branch: &str,
        change: &BranchChange,
    ) -> Result<Option<CommitId>> {
        Self::change_branch(self, caller, branch, change).await
    }

    async fn protected(&self, caller: &Caller, branch: &str) -> Result<bool> {
        Self::protected(self, caller, branch).await
    }

    async fn change_tag(
        &self,
        caller: &Caller,
        name: &str,
        commit: &CommitId,
        change: &TagChange,
    ) -> Result<()> {
        Self::change_tag(self, caller, name, commit, change).await
    }

    async fn fetch(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome> {
        Self::fetch(self, caller, req).await
    }

    async fn pull(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome> {
        Self::pull(self, caller, req).await
    }

    async fn push(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome> {
        Self::push(self, caller, req).await
    }

    async fn gc_stamp(&self, caller: &Caller) -> Result<u64> {
        Self::gc_stamp(self, caller).await
    }

    async fn leftovers(&self, caller: &Caller, branch: &str, policy: &GcPolicy) -> Result<Vec<GcCandidate>> {
        Self::leftovers(self, caller, branch, policy).await
    }

    async fn gc(&self, caller: &Caller, mode: GcMode, dry_run: bool, policy: &GcPolicy) -> Result<GcReport> {
        Self::gc(self, caller, mode, dry_run, policy).await
    }

    async fn withdraw(
        &self,
        caller: &Caller,
        branch: &str,
        table: &str,
        dry_run: bool,
        policy: &GcPolicy,
    ) -> Result<Withdrawn> {
        Self::withdraw(self, caller, branch, table, dry_run, policy).await
    }

    async fn migrate_refs(&self, caller: &Caller, target: RefsBackend) -> Result<MigrateRefsResult> {
        Self::migrate_refs(self, caller, target).await
    }

    /// The mesh reports losses by itself. This is for hosts that learn of one earlier.
    async fn handle_peer_crash(&self, peer_id: &str) -> Result<Vec<WorkUnit>> {
        match &self.services().cluster {
            Some(cluster) => cluster.owner.on_peer_lost(peer_id).await,
            None => Ok(Vec::new()),
        }
    }
}
