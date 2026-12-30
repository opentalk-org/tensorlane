//! An engine that notes what reached it, and does it.
use std::ops::Range;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use tl_api::{
    BranchChange, BranchHead, BranchSummary, FailurePage, HistoryEntry, Inspection, Query, Snapshot,
    TagChange, TagPage,
};
use tl_core::{Map, Result};
use tl_engine::*;
use tl_graph::Compilation;
use tl_run::{Caller, CommitId, GcCandidate, GcPolicy, GitRun, RunId};
use tl_server::ProjectEngine;
use tl_types::{GcMode, GcReport, ShareSpec, TargetKey, WorkUnit};

pub struct Spy {
    pub engine: LocalEngine,
    pub reached: Arc<Mutex<Vec<&'static str>>>,
}

macro_rules! pass {
    ($which:ident: $($name:ident($($arg:ident: $of:ty),*) -> $gives:ty;)*) => {
        #[async_trait]
        impl $which for Spy {
            $(async fn $name(&self, $($arg: $of),*) -> Result<$gives> {
                self.reached.lock().unwrap().push(stringify!($name));
                $which::$name(&self.engine, $($arg),*).await
            })*
        }
    };
}

pass! {
    Engine:
    plan(by: &Caller, code: &Compilation, branch: &str, targets: &[TargetKey], cache: Option<&str>) -> PlanOutcome;
    run(run: RunSubmission, code: &Compilation) -> RunOutcome;
    run_with(run: RunSubmission, options: RunOptions, code: &Compilation) -> RunOutcome;
    retry(retry: RetryRequest, code: &Compilation) -> RunOutcome;
    ran(by: &Caller, branch: &str, git: &GitRun, commit: Option<&str>) -> bool;
    cancel(by: &Caller, run: &str) -> bool;
    run_info(by: &Caller, branch: &str, run: Option<&str>) -> Option<RunDetails>;
    active_runs(by: &Caller) -> Vec<ActiveRun>;
    failures(by: &Caller, branch: &str, prefix: &str, after: Option<&(RunId, String)>, limit: usize)
        -> FailurePage;
    branches(by: &Caller) -> Vec<BranchHead>;
    branch_heads(by: &Caller, selected: &str) -> Vec<BranchSummary>;
    tables(by: &Caller, reference: &str) -> Map<String, TargetKey>;
    log(by: &Caller, reference: &str, limit: usize) -> Vec<HistoryEntry>;
    diff(by: &Caller, before: &str, after: &str) -> Vec<TableDiff>;
    tags(by: &Caller, after: Option<&str>, limit: usize) -> TagPage;
    gc_stamp(by: &Caller) -> u64;
    leftovers(by: &Caller, branch: &str, policy: &GcPolicy) -> Vec<GcCandidate>;
    edit(by: &Caller, branch: &str, source: &EditSource, ops: &[EditOp]) -> CommitId;
    inspect(by: &Caller, branch: &str, query: &Query, read: &Inspection) -> (Snapshot, BatchStream);
    put_blob(by: &Caller, data: Bytes, ttl_s: u64) -> [u8; 52];
    read_blob(by: &Caller, reference: &str, descriptor: &[u8; 52], range: Option<Range<u64>>) -> ByteStream;
    sql(by: &Caller, reference: &str, query: &Query) -> BatchStream;
    invoke_actor(by: &Caller, call: ActorInvoke) -> ActorReply;
    feed_actor(by: &Caller, call: ActorInvoke, feed: Feed) -> ActorReply;
    share(by: &Caller, share: ShareRequest) -> ShareSpec;
    revoke_share(by: &Caller, share: &str) -> bool;
    pin(by: &Caller, reference: &str, table: Option<&str>) -> (String, PinRef);
    unpin(by: &Caller, id: &str) -> bool;
    pins(by: &Caller) -> Vec<(String, PinRef)>;
    change_branch(by: &Caller, branch: &str, change: &BranchChange) -> Option<CommitId>;
    protected(by: &Caller, branch: &str) -> bool;
    change_tag(by: &Caller, name: &str, commit: &CommitId, change: &TagChange) -> ();
    fetch(by: &Caller, transfer: TransferRequest) -> TransferOutcome;
    pull(by: &Caller, transfer: TransferRequest) -> TransferOutcome;
    push(by: &Caller, transfer: TransferRequest) -> TransferOutcome;
    withdraw(by: &Caller, branch: &str, table: &str, dry_run: bool, policy: &GcPolicy) -> Withdrawn;
    gc(by: &Caller, mode: GcMode, dry_run: bool, policy: &GcPolicy) -> GcReport;
    migrate_refs(by: &Caller, target: RefsBackend) -> MigrateRefsResult;
    handle_peer_crash(peer: &str) -> Vec<WorkUnit>;
}

pass! {
    ProjectEngine:
    plan_with_from(by: &Caller, code: &Compilation, branch: &str, targets: &[TargetKey], cache: Option<&str>,
        from: Option<&str>) -> PlanOutcome;
    retry_with(retry: RetryRequest, max_workers: Option<usize>, code: &Compilation) -> RunOutcome;
    subscribe_run(by: &Caller, branch: &str, run: &str) -> Option<RunEvents>;
    compare_commits(by: &Caller, before: &str, after: &str) -> CommitComparison;
    gc_with(by: &Caller, mode: GcMode, dry_run: bool, policy: &GcPolicy, stamp: Option<u64>) -> GcReport;
}
