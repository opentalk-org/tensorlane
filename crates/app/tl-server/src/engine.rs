//! What the server asks of an engine beyond `tl_engine::Engine`.
use async_trait::async_trait;
use tl_core::Result;
use tl_engine::{CommitComparison, Engine, LocalEngine, PlanOutcome, RetryRequest, RunEvents, RunOutcome};
use tl_graph::Compilation;
use tl_run::{Caller, GcPolicy};
use tl_types::{GcMode, GcReport, TargetKey};

/// The engine of a project that a server offers. Every method has the rights and errors of the one of
/// `LocalEngine` with its name.
#[async_trait]
pub trait ProjectEngine: Engine {
    async fn plan_with_from(
        &self,
        caller: &Caller,
        compilation: &Compilation,
        branch: &str,
        targets: &[TargetKey],
        cache: Option<&str>,
        from: Option<&str>,
    ) -> Result<PlanOutcome>;

    async fn retry_with(
        &self,
        retry: RetryRequest,
        max_workers: Option<usize>,
        compilation: &Compilation,
    ) -> Result<RunOutcome>;

    async fn subscribe_run(&self, caller: &Caller, branch: &str, run: &str) -> Result<Option<RunEvents>>;

    async fn compare_commits(&self, caller: &Caller, before: &str, after: &str) -> Result<CommitComparison>;

    async fn gc_with(
        &self,
        caller: &Caller,
        mode: GcMode,
        dry_run: bool,
        policy: &GcPolicy,
        stamp: Option<u64>,
    ) -> Result<GcReport>;
}

#[async_trait]
impl ProjectEngine for LocalEngine {
    async fn plan_with_from(
        &self,
        caller: &Caller,
        compilation: &Compilation,
        branch: &str,
        targets: &[TargetKey],
        cache: Option<&str>,
        from: Option<&str>,
    ) -> Result<PlanOutcome> {
        LocalEngine::plan_with_from(self, caller, compilation, branch, targets, cache, from).await
    }

    async fn retry_with(
        &self,
        retry: RetryRequest,
        max_workers: Option<usize>,
        compilation: &Compilation,
    ) -> Result<RunOutcome> {
        LocalEngine::retry_with(self, retry, max_workers, compilation).await
    }

    async fn subscribe_run(&self, caller: &Caller, branch: &str, run: &str) -> Result<Option<RunEvents>> {
        LocalEngine::subscribe_run(self, caller, branch, run).await
    }

    async fn compare_commits(&self, caller: &Caller, before: &str, after: &str) -> Result<CommitComparison> {
        LocalEngine::compare_commits(self, caller, before, after).await
    }

    async fn gc_with(
        &self,
        caller: &Caller,
        mode: GcMode,
        dry_run: bool,
        policy: &GcPolicy,
        stamp: Option<u64>,
    ) -> Result<GcReport> {
        LocalEngine::gc_with(self, caller, mode, dry_run, policy, stamp).await
    }
}
