//! What a server answers with more than an engine: the machine it runs on, its checkout, and what the store keeps.
mod changes;
mod code;
pub mod committed;
mod plans;
mod storage;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use async_trait::async_trait;
use tl_api::{LoopMetricPoint, Operation, PlanFingerprint, Reply, Storage, TelemetryReport, WorkerStats};
use tl_core::{Error, Result, runtime};
use tl_engine::Engine;
use tl_gateway::TelemetryProvider;
use tl_repo::Repository;
use tl_run::Caller;
use tl_server::Extension;

use crate::project::Project;
use crate::source::{blocking, repository};

/// Points of loops that one report has at most.
const LOOP_POINTS: usize = 1024;

pub struct HostOperations {
    pub project: Arc<Project>,
    /// What the server calls it.
    pub name: String,
    /// Others than whoever runs this process use it.
    pub hosted: bool,
}

impl HostOperations {
    /// Whether requests see only what somebody committed. Files of a checkout are nobody else's business.
    async fn fixed(&self) -> Result<bool> {
        let root = self.project.root.clone();
        Ok(self.hosted || blocking(move || Ok(repository(&root)?.bare())).await?)
    }

    async fn fingerprint(&self, caller: &Caller, branch: &str) -> Result<PlanFingerprint> {
        let engine = &self.project.engine;
        let head = match engine.log(caller, branch, 1).await {
            Ok(log) => log.into_iter().next(),
            // Before its first version a branch has only the checkout.
            Err(Error::NotFound(_)) => None,
            Err(error) => return Err(error),
        };
        if self.fixed().await? {
            let head = head.map(|head| head.commit);
            return Ok(PlanFingerprint { fixed: true, fingerprint: None, head, local: None });
        }
        let (root, recorded) = (self.project.root.clone(), head.as_ref().map(|head| head.git_sha.clone()));
        let (fingerprint, local) = blocking(move || {
            let repo = repository(&root)?;
            let print = repo.fingerprint(&root)?.map(|print| print.to_string());
            let view = repo.working_tree(&tl_core::Map::new())?.preview();
            let here = repo.assign_edit(&root, &view)?.preview();
            // Code that is gone was surely not this.
            let differs = |sha: String| repo.run_source("", &sha).ok().is_none_or(|then| then != here);
            let local = recorded.filter(|sha| !sha.is_empty()).map(differs);
            Ok((print, local))
        })
        .await?;
        Ok(PlanFingerprint { fixed: false, fingerprint, head: head.map(|head| head.commit), local })
    }

    /// Counters that the store and the worker know. Those of the cache belong to single runs, which report them.
    /// What names a branch is only for callers who may see that branch.
    async fn report(&self, caller: &Caller) -> Result<TelemetryReport> {
        let engine = &self.project.engine;
        let (active, heads) = tokio::try_join!(engine.active_runs(caller), engine.branches(caller))?;
        let latest = heads.iter().map(|head| head.updated_at).max();
        let now = self.project.store.server_time_ms().await?;
        let worker = self.project.executor.metrics();
        let points = self.project.executor.worker.collector().recent_loop_points(LOOP_POINTS);
        let points = points.into_iter().filter(|point| caller.scope.enters(&point.branch));
        let points = points.map(|point| LoopMetricPoint {
            project: point.project,
            branch: point.branch,
            run_id: point.run_id,
            op: point.op,
            iteration: point.iteration,
            timestamp_ms: point.timestamp_ms,
            metrics: point.metrics,
        });
        Ok(TelemetryReport {
            store: self.project.store.id.clone(),
            active_runs: u32::try_from(active.len()).map_err(runtime)?,
            last_commit_age_s: latest.map_or(0, |time| now.saturating_sub(time) / 1000),
            owner_term: 0,
            active_queries: 0,
            total_commits: 0,
            cache_hits: 0,
            cache_misses: 0,
            gc_reclaimed_bytes: 0,
            pending_uploads: 0,
            services: Vec::new(),
            recent_loop_metrics: points.collect(),
            worker: Some(WorkerStats {
                active_units: worker.active_units,
                completed_units: worker.completed_units,
                failed_units: worker.failed_units,
                calls: worker.calls,
                call_errors: worker.call_errors,
                bytes_in: worker.bytes_in,
                bytes_out: worker.bytes_out,
                spilled_bytes: worker.tee_spilled_bytes,
            }),
        })
    }
}

#[async_trait]
impl Extension for HostOperations {
    async fn answer(&self, caller: &Caller, operation: Operation) -> Result<Option<Vec<Reply>>> {
        let reply = match operation {
            Operation::Resources | Operation::Doctor { .. } => {
                let active = self.project.engine.active_runs(caller).await?.len();
                Reply::Resources(Box::new(crate::host::resources(&self.project.store, active).await?))
            }
            Operation::Telemetry => Reply::Telemetry(Box::new(self.report(caller).await?)),
            Operation::PlanFingerprint { branch } => {
                Reply::PlanFingerprint(self.fingerprint(caller, &branch).await?)
            }
            Operation::Editor { branch, at, requests } => {
                Reply::Editor(code::answer(self, caller, &branch, at, requests).await?)
            }
            Operation::Changes(request) => Reply::Changes(changes::between(self, caller, *request).await?),
            Operation::PlanFiles { branch, commit } => {
                Reply::PlanFiles(Box::new(plans::files(self, caller, &branch, commit).await?))
            }
            Operation::SnapshotTables { commit, after, .. } => {
                let tables = plans::tables(&self.project, caller, commit, after.as_deref()).await?;
                Reply::SnapshotTables(Box::new(tables))
            }
            Operation::Storage(Storage::Usage { .. }) => Reply::Storage(self.usage(caller).await?),
            Operation::Storage(Storage::Evicted { commit }) => {
                Reply::Storage(self.evicted(caller, &commit).await?)
            }
            // No actor of this engine runs as a service with replicas.
            Operation::OnlineServices => Reply::OnlineServices(Vec::new()),
            Operation::Service { name, .. } => return Err(Error::NotFound(format!("no service {name}"))),
            Operation::Remove(removal) => Reply::Removal(self.remove(&removal).await?.map(Box::new)),
            _ => return Ok(None),
        };
        Ok(Some(vec![reply]))
    }
}

/// For the gateways, whose own token lets nobody in who may not see everything.
#[async_trait]
impl TelemetryProvider for HostOperations {
    async fn telemetry(&self) -> Result<TelemetryReport> {
        self.report(&Caller::unlimited("telemetry", self.project.store.id.clone())).await
    }
}
