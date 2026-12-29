//! What a server answers with more than an engine: the machine it runs on, and the state of its checkout.
use std::sync::Arc;

use async_trait::async_trait;
use tl_api::{LoopMetricPoint, Operation, PlanFingerprint, Reply, TelemetryReport, WorkerStats};
use tl_core::{Result, runtime};
use tl_engine::Engine;
use tl_gateway::TelemetryProvider;
use tl_repo::Repository;
use tl_run::Caller;
use tl_server::Extension;

use crate::project::Project;
use crate::source::{blocking, repository};

/// Points of loops that one report has at most.
const LOOP_POINTS: usize = 1024;

pub struct HostOperations(pub Arc<Project>);

impl HostOperations {
    async fn fingerprint(&self, caller: &Caller, branch: &str) -> Result<PlanFingerprint> {
        let engine = &self.0.engine;
        let head = engine.log(caller, branch, 1).await?.into_iter().next();
        let (root, recorded) = (self.0.root.clone(), head.as_ref().map(|head| head.git_sha.clone()));
        let (fixed, fingerprint, local) = blocking(move || {
            let repo = repository(&root)?;
            if repo.bare() {
                return Ok((true, None, None));
            }
            let print = repo.fingerprint(&root)?.map(|print| print.to_string());
            let view = repo.working_tree(&tl_core::Map::new())?.preview();
            let here = repo.assign_edit(&root, &view)?.preview();
            // Code that is gone was surely not this.
            let differs = |sha: String| repo.run_source("", &sha).ok().is_none_or(|then| then != here);
            let local = recorded.filter(|sha| !sha.is_empty()).map(differs);
            Ok((false, print, local))
        })
        .await?;
        Ok(PlanFingerprint { fixed, fingerprint, head: head.map(|head| head.commit), local })
    }
}

#[async_trait]
impl Extension for HostOperations {
    async fn answer(&self, caller: &Caller, operation: Operation) -> Result<Option<Vec<Reply>>> {
        let reply = match operation {
            Operation::Resources | Operation::Doctor { .. } => {
                let active = self.0.engine.active_runs(caller).await?.len();
                Reply::Resources(Box::new(crate::host::resources(&self.0.store, active).await?))
            }
            Operation::Telemetry => Reply::Telemetry(Box::new(self.telemetry().await?)),
            Operation::PlanFingerprint { branch } => {
                Reply::PlanFingerprint(self.fingerprint(caller, &branch).await?)
            }
            _ => return Ok(None),
        };
        Ok(Some(vec![reply]))
    }
}

/// Counters that the store and the worker know. Those of the cache belong to single runs, which report them.
#[async_trait]
impl TelemetryProvider for HostOperations {
    async fn telemetry(&self) -> Result<TelemetryReport> {
        let store = self.0.store.id.clone();
        let caller = Caller::unlimited("telemetry", store.clone());
        let engine = &self.0.engine;
        let (active, heads) = tokio::try_join!(engine.active_runs(&caller), engine.branches(&caller))?;
        let latest = heads.iter().map(|head| head.updated_at).max();
        let now = self.0.store.server_time_ms().await?;
        let worker = self.0.executor.metrics();
        let points = self.0.executor.worker.collector().recent_loop_points(LOOP_POINTS);
        let points = points.into_iter().map(|point| LoopMetricPoint {
            project: point.project,
            branch: point.branch,
            run_id: point.run_id,
            op: point.op,
            iteration: point.iteration,
            timestamp_ms: point.timestamp_ms,
            metrics: point.metrics,
        });
        Ok(TelemetryReport {
            store,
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
