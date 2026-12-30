//! Counters of a project. The server adds those that only it knows, such as open queries.
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tl_api::{LoopMetricPoint, TelemetryReport, WorkerStats};
use tl_core::{Result, runtime};
use tl_engine::Engine;
use tl_gateway::TelemetryProvider;
use tl_run::Caller;
use tokio::sync::Mutex;

use super::HostOperations;

/// Points of loops that one report has at most.
const LOOP_POINTS: usize = 1024;
/// Counting the versions lists the whole store, and gateways ask for a report every few seconds.
const COUNT_EVERY: Duration = Duration::from_secs(60);

/// The last count of the versions in the store.
pub(super) type Commits = Mutex<Option<(Instant, u64)>>;

impl HostOperations {
    async fn total_commits(&self) -> Result<u64> {
        let mut last = self.commits.lock().await;
        if let Some((counted, commits)) = *last
            && counted.elapsed() < COUNT_EVERY
        {
            return Ok(commits);
        }
        // A store without a census has only secrets.
        let commits = self.project.store.census().await?.map_or(0, |census| census.commits);
        *last = Some((Instant::now(), commits));
        Ok(commits)
    }

    /// What names a branch is only for callers who may see that branch.
    pub(super) async fn report(&self, caller: &Caller) -> Result<TelemetryReport> {
        let engine = &self.project.engine;
        let (active, heads, total_commits, now_ms) = tokio::try_join!(
            engine.active_runs(caller),
            engine.branches(caller),
            self.total_commits(),
            self.project.store.server_time_ms()
        )?;
        // In seconds, unlike the time of the store.
        let latest = heads.iter().map(|head| head.updated_at).max();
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
            last_commit_age_s: latest.map_or(0, |time| (now_ms / 1000).saturating_sub(time)),
            total_commits,
            // Runs have owners of their own, and nothing leads the whole store.
            owner_term: 0,
            // `Server::measure` sets these.
            active_queries: 0,
            cache_hits: 0,
            cache_misses: 0,
            gc_reclaimed_bytes: 0,
            pending_uploads: 0,
            // No actor of this engine runs as a service with replicas.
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

/// For the gateways, whose own token lets nobody in who may not see everything.
#[async_trait]
impl TelemetryProvider for HostOperations {
    async fn telemetry(&self) -> Result<TelemetryReport> {
        self.report(&Caller::unlimited("telemetry", self.project.store.id.clone())).await
    }
}
