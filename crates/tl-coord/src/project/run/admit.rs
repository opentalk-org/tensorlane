//! Hand off one authorized proposal to the execution task. Detached and
//! foreground requests have identical durability and cancellation rules.
use super::{Admitted, Build, Launch};
use crate::RunScope;
use crate::project::{
    EXECUTION_SLOTS, Project,
    preview::{Prepared, Proposal},
};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tl_api::{Run, RunInfo, RunState, Status};
use tl_core::{Map, Result, runtime};
use tl_repo::Capture;
use tl_run::Caller;
use tl_store::{ArtifactReader, Catalog, PublicationStore, RunStats, Store};
use tokio::sync::watch;

struct Activity {
    state: watch::Sender<tl_api::Health>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl Drop for Activity {
    fn drop(&mut self) {
        self.state.send_modify(|s| s.active_runs -= 1);
    }
}

impl<S: Send + Sync + 'static> Project<S>
where
    Store<S>: Catalog + PublicationStore + ArtifactReader + Clone + Send + 'static,
{
    pub fn with_node(mut self, launch: Launch<S>, build: Option<Build>) -> Self {
        self.launch = Some(launch);
        self.build = build;
        self
    }

    pub async fn run(&self, caller: &Caller, request: Run) -> Result<RunInfo> {
        let overridden = !request.plan.overrides.is_empty();
        let proposal = Proposal::Current(request.plan, Some(request.expected_plan_hash));
        self.submit(caller, proposal, request.message, request.detach, overridden, EXECUTION_SLOTS).await
    }

    pub async fn retry(&self, caller: &Caller, request: tl_api::Retry) -> Result<RunInfo> {
        let limit = request.workers.map_or(EXECUTION_SLOTS, |n| (n.get() as usize).min(EXECUTION_SLOTS));
        self.submit(caller, Proposal::Retry(request), String::new(), false, false, limit).await
    }

    async fn submit(
        &self,
        caller: &Caller,
        proposal: Proposal,
        message: String,
        detach: bool,
        overridden: bool,
        worker_limit: usize,
    ) -> Result<RunInfo> {
        // Keep the number of planned jobs bounded independently of reads.
        let permit = self.admissions.clone().acquire_owned().await.map_err(runtime)?;
        let Prepared { plan, head, seed, mut repository, source, selection, retry_of, .. } =
            self.prepare(caller, proposal).await?;
        crate::project::schedule::check_actors(&plan)?;
        let launch = self.launch;
        let build = self.build;
        if launch.is_none() && !plan.stages.is_empty() {
            return Err(runtime("no execution node joined"));
        }
        let capture =
            Capture { run: uuid::Uuid::new_v4().simple().to_string(), message, deps_overridden: overridden };
        let id = caller.store.clone();
        let store = self.store.clone();
        let slots = self.slots.clone();
        let runs = self.runs.clone();
        self.state.send_modify(|s| s.active_runs += 1);
        let activity = Activity { state: self.state.clone(), _permit: permit };
        let (queued, admission) = tokio::sync::oneshot::channel();
        // Transfer ownership before the non-cancellable Git write. A client
        // disconnect must not interrupt registration or publication.
        let task = tokio::spawn(async move {
            let _activity = activity;
            let (git, view) =
                tokio::task::spawn_blocking(move || repository.capture_assigned(source, capture))
                    .await
                    .map_err(runtime)??;
            let seed = (!seed.is_empty()).then_some(seed);
            let info = RunInfo {
                retry_of: retry_of.clone(),
                progress: Status {
                    run: git.run_id.clone(),
                    state: RunState::Queued,
                    sequence: 0,
                    completed_rows: 0,
                    failed_rows: 0,
                    prefetched_rows: 0,
                },
                git_sha: git.git_sha.clone(),
                branch: head.branch.clone(),
                run_message: git.run_message.clone(),
                workers: Map::new(),
                failed_commit: None,
                failed_node: None,
                plan_hash: plan.plan_hash.clone(),
                leases: 0,
                cached: plan.report.cached,
                error: None,
            };
            let recording = runs.register(&info)?;
            let cached = plan.stages.is_empty();
            if !cached {
                let stats = RunStats {
                    retry_of,
                    plan_hash: plan.plan_hash.clone(),
                    cached: plan.report.cached,
                    ..Default::default()
                };
                store.admit_run(&head, &git, seed.clone(), stats, &selection)?;
            }
            let scope = RunScope {
                store: id,
                head,
                source: git,
                created_at_s: SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?.as_secs(),
            };
            let admitted = Admitted {
                version_limits: selection.version_limits,
                scope,
                seed,
                plan,
                source: Arc::new(view),
                store,
                launch,
                build,
                slots,
                recording,
                info: info.clone(),
                metrics: Map::new(),
                prefixes: Map::new(),
                deferred: Map::new(),
                worker_limit,
                failed_assignment: None,
            };
            // With no work the first durable admission is also the terminal
            // transaction. Never acknowledge a detached submission before it.
            if cached {
                let result = admitted.finish().await?;
                let _ = queued.send(info);
                Ok(result)
            } else {
                let _ = queued.send(info);
                admitted.finish().await
            }
        });
        if detach && let Ok(info) = admission.await {
            return Ok(info);
        }
        task.await.map_err(runtime)?
    }
}
