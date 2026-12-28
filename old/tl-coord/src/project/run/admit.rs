//! Hand off one authorized proposal to the execution task. Detached and
//! foreground requests have identical durability and cancellation rules.
use super::{Admitted, Build, Launch};
use crate::{
    RunScope,
    project::{
        Project, access,
        preview::{Prepared, Proposal, Stopped},
    },
};
use std::{
    ops::ControlFlow,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tl_api::{Run, RunInfo, RunState, Status};
use tl_core::{Map, Result, runtime};
use tl_pack::ArtifactReader;
use tl_repo::Capture;
use tl_run::Caller;
use tl_store::{Catalog, PublicationStore, RunStats, Store};
use tokio::sync::watch;

pub enum Admission {
    Started(Box<RunInfo>),
    /// The plan hash to reproduce, if one was possible without the copies.
    Downloads(Map<String, tl_run::Origin>, Option<String>),
}

impl Admission {
    pub(super) fn started(self) -> Result<RunInfo> {
        match self {
            Self::Started(info) => Ok(*info),
            Self::Downloads(..) => {
                Err(tl_core::Error::VersionGone("pull the selected dependency before admission".into()))
            }
        }
    }
}

/// Jobs planned or running at once. A cleanup takes all of them for a moment.
pub(in crate::project) const ADMISSIONS: usize = 8;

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
    pub fn with_node(mut self, launch: Launch<S>, build: Option<Build>, limits: crate::LocalLimits) -> Self {
        let capacity = &limits.0;
        let budget = super::budget::Budget::Node(capacity.clone());
        // `slots` reports how many default-sized leases fit the node.
        let default = tl_job::Capacity::per_process(&Default::default()).expect("valid default reservation");
        self.worker_limit = budget.leases(&default).unwrap_or(0);
        self.slots = Arc::new(tokio::sync::Semaphore::new(budget.total()));
        let worker = format!("local-{}", self.store().0);
        let builder = build.filter(|_| capacity.ram_bytes >= 1 << 30).and_then(|launch| {
            let permits = budget.permits(&super::super::build::RESOURCES).ok()?;
            Some((Arc::new(launch) as super::build::Builder, permits))
        });
        self.budget = budget;
        self.inventory = Some(self.local_inventory(worker.clone(), limits.clone()));
        self.local_limits = Some(limits);
        self.launch = Some(Arc::new(move |_, names, _, _| {
            Ok(Some((
                vec![super::ComputeSlot {
                    worker: worker.clone(),
                    profiles: None,
                    heartbeat: None,
                    execute: launch(names)?,
                }],
                builder.clone(),
            )))
        }));
        self
    }

    /// Resolve eligible sessions before admission. Cold work cannot be admitted without a placement.
    pub fn with_placement(
        mut self,
        place: super::Placement<S>,
        inventory: impl Fn() -> Map<String, tl_run::NodeCapacity> + Send + Sync + 'static,
    ) -> Self {
        self.inventory = Some(Arc::new(move || Ok(inventory())));
        self.local_limits = None;
        self.launch = Some(place);
        self.budget = super::budget::Budget::Lanes;
        self.worker_limit = tl_job::Capacity::COMPUTE_STREAMS;
        self.slots = Arc::new(tokio::sync::Semaphore::new(self.budget.total()));
        self
    }

    pub async fn run(&self, caller: &Caller, request: Run) -> Result<RunInfo>
    where
        Store<S>: tl_store::References,
    {
        self.run_or_download(caller, request).await?.started()
    }

    pub async fn run_or_download(&self, caller: &Caller, mut request: Run) -> Result<Admission>
    where
        Store<S>: tl_store::References,
    {
        if let Some(trial) = request.trial.take() {
            request = self.tried(caller, request, trial).await?;
        }
        let proposal = Proposal::Current(request.plan, Some(request.expected_plan_hash));
        self.submit(caller, proposal, request.message, request.detach, None).await
    }

    pub async fn retry(&self, caller: &Caller, request: tl_api::Retry) -> Result<RunInfo> {
        let limit = request.workers.map(|n| n.get() as usize);
        self.submit(caller, Proposal::Retry(request), String::new(), false, limit).await?.started()
    }

    pub(super) async fn submit(
        &self,
        caller: &Caller,
        proposal: Proposal,
        message: String,
        detach: bool,
        requested: Option<usize>,
    ) -> Result<Admission> {
        let submitted_at = SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?.as_secs();
        let submitted_at = i64::try_from(submitted_at).map_err(runtime)?;
        // Keep the number of planned jobs bounded independently of reads.
        let permit = self.admissions.clone().acquire_owned().await.map_err(runtime)?;
        let prepared = match self.bind_proposal(caller, proposal, false).await? {
            ControlFlow::Continue(prepared) => prepared,
            ControlFlow::Break(Stopped::Downloads(_, downloads)) => {
                return Ok(Admission::Downloads(downloads, None));
            }
            ControlFlow::Break(Stopped::Inputs(_)) => return Err(tl_core::Error::PlanStale),
        };
        let Prepared {
            downloads,
            asked,
            mut plan,
            names: bindings,
            head,
            seed,
            mut repository,
            source,
            selection,
            retry_of,
            predicates,
            skipped,
            saved,
            ..
        } = prepared;
        if let Some(reason) = plan.report.refused.take() {
            return Err(tl_core::Error::Planning(reason));
        }
        if !downloads.is_empty() {
            return Ok(Admission::Downloads(downloads, Some(plan.plan_hash)));
        }
        let overridden = !selection.overrides.is_empty();
        // Expose policy choices, never SQL literals, override values or credentials.
        let options = serde_json::json!({
            "locked": selection.locked,
            "cache": selection.cache.is_some(),
            "detach": detach,
            "deps_overridden": overridden,
            "retry": retry_of.is_some(),
        })
        .to_string();
        crate::project::schedule::check_actors(&plan)?;
        // Resolve exactly the executable closure before capture or detached
        // admission. Credentials remain private to the placement endpoint.
        let mut operations = plan.stages.iter().map(|stage| &plan.graph.nodes[&stage.node_id]);
        let names: tl_core::Set<&str> = operations.clone().flat_map(|op| op.secret_names()).collect();
        names.iter().try_for_each(|name| caller.scope.secret(name))?;
        let profiles =
            operations.clone().filter_map(|op| op.hints.get("profile").map(String::as_str)).collect();
        let native = operations.any(|op| tl_job::RustSource::calls(&op.kind).next().is_some());
        let launch =
            self.launch.as_ref().map(|place| place(caller, &names, &profiles, native)).transpose()?.flatten();
        drop((names, profiles));
        let (launch, build) = launch.unwrap_or_default();
        // Connected slots accept independent jobs. In-process fanout and
        // page-parallel SQL require shared memory and reserved local CPUs.
        let (worker_limit, peer_slots) = if self.local_limits.is_some() {
            // Leases may run side by side while their reservations fit, so
            // the smallest one in the plan bounds how many run at once.
            let leases = plan
                .stages
                .iter()
                .filter_map(|stage| {
                    tl_job::Capacity::per_process(&plan.graph.nodes[&stage.node_id].hints).ok()
                })
                .filter_map(|one| self.budget.leases(&one).ok())
                .fold(self.worker_limit, usize::max);
            let limit = requested.map_or(leases, |n| n.min(leases));
            (limit, limit)
        } else {
            let limit = requested.map_or(self.worker_limit, |n| n.min(self.worker_limit));
            (limit.min(launch.len()), 1)
        };
        if (launch.is_empty() || worker_limit == 0) && !plan.stages.is_empty() {
            return Err(runtime("no execution node joined with available capacity"));
        }
        // Joined nodes have no value index.
        let indexed = self.local_limits.is_some();
        let capture =
            Capture { run: uuid::Uuid::new_v4().simple().to_string(), message, deps_overridden: overridden };
        let id = caller.store.clone();
        let scope = caller.scope.clone();
        let once = caller.once.clone();
        let store = self.store.clone();
        let slots = self.slots.clone();
        let crowd = self.crowd.clone();
        let budget = self.budget.clone();
        let runs = self.runs.clone();
        let streaming = self.streaming.clone();
        let online = self.online.clone();
        self.state.send_modify(|s| s.active_runs += 1);
        let activity = Activity { state: self.state.clone(), _permit: permit };
        let (queued, admission) = tokio::sync::oneshot::channel();
        // Transfer ownership before the non-cancellable Git write. A client
        // disconnect must not interrupt registration or publication.
        let task = tokio::spawn(async move {
            let _activity = activity;
            let archive = store.clone();
            let (git, view) = tokio::task::spawn_blocking(move || {
                let (git, view) = repository.capture_assigned(source, capture)?;
                archive.admin().archive_git(&git.run_id, &git.git_sha, |previous| {
                    repository.archive_run(&git.run_id, &git.git_sha, previous)
                })?;
                Ok::<_, tl_core::Error>((git, view))
            })
            .await
            .map_err(runtime)??;
            plan.name_answers(&git.run_id, indexed);
            let seed = (!seed.is_empty()).then_some(seed);
            let mut info = RunInfo {
                live: Some(super::progress::initial(&plan)),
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
                failures: skipped
                    .iter()
                    .map(|(id, f)| (id.0.clone(), vec![super::super::observation::failure(f)]))
                    .collect(),
                plan_hash: plan.plan_hash.clone(),
                leases: 0,
                cached: plan.report.cached,
                error: None,
            };
            let recording = runs.register(&info, asked)?;
            let cached = plan.stages.is_empty();
            if !cached {
                let stats = RunStats {
                    submitted_at: Some(submitted_at),
                    options: Some(options.clone()),
                    retry_of,
                    plan_hash: plan.plan_hash.clone(),
                    cached: plan.report.cached,
                    ..Default::default()
                };
                let initial = plan.stages.iter().enumerate().filter_map(|(stage, job)| {
                    if !matches!(job.work, tl_work::WorkKind::Source) {
                        return None;
                    }
                    let op = &plan.graph.nodes[&job.node_id];
                    matches!(op.kind, tl_graph::OpKind::Input(tl_graph::InputSpec::Editable))
                        .then_some((stage, op))
                });
                for (stage, proof) in
                    store.admit_run(&head, &git, seed.clone(), stats, &selection, initial, once.as_ref())?
                {
                    if let Some(progress) = &mut info.live {
                        progress.completed_stages += 1;
                        progress.pending_stages = progress.pending_stages.saturating_sub(1);
                    }
                    plan.complete_stage(tl_plan::StageCompletion {
                        stage,
                        plan_hash: plan.plan_hash.clone(),
                        proof,
                        changes: Map::new(),
                    })?;
                }
            }
            let scope = RunScope {
                store: id,
                head,
                source: git,
                created_at_s: SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?.as_secs(),
            };
            let names = plan
                .stages
                .iter()
                .any(|stage| {
                    let operation = &plan.graph.nodes[&stage.node_id];
                    matches!(&operation.kind,tl_graph::OpKind::Sql(spec) if !spec.provenance.is_empty())
                })
                .then_some(bindings);
            let admitted = Admitted {
                submitted_at,
                options,
                predicates,
                names,
                version_limits: selection.version_limits,
                overrides: selection.overrides,
                scope,
                once,
                seed,
                plan,
                source: Arc::new(view),
                store,
                launch,
                build,
                slots,
                crowd,
                budget,
                recording,
                clock: super::progress::Clock::new(),
                info: info.clone(),
                metrics: Map::new(),
                logged: 0,
                call_history: Default::default(),
                placements: Map::new(),
                prefixes: Map::new(),
                deferred: Map::new(),
                worker_limit,
                peer_slots,
                extra_workers: 0,
                failures: skipped,
                saved,
                replaced: Map::new(),
                streaming,
                online,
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
            return Ok(Admission::Started(Box::new(access::run(&scope, info))));
        }
        let info = task.await.map_err(runtime)??;
        Ok(Admission::Started(Box::new(access::run(&scope, info))))
    }
}
