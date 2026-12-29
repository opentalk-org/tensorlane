//! Runs: from an accepted plan to a commit on the branch, or to a failed one that a retry can continue.
mod cluster;
mod collect;
mod compose;
mod counts;
mod drive;
mod finish;
mod follow;
mod fuse;
mod job;
mod log;
mod loops;
mod merge;
mod proof;
mod record;
mod refresh;
mod retry;
mod routes;
mod stage;
mod units;

use std::sync::{Arc, PoisonError};

use bytes::Bytes;
use tl_api::Permission;
use tl_core::{Error, Map, Result, Set, digest, invalid, runtime};
use tl_graph::{Compilation, NodeId};
use tl_mesh::RunOwner;
use tl_objects::Tally;
use tl_refs::RefKeys;
use tl_run::{Caller, GitRun, RunId};
use tl_tables::encode_cbor;
use tl_types::{Commit, FailedRunRecord, NodeState, RunRecord, RunStatus, TargetKey};
use tokio::sync::watch;
use uuid::Uuid;

use crate::engine::{Active, LocalEngine, now_ms};
use crate::plan::{Order, Prepared, Retry, writable};
use crate::refs::{names, once};
use crate::{RunOutcome, RunSubmission, SecretGrants, access};

pub(crate) use cluster::serve;
pub(crate) use compose::same_data;
pub(crate) use log::CALL;
pub(crate) use record::{Pulse, update_ref};

/// A run that is about to be planned.
pub(crate) struct Request {
    pub caller: Caller,
    pub branch: String,
    pub secrets: SecretGrants,
    pub targets: Vec<TargetKey>,
    pub git: GitRun,
    pub cache: Option<String>,
    pub expected: Option<tl_core::Hash>,
    pub detach: bool,
    pub force: bool,
    pub retry: Option<Retry>,
    /// The run that this one repeats, and what of it.
    pub parent_job: Option<RunId>,
    pub options: Map<String, String>,
}

/// One run while it works.
pub(crate) struct Run {
    engine: LocalEngine,
    id: RunId,
    request: Request,
    secrets: Arc<SecretGrants>,
    prepared: Prepared,
    before: Arc<refresh::Before>,
    presence: record::Presence,
    /// Complete results, of this run and of those before it.
    results: Map<NodeId, NodeState>,
    /// Operations whose result this run changes.
    fresh: Set<NodeId>,
    /// Results with gaps, for a retry.
    partial: Map<NodeId, NodeState>,
    failed: Map<NodeId, String>,
    checkpoints: Map<NodeId, Vec<tl_types::LoopCheckpoint>>,
    log: log::Log,
    /// Which rows new versions of tables share with those that earlier results read.
    moves: follow::moves::Moves,
    /// The rows that the filters of this run let through, for operations that read their inputs too.
    let_through: Map<NodeId, Arc<Vec<follow::moves::Span>>>,
    /// Results in the last checkpoint.
    saved: usize,
    /// The store has the source of the run.
    archived: bool,
    /// Stages of chains that failed. They run one after another.
    unfused: Set<usize>,
    /// Scope of rows that nobody needs after the run.
    staging: String,
    stop: watch::Receiver<bool>,
    dispatched: u64,
    submitted_ms: u64,
    tally: Arc<Tally>,
}

impl LocalEngine {
    pub(crate) async fn run(&self, sub: RunSubmission, compilation: &Compilation) -> Result<RunOutcome> {
        let RunSubmission {
            caller,
            branch,
            targets,
            git,
            cache,
            expected_plan_hash,
            detach,
            force_commit_on_hit,
            secrets,
        } = sub;
        let request = Request {
            caller,
            branch,
            secrets,
            targets,
            git,
            cache,
            expected: expected_plan_hash,
            detach,
            force: force_commit_on_hit,
            retry: None,
            parent_job: None,
            options: Map::new(),
        };
        self.launch(request, compilation).await
    }

    pub(crate) async fn launch(&self, request: Request, compilation: &Compilation) -> Result<RunOutcome> {
        let tally = Arc::new(Tally::default());
        tally.count(self.launch_counted(request, compilation, tally.clone())).await
    }

    async fn launch_counted(
        &self,
        mut request: Request,
        compilation: &Compilation,
        tally: Arc<Tally>,
    ) -> Result<RunOutcome> {
        let submitted_ms = now_ms();
        let caller = request.caller.clone();
        let access = access::enter(&self.config().store_id, &caller, Permission::Run)?;
        access.writes(&request.branch)?;
        if request.git.run_id.is_empty() {
            let named = caller.once.as_ref().map(once::run_id);
            request.git.run_id = named.unwrap_or_else(|| Uuid::now_v7().simple().to_string());
        }
        let id = request.git.run_id.clone();
        names::id("run", &id)?;
        if let Some(once) = &caller.once
            && let Some(known) = self.repeated(&request.branch, &id, once).await?
        {
            return Ok(known);
        }
        let order = Order {
            access: &access,
            compilation,
            branch: &request.branch,
            targets: &request.targets,
            cache: request.cache.as_deref(),
            expected: request.expected.as_ref(),
            retry: request.retry.as_ref(),
        };
        let mut prepared = self.prepare(order).await?;
        if let Some(retry) = &request.retry {
            prepared.same_inputs(retry)?;
            prepared.bind_filter(retry)?;
        }
        let secrets = prepared.secrets();
        access.selects(&prepared.paths)?.secrets(&secrets)?;
        request.secrets.retain(|name, _| secrets.contains(name));
        if let Some(name) = secrets.iter().find(|name| !request.secrets.contains_key(*name)) {
            return Err(Error::NotFound(format!("missing declared secret {name}")));
        }
        access::provenance(&request.branch, &prepared.head.rules()?, &request.git)?;
        // A retry repeats what the store has a record of.
        if request.retry.is_none()
            && !caller.scope.code
            && !self.has_run(&prepared.head, &request.git, None).await?
        {
            access.new_code()?;
        }
        writable(&request.branch, &prepared.head.commit)?;
        prepared.check_locked()?;
        if let Some(reason) = &prepared.plan.report().refused {
            return Err(Error::Planning(reason.clone()));
        }
        if let Some(once) = &caller.once
            && !self.claim_run(&request.branch, &id, once).await?
        {
            // Somebody else got the same request, and is a moment ahead.
            return match self.repeated(&request.branch, &id, once).await? {
                Some(known) => Ok(known),
                None => Err(Error::PlanStale),
            };
        }
        let record = RunRecord {
            run_id: id.clone(),
            branch: request.branch.clone(),
            name: prepared.name(&request.targets),
            targets: request.targets.clone(),
            git: request.git.clone(),
            heartbeat_ms: submitted_ms,
            ..RunRecord::default()
        };
        let (sender, stop) = watch::channel(false);
        {
            let mut runs = self.services().runs.lock().unwrap_or_else(PoisonError::into_inner);
            if runs.contains_key(&id) {
                return Err(invalid(format!("run {id} is active already")));
            }
            runs.insert(id.clone(), Active { record: record.clone(), stop: sender });
        }
        let detach = request.detach;
        let started = Run::start(self, request, prepared, record, (stop, submitted_ms), tally).await;
        let run = match started {
            Ok(run) => run,
            Err(error) => {
                self.forget_run(&id);
                if caller.once.is_some() {
                    // Nothing happened, so the request may come again. The claim gets old by itself too.
                    let _claimed = self.remove(&once::run_key(&id)).await;
                }
                return Err(error);
            }
        };
        self.remember_compilation(&id, compilation);
        // A run without work ends at once, and leaves no job that anybody could watch.
        if !detach || run.prepared.plan.stages().is_empty() {
            return run.execute().await;
        }
        let outcome = run.outcome(RunStatus::Active, None, None);
        self.detach(run);
        Ok(outcome)
    }

    /// Drive a run that nobody waits for. Its result is in the refs of the run, however it ends.
    fn detach(&self, run: Run) {
        let (engine, id, branch) = (self.clone(), run.id.clone(), run.request.branch.clone());
        let work = tokio::spawn(Tally::carry(run.execute()));
        tokio::spawn(async move {
            if let Err(_failed) = work.await.map_err(runtime).flatten() {
                // With a store that takes no record, the run just stops to show signs of life.
                let _unknown = engine.record_loss(&id, &branch).await;
            }
        });
    }

    /// Note that a run failed, unless it said so itself. It may have ended without a chance to do that.
    async fn record_loss(&self, id: &str, branch: &str) -> Result<()> {
        self.forget_run(id);
        let git = GitRun { run_id: id.to_owned(), ..GitRun::default() };
        let nothing = Commit { git, created_ms: now_ms(), ..Commit::default() };
        let failed = FailedRunRecord {
            run_id: id.to_owned(),
            branch: branch.to_owned(),
            partial_commit: self.put_commit(&nothing).await?,
            auto_drops: Vec::new(),
            failed_nodes: Vec::new(),
            failed_parents: Map::new(),
            failed_ms: now_ms(),
        };
        let body = Bytes::from(encode_cbor(&failed)?);
        let refs = &**self.stores().refs();
        let keep = |found: Option<&Bytes>| Ok(Some(found.cloned().unwrap_or_else(|| body.clone())));
        update_ref(refs, &RefKeys::failed(id), keep).await?;
        update_ref(refs, &RefKeys::run(id), |_| Ok(None)).await.map(drop)
    }

    pub(crate) fn forget_run(&self, id: &str) {
        self.services().runs.lock().unwrap_or_else(PoisonError::into_inner).remove(id);
    }

    /// Stop a run that this process drives. Returns whether it was still going, or `None` for any other run.
    pub(crate) async fn stop_here(&self, run_id: &str) -> Result<Option<bool>> {
        let known = {
            let runs = self.services().runs.lock().unwrap_or_else(PoisonError::into_inner);
            runs.get(run_id).map(|run| run.stop.send_replace(true))
        };
        let Some(stopped) = known else { return Ok(None) };
        if let Some(cluster) = &self.services().cluster {
            cluster.owner.cancel(run_id).await?;
        }
        self.services().executor.cancel_run(run_id).await;
        Ok(Some(!stopped))
    }
}

impl Run {
    async fn start(
        engine: &LocalEngine,
        mut request: Request,
        mut prepared: Prepared,
        record: RunRecord,
        (stop, submitted_ms): (watch::Receiver<bool>, u64),
        tally: Arc<Tally>,
    ) -> Result<Self> {
        let id = request.git.run_id.clone();
        prepared.plan.name_answers(&id, false);
        let before = refresh::Before {
            branch: request.branch.clone(),
            id: prepared.head.id.clone(),
            commit: prepared.head.commit.clone(),
            names: prepared.names.clone(),
            statements: refresh::slices(request.cache.as_deref())?,
        };
        let mut presence = record::Presence::new(engine, record, stop.clone()).await?;
        let drops = match &request.retry {
            Some(retry) => retry.drops.clone(),
            None => prepared.auto_drops(&engine.services().pricing),
        };
        presence.auto_drops = drops;
        let mut run = Self {
            engine: engine.clone(),
            staging: format!("run-{}", &digest("staging", [&id])[..16]),
            id,
            secrets: Arc::new(std::mem::take(&mut request.secrets)),
            request,
            before: Arc::new(before),
            results: prepared.head.meta.nodes.clone(),
            prepared,
            presence,
            fresh: Set::new(),
            partial: Map::new(),
            failed: Map::new(),
            checkpoints: Map::new(),
            log: log::Log::default(),
            moves: follow::moves::Moves::new(),
            let_through: Map::new(),
            saved: 0,
            archived: false,
            unfused: Set::new(),
            stop,
            dispatched: 0,
            submitted_ms,
            tally,
        };
        engine.stores().stage(&run.staging);
        match run.begin().await {
            Ok(()) => Ok(run),
            Err(error) => {
                // Nothing was computed yet. The first error is the one that matters.
                let _left = run.presence.finish(RunStatus::Failed, None).await;
                Err(error)
            }
        }
    }

    async fn begin(&mut self) -> Result<()> {
        let stages = self.prepared.plan.stages().len();
        let shared = self.engine.services().cluster.is_some() && stages > 0;
        // Drops must be on record before the first dropped row is gone.
        let watched = self.request.detach || self.request.caller.once.is_some();
        if watched || shared || stages > 1 || !self.presence.auto_drops.is_empty() {
            self.presence.save().await?;
        }
        self.adopt()?;
        self.skip_unselected();
        self.find_moves().await?;
        Ok(())
    }

    fn outcome(
        &self,
        status: RunStatus,
        commit: Option<String>,
        failed_commit: Option<String>,
    ) -> RunOutcome {
        RunOutcome {
            run_id: self.id.clone(),
            status,
            commit,
            failed_commit,
            auto_drops: self.presence.auto_drops.clone(),
            dispatched_units: self.dispatched,
            payload_gets: self.tally.gets(),
            payload_puts: self.tally.puts(),
        }
    }
}
