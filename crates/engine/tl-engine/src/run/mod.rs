//! Runs: from an accepted plan to a commit on the branch, or to a failed one that a retry can continue.
mod cluster;
mod collect;
mod compose;
mod drive;
mod finish;
mod fuse;
mod job;
mod log;
mod loops;
mod merge;
mod moves;
mod origins;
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
use tl_tables::{decode_cbor, encode_cbor};
use tl_types::{Commit, FailedRunRecord, NodeState, RunRecord, RunStatus, TargetKey};
use tokio::sync::watch;
use uuid::Uuid;

use crate::engine::{Active, LocalEngine, now_ms};
use crate::plan::{Order, Prepared, Retry, writable};
use crate::{RunOutcome, RunSubmission, access};

pub(crate) use cluster::serve;
pub(crate) use compose::same_data;
pub(crate) use record::{Pulse, update_ref};

/// A run that is about to be planned.
pub(crate) struct Request {
    pub caller: Caller,
    pub branch: String,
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
    moves: moves::Moves,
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
        } = sub;
        let request = Request {
            caller,
            branch,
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
        access.branch(&request.branch)?;
        if request.git.run_id.is_empty() {
            request.git.run_id = Uuid::now_v7().simple().to_string();
        }
        let id = request.git.run_id.clone();
        if id.contains('/') || id.starts_with('.') {
            return Err(invalid(format!("{id:?} cannot name a run")));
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
            prepared.bind_filter(retry)?;
        }
        access.starts(&prepared.paths)?.secrets(&prepared.secrets())?;
        prepared.paths.iter().try_for_each(|path| access.table(path).map(drop))?;
        access::provenance(&request.branch, &prepared.head.rules()?, &request.git)?;
        // A retry repeats what the store has a record of.
        if request.retry.is_none()
            && !caller.scope.code
            && !self.has_run(&prepared.head, &request.git).await?
        {
            access.new_code()?;
        }
        writable(&request.branch, &prepared.head.commit)?;
        prepared.check_locked()?;
        if let Some(reason) = &prepared.plan.report().refused {
            return Err(Error::Planning(reason.clone()));
        }
        let (sender, stop) = watch::channel(false);
        {
            let mut runs = self.services().runs.lock().unwrap_or_else(PoisonError::into_inner);
            if runs.contains_key(&id) {
                return Err(invalid(format!("run {id} is active already")));
            }
            runs.insert(id.clone(), Active { branch: request.branch.clone(), stop: sender });
        }
        let detach = request.detach;
        let started = Run::start(self, request, prepared, stop, submitted_ms, tally).await;
        let run = match started {
            Ok(run) => run,
            Err(error) => {
                self.forget_run(&id);
                return Err(error);
            }
        };
        self.remember_compilation(&id, compilation);
        if !detach {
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

    /// Stop a run here, at the peer that owns it, or by a note that its owner finds with its next heartbeat.
    pub(crate) async fn cancel(&self, caller: &Caller, run_id: &str) -> Result<bool> {
        let access = access::enter(&self.config().store_id, caller, Permission::Run)?;
        // A run is known here until its record is gone, so this answer is the whole truth.
        let here = {
            let runs = self.services().runs.lock().unwrap_or_else(PoisonError::into_inner);
            runs.get(run_id).map(|run| run.branch.clone())
        };
        if let Some(branch) = here {
            access.branch(&branch)?;
            return Ok(self.stop_here(run_id).await?.unwrap_or(false));
        }
        let key = RefKeys::run(run_id);
        let state = self.stores().refs().get(&key).await?;
        let record = state.body.as_ref().map(|body| decode_cbor::<RunRecord>(body)).transpose()?;
        match &record {
            Some(record) => drop(access.branch(&record.branch)?),
            // Nobody knows the branch of a run without an entry.
            None => drop(access.everything()?),
        }
        let Some(record) = record.filter(|record| record.status == RunStatus::Active) else {
            return Ok(false);
        };
        if let Some(cluster) = &self.services().cluster
            && !record.owner_addr.is_empty()
            && let Ok(true) = tl_mesh::Mesh::cancel_remote(&*cluster.mesh, &record.owner_addr, run_id).await
        {
            return Ok(true);
        }
        let ask = |found: Option<&Bytes>| {
            let Some(found) = found else { return Ok(None) };
            let record = RunRecord { cancel_requested: true, ..decode_cbor(found)? };
            Ok(Some(encode_cbor(&record)?.into()))
        };
        Ok(update_ref(&**self.stores().refs(), &key, ask).await?.is_some())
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
        request: Request,
        mut prepared: Prepared,
        stop: watch::Receiver<bool>,
        submitted_ms: u64,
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
        let record = RunRecord {
            run_id: id.clone(),
            branch: request.branch.clone(),
            name: prepared.name(&request.targets),
            targets: request.targets.clone(),
            git: request.git.clone(),
            ..RunRecord::default()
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
            moves: moves::Moves::new(),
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
        if self.request.detach || shared || stages > 1 || !self.presence.auto_drops.is_empty() {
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
