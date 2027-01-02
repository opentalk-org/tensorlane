//! What became of runs. Their only records are in the store, so every replica gives the same answer. What no
//! record tells is said to be unknown, and never taken for a success.
use std::sync::PoisonError;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use tl_api::{Failure, Permission, RunInfo, RunState, Status};
use tl_core::{Error, Map, Result};
use tl_refs::RefKeys;
use tl_run::{Caller, CommitId, RunId};
use tl_tables::{Tables, decode_cbor, encode_cbor};

use tl_types::{Commit, FailedRunRecord, Gaps, RunRecord, RunStatus};

use super::{MAX_HISTORY, names, once};
use crate::access::{self, Access};
use crate::engine::{Active, LocalEngine, now_ms};
use crate::run::{CACHED, CALL, FAILED_NODE, PLAN_HASH, update_ref};
use crate::sql::{JobRecord, JobRow, SystemRow, decode, made, status_of};
use crate::{ActiveRun, RunDetails};

/// Diagnostics of one run.
const ERRORS: usize = 1000;

/// How a run ended that no branch took.
pub(super) fn lost_status(job: Option<&JobRecord>) -> RunStatus {
    match job.and_then(|job| status_of(&job.status)) {
        Some(status @ (RunStatus::Partial | RunStatus::Cancelled)) => status,
        // It may have said that it was going on, or that it was done.
        _ => RunStatus::Failed,
    }
}

/// The trace of one run.
pub(crate) enum Trace {
    Going(Box<RunRecord>),
    Failed(Box<FailedRunRecord>),
    /// The version it ended with, and the names of its targets if it left no version of its own.
    Ended(CommitId, Option<String>),
}

fn status(record: &RunRecord) -> RunStatus {
    match record.status {
        RunStatus::Active if record.cancel_requested => RunStatus::Cancelling,
        status => status,
    }
}

fn going(record: &RunRecord) -> bool {
    matches!(record.status, RunStatus::Active | RunStatus::Cancelling)
}

/// Add what a run wrote down about itself.
fn describe_job(job: Option<JobRecord>, info: &mut RunInfo) {
    let Some(mut job) = job else { return };
    info.retry_of = job.parent_job;
    info.git_sha = job.git_sha.unwrap_or_default();
    info.run_message = job.run_message.unwrap_or_default();
    info.plan_hash = job.options.remove(PLAN_HASH).unwrap_or_default();
    info.cached = job.options.get(CACHED).and_then(|count| count.parse().ok()).unwrap_or_default();
    info.failed_node = job.options.remove(FAILED_NODE);
}

impl RunDetails {
    /// A run without diagnostics. The commit of one without success is in no branch: a retry continues it.
    pub fn new(run: RunId, branch: &str, status: RunStatus, commit: Option<CommitId>) -> Self {
        let (state, commit) = match (status, commit) {
            (RunStatus::Active | RunStatus::Cancelling, _) => (RunState::Running, None),
            (RunStatus::Succeeded, Some(commit)) => (RunState::Succeeded(commit), None),
            (RunStatus::Partial, Some(commit)) => (RunState::Partial(commit.clone()), Some(commit)),
            (RunStatus::Cancelled, commit) => (RunState::Cancelled, commit),
            (_, commit) => (RunState::Failed, commit),
        };
        // Every state comes after the ones before it, so that all replicas count alike.
        let sequence = if state.terminal() { 2 } else { 1 };
        let progress = Status { run, sequence, state, completed_rows: 0, prefetched_rows: 0, failed_rows: 0 };
        let info = RunInfo {
            live: None,
            retry_of: None,
            progress,
            branch: branch.to_owned(),
            git_sha: String::new(),
            run_message: String::new(),
            plan_hash: String::new(),
            failed_commit: commit,
            failed_node: None,
            failures: Map::new(),
            workers: Map::new(),
            leases: 0,
            cached: 0,
            error: None,
        };
        Self { status, info }
    }
}

impl LocalEngine {
    /// Runs in progress: those of this process, and those with an entry in the store.
    async fn going(&self) -> Result<Map<RunId, RunRecord>> {
        let entries = self.listed(RefKeys::runs()).and_then(|entry| std::future::ready(decode(&entry)));
        let stored: Vec<RunRecord> = entries.try_collect().await?;
        let mut runs: Map<_, _> =
            stored.into_iter().filter(going).map(|record| (record.run_id.clone(), record)).collect();
        let here = self.services().runs.lock().unwrap_or_else(PoisonError::into_inner);
        runs.extend(here.iter().map(|(id, run)| (id.clone(), run.now())));
        Ok(runs)
    }

    pub(crate) async fn active_runs(&self, caller: &Caller) -> Result<Vec<ActiveRun>> {
        let access = access::follow(&self.config().store_id, caller)?;
        let runs = self.going().await?.into_values();
        let seen = runs.filter(|run| access.enters(&run.branch) && access.follows(&run.name));
        Ok(seen
            .map(|run| ActiveRun { status: status(&run), run_id: run.run_id, branch: run.branch })
            .collect())
    }

    /// Stop a run here, at the peer that owns it, or by a note that its owner finds with its next heartbeat.
    pub(crate) async fn cancel(&self, caller: &Caller, run_id: &str) -> Result<bool> {
        let access = access::enter(&self.config().store_id, caller, Permission::Run)?;
        names::id("run", run_id)?;
        // A run is known here until its record is gone, so this answer is the whole truth.
        let here = {
            let runs = self.services().runs.lock().unwrap_or_else(PoisonError::into_inner);
            runs.get(run_id).map(Active::now)
        };
        let known_here = here.is_some();
        let key = RefKeys::run(run_id);
        let record = match here {
            Some(record) => Some(record),
            None => {
                let body = self.stores().refs().get(&key).await?.body;
                body.map(|body| decode_cbor::<RunRecord>(&body)).transpose()?
            }
        };
        // Also for a caller with limits: a refusal would say that there is such a run.
        let Some(record) = record.filter(|record| record.status == RunStatus::Active) else {
            return Ok(false);
        };
        access.branch(&record.branch)?.stops(&record.name)?;
        if known_here {
            return Ok(self.stop_here(run_id).await?.unwrap_or(false));
        }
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

    /// Find a run of a branch without a limit to its tables.
    pub(crate) async fn trace(&self, branch: &str, run: &str) -> Result<Option<Trace>> {
        let here = {
            let runs = self.services().runs.lock().unwrap_or_else(PoisonError::into_inner);
            runs.get(run).map(Active::now)
        };
        // Its end is written before its entry goes, so this order never misses it.
        let refs = self.stores().refs();
        let entry = match here {
            Some(record) => Some(record),
            None => {
                let body = refs.get(&RefKeys::run(run)).await?.body;
                body.map(|body| decode_cbor::<RunRecord>(&body)).transpose()?.filter(going)
            }
        };
        if let Some(record) = entry {
            return Ok((record.branch == branch).then(|| Trace::Going(record.into())));
        }
        let record_key = once::run_key(run);
        let failed_key = RefKeys::failed(run);
        let (failed, (record, _)) =
            tokio::try_join!(refs.get(&failed_key), once::load(&**refs, &record_key, None))?;
        if let Some(body) = failed.body {
            let failed: FailedRunRecord = decode_cbor(&body)?;
            return Ok((failed.branch == branch).then(|| Trace::Failed(failed.into())));
        }
        if let Some(record) = record {
            if record.branch != branch {
                return Ok(None);
            }
            if let Some(once::Done { commit: Some(commit), name }) = record.done {
                return Ok(Some(Trace::Ended(commit, Some(name))));
            }
            if now_ms().saturating_sub(record.at_ms) < once::CLAIM_MS {
                let (run_id, branch) = (run.to_owned(), branch.to_owned());
                return Ok(Some(Trace::Going(Box::new(RunRecord {
                    run_id,
                    branch,
                    ..RunRecord::default()
                }))));
            }
        }
        Ok(self
            .own_version(branch, |commit| commit.git.run_id == run)
            .await?
            .map(|(id, _)| Trace::Ended(id, None)))
    }

    /// The version that a run of the branch made: the oldest one with its ID and its job, since later edits
    /// and copied parts only keep the ID. The first run counts of which `wanted` accepts a version.
    async fn own_version(
        &self,
        branch: &str,
        wanted: impl Fn(&Commit) -> bool,
    ) -> Result<Option<(CommitId, Commit)>> {
        let Some(id) = self.stores().tables().resolve_head(branch).await?.0 else { return Ok(None) };
        let commit = self.commit(&id).await?;
        let mut history = self.history(Some((id, commit))).take(MAX_HISTORY);
        let mut found = None::<(CommitId, Commit)>;
        while let Some((id, commit)) = history.try_next().await? {
            match &found {
                Some((_, own)) if own.git.run_id != commit.git.run_id => break,
                _ if !commit.sys_tables.contains_key(JobRow::TABLE) => {}
                None if !wanted(&commit) => {}
                _ => found = Some((id, commit)),
            }
        }
        Ok(found)
    }

    pub(crate) async fn run_info(
        &self,
        caller: &Caller,
        branch: &str,
        run: Option<&str>,
    ) -> Result<Option<RunDetails>> {
        let access = access::follow(&self.config().store_id, caller)?;
        access.branch(branch)?;
        let trace = match run {
            Some(run) => {
                names::id("run", run)?;
                self.trace(branch, run).await?.map(|trace| (run.to_owned(), trace))
            }
            None => self.latest(&access, branch).await?,
        };
        let Some((run, trace)) = trace else { return Ok(None) };
        self.details(&access, branch, run, trace).await
    }

    /// The run of a branch that is in progress or ended last, of those that the caller may follow.
    async fn latest(&self, access: &Access<'_>, branch: &str) -> Result<Option<(RunId, Trace)>> {
        let runs = self.going().await?.into_values();
        let runs = runs.filter(|run| run.branch == branch && access.follows(&run.name));
        if let Some(run) = runs.max_by_key(|run| made(&run.run_id).map_or(run.heartbeat_ms, |at| at.0)) {
            return Ok(Some((run.run_id.clone(), Trace::Going(run.into()))));
        }
        let mut failures = self.failed(access, branch, "", None, 1).await?.found;
        let failed = failures.pop().map(|(record, _)| record);
        let version = match access.sees_all() {
            true => self.own_version(branch, |commit| !commit.git.run_id.is_empty()).await?,
            false => self.followed(access, branch).await?,
        };
        Ok(match (failed, version) {
            (Some(failed), version)
                if version.as_ref().is_none_or(|(_, it)| it.created_ms <= failed.failed_ms) =>
            {
                Some((failed.run_id.clone(), Trace::Failed(failed.into())))
            }
            (_, version) => version.map(|(id, commit)| (commit.git.run_id, Trace::Ended(id, None))),
        })
    }

    /// The newest version whose own run the caller may follow.
    async fn followed(&self, access: &Access<'_>, branch: &str) -> Result<Option<(CommitId, Commit)>> {
        let Some(id) = self.stores().tables().resolve_head(branch).await?.0 else { return Ok(None) };
        let commit = self.commit(&id).await?;
        let mut history = self.history(Some((id, commit))).take(MAX_HISTORY);
        while let Some((id, commit)) = history.try_next().await? {
            if self.job_record(&commit).await?.is_some_and(|job| access.follows(&job.name)) {
                return Ok(Some((id, commit)));
            }
        }
        Ok(None)
    }

    /// What a trace tells, or `None` if the caller may not know of the run.
    async fn details(
        &self,
        access: &Access<'_>,
        branch: &str,
        run: RunId,
        trace: Trace,
    ) -> Result<Option<RunDetails>> {
        let (id, own, failed) = match trace {
            Trace::Going(record) => {
                if !access.follows(&record.name) {
                    return Ok(None);
                }
                let mut details = RunDetails::new(run, branch, status(&record), None);
                details.info.git_sha = record.git.git_sha;
                details.info.run_message = record.git.run_message;
                let live = {
                    let runs = self.services().runs.lock().unwrap_or_else(PoisonError::into_inner);
                    runs.get(&details.info.progress.run).map(|run| run.live.clone())
                };
                match (live, record.partial_commit) {
                    (Some(live), _) => live.describe(&mut details.info),
                    // All that another peer lets anybody know is its last checkpoint.
                    (None, Some(saved)) => {
                        if let Some(commit) = self.find_commit(&saved).await? {
                            describe_job(self.job_record(&commit).await?, &mut details.info);
                            self.add_work(&commit, &mut details.info).await?;
                        }
                    }
                    (None, None) => {}
                }
                return Ok(Some(details));
            }
            Trace::Failed(record) => (record.partial_commit, None, true),
            Trace::Ended(id, own) => (id, own, false),
        };
        let commit = self.find_commit(&id).await?;
        let commit = commit.filter(|commit| commit.git.run_id == run);
        let job = match &commit {
            Some(commit) => self.job_record(commit).await?.filter(|job| job.id == run),
            None => None,
        };
        let name = job.as_ref().map(|job| job.name.as_str()).or(own.as_deref()).unwrap_or_default();
        if !access.follows(name) {
            return Ok(None);
        }
        let status = if failed { lost_status(job.as_ref()) } else { RunStatus::Succeeded };
        let mut details = RunDetails::new(run, branch, status, Some(id));
        let info = &mut details.info;
        describe_job(job, info);
        if let Some(commit) = &commit {
            self.add_work(commit, info).await?;
            if failed {
                self.add_failures(commit, info).await?;
            }
        }
        Ok(Some(details))
    }

    /// Add what the workers of a run did.
    async fn add_work(&self, commit: &Commit, info: &mut RunInfo) -> Result<()> {
        for (worker, work) in self.work_records(commit).await? {
            info.leases += work.calls;
            info.progress.completed_rows += work.rows;
            info.workers.insert(worker, u32::try_from(work.calls).unwrap_or(u32::MAX));
        }
        Ok(())
    }

    /// Add why a run failed.
    async fn add_failures(&self, commit: &Commit, info: &mut RunInfo) -> Result<()> {
        let errors = self.error_records(commit, ERRORS).await?;
        if let Some(meta) = self.stores().tables().commit_meta(commit).await? {
            let gaps = meta.nodes.values().filter_map(|node| node.gaps.as_ref());
            info.progress.failed_rows = gaps.map(Gaps::failed_calls).sum();
        }
        let calls = errors.iter().filter_map(|error| error.call.clone()).collect();
        let workers = self.call_workers(commit, &calls).await?;
        // What broke the run says more than the calls that failed in it.
        let broken = errors.iter().find(|error| error.error_type != CALL);
        info.error = match (broken, errors.first()) {
            (Some(error), _) => Some(Error::Runtime(error.message.clone())),
            (None, Some(error)) => Some(Error::Call(error.message.clone())),
            (None, None) => None,
        };
        for (sequence, error) in (1..).zip(errors) {
            let of = info.failures.entry(error.op).or_default();
            let line = (error.row, error.message);
            match of.last_mut() {
                Some(last) if last.call == error.call && error.call.is_some() => last.rows.push(line),
                _ => of.push(Failure {
                    sequence,
                    worker: error.call.as_ref().and_then(|call| workers.get(call)).cloned(),
                    call: error.call,
                    attempts: Some(error.attempts),
                    error_type: Some(error.error_type),
                    rows: vec![line],
                }),
            }
        }
        Ok(())
    }
}
