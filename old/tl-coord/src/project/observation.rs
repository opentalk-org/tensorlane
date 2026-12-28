//! Only admitted runs occupy memory. Listeners own a single coalesced
//! snapshot. Reconnecting after publication uses the durable outcome.
use super::{Project, access};
use crate::Outcome;
use std::sync::{Arc, Mutex};
use tl_api::{HistoryEntry, RunInfo, RunState, Status};
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_pack::ArtifactReader;
use tl_run::{Caller, RunId};
use tl_store::{CommitManifest, Publication, Store};
use tokio::sync::watch;

struct Live {
    updates: watch::Sender<RunInfo>,
    /// The presets and targets it was started for.
    asked: Vec<String>,
    stop: Option<watch::Sender<bool>>,
}

#[derive(Clone, Default)]
pub(super) struct Runs(Arc<Mutex<Map<RunId, Live>>>);

pub(super) struct Recording {
    runs: Runs,
    id: RunId,
    updates: watch::Sender<RunInfo>,
    pub stop: watch::Receiver<bool>,
}

impl Runs {
    pub(super) fn stalls(&self) -> Result<(usize, Option<u64>)> {
        let mut count = 0;
        let mut oldest = None;
        for live in self.0.lock().map_err(runtime)?.values() {
            let run = live.updates.borrow();
            if !run.progress.state.terminal()
                && let Some(p) = run.live.as_ref().filter(|p| p.stalled)
            {
                count += 1;
                oldest = oldest.max(Some(p.last_commit_age_ms.unwrap_or(p.elapsed_ms)));
            }
        }
        Ok((count, oldest))
    }

    pub(super) fn register(&self, info: &RunInfo, asked: Vec<String>) -> Result<Recording> {
        let id = info.progress.run.clone();
        let updates = watch::channel(info.clone()).0;
        let (cancel, stop) = watch::channel(false);
        let mut runs = self.0.lock().map_err(runtime)?;
        if runs.contains_key(&id) {
            return Err(invalid("duplicate active run"));
        }
        runs.insert(id.clone(), Live { updates: updates.clone(), asked, stop: Some(cancel) });
        Ok(Recording { runs: self.clone(), id, updates, stop })
    }
}

impl Recording {
    pub(super) fn notify(&self, info: &RunInfo) {
        self.updates.send_replace(info.clone());
    }

    /// The one point at which cancellation closes and publication takes over.
    /// No registry lock spans storage or worker operations.
    pub(super) fn publishing(&self) -> Result<bool> {
        let mut runs = self.runs.0.lock().map_err(runtime)?;
        let live = runs.get_mut(&self.id).ok_or(Error::PlanStale)?;
        live.stop.take().ok_or(Error::PlanStale)?;
        Ok(*self.stop.borrow())
    }
}

impl Drop for Recording {
    fn drop(&mut self) {
        if let Ok(mut runs) = self.runs.0.lock() {
            runs.remove(&self.id);
        }
    }
}

impl<S> Project<S>
where
    Store<S>: ArtifactReader + Clone + Send + 'static,
{
    pub fn observe(
        &self,
        caller: &Caller,
        branch: &str,
        run: Option<RunId>,
    ) -> Result<watch::Receiver<RunInfo>> {
        self.known(caller)?;
        let updates = self.updates(branch, run)?;
        caller.scope.branch(&updates.borrow().branch)?;
        Ok(access::updates(&caller.scope, updates))
    }

    fn updates(&self, branch: &str, run: Option<RunId>) -> Result<watch::Receiver<RunInfo>> {
        let id = match run {
            Some(id) => id,
            None => self.store.latest_run(branch)?,
        };
        if let Some(live) = self.runs.0.lock().map_err(runtime)?.get(&id) {
            return Ok(live.updates.subscribe());
        }
        let (result, manifest) = self.store.run_outcome(&id)?;
        Ok(watch::channel(restore(result, manifest)?).1)
    }

    pub fn cancel(&self, caller: &Caller, id: &str) -> Result<bool> {
        self.known(caller)?;
        {
            let runs = self.runs.0.lock().map_err(runtime)?;
            if let Some(live) = runs.get(id) {
                caller.scope.branch(&live.updates.borrow().branch)?;
                caller.scope.starts(&live.asked)?;
                return Ok(live.stop.as_ref().is_some_and(|stop| !stop.send_replace(true)));
            }
        }
        let (_, manifest) = self.store.run_outcome(id)?;
        caller.scope.branch(&manifest.branch)?;
        Ok(false)
    }

    pub fn log(
        &self,
        caller: &Caller,
        branch: String,
        start: Option<tl_run::CommitId>,
        limit: u32,
    ) -> Result<HistoryPages<S>> {
        self.admit(caller, &branch)?;
        if caller.scope.branches.is_some() && start.is_some() {
            return Err(Error::PermissionDenied("this token reads branches by name, not by commit".into()));
        }
        if start.as_ref().is_some_and(|id| id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit())) {
            return Err(invalid("expected a full commit ID for history"));
        }
        let scope = caller.scope.clone();
        Ok(HistoryPages { store: self.store.clone(), scope, branch, remaining: limit, next: start })
    }

    pub async fn failures(
        &self,
        caller: &Caller,
        branch: String,
        prefix: String,
        after: Option<(RunId, String)>,
    ) -> Result<tl_api::FailurePage> {
        self.admit(caller, &branch)?;
        let (store, scope) = (self.store.clone(), caller.scope.clone());
        tokio::task::spawn_blocking(move || {
            let page = store.failures(&branch, &prefix, after, summarize)?;
            let page =
                tl_api::FailurePage { branch, latest: page.latest, entries: page.entries, next: page.next };
            Ok(access::failures(&scope, page))
        })
        .await
        .map_err(runtime)?
    }
}

fn summarize(m: CommitManifest, head_changed: bool) -> tl_api::FailureEntry {
    let stats = m.stats.unwrap_or_default();
    let error = if head_changed { Some(Error::PlanStale) } else { stats.error };
    tl_api::FailureEntry {
        run_id: m.git.run_id,
        status: m.status,
        created_at: m.created_at,
        git_sha: m.git.git_sha,
        run_message: m.git.run_message.chars().take(256).collect(),
        retry_of: stats.retry_of,
        error: error.map(|e| {
            let text = e.to_string();
            tl_core::traceback(&text).0.chars().take(256).collect()
        }),
    }
}

pub(super) fn terminal(info: &mut RunInfo, outcome: Outcome, result: Publication) -> Result<()> {
    if let Publication::FailedRef { commit, head_changed, .. } = &result {
        info.failed_commit = Some(commit.clone());
        if *head_changed {
            info.error = Some(Error::PlanStale);
        }
    }
    info.progress.state = outcome.published(result)?;
    Ok(())
}

pub(super) fn failure(f: &tl_catalog::FailedAssignment) -> tl_api::Failure {
    let call = f.call.as_ref();
    tl_api::Failure {
        sequence: f.sequence,
        call: call.map(|c| c.id.clone()),
        worker: call.map(|c| c.worker.clone()),
        attempts: call.map(|c| c.attempt),
        error_type: call.and_then(|c| c.error_type.clone()),
        rows: f.errors().map(|(id, msg)| (id.cloned(), msg.clone())).collect(),
    }
}

/// The operation whose assignment failed first in the run.
pub(super) fn first_failure(
    failures: &Map<tl_graph::NodeId, tl_catalog::FailedAssignment>,
) -> Option<String> {
    failures.iter().min_by_key(|(_, f)| f.sequence).map(|(id, _)| id.0.clone())
}

fn restore(result: Publication, manifest: CommitManifest) -> Result<RunInfo> {
    let outcome = match manifest.status.as_str() {
        "complete" => Outcome::Complete,
        "partial" => Outcome::Partial,
        "cancelled" => Outcome::Cancelled,
        "failed" => Outcome::Failed,
        _ => return Err(invalid("unknown recorded outcome")),
    };
    let stats = manifest.stats.unwrap_or_default();
    let mut info = RunInfo {
        live: None,
        retry_of: stats.retry_of,
        progress: Status {
            run: manifest.git.run_id,
            sequence: stats.sequence,
            state: RunState::Queued,
            completed_rows: stats.completed_rows,
            prefetched_rows: 0,
            failed_rows: stats.failed_rows,
        },
        branch: manifest.branch,
        git_sha: manifest.git.git_sha,
        run_message: manifest.git.run_message,
        plan_hash: stats.plan_hash,
        workers: Map::new(),
        leases: stats.leases,
        cached: stats.cached,
        error: stats.error,
        failed_commit: None,
        failed_node: first_failure(&stats.failures),
        failures: stats.failures.into_iter().map(|(id, f)| (id.0, vec![failure(&f)])).collect(),
    };
    terminal(&mut info, outcome, result)?;
    Ok(info)
}

pub struct HistoryPages<S> {
    store: Store<S>,
    scope: Arc<tl_run::Scope>,
    branch: String,
    remaining: u32,
    next: Option<String>,
}

impl<S> HistoryPages<S> {
    pub fn page(&mut self) -> Result<Vec<HistoryEntry>> {
        if self.remaining == 0 {
            return Ok(Vec::new());
        }
        let headers = self.store.history_page(&self.branch, self.next.as_deref(), self.remaining as usize)?;
        self.next = headers.last().and_then(|h| h.parent.clone());
        self.remaining = if self.next.is_some() { self.remaining - headers.len() as u32 } else { 0 };
        Ok(headers.into_iter().map(|header| access::history(&self.scope, entry(header))).collect())
    }
}

fn entry(manifest: CommitManifest) -> HistoryEntry {
    let stats = manifest.stats.unwrap_or_default();
    HistoryEntry {
        retry_of: stats.retry_of,
        commit: manifest.id,
        parent: manifest.parent,
        branch: manifest.branch,
        run_id: manifest.git.run_id,
        git_sha: manifest.git.git_sha,
        run_message: manifest.git.run_message,
        status: manifest.status,
        created_at: manifest.created_at,
        targets: manifest
            .targets
            .into_iter()
            .map(|t| match t.port {
                Some(port) => format!("{}.{port}", t.node.0),
                None => t.node.0,
            })
            .collect(),
        keeps: manifest.keep_map,
        completed_rows: stats.completed_rows,
        leases: stats.leases,
    }
}
