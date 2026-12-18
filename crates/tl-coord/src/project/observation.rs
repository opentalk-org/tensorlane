//! Only admitted runs occupy memory. Listeners own a single coalesced
//! snapshot. Reconnecting after publication uses the durable outcome.
use super::Project;
use crate::Outcome;
use std::sync::{Arc, Mutex};
use tl_api::{HistoryEntry, RunInfo, RunState, Status};
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_run::{Caller, RunId};
use tl_store::{ArtifactReader, CommitManifest, Publication, Store};
use tokio::sync::watch;

struct Live {
    updates: watch::Sender<RunInfo>,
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
    pub(super) fn register(&self, info: &RunInfo) -> Result<Recording> {
        let id = info.progress.run.clone();
        let updates = watch::channel(info.clone()).0;
        let (cancel, stop) = watch::channel(false);
        let mut runs = self.0.lock().map_err(runtime)?;
        if runs.contains_key(&id) {
            return Err(invalid("duplicate active run"));
        }
        runs.insert(id.clone(), Live { updates: updates.clone(), stop: Some(cancel) });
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
        self.authorize(caller)?;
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
        self.authorize(caller)?;
        {
            let runs = self.runs.0.lock().map_err(runtime)?;
            if let Some(live) = runs.get(id) {
                return Ok(live.stop.as_ref().is_some_and(|stop| !stop.send_replace(true)));
            }
        }
        self.store.run_outcome(id)?;
        Ok(false)
    }

    pub fn log(&self, caller: &Caller, branch: String, limit: u32) -> Result<HistoryPages<S>> {
        self.authorize(caller)?;
        Ok(HistoryPages { store: self.store.clone(), branch, remaining: limit, next: None })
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
        failed_node: stats.failed_assignment.map(|a| a.node.0),
    };
    terminal(&mut info, outcome, result)?;
    Ok(info)
}

pub struct HistoryPages<S> {
    store: Store<S>,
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
        Ok(headers.into_iter().map(entry).collect())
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
