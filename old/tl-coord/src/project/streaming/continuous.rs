//! Event-driven debounced continuous incremental runner (`--continuous`).
//! Watches upstream `external` root head changes (zero polling), reuses cached
//! `Compilation` when the source Git SHA is unchanged, and isolates per-batch
//! failures without advancing the branch on error.
use super::compile_at_git_sha;
use super::watched::{Checkout, compile_initial, snapshot_external_hashes, upstream_external_roots};
use crate::project::Project;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tl_api::{ContinuousRun, RunInfo, RunState, Source, Status};
use tl_core::{Error, Result, invalid, runtime};
use tl_pack::ArtifactReader;
use tl_repo::GitRepository;
use tl_run::{Caller, CommitId};
use tl_store::{Catalog, PublicationStore, Store, StreamingStore};

/// Live status of a continuous incremental runner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContinuousStatus {
    pub id: String,
    pub branch: String,
    pub debounce_ms: u64,
    pub runs_completed: u64,
    pub runs_failed: u64,
    pub compilations_reused: u64,
    pub last_commit: Option<CommitId>,
    pub last_run_id: Option<String>,
    pub last_error: Option<String>,
}

pub(super) struct ContinuousEntry {
    status: Arc<Mutex<ContinuousStatus>>,
}

/// What a watcher of the runner sees: one run that goes on, with the counts of
/// the latest run it started.
fn observed(id: &str, branch: &str, message: &str) -> RunInfo {
    RunInfo {
        live: None,
        retry_of: None,
        progress: Status {
            run: id.into(),
            sequence: 0,
            state: RunState::Running,
            completed_rows: 0,
            prefetched_rows: 0,
            failed_rows: 0,
        },
        branch: branch.into(),
        git_sha: String::new(),
        run_message: message.into(),
        plan_hash: String::new(),
        failed_commit: None,
        failed_node: None,
        failures: Default::default(),
        workers: Default::default(),
        leases: 0,
        cached: 0,
        error: None,
    }
}

impl<S: Send + Sync + 'static> Project<S>
where
    Store<S>: Catalog + PublicationStore + ArtifactReader + StreamingStore + Clone + Send + 'static,
{
    fn sibling_runner(&self) -> Self {
        Self {
            cleanup: self.cleanup.clone(),
            store: self.store.clone(),
            repository: self.repository.clone(),
            store_directory: self.store_directory.clone(),
            launch: self.launch.clone(),
            worker_limit: self.worker_limit,
            local_limits: self.local_limits.clone(),
            remote_probe: self.remote_probe.clone(),
            inventory: self.inventory.clone(),
            actor: self.actor,
            slots: self.slots.clone(),
            crowd: self.crowd.clone(),
            budget: self.budget.clone(),
            admissions: self.admissions.clone(),
            runs: self.runs.clone(),
            upload: None,
            sql: self.sql.clone(),
            syntax: self.syntax.clone(),
            editors: Default::default(),
            local: Default::default(),
            accounting: Default::default(),
            repeats: self.repeats.clone(),
            queries: self.queries.clone(),
            state: self.state.clone(),
            streaming: self.streaming.clone(),
            online: self.online.clone(),
        }
    }

    /// Start an event-driven, debounced continuous incremental runner that
    /// watches upstream `external` root advances with zero polling. It starts
    /// nothing more once `revoked` resolves: the caller may no longer run.
    pub async fn run_continuous(
        &self,
        caller: &Caller,
        request: ContinuousRun,
        revoked: impl Future<Output = ()> + Send + 'static,
    ) -> Result<RunInfo>
    where
        Store<S>: tl_store::References,
    {
        self.known(caller)?;
        if request.run.trial.is_some() {
            return Err(invalid("a continuous run cannot be a try"));
        }
        if request.options.idle_ttl_s == Some(0) {
            return Err(invalid("continuous idle_ttl_s must be positive"));
        }
        let idle_ttl = request.options.idle_ttl_s.map(Duration::from_secs);
        let streaming = self.streaming.clone();
        let directory = self.repository.clone();
        let syntax = self.syntax.clone();
        let plan_copy = request.run.plan.clone();
        let (compiled, paths, branch, _initial_sha) =
            tokio::task::spawn_blocking(move || compile_initial(&streaming, &directory, &plan_copy, &syntax))
                .await
                .map_err(|_| runtime("continuous compile task failed"))??;

        caller.scope.branch(&branch)?;
        let mut watched = upstream_external_roots(&compiled, &paths);
        // Subscribed before the first read, so no edit falls between them.
        let mut heads_rx = self.streaming.subscribe_heads();
        let (initial_commit, _, hashes) = snapshot_external_hashes(&self.store, &branch, &watched)?;
        // What the last run could read. `None` after one that was refused or
        // lost its branch to another commit: the next head starts a run.
        let mut last_hashes = Some(hashes);
        let id = uuid::Uuid::new_v4().simple().to_string();
        let initial_status = ContinuousStatus {
            id: id.clone(),
            branch: branch.clone(),
            debounce_ms: request.options.debounce_ms,
            runs_completed: 0,
            runs_failed: 0,
            compilations_reused: 0,
            last_commit: initial_commit,
            last_run_id: None,
            last_error: None,
        };
        let status = Arc::new(Mutex::new(initial_status));
        let message = if request.run.message.is_empty() { "continuous" } else { &request.run.message };
        let mut info = observed(&id, &branch, message);
        let mut recording = self.runs.register(&info, request.run.plan.selection.target.items())?;
        let started = info.clone();
        self.streaming
            .continuous
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.clone(), ContinuousEntry { status: status.clone() });

        let runner = self.sibling_runner();
        let caller_owned = caller.clone();
        let debounce_ms = request.options.debounce_ms;
        let run_template = request.run;
        let mut checkout = Checkout {
            source: run_template.plan.source.clone(),
            local: GitRepository::open(&self.repository).is_ok_and(|r| !r.bare()),
        };
        let status_bg = status.clone();
        let paths_bg = paths;
        let id_bg = id;

        tokio::spawn(async move {
            let mut idle_deadline = idle_ttl.map(|d| tokio::time::Instant::now() + d);
            let mut revoked = std::pin::pin!(revoked);
            loop {
                tokio::select! {
                    biased;
                    res = recording.stop.wait_for(|&stopped| stopped) => { let _ = res; break; }
                    () = &mut revoked => break,
                    _ = async {
                        match idle_deadline {
                            Some(at) => tokio::time::sleep_until(at).await,
                            None => std::future::pending::<()>().await,
                        }
                    } => break,
                    changed = heads_rx.changed() => { if changed.is_err() { break; } }
                }
                let mut reused = false;
                if checkout.local {
                    let found = (&paths_bg[..], &mut watched);
                    match checkout.refresh(&runner, &run_template.plan, found).await {
                        Ok(same) => reused = same,
                        Err(_) => continue,
                    }
                }
                let Ok((_, head_sha, current_hashes)) =
                    snapshot_external_hashes(&runner.store, &branch, &watched)
                else {
                    continue;
                };
                // Ignore commits that did not advance any upstream `external` root
                // (including our own published incremental run commits).
                if last_hashes.as_ref() == Some(&current_hashes) {
                    continue;
                }
                if debounce_ms > 0 {
                    let deadline = tokio::time::Instant::now() + Duration::from_millis(debounce_ms);
                    let mut aborted = false;
                    loop {
                        tokio::select! {
                            biased;
                            _ = recording.stop.wait_for(|&stopped| stopped) => { aborted = true; break; }
                            () = &mut revoked => { aborted = true; break; }
                            _ = tokio::time::sleep_until(deadline) => break,
                            changed = heads_rx.changed() => {
                                if changed.is_err() { aborted = true; break; }
                            }
                        }
                    }
                    if aborted {
                        break;
                    }
                }
                // Reuse cached Compilation when Git SHA is unchanged.
                if !checkout.local && !head_sha.is_empty() {
                    let (st, dir, syn, sha_c) = (
                        runner.streaming.clone(),
                        runner.repository.clone(),
                        runner.syntax.clone(),
                        head_sha.clone(),
                    );
                    if let Ok(Ok((comp, _, hit))) =
                        tokio::task::spawn_blocking(move || compile_at_git_sha(&st, &dir, &sha_c, &syn)).await
                    {
                        reused = hit;
                        watched = upstream_external_roots(&comp, &paths_bg);
                    }
                }
                let mut req = run_template.clone();
                req.detach = false;
                // Hosted bare repositories pin runs by commit SHA. A local
                // checkout runs as it is now, like `tl run`: admission refuses
                // an older one, also one that was clean when the runner began.
                if checkout.local {
                    let found = (&paths_bg[..], &mut watched);
                    if checkout.refresh(&runner, &run_template.plan, found).await.is_err() {
                        continue;
                    }
                    req.plan.source = checkout.source.clone();
                } else {
                    // An edit keeps the revision its branch had, so ask for the
                    // code behind the head, as any run without a source does.
                    let current = runner.freeze(&caller_owned, Source::Current, &[Some(&branch)]).await;
                    let Ok((source, overrides)) = current else { continue };
                    req.plan.source = source;
                    req.plan.overrides = overrides;
                }
                // Read before the run: an edit made while it is active is not
                // part of it and must start the next one.
                let Ok((_, _, seen)) = snapshot_external_hashes(&runner.store, &branch, &watched) else {
                    continue;
                };
                let done = runner.run(&caller_owned, req).await;
                // The commit that won the branch has already signalled its head.
                let read = matches!(&done, Ok(info) if info.error != Some(Error::PlanStale));
                last_hashes = read.then_some(seen);
                match done {
                    Ok(done) => {
                        info.git_sha.clone_from(&done.git_sha);
                        info.plan_hash.clone_from(&done.plan_hash);
                        info.cached = done.cached;
                        info.failures.clone_from(&done.failures);
                        info.error.clone_from(&done.error);
                        info.progress.completed_rows = done.progress.completed_rows;
                        info.progress.failed_rows = done.progress.failed_rows;
                        let new_commit = snapshot_external_hashes(&runner.store, &branch, &watched)
                            .map_or(None, |(cid, ..)| cid);
                        if let Ok(mut s) = status_bg.lock() {
                            s.runs_completed += 1;
                            if reused {
                                s.compilations_reused += 1;
                            }
                            s.last_commit = new_commit;
                            s.last_run_id = Some(done.progress.run);
                            s.last_error = None;
                        }
                    }
                    Err(err) => {
                        if let Ok(mut s) = status_bg.lock() {
                            s.runs_failed += 1;
                            if reused {
                                s.compilations_reused += 1;
                            }
                            s.last_error = Some(err.to_string());
                        }
                        info.error = Some(err);
                    }
                }
                info.progress.sequence += 1;
                recording.notify(&info);
                idle_deadline = idle_ttl.map(|d| tokio::time::Instant::now() + d);
            }
            info.progress.state = RunState::Cancelled;
            recording.notify(&info);
            drop(recording);
            if let Ok(mut map) = runner.streaming.continuous.lock() {
                map.remove(&id_bg);
            }
            // Wakes an owner that stays only for this runner.
            runner.state.send_modify(|_| ());
        });

        Ok(started)
    }

    /// Whether a continuous runner waits for edits.
    pub fn watching(&self) -> bool {
        !self.streaming.continuous.lock().unwrap_or_else(|e| e.into_inner()).is_empty()
    }

    /// Inspect status for one continuous runner (`Some(id)`) or all registered runners.
    pub fn continuous_status(&self, caller: &Caller, id: Option<&str>) -> Result<Vec<ContinuousStatus>> {
        self.authorize(caller)?;
        let map = self.streaming.continuous.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        if let Some(target_id) = id {
            if let Some(entry) = map.get(target_id)
                && let Ok(s) = entry.status.lock()
            {
                out.push(s.clone());
            }
        } else {
            for entry in map.values() {
                if let Ok(s) = entry.status.lock() {
                    out.push(s.clone());
                }
            }
        }
        Ok(out)
    }
}
