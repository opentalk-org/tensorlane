//! Job records, finish, status, wait, cancel, progress, pin; hit-only `fg.calls` records;
//! `fail_orphans` reads output tags first (spec 6.21-6.25); the one progress JSON (dedup D10).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{File, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Array, ArrayRef, RecordBatch, StringArray, TimestampMicrosecondArray, UInt32Array};
use fg_core::{Error, Key, Result};
use fg_protocol::{
    BodyIdx, CallRecord, CallStatus, GraphSpec, JobPlan, Part, PartKind, Progress, TableSource,
};
use fg_store::catalog::db::{VersionKind, now_micros};
use fg_store::catalog::records::JobRow;
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::{oneshot, watch};
use tracing::warn;

use crate::host::ProjectHost;

/// kept: C/coordinator.rs:21. How a job ended.
#[derive(Clone, Debug)]
pub enum JobOutcome {
    Succeeded,
    Partial(String),
    Failed(String),
    Cancelled,
}

impl JobOutcome {
    fn status(self) -> (&'static str, Option<String>) {
        match self {
            JobOutcome::Succeeded => ("succeeded", None),
            JobOutcome::Partial(s) => ("partial", Some(s)),
            JobOutcome::Failed(s) => ("failed", Some(s)),
            JobOutcome::Cancelled => ("cancelled", None),
        }
    }
}

/// The reply of `status` and `wait`; a cancel in progress reads running (6.25 step 1, 5.48).
#[derive(Clone, Debug, Serialize)]
pub struct JobStatus {
    pub status: String,
    pub error: Option<String>,
}

fn is_final(status: &str) -> bool {
    !matches!(status, "queued" | "running")
}

/// Test mode's lock file `<catalog dir>/_running/<job>` held while this process runs the job.
// changed: `None` when the catalog is not a local SQLite file (no owners dir; C/host.rs:1163
// returned Ok without a lock then), so the private fields are one Option.
pub struct OwnerLock {
    held: Option<(File, PathBuf)>,
}

impl Drop for OwnerLock {
    fn drop(&mut self) {
        if let Some((f, path)) = self.held.take() {
            let _ = f.unlock();
            let _ = std::fs::remove_file(path);
        }
    }
}

/// `<catalog dir>/_running` of a SQLite catalog URL (C/host.rs:1155).
pub(crate) fn owners_dir(catalog_url: &str) -> Option<PathBuf> {
    let path = catalog_url
        .strip_prefix("sqlite://")
        .or_else(|| catalog_url.strip_prefix("sqlite:"))?;
    let path = path.split('?').next().unwrap_or(path);
    Some(Path::new(path).parent()?.join("_running"))
}

/// The project's running jobs in memory.
pub struct JobRecords {
    running: Mutex<HashMap<String, Arc<JobRecord>>>,
    owners: Option<PathBuf>,
}

/// One running job.
pub struct JobRecord {
    pub plan: Arc<JobPlan>,
    pub outputs: BTreeSet<String>,
    pub inputs: BTreeMap<String, Value>,
    pub call_keys: Vec<Key>,
    pub hits: BTreeMap<String, u64>,
    pub hit_only: bool,
    pub hit_loops: Mutex<Vec<Key>>,
    pub defined_recipes: Mutex<BTreeMap<String, String>>,
    pub pending_blobs: Mutex<Vec<tokio::task::JoinHandle<Result<()>>>>,
    pub started: i64,
    progress: Mutex<BTreeMap<(u64, String), Progress>>,
    progress_state: Mutex<(bool, bool)>,
    finished: AtomicBool,
    progress_lock: tokio::sync::Mutex<()>,
    pub ends: watch::Sender<Option<JobStatus>>,
    pub cancelled: watch::Sender<bool>,
}

impl JobRecords {
    pub fn new(owners: Option<PathBuf>) -> Self {
        JobRecords {
            running: Mutex::default(),
            owners,
        }
    }

    pub fn start(
        &self,
        plan: Arc<JobPlan>,
        outputs: BTreeSet<String>,
        inputs: BTreeMap<String, Value>,
        call_keys: Vec<Key>,
        hits: BTreeMap<String, u64>,
        hit_only: bool,
    ) -> Arc<JobRecord> {
        let (started, progress, ends, cancelled) = (
            now_micros(),
            Mutex::new(BTreeMap::new()),
            watch::channel(None).0,
            watch::channel(false).0,
        );
        if !hit_only {
            let mut p = progress.lock().unwrap();
            for (op, &cached) in &hits {
                if cached > 0 {
                    p.insert(
                        (u64::MAX, op.clone()),
                        Progress {
                            rows_in: cached,
                            cached,
                            ..Progress::default()
                        },
                    );
                }
            }
        }
        let job = plan.job_id.clone();
        let rec = Arc::new(JobRecord {
            plan,
            outputs,
            inputs,
            call_keys,
            hits,
            hit_only,
            hit_loops: Mutex::default(),
            defined_recipes: Mutex::default(),
            pending_blobs: Mutex::default(),
            started,
            progress,
            progress_state: Mutex::new((false, false)),
            finished: AtomicBool::new(false),
            progress_lock: tokio::sync::Mutex::new(()),
            ends,
            cancelled,
        });
        self.running.lock().unwrap().insert(job, rec.clone());
        rec
    }

    pub fn set_hit_loops(&self, job: &str, hit_loops: Vec<Key>) {
        if let Some(rec) = self.get(job) {
            *rec.hit_loops.lock().unwrap() = hit_loops;
        }
    }

    pub fn set_defined_recipes(&self, job: &str, recipes: BTreeMap<String, String>) {
        if let Some(rec) = self.get(job) {
            *rec.defined_recipes.lock().unwrap() = recipes;
        }
    }

    pub fn check_recipe_conflict(&self, defined: &BTreeMap<String, String>) -> Result<()> {
        if defined.is_empty() {
            return Ok(());
        }
        let running = self.running.lock().unwrap();
        for (other_id, rec) in running.iter() {
            if rec.finished.load(Ordering::Acquire) {
                continue;
            }
            let other = rec.defined_recipes.lock().unwrap();
            for (col, ver) in defined {
                if let Some(prev) = other.get(col)
                    && prev != ver
                {
                    return Err(Error::RecipeConflict(format!(
                        "{col}: running job {other_id} defines a different recipe"
                    )));
                }
            }
        }
        Ok(())
    }

    pub fn add_pending_blobs(&self, job: &str, handles: Vec<tokio::task::JoinHandle<Result<()>>>) {
        if !handles.is_empty()
            && let Some(rec) = self.get(job)
        {
            rec.pending_blobs.lock().unwrap().extend(handles);
        }
    }

    pub async fn await_pending_blobs(&self, job: &str) -> Result<()> {
        let handles = match self.get(job) {
            Some(rec) => std::mem::take(&mut *rec.pending_blobs.lock().unwrap()),
            None => Vec::new(),
        };
        for h in handles {
            match h.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => return Err(e),
                Err(e) => return Err(Error::Storage(format!("background blob persist: {e}"))),
            }
        }
        Ok(())
    }

    /// Coalesced background flush of live progress to the catalog so a separate `fg ui --store`
    /// process sees live counters while a job runs (test mode).
    pub fn schedule_progress_persist(
        self: &Arc<Self>,
        catalog: &Arc<fg_store::Catalog>,
        project: &str,
        job: &str,
    ) {
        let Some(rec) = self.get(job) else { return };
        if rec.finished.load(Ordering::Acquire) {
            return;
        }
        {
            let mut st = rec.progress_state.lock().unwrap();
            st.0 = true;
            if st.1 {
                return;
            }
            st.1 = true;
        }
        let (jobs, catalog, project, job) = (
            Arc::clone(self),
            Arc::clone(catalog),
            project.to_string(),
            job.to_string(),
        );
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            loop {
                {
                    let mut st = rec.progress_state.lock().unwrap();
                    if !st.0 || rec.finished.load(Ordering::Acquire) {
                        st.1 = false;
                        return;
                    }
                    st.0 = false;
                }
                {
                    let _guard = rec.progress_lock.lock().await;
                    if rec.finished.load(Ordering::Acquire) {
                        rec.progress_state.lock().unwrap().1 = false;
                        return;
                    }
                    let progress = jobs.totals(&job);
                    if let Ok(json) = serde_json::to_string(&progress)
                        && let Ok(mut tx) = catalog.begin().await
                    {
                        let _ = tx.set_job_progress(&project, &job, &json).await;
                        let _ = tx.commit().await;
                    }
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        });
    }

    pub fn get(&self, job: &str) -> Option<Arc<JobRecord>> {
        self.running.lock().unwrap().get(job).cloned()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.running.lock().unwrap().is_empty()
    }

    pub(crate) fn writer_of(&self, table: &str) -> Option<String> {
        self.running
            .lock()
            .unwrap()
            .iter()
            .find(|(_, r)| r.outputs.contains(table))
            .map(|(j, _)| j.clone())
    }

    /// The latest cumulative `Progress` of one op in one lease replaces the earlier one (3.32).
    pub fn record_progress(&self, job: &str, generation: u64, op: &str, p: Progress) {
        if let Some(rec) = self.get(job) {
            rec.progress
                .lock()
                .unwrap()
                .insert((generation, op.to_string()), p);
        }
    }

    /// Per op, the sum over the job's leases of their latest values ("" lease totals left out).
    pub fn totals(&self, job: &str) -> BTreeMap<String, Progress> {
        let mut out: BTreeMap<String, Progress> = BTreeMap::new();
        if let Some(rec) = self.get(job) {
            for ((_, op), p) in rec
                .progress
                .lock()
                .unwrap()
                .iter()
                .filter(|((_, op), _)| !op.is_empty())
            {
                *out.entry(op.clone()).or_default() += p.clone();
            }
        }
        out
    }

    fn remove(&self, job: &str) -> Option<Arc<JobRecord>> {
        self.running.lock().unwrap().remove(job)
    }

    // plan gap: gc needs the versions running jobs read (`Collect.live_versions`, 5.55) and
    // `JobRecords` has no reader of them: (table, version) of every running job's inputs.
    pub(crate) fn input_versions(&self) -> Vec<(String, u64)> {
        let running = self.running.lock().unwrap();
        let mut out = Vec::new();
        for r in running.values() {
            for (t, v) in &r.inputs {
                if let Some(ver) = v.as_u64() {
                    out.push((t.clone(), ver));
                } else if let Some(arr) = v.as_array() {
                    for item in arr {
                        if let Some(ver) = item.as_u64() {
                            out.push((t.clone(), ver));
                        }
                    }
                }
            }
        }
        out
    }
}

impl ProjectHost {
    /// Job end (6.21, 6.23).
    pub async fn finish(&self, job: &str, outcome: JobOutcome) -> Result<()> {
        if matches!(outcome, JobOutcome::Succeeded)
            && self.jobs.get(job).is_some_and(|r| {
                r.hit_only && self.jobs.totals(job).is_empty() && !r.hits.is_empty()
            })
        {
            return self.finish_hit_only(job).await;
        }
        self.finish_inner(job, outcome).await
    }

    async fn finish_inner(&self, job: &str, outcome: JobOutcome) -> Result<()> {
        let rec = self.jobs.get(job);
        let (settled, blob_res) = tokio::join!(
            self.publisher.settle(job),
            self.jobs.await_pending_blobs(job)
        );
        let settled = settled.and(blob_res);
        let first_errors = self.publisher.first_errors(job);
        let first = self.first_error(job);
        let totals = self.publisher.end_job(job);
        let progress = self.jobs.totals(job);
        let dup_recorded = !matches!(outcome, JobOutcome::Cancelled)
            && totals
                .error
                .as_ref()
                .is_some_and(|w| w.error_type == "DuplicateId");
        if dup_recorded && let Some(w) = &totals.error {
            let op = self.blame_table_for_job(job, &w.message).await;
            let msg = duplicate_id_message(&w.message, w.ids.as_deref().unwrap_or(&[]));
            self.record_op_error(job, &op, "DuplicateId", &msg).await;
        }
        let (outcome, record_job_error) = match (settled, outcome) {
            (_, JobOutcome::Cancelled) => (JobOutcome::Cancelled, None),
            (Err(e), _) => {
                let msg = format!("committing the job's rows: {e}");
                (JobOutcome::Failed(msg.clone()), Some(("Commit", msg)))
            }
            (Ok(()), JobOutcome::Succeeded) => match &totals.error {
                Some(w) if w.error_type == "DuplicateId" => (
                    JobOutcome::Failed(duplicate_id_message(
                        &w.message,
                        w.ids.as_deref().unwrap_or(&[]),
                    )),
                    None,
                ),
                Some(w) => {
                    let msg = format!("{}: {}", w.error_type, w.message);
                    (
                        JobOutcome::Failed(msg.clone()),
                        Some((w.error_type.as_str(), msg)),
                    )
                }
                None => (
                    rows_outcome(&progress, first.as_deref().unwrap_or("see fg.errors")),
                    None,
                ),
            },
            (Ok(()), JobOutcome::Failed(msg)) => {
                let err_type = totals
                    .error
                    .as_ref()
                    .map(|w| w.error_type.as_str())
                    .unwrap_or("JobFailed");
                let plain = msg.strip_prefix("worker: ").unwrap_or(&msg);
                let already_recorded = first_errors.iter().any(|f| {
                    plain == f.message
                        || plain == format!("{}: {}: {}", f.op, f.error_type, f.message)
                });
                let rec = if dup_recorded || already_recorded {
                    None
                } else {
                    Some((err_type, msg.clone()))
                };
                (JobOutcome::Failed(msg), rec)
            }
            (Ok(()), o) => (o, None),
        };
        if let Some((err_type, msg)) = record_job_error {
            self.record_error(job, err_type, &msg).await;
        }
        let (status, error) = outcome.status();
        // One unsynced txn, committed before `ends` fires so readers see final status/outputs.
        let _progress_guard = match &rec {
            Some(r) => {
                r.finished.store(true, Ordering::Release);
                Some(r.progress_lock.lock().await)
            }
            None => None,
        };
        let progress_json = serde_json::to_string(&progress).map_err(Error::storage)?;
        let outputs_json = serde_json::to_string(&totals.versions).map_err(Error::storage)?;
        let follow_inputs_json = match &rec {
            Some(r) if r.plan.follow => self.follow_inputs_json(job, r).await?,
            _ => None,
        };
        {
            let mut tx = self.catalog.begin().await?;
            tx.set_job_status(&self.name, job, status, error.as_deref())
                .await?;
            tx.set_job_progress(&self.name, job, &progress_json).await?;
            tx.set_job_outputs(&self.name, job, &outputs_json).await?;
            if let Some(inputs_json) = &follow_inputs_json {
                tx.set_job_inputs(&self.name, job, inputs_json).await?;
            }
            tx.commit().await?;
        }
        drop(_progress_guard);
        if let Some(rec) = rec {
            self.running_calls.end(&rec.call_keys);
            self.jobs.remove(job);
            rec.ends.send_replace(Some(JobStatus {
                status: status.to_string(),
                error,
            }));
            self.tag_inputs(job, &rec).await;
            for t in &rec.outputs {
                self.publisher.maybe_compact(t);
            }
        }
        Ok(())
    }

    /// kept: C/host.rs:1162. Test mode lock file; the caller holds it until `finish` returns.
    pub fn own(&self, job: &str) -> Result<OwnerLock> {
        let Some(dir) = &self.jobs.owners else {
            return Ok(OwnerLock { held: None });
        };
        std::fs::create_dir_all(dir)?;
        let path = dir.join(job);
        let f = File::create(&path)?;
        f.try_lock().map_err(|e| Error::Io(e.into()))?;
        Ok(OwnerLock {
            held: Some((f, path)),
        })
    }

    /// kept: C/host.rs:1174 + spec 6.23: owner lock free and status not final → every output
    /// table holds the job's tag ? `rows_outcome` from its committed records : failed.
    pub async fn fail_orphans(&self) -> Result<()> {
        let Some(dir) = self.jobs.owners.clone() else {
            return Ok(());
        };
        const WHY: &str = "the process that ran this job exited before the job ended";
        for job in self
            .catalog
            .jobs(&self.name, usize::MAX)
            .await?
            .into_iter()
            .filter(|j| !is_final(&j.status))
        {
            let path = dir.join(&job.id);
            let Ok(f) = File::open(&path) else { continue };
            match f.try_lock() {
                Ok(()) => {}
                Err(TryLockError::WouldBlock) => continue,
                Err(TryLockError::Error(e)) => return Err(Error::Io(e)),
            }
            // Another process may have ended it between the listing and the lock.
            if self
                .catalog
                .job(&self.name, &job.id)
                .await?
                .is_none_or(|j| is_final(&j.status))
            {
                continue;
            }
            // plan gap: an orphan has no `jobs.outputs` yet; its output tables are its stored
            // graph's tables with a node or writers as source.
            let graph = self
                .catalog
                .job_graph(&self.name, &job.id)
                .await?
                .and_then(|g| serde_json::from_str::<GraphSpec>(&g).ok());
            let outputs: Vec<String> = graph
                .into_iter()
                .flat_map(|g| g.tables)
                .filter(|t| {
                    matches!(
                        t.source,
                        TableSource::Node { .. } | TableSource::Writers { .. }
                    )
                })
                .map(|t| t.name)
                .collect();
            let mut tagged = BTreeMap::new();
            for t in &outputs {
                if let Some(v) = self.tables.tag_version(t, &job.id).await.ok().flatten() {
                    tagged.insert(t.clone(), v);
                }
            }
            let (status, error) = if !outputs.is_empty() && tagged.len() == outputs.len() {
                // plan gap: counters from `job_graphs.progress` (test mode writes it after each commit, 6.14), not `fg.calls`.
                let progress = self
                    .catalog
                    .job_progress(&self.name, &job.id)
                    .await?
                    .and_then(|p| serde_json::from_str(&p).ok())
                    .unwrap_or_default();
                rows_outcome(&progress, "see fg.errors").status()
            } else {
                self.record_error(&job.id, "ClientDied", WHY).await;
                ("failed", Some(WHY.to_string()))
            };
            let mut tx = self.catalog.begin().await?;
            tx.set_job_status(&self.name, &job.id, status, error.as_deref())
                .await?;
            if !tagged.is_empty() {
                let outputs = serde_json::to_string(&tagged).map_err(Error::storage)?;
                tx.set_job_outputs(&self.name, &job.id, &outputs).await?;
            }
            tx.commit().await?;
            let _ = std::fs::remove_file(&path);
        }
        Ok(())
    }

    /// `JobRecord` in memory → "queued" (cluster mode, before first lease) or "running"; else catalog row.
    pub async fn status(&self, job: &str) -> Result<JobStatus> {
        if let Some(s) = self.live_status(job) {
            return Ok(JobStatus {
                status: s.into(),
                error: None,
            });
        }
        match self.catalog.job(&self.name, job).await? {
            Some(j) => Ok(JobStatus {
                status: j.status,
                error: j.error,
            }),
            None => Err(Error::PermissionDenied(format!(
                "job {job} is not in project {:?}",
                self.name
            ))),
        }
    }

    /// kept: C/host.rs:1331. Waits on `ends`, or polls the catalog for another process's job.
    pub async fn wait(&self, job: &str, timeout: Option<Duration>) -> Result<JobStatus> {
        let deadline = timeout.map(|t| tokio::time::Instant::now() + t);
        if let Some(rec) = self.jobs.get(job) {
            let mut rx = rec.ends.subscribe();
            drop(rec);
            let fut = async {
                rx.wait_for(|s| s.is_some())
                    .await
                    .ok()
                    .and_then(|s| s.clone())
            };
            let ended = match deadline {
                Some(d) => tokio::time::timeout_at(d, fut).await.ok().flatten(),
                None => fut.await,
            };
            return match ended {
                Some(s) => Ok(s),
                None => self.status(job).await,
            };
        }
        loop {
            let s = self.status(job).await?;
            if is_final(&s.status) || deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                return Ok(s);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Project side of cancel (6.25 steps 1, 3).
    pub async fn cancel(&self, job: &str) -> Result<()> {
        if let Some(rec) = self.jobs.get(job) {
            rec.cancelled.send_replace(true);
            return Ok(());
        }
        let Some(row) = self.catalog.job(&self.name, job).await? else {
            return Err(Error::PermissionDenied(format!(
                "job {job} is not in project {:?}",
                self.name
            )));
        };
        if is_final(&row.status) {
            return Ok(());
        }
        let mut tx = self.catalog.begin().await?;
        tx.set_job_status(&self.name, job, "cancelled", None)
            .await?;
        tx.commit().await
    }

    /// kept: C/coordinator.rs:1976. Catalog `jobs.pinned`.
    pub async fn pin(&self, job: &str) -> Result<()> {
        let mut tx = self.catalog.begin().await?;
        tx.pin_job(&self.name, job).await?;
        tx.commit().await
    }

    /// `job_progress_json` of the catalog row with the live totals while it runs.
    pub async fn progress(&self, job: &str) -> Result<Value> {
        let row = self
            .catalog
            .job(&self.name, job)
            .await?
            .ok_or_else(|| Error::NotFound(format!("job {job}")))?;
        let live_st = self.live_status(job);
        let live = live_st.map(|_| self.jobs.totals(job));
        let stored = match live {
            Some(_) => None,
            None => self.catalog.job_progress(&self.name, job).await?,
        };
        let mut v = job_progress_json(&row, stored.as_deref(), live.as_ref());
        if let Some(st) = live_st {
            v["status"] = json!(st);
        }
        Ok(v)
    }

    /// kept: C/host.rs:1220. A coordinator-made `fg.errors` row as a part of the job.
    pub(crate) async fn record_error(&self, job: &str, error_type: &str, message: &str) {
        self.record_op_error(job, "", error_type, message).await;
    }

    pub(crate) async fn record_op_error(
        &self,
        job: &str,
        op: &str,
        error_type: &str,
        message: &str,
    ) {
        let col = |s: Option<&str>| -> ArrayRef { Arc::new(StringArray::from(vec![s])) };
        let time: ArrayRef =
            Arc::new(TimestampMicrosecondArray::from(vec![now_micros()]).with_timezone("UTC"));
        let columns: Vec<ArrayRef> = vec![
            col(Some(job)),
            col(Some(op)),
            col(None),
            Arc::new(UInt32Array::from(vec![1u32])),
            col(Some(error_type)),
            col(Some(message)),
            col(Some("")),
            time,
        ];
        // plan gap: `_id`/`_pos` of a coordinator-made system row are left to the publisher's inline PUT.
        let rows = RecordBatch::try_new(fg_store::system::errors_schema(), columns)
            .map_err(Error::storage);
        let r = match rows {
            Ok(rows) => self
                .publisher
                .submit_parts(
                    "fg.errors",
                    Some(job),
                    vec![(inline_part("fg.errors", None), Some(rows))],
                )
                .await
                .unwrap_or(Err(Error::Cancelled)),
            Err(e) => Err(e),
        };
        if let Err(e) = r {
            warn!(%job, "recording the failure of a job: {e}");
        }
    }

    async fn blame_table_for_job(&self, job: &str, table: &str) -> String {
        let Ok(Some(text)) = self.catalog.job_graph(&self.name, job).await else {
            return table.to_string();
        };
        let Ok(graph) = serde_json::from_str::<GraphSpec>(&text) else {
            return table.to_string();
        };
        let Ok(index) = fg_graph::GraphIndex::new(&graph) else {
            return table.to_string();
        };
        let Some(p) = index.producers(table).first() else {
            return table.to_string();
        };
        match &index.node(p).kind {
            fg_protocol::NodeKind::Call { op, .. } => op.clone(),
            _ => index.table_of(p).unwrap_or(table).to_string(),
        }
    }

    /// Hit-only job (6.22): record cached progress and hit call records, tag outputs, then finish.
    pub(crate) async fn finish_hit_only(&self, job: &str) -> Result<()> {
        self.jobs.await_pending_blobs(job).await?;
        let rec = self
            .jobs
            .get(job)
            .ok_or_else(|| Error::NotFound(format!("job {job}")))?;
        for (op, &cached) in &rec.hits {
            self.jobs.record_progress(
                job,
                0,
                op,
                Progress {
                    rows_in: cached,
                    cached,
                    ..Progress::default()
                },
            );
        }
        let graph: Option<GraphSpec> = self
            .catalog
            .job_graph(&self.name, job)
            .await?
            .and_then(|g| serde_json::from_str(&g).ok());
        let hit_loops = rec.hit_loops.lock().unwrap().clone();
        let hit_loop_nodes: BTreeSet<String> = rec
            .plan
            .loops
            .iter()
            .filter(|lp| hit_loops.contains(&lp.key))
            .flat_map(|lp| lp.nodes.iter().cloned())
            .collect();
        let mut records: Vec<CallRecord> = Vec::new();
        let mut recorded_ops: BTreeSet<String> = BTreeSet::new();
        for (node_id, c) in rec
            .plan
            .calls
            .iter()
            .filter(|(node_id, _)| !hit_loop_nodes.contains(*node_id))
        {
            let op = graph
                .as_ref()
                .and_then(|g| g.node(node_id))
                .and_then(|n| match &n.kind {
                    fg_protocol::NodeKind::Call { op, .. } => Some(op.clone()),
                    _ => None,
                })
                .unwrap_or_else(|| node_id.clone());
            let prev = self.catalog.find_call(&self.name, &c.call_key).await?;
            let rows_cached = rec.hits.get(&op).copied().unwrap_or(0);
            recorded_ops.insert(op.clone());
            records.push(CallRecord {
                id: fg_core::new_call_id(),
                job_id: job.to_string(),
                op,
                call_key: c.call_key,
                table: prev.as_ref().and_then(|p| p.table.clone()),
                status: CallStatus::Succeeded,
                rows_out: 0,
                result_blob: prev.as_ref().and_then(|p| p.result_blob.clone()),
                cursor: prev.as_ref().and_then(|p| p.cursor.clone()),
                base: None,
                rows_cached,
                gpu_seconds: 0.0,
            });
        }
        for loop_key in hit_loops {
            recorded_ops.insert("loop".into());
            records.push(CallRecord {
                id: fg_core::new_call_id(),
                job_id: job.to_string(),
                op: "loop".into(),
                call_key: loop_key,
                table: None,
                status: CallStatus::Succeeded,
                rows_out: 0,
                result_blob: None,
                cursor: None,
                base: None,
                rows_cached: 1,
                gpu_seconds: 0.0,
            });
        }
        for (op, &rows_cached) in &rec.hits {
            if recorded_ops.contains(op) {
                continue;
            }
            records.push(CallRecord {
                id: fg_core::new_call_id(),
                job_id: job.to_string(),
                op: op.clone(),
                call_key: Key([0; 32]),
                table: None,
                status: CallStatus::Succeeded,
                rows_out: 0,
                result_blob: None,
                cursor: None,
                base: None,
                rows_cached,
                gpu_seconds: 0.0,
            });
        }
        let tags = rec.outputs.iter().map(|t| async move {
            match self.tables.head(t).await {
                Ok(h) => {
                    self.tables
                        .tag_put(t, job, h.version, h.manifest.len() as u64)
                        .await
                }
                Err(Error::NotFound(_)) => Ok(()),
                Err(e) => Err(e),
            }
        });
        let submit = async {
            if records.is_empty() {
                Ok(())
            } else {
                self.publisher
                    .submit_records(records)
                    .await
                    .map_err(|_| Error::Cancelled)?
                    .map(|_| ())
            }
        };
        let (r, tagged) = futures::join!(submit, futures::future::join_all(tags));
        r?;
        tagged.into_iter().collect::<Result<Vec<()>>>()?;
        self.finish_inner(job, JobOutcome::Succeeded).await
    }

    async fn follow_inputs_json(&self, job: &str, rec: &JobRecord) -> Result<Option<String>> {
        let mut updated = rec.inputs.clone();
        let mut changed = false;
        for table in &rec.plan.live_tables {
            let mut versions: BTreeSet<u64> = BTreeSet::new();
            if let Some(v) = updated.get(table) {
                if let Some(n) = v.as_u64() {
                    versions.insert(n);
                } else if let Some(arr) = v.as_array() {
                    for item in arr {
                        if let Some(n) = item.as_u64() {
                            versions.insert(n);
                        }
                    }
                }
            }
            let min_v = versions.iter().next().copied().unwrap_or(0);
            let backing = if table == "fg.calls" {
                "calls_recent"
            } else {
                table.as_str()
            };
            for row in self.catalog.versions(&self.name, Some(backing)).await? {
                if row.version > min_v
                    && (row.jobs.is_empty() || row.jobs.iter().any(|j| j != job))
                    && !matches!(
                        row.kind,
                        VersionKind::Index
                            | VersionKind::Compact
                            | VersionKind::Declare
                            | VersionKind::Records
                    )
                {
                    versions.insert(row.version);
                }
            }
            if versions.len() > 1 {
                let arr = Value::Array(versions.into_iter().map(Value::from).collect());
                if updated.get(table) != Some(&arr) {
                    updated.insert(table.clone(), arr);
                    changed = true;
                }
            } else if let Some(&only) = versions.iter().next() {
                let val = Value::from(only);
                if updated.get(table) != Some(&val) {
                    updated.insert(table.clone(), val);
                    changed = true;
                }
            }
        }
        if !changed {
            return Ok(None);
        }
        Ok(Some(serde_json::to_string(&updated).map_err(Error::storage)?))
    }

    /// Input tags after the reply (5.44, 6.24), in parallel.
    async fn tag_inputs(&self, job: &str, rec: &JobRecord) {
        // A table the job also wrote keeps its output tag.
        let read_only = rec.inputs.iter().filter(|(t, _)| !rec.outputs.contains(*t));
        let puts = read_only
            .filter_map(|(t, v)| {
                let ver = v.as_u64().or_else(|| {
                    v.as_array()?
                        .iter()
                        .filter_map(Value::as_u64)
                        .max()
                })?;
                Some((t, ver))
            })
            .map(|(t, v)| async move { (t, self.tag_input_table(t, job, v).await) });
        for (t, r) in futures::future::join_all(puts).await {
            if let Err(e) = r {
                warn!(%job, table = %t, "input tag: {e}");
            }
        }
    }

    async fn tag_input_table(&self, table: &str, job: &str, version: u64) -> Result<()> {
        if fg_store::sql::external::parse_external(table).is_some() {
            return Ok(());
        }
        let Some((proj_ref, tbl)) = fg_store::sql::engine::project_table(table) else {
            return self.tables.tag_move(table, job, version).await;
        };
        let (org, proj) = match proj_ref.split_once('.') {
            Some((o, p)) => (o.to_string(), p.to_string()),
            None => (
                fg_store::auth::registry::org_of(&self.name).to_string(),
                proj_ref.to_string(),
            ),
        };
        let Some(batch) = self.fleet_projects(&fg_store::auth::registry::Access::Local) else {
            return Ok(());
        };
        let (Some(names), Some(orgs), Some(stores)) = (
            batch
                .column_by_name("name")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>()),
            batch
                .column_by_name("org")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>()),
            batch
                .column_by_name("store")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>()),
        ) else {
            return Ok(());
        };
        let Some(uri) = (0..batch.num_rows())
            .find(|&i| {
                !names.is_null(i)
                    && !orgs.is_null(i)
                    && !stores.is_null(i)
                    && orgs.value(i) == org
                    && names.value(i) == proj
            })
            .map(|i| stores.value(i).to_string())
        else {
            return Ok(());
        };
        let creds = self.credentials_for(&uri).await?;
        let store = fg_store::Store::open(&uri, creds.as_ref(), self.store.cache.clone()).await?;
        let tables = fg_store::Tables::new(Arc::new(store));
        let qual = format!("{org}.{proj}");
        let _ = tables.load_placement(&self.catalog, &qual).await;
        tables.tag_move(tbl, job, version).await
    }

    /// changed from C/coordinator.rs:1884 (6.40): one line per op from publisher memory.
    fn first_error(&self, job: &str) -> Option<String> {
        let failed = self.jobs.totals(job);
        let line = |f: &fg_protocol::FirstError| {
            format!(
                "{}: {} rows failed; first: {}: {}",
                f.op,
                failed.get(&f.op).map_or(0, |p| p.failed),
                f.error_type,
                f.message
            )
        };
        let lines: Vec<String> = self.publisher.first_errors(job).iter().map(line).collect();
        (!lines.is_empty()).then(|| lines.join("\n"))
    }
}

fn duplicate_id_message(table: &str, ids: &[String]) -> String {
    match ids {
        [] => format!("duplicate _id in {table}"),
        [one] => format!("duplicate _id {one:?} in {table}"),
        [first, rest @ ..] => format!(
            "duplicate _id {first:?} in {table} (and {})",
            rest.iter()
                .map(|id| format!("{id:?}"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// An inline part of a coordinator-written table (`Part.inline` = row 0 of no body: the rows
/// travel beside it in `submit_parts`).
pub(crate) fn inline_part(table: &str, pack: Option<String>) -> Part {
    let (table, kind, inline) = (table.to_string(), PartKind::Append, Some(BodyIdx(0)));
    Part {
        table,
        seq: 0,
        kind,
        files: vec![],
        inline,
        pack,
        deletes: vec![],
        ids: None,
        schema: None,
        schema_version: 0,
        depends_on: vec![],
        known: None,
    }
}

/// The one progress JSON (dedup D10): `{status, error, started, finished, ops}`; live totals
/// replace the stored ones while the job runs.
// changed: + `stored`: `JobRow` holds no progress (it is `job_graphs.progress`,
// `Catalog::job_progress`), so the caller passes that JSON.
pub fn job_progress_json(
    row: &JobRow,
    stored: Option<&str>,
    live: Option<&BTreeMap<String, Progress>>,
) -> Value {
    let ops: Value = match live {
        Some(l) => serde_json::to_value(l).unwrap_or_default(),
        None => stored
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_else(|| json!({})),
    };
    json!({
        "status": row.status,
        "error": row.error,
        "started": row.started.unwrap_or(row.submitted),
        "finished": row.finished,
        "ops": ops,
    })
}

/// kept: C/host.rs:1647. succeeded / partial / failed from per-op counters (6.21).
fn rows_outcome(progress: &BTreeMap<String, Progress>, first: &str) -> JobOutcome {
    let plural = |n: u64| if n == 1 { "" } else { "s" };
    let all_failed: Vec<String> = progress
        .iter()
        .filter(|(_, p)| p.failed > 0 && p.done + p.cached == 0)
        .map(|(op, p)| format!("{op} ({} row{})", p.failed, plural(p.failed)))
        .collect();
    if !all_failed.is_empty() {
        JobOutcome::Failed(format!(
            "every row of {} failed; {first}",
            all_failed.join(", ")
        ))
    } else if progress.values().any(|p| p.failed > 0) {
        let rows: u64 = progress.values().map(|p| p.failed).sum();
        JobOutcome::Partial(format!("{rows} row{} failed; {first}", plural(rows)))
    } else {
        JobOutcome::Succeeded
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(done: u64, failed: u64) -> Progress {
        Progress {
            done,
            failed,
            ..Progress::default()
        }
    }

    #[test]
    fn rows_outcome_tells_succeeded_partial_and_failed() {
        let ok = BTreeMap::from([("a".to_string(), p(3, 0))]);
        assert!(matches!(rows_outcome(&ok, "x"), JobOutcome::Succeeded));
        let some = BTreeMap::from([("a".to_string(), p(3, 1))]);
        match rows_outcome(&some, "first") {
            JobOutcome::Partial(s) => assert_eq!(s, "1 row failed; first"),
            o => panic!("{o:?}"),
        }
        let all = BTreeMap::from([("a".to_string(), p(0, 2)), ("b".to_string(), p(1, 0))]);
        match rows_outcome(&all, "first") {
            JobOutcome::Failed(s) => assert_eq!(s, "every row of a (2 rows) failed; first"),
            o => panic!("{o:?}"),
        }
    }

    #[test]
    fn owners_dir_is_beside_a_sqlite_catalog() {
        assert_eq!(
            owners_dir("sqlite:///s/_catalog.sqlite?mode=rwc"),
            Some(PathBuf::from("/s/_running"))
        );
        assert_eq!(owners_dir("postgres://h/db"), None);
    }

    #[test]
    fn live_totals_replace_stored_progress() {
        let row = JobRow {
            id: "job-1".into(),
            name: None,
            status: "running".into(),
            submitted: 5,
            started: None,
            finished: None,
            git_commit: None,
            git_dirty_hash: None,
            bundle: None,
            client_host: None,
            targets: "[]".into(),
            pinned: false,
            inputs: "{}".into(),
            outputs: "{}".into(),
            error: None,
        };
        let stored = r#"{"a": {"rows_in": 0, "done": 1, "cached": 0, "failed": 0}}"#;
        assert_eq!(
            job_progress_json(&row, Some(stored), None)["ops"]["a"]["done"],
            1
        );
        let live = BTreeMap::from([("a".to_string(), p(7, 0))]);
        let v = job_progress_json(&row, Some(stored), Some(&live));
        assert_eq!(v["ops"]["a"]["done"], 7);
        assert_eq!(v["started"], 5);
    }
}
