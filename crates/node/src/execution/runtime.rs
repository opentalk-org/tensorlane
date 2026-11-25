//! The node runtime: turns a `JobPlan` into stages connected by edges and runs them
//! (design §7, "read → probe cache → queue misses → Batch → Result → commit").

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use arrow::array::RecordBatch;
use fg_core::{Config, Error, Result};
use fg_graph::{GraphIndex, InputKind};
use fg_protocol::{ControlPlane, JobPlan, NodeKind, NodeSpec, Shape, TableSource};
use fg_store::sql::SqlEngine;
use fg_store::system::SystemWriter;
use fg_store::tables::Tables;
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::batching::Batcher;
use crate::execution::commit::{CommitLog, CommitSink, When};
use crate::execution::edge::{EdgeKind, Receiver, Sender, edge};
use crate::execution::stages::actor::{self, Actors};
use crate::execution::stages::feed::Kept;
use crate::execution::stages::{expand, loop_rows, misses, of, source, stream, table, view};
use crate::execution::worker::{RowsResponse, WorkerPool};

/// Everything a stage of one job shares.
pub struct Ctx {
    pub job_id: String,
    pub plan: JobPlan,
    pub tables: Arc<Tables>,
    pub sql: Arc<SqlEngine>,
    pub control: Arc<dyn ControlPlane>,
    pub system: Arc<SystemWriter>,
    pub workers: Arc<dyn WorkerPool>,
    pub config: Config,
    /// The node's memory budget (`NodeRuntime::memory`).
    pub memory: fg_core::Budget,
    /// The commit log on a cluster; `None` commits straight into Lance (test mode).
    pub log: Option<Arc<dyn CommitLog>>,
    /// Tables named with `disk_cache=True`: their files and blobs stay in this machine's disk cache.
    pub disk_cached: fg_graph::DiskCached,
    /// The project's running actors on this node, where their calls arrive.
    pub actors: Arc<Actors>,
    sinks: Mutex<HashMap<String, Arc<CommitSink>>>,
    batchers: Mutex<HashMap<String, Batcher<RowsResponse>>>,
    done: Mutex<HashMap<String, watch::Receiver<bool>>>,
    /// Tables whose stage ran in this job: the version it left (its rows with this job's
    /// cells), set before `done`.
    /// Tables whose stage in this job ended (`finished_version`).
    finished_at: Mutex<std::collections::HashSet<String>>,
    /// This job's latest version of each table it may read or write (`None`: it has none):
    /// seeded from the plan's heads, advanced by its own commits, so reading one lists
    /// nothing. Only for tables no one else changes during the job (`Known::new`).
    pub(crate) known: Arc<Known>,
    /// A row failed somewhere in the job (`report_errors`, a failed cell).
    pub(crate) failed_rows: std::sync::atomic::AtomicBool,
    /// Coverage of per-row readers (1→N ops), recorded when the job ends with no failed row:
    /// their children and the children's cells commit in other stages.
    pub(crate) after_job: Mutex<Vec<table::Pending>>,
    /// Editable tables a followed view reads (`view::followed`): the version their table
    /// stage last left with every edit it had seen computed and committed.
    settled: HashMap<String, watch::Sender<Option<u64>>>,
    /// Calls whose Value others take: `Some(succeeded)` once they end.
    calls_done: Mutex<HashMap<String, watch::Sender<Option<bool>>>>,
    /// Per loop (index in `plan.loops`): set when its returning calls have returned.
    loops_done: Vec<watch::Sender<bool>>,
    /// Each op's cache as the job first probed it (crates/store/src/cache `OpCache`).
    op_caches: Mutex<HashMap<String, Arc<tokio::sync::OnceCell<Arc<fg_store::cache::OpCache>>>>>,
    /// Live stream inputs of 1→1 ops inside a loop, by node (their table stage reads them).
    loop_logs: Mutex<HashMap<String, LiveLogs>>,
}

pub(crate) type LiveLogs = HashMap<String, (Arc<fg_graph::streaming::LiveLog>, Kept)>;

impl Ctx {
    /// Store a call's return value as a blob. It stays in this machine's disk cache with the
    /// blobs it names: one per call, and a later job reading it (a checkpoint) runs here.
    pub(crate) async fn put_result(&self, value: &arrow::array::RecordBatch) -> Result<String> {
        let blobs = self.tables.store().blobs();
        let hash = blobs
            .put_bytes_later(crate::execution::stages::source::ipc_bytes(value)?)
            .await?;
        let mut named = Vec::new();
        fg_store::batch_blobs(value, &mut named);
        let named: Vec<String> = named
            .iter()
            .map(|k| k.to_hex())
            .chain([hash.clone()])
            .collect();
        // A value is kept with its call record, in the project's store, with the files it names.
        blobs.settle_these(&named).await?;
        blobs.keep(named);
        Ok(hash)
    }

    /// Tell the disk cache which Lance files hold `disk_cache=True` tables: the files of
    /// those datasets this machine writes are cached, and their files as committed are kept.
    pub(crate) async fn keep_data_files(&self) -> Result<()> {
        let store = self.tables.store();
        for table in self.disk_cached.tables() {
            let uri = self.tables.uri(table);
            store.disk_cache_datasets([uri.as_str()]);
            let Some(ds) = self.tables.latest(table).await? else {
                continue;
            };
            store.keep_data_files(self.tables.data_files(table, &ds, None));
        }
        Ok(())
    }

    /// Keep the blobs that writes to `disk_cache=True` tables name in this machine's disk
    /// cache. Nothing to do (the common case) costs one lookup.
    pub(crate) fn keep_blobs(&self, table: &str, writes: &[crate::execution::commit::Write]) {
        use crate::execution::commit::Write;
        self.keep_named(
            table,
            writes.iter().filter_map(|w| match w {
                Write::Upsert(b) | Write::Append(b) | Write::Sync(b) | Write::Cells(b) => Some(b),
                _ => None,
            }),
        );
    }

    /// Keep the blobs that rows of a `disk_cache=True` table read here name: a blob fetched
    /// from a peer or the store for them stays.
    pub(crate) fn keep_read_blobs(&self, table: &str, batch: &arrow::array::RecordBatch) {
        self.keep_named(table, [batch]);
    }

    fn keep_named<'a>(
        &self,
        table: &str,
        batches: impl IntoIterator<Item = &'a arrow::array::RecordBatch>,
    ) {
        if !self.disk_cached.contains(table) {
            return;
        }
        let mut named = Vec::new();
        for b in batches {
            for (i, f) in b.schema().fields().iter().enumerate() {
                fg_store::blob_hashes(b.column(i), f, &mut named);
            }
        }
        self.tables
            .store()
            .blobs()
            .keep(named.iter().map(|k| k.to_hex()));
    }

    /// The commit sink of a table (`cache:<op>` for an op's cache), created on first use.
    pub fn sink(self: &Arc<Self>, table: &str) -> Arc<CommitSink> {
        self.sinks
            .lock()
            .unwrap()
            .entry(table.to_string())
            .or_insert_with(|| Arc::new(CommitSink::spawn(table.to_string(), self.clone())))
            .clone()
    }

    /// The dynamic batching queue named `key`, created on first use.
    pub(crate) fn batcher(
        &self,
        key: &str,
        make: impl FnOnce() -> Batcher<RowsResponse>,
    ) -> Batcher<RowsResponse> {
        self.batchers
            .lock()
            .unwrap()
            .entry(key.to_string())
            .or_insert_with(make)
            .clone()
    }

    /// The op's cache entries to probe, opened on first use.
    pub async fn op_cache(&self, op: &str) -> Result<Arc<fg_store::cache::OpCache>> {
        let cell = self
            .op_caches
            .lock()
            .unwrap()
            .entry(op.to_string())
            .or_default()
            .clone();
        let open = || async {
            Ok::<_, fg_core::Error>(Arc::new(
                fg_store::cache::OpCache::open(
                    &self.tables,
                    op,
                    self.plan.cache_versions.get(op).copied(),
                )
                .await?,
            ))
        };
        Ok(cell.get_or_try_init(open).await?.clone())
    }

    /// The commit sinks open now of the tables `which` picks.
    pub(crate) fn sinks_of(&self, which: impl Fn(&str) -> bool) -> Vec<Arc<CommitSink>> {
        let sinks = self.sinks.lock().unwrap();
        sinks
            .iter()
            .filter(|(t, _)| which(t))
            .map(|(_, s)| s.clone())
            .collect()
    }

    pub fn has_sink(&self, table: &str) -> bool {
        self.sinks.lock().unwrap().contains_key(table)
    }

    /// Wait until a table this job writes is complete and committed.
    pub async fn wait_done(&self, table: &str) -> Result<()> {
        let rx = self.done.lock().unwrap().get(table).cloned();
        if let Some(mut rx) = rx {
            rx.wait_for(|d| *d)
                .await
                .map_err(|_| Error::Planning(format!("{table} never completed")))?;
        }
        Ok(())
    }

    /// The versions at which a table a followed view reads settles (`settled`).
    pub(crate) fn settled(&self, table: &str) -> Result<watch::Receiver<Option<u64>>> {
        self.settled
            .get(table)
            .map(|tx| tx.subscribe())
            .ok_or_else(|| {
                Error::Planning(format!(
                    "{table} is not an editable table read live, so it never settles"
                ))
            })
    }

    /// Where a table stage reports that it settled, when a followed view reads its table.
    pub(crate) fn settler(&self, table: &str) -> Option<&watch::Sender<Option<u64>>> {
        self.settled.get(table)
    }

    /// After `wait_done`: the version a table's stage in this job left, if one ran.
    pub async fn finished_version(&self, table: &str) -> Result<Option<u64>> {
        if !self.finished_at.lock().unwrap().contains(table) {
            return Ok(None);
        }
        self.latest_version(table).await
    }

    /// The latest version of `table` as this job knows it (`Known`), else as listed.
    pub async fn latest(&self, table: &str) -> Result<Option<lance::Dataset>> {
        match self.known.get(table) {
            Some(Some(v)) => Ok(Some(self.tables.at(table, v).await?)),
            Some(None) => Ok(None),
            None => {
                let ds = self.tables.latest(table).await?;
                self.known
                    .learn(table, ds.as_ref().map(|d| d.version().version));
                Ok(ds)
            }
        }
    }

    /// SQL over `snap`, reading each table it leaves unpinned at this job's known latest
    /// (`Known`) rather than listing it.
    pub async fn query(
        &self,
        sql: &str,
        params: &fg_store::sql::Params,
        snap: &fg_store::sql::Snapshot,
    ) -> Result<datafusion::physical_plan::SendableRecordBatchStream> {
        self.sql.query(sql, params, &self.pinned(snap)).await
    }

    /// [`Ctx::query`] as a DataFrame.
    pub async fn dataframe(
        &self,
        sql: &str,
        params: &fg_store::sql::Params,
        snap: &fg_store::sql::Snapshot,
    ) -> Result<datafusion::dataframe::DataFrame> {
        self.sql.dataframe(sql, params, &self.pinned(snap)).await
    }

    fn pinned(&self, snap: &fg_store::sql::Snapshot) -> fg_store::sql::Snapshot {
        let mut snap = snap.clone();
        for (t, v) in self.known.versions.lock().unwrap().iter() {
            if let Some(v) = v
                && !snap.memory.contains_key(t)
            {
                snap.versions.entry(t.clone()).or_insert(*v);
            }
        }
        snap
    }

    /// [`Ctx::latest`]'s version.
    pub async fn latest_version(&self, table: &str) -> Result<Option<u64>> {
        match self.known.get(table) {
            Some(v) => Ok(v),
            None => Ok(self.latest(table).await?.map(|d| d.version().version)),
        }
    }

    pub fn check_cancelled(&self) -> Result<()> {
        if self.control.is_cancelled(&self.job_id) {
            Err(Error::Cancelled)
        } else {
            Ok(())
        }
    }

    /// Resolves once the job is cancelled: a call blocked in user code that yields nothing
    /// (a poller with no new items) is stopped by the stage instead of waited for.
    pub async fn cancelled(&self) {
        while !self.control.is_cancelled(&self.job_id) {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }

    /// The recipe version this job pinned for a column.
    pub fn recipe(&self, table: &str, column: &str) -> Option<&str> {
        self.plan.recipe(table, column)
    }

    pub fn refresh(&self, op: &str) -> bool {
        self.plan.refreshes(op)
    }

    /// Record the end of a call node (sources, streaming and value calls).
    pub fn call_finished(&self, node: &str, ok: bool) {
        if let Some(tx) = self.calls_done.lock().unwrap().get(node) {
            tx.send_replace(Some(ok));
        }
    }

    /// The value a call node returned (`.result`, an N→1 output, a value call): live when
    /// the call runs in this job, else its committed value. One row, column `value`.
    pub async fn value(&self, node: &str) -> Result<RecordBatch> {
        let blob = self.value_blob(node).await?;
        stream::decode_value(&self.tables.store().blobs().read(&blob).await?)
    }

    /// The blob holding a call node's return value (see `value`).
    pub async fn value_blob(&self, node: &str) -> Result<String> {
        Ok(self.value_call(node).await?.1)
    }

    /// The call that returned a call node's value, and the blob holding it.
    pub async fn value_call(&self, node: &str) -> Result<(String, String)> {
        let rx = self
            .calls_done
            .lock()
            .unwrap()
            .get(node)
            .map(|tx| tx.subscribe());
        if let Some(mut rx) = rx {
            let ok = *rx
                .wait_for(|d| d.is_some())
                .await
                .map_err(|_| Error::Cancelled)?;
            if ok != Some(true) {
                return Err(Error::Planning(format!(
                    "the call producing the Value of {node} failed"
                )));
            }
        }
        let n = self
            .plan
            .graph
            .node(node)
            .ok_or_else(|| Error::NotFound(format!("node {node}")))?;
        let NodeKind::Call { key_base, op, .. } = &n.kind else {
            return Err(Error::Planning(format!("{node} is not a call")));
        };
        let call = self.control.latest_call(*key_base).await?.ok_or_else(|| {
            Error::Planning(format!(
                "the Value of op {op:?} has never been computed: list the call that produces it"
            ))
        })?;
        let blob = call
            .result_blob
            .ok_or_else(|| Error::Planning(format!("the call of op {op:?} returned no value")))?;
        let blobs = self.tables.store().blobs();
        blobs.keep([blob.clone()]);
        let value = crate::execution::stages::stream::decode_value(&blobs.read(&blob).await?)?;
        let mut named = Vec::new();
        fg_store::batch_blobs(&value, &mut named);
        blobs.keep(named.iter().map(|k| k.to_hex()));
        Ok((call.id, blob))
    }

    /// The live stream inputs of a 1→1 op inside a feedback loop; `None` outside loops.
    pub(crate) fn loop_logs(&self, node: &str) -> Option<LiveLogs> {
        self.loop_logs.lock().unwrap().get(node).cloned()
    }

    /// Resolves once the feedback loop holding `node` should stop its never-returning calls.
    pub async fn loop_done(&self, node: &str) {
        let Some(i) = self.plan.loops.iter().position(|l| l.nodes.contains(node)) else {
            return std::future::pending().await;
        };
        let mut rx = self.loops_done[i].subscribe();
        let _ = rx.wait_for(|d| *d).await;
    }
}

/// System records into the commit log, fenced like the outputs they describe. They do not
/// wait for their log to be built, except when a run ends (`settle`); the logs built are
/// dropped from `pending` as records go on, so a continuous job holds only those in flight.
struct SystemLog {
    log: Arc<dyn CommitLog>,
    pending: Mutex<Vec<tokio::sync::oneshot::Receiver<Result<Option<u64>>>>>,
}

impl fg_store::system::SystemSink for SystemLog {
    fn write<'a>(
        &'a self,
        table: &'a str,
        rows: RecordBatch,
        upsert: bool,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let w = if upsert {
                crate::execution::Write::Upsert(rows)
            } else {
                crate::execution::Write::Append(rows)
            };
            let done = self.log.submit(table, vec![w], When::Tick).await;
            let mut pending = self.pending.lock().unwrap();
            crate::execution::commit::settled(&mut pending)?;
            pending.push(done);
            Ok(())
        })
    }

    fn settle(&self) -> futures::future::BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            // An empty commit due at the run's end takes everything queued before it along.
            let now = self.log.submit("fg.calls", Vec::new(), When::End).await;
            let pending = std::mem::take(&mut *self.pending.lock().unwrap());
            for rx in pending.into_iter().chain([now]) {
                rx.await
                    .map_err(|_| Error::Storage("the commit log stopped".into()))??;
            }
            Ok(())
        })
    }
}

/// Flush the system records every `every` until `stop` resolves, so calls, errors and
/// logs show while no output commits (rows that all fail, a slow or stuck op).
async fn flush_system(
    system: Arc<SystemWriter>,
    every: std::time::Duration,
    mut stop: tokio::sync::oneshot::Receiver<()>,
) -> Result<()> {
    loop {
        tokio::select! {
            _ = &mut stop => return Ok(()),
            _ = tokio::time::sleep(every) => {}
        }
        if system.pending() {
            system.flush().await?;
        }
    }
}

/// One machine's runtime. Holds no per-job state between jobs.
pub struct NodeRuntime {
    pub tables: Arc<Tables>,
    pub sql: Arc<SqlEngine>,
    pub workers: Arc<dyn WorkerPool>,
    pub config: Config,
    pub log: Option<Arc<dyn CommitLog>>,
    /// The node's memory for buffered batches, shared by its jobs.
    pub memory: fg_core::Budget,
    /// This run's side of a split job (`JobPlan::split`); `None` otherwise.
    pub split: Option<SplitSide>,
    /// The project's running actors on this node (design §3.11).
    pub actors: Arc<Actors>,
}

/// Where a split job's per-row rows cross machines.
#[derive(Clone)]
pub enum SplitSide {
    /// The home node: the partition leases' rows arrive here.
    Home(Arc<crate::execution::split::Inbox>),
    /// A partition lease: its rows go to the home node.
    Lease(Arc<dyn crate::execution::split::Outlet>),
}

/// The error that ends a job and the op it is recorded under ("" when no op caused it).
struct Failure {
    op: String,
    error: Error,
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Failure {
            op: String::new(),
            error,
        }
    }
}

async fn blamed(op: String, stage: impl Future<Output = Result<()>>) -> Result<(), Failure> {
    stage.await.map_err(|error| Failure { op, error })
}

/// The name a node's failure is recorded under: its op, or the table a view or `.of`
/// node writes.
fn blame(index: &GraphIndex<'_>, node: &str) -> String {
    if let Ok(NodeSpec {
        kind: NodeKind::Call { op, .. },
        ..
    }) = index.node(node)
    {
        return op.clone();
    }
    index.table_of(node).unwrap_or(node).to_string()
}

/// A table's failure is its producer's, or the table's own when nothing produces it.
fn blame_table(index: &GraphIndex<'_>, table: &str) -> String {
    index
        .producers(table)
        .first()
        .copied()
        .map_or_else(|| table.to_string(), |n| blame(index, &n.id))
}

/// `fg.errors.error_type` of an error that ends a job.
fn error_type(e: &Error) -> &'static str {
    match e {
        Error::Definition(m) if m.contains("duplicate _id") => "DuplicateId",
        e => e.kind(),
    }
}

impl NodeRuntime {
    fn system_writer(&self) -> SystemWriter {
        SystemWriter::new(
            self.tables.clone(),
            self.log.clone().map(|log| {
                Arc::new(SystemLog {
                    log,
                    pending: Mutex::default(),
                }) as Arc<dyn fg_store::system::SystemSink>
            }),
        )
    }

    /// Run a job to its end. Errors from any stage cancel the others; the one that ends
    /// the job is recorded in `fg.errors` under the op it came from (design §3.3).
    pub async fn run(&self, plan: JobPlan, control: Arc<dyn ControlPlane>) -> Result<()> {
        let job = plan.job_id.clone();
        let Err(f) = self.run_job(plan, control).await else {
            return Ok(());
        };
        if !matches!(f.error, Error::Cancelled) {
            let system = self.system_writer();
            system.error(fg_store::system::ErrorEvent {
                job,
                op: f.op,
                call: None,
                row_id: None,
                attempts: 1,
                error_type: error_type(&f.error).into(),
                message: f.error.to_string(),
                traceback: String::new(),
                time: crate::execution::stages::fg_catalog_now(),
            });
            if let Err(e) = system.settle().await {
                tracing::warn!("recording the failure of a job: {e}");
            }
        }
        Err(f.error)
    }

    async fn run_job(&self, plan: JobPlan, control: Arc<dyn ControlPlane>) -> Result<(), Failure> {
        let (plan, hits) = self.skip_finished_loops(plan, &control).await?;
        let plan = skip_unread(plan, &control).await?;
        let result = self.run_plan(&plan, &hits, control.clone()).await;
        if result.is_ok() && !plan.follow {
            for l in &plan.loops {
                control
                    .record_call(fg_protocol::CallRecord {
                        id: fg_core::new_call_id(),
                        job_id: plan.job_id.clone(),
                        op: "loop".into(),
                        call_key: l.key,
                        table: None,
                        status: fg_protocol::CallStatus::Succeeded,
                        rows_out: 0,
                        result_blob: None,
                        cursor: None,
                        base: None,
                    })
                    .await?;
            }
        }
        result
    }

    /// A feedback loop is cached as a whole (design §3.10): with the same key and finished,
    /// none of its nodes run, and readers outside it read its committed tables. Returns the
    /// keys of the loops skipped.
    async fn skip_finished_loops(
        &self,
        mut plan: JobPlan,
        control: &Arc<dyn ControlPlane>,
    ) -> Result<(JobPlan, Vec<fg_core::Key>)> {
        let mut keep = Vec::new();
        let mut hits = Vec::new();
        for l in std::mem::take(&mut plan.loops) {
            let refreshed = plan.graph.ops.iter().any(|o| plan.refreshes(&o.name));
            let hit = !refreshed
                && !plan.follow
                && control
                    .find_call(l.key)
                    .await?
                    .is_some_and(|c| c.status == fg_protocol::CallStatus::Succeeded);
            if !hit {
                keep.push(l);
                continue;
            }
            hits.push(l.key);
            for n in &l.nodes {
                plan.listed.remove(n);
                let table = plan
                    .graph
                    .tables
                    .iter()
                    .find(|t| t.source.nodes().contains(&n.as_str()));
                if let Some(t) = table {
                    let v = self.tables.latest_version(&t.name).await?.unwrap_or(0);
                    plan.fixed.insert(t.name.clone(), v);
                }
            }
        }
        plan.loops = keep;
        Ok((plan, hits))
    }

    /// `hits`: keys of the loops `skip_finished_loops` skipped.
    async fn run_plan(
        &self,
        plan: &JobPlan,
        hits: &[fg_core::Key],
        control: Arc<dyn ControlPlane>,
    ) -> Result<(), Failure> {
        let plan = plan.clone();
        for (name, (version, size)) in &plan.sizes {
            self.tables.know_manifest(name, *version, *size);
        }
        self.tables.store().hold_files(&plan.files);

        for (name, (version, bytes)) in &plan.manifests {
            self.tables
                .know_manifest_bytes(name, *version, bytes.clone());
        }
        let index = GraphIndex::new(&plan.graph)?;
        let wiring = Wiring::new(&index, &plan)?;
        let mut settled = HashMap::new();
        for id in &plan.listed {
            let node = index.node(id)?;
            if let NodeKind::View { .. } = &node.kind {
                for t in view::followed(&index, &plan, node)? {
                    if plan.live_tables.contains(&t) {
                        settled.insert(t, watch::channel(None).0);
                    }
                }
            }
        }
        let ctx = Arc::new(Ctx {
            job_id: plan.job_id.clone(),
            plan: plan.clone(),
            tables: self.tables.clone(),
            sql: self.sql.clone(),
            control,
            system: Arc::new(self.system_writer()),
            workers: self.workers.clone(),
            config: self.config.clone(),
            memory: self.memory.clone(),
            log: self.log.clone(),
            disk_cached: index.disk_cached(),
            actors: self.actors.clone(),
            sinks: Mutex::default(),
            batchers: Mutex::default(),
            done: Mutex::default(),
            finished_at: Mutex::default(),
            known: Arc::new(Known::new(&plan)),
            failed_rows: Default::default(),
            after_job: Mutex::default(),
            settled,
            calls_done: Mutex::new(
                plan.listed
                    .iter()
                    .filter(|id| {
                        matches!(
                            index.node(id).map(|n| &n.kind),
                            Ok(NodeKind::Call { shape, .. }) if shape.is_single_call() || *shape == Shape::Source
                        )
                    })
                    .map(|id| (id.clone(), watch::channel(None).0))
                    .collect(),
            ),
            loops_done: plan.loops.iter().map(|_| watch::channel(false).0).collect(),
            op_caches: Default::default(),
            loop_logs: Mutex::default(),
        });
        if !ctx.disk_cached.is_empty() {
            ctx.keep_data_files().await?;
        }
        let (stop_flushing, stopped) = tokio::sync::oneshot::channel::<()>();
        let flusher = tokio::spawn(flush_system(
            ctx.system.clone(),
            ctx.config.commit_interval,
            stopped,
        ));

        // Edges: every consumer of a table stage gets its own; producers feed their table.
        let mut table_out: BTreeMap<String, Vec<table::Reader>> = BTreeMap::new();
        let mut consumer_in: HashMap<String, Receiver> = HashMap::new();
        for (t, consumers) in &wiring.consumers {
            for c in consumers {
                let kind = if wiring.stored(&index, c) {
                    EdgeKind::Stored
                } else {
                    EdgeKind::Bounded
                };
                let (tx, rx) = edge(kind, &self.memory);
                let node = index.node(c)?;
                let ordered = wiring.reads_in_order(&index, node, t);
                let tx = if ordered { tx.into_ordered() } else { tx };
                let writes = index.table_of(c);
                table_out.entry(t.clone()).or_default().push(table::Reader {
                    out: tx,
                    reads: table::Reader::reads(node, t),
                    node: c.clone(),
                    children: writes
                        .and_then(|w| wiring.columns.get(w).cloned())
                        .unwrap_or_default(),
                    sole: writes
                        .is_none_or(|w| wiring.consumers.get(w).is_none_or(|cs| cs.is_empty())),
                    only: None,
                });
                consumer_in.insert(format!("{c}<{t}"), rx);
            }
        }
        let mut set: JoinSet<Result<(), Failure>> = JoinSet::new();
        if let (Some(split), Some(SplitSide::Lease(outlet))) = (&plan.split, &self.split) {
            for t in split.tables.iter().filter(|t| wiring.tables.contains(*t)) {
                let (tx, rx) = edge(EdgeKind::Stored, &self.memory);
                table_out.entry(t.clone()).or_default().push(table::Reader {
                    out: tx.into_ordered(),
                    reads: table::Reads::Marked,
                    node: format!("push:{t}"),
                    children: Vec::new(),
                    sole: false,
                    only: None,
                });
                set.spawn(blamed(
                    blame_table(&index, t),
                    crate::execution::split::push(outlet.clone(), t.clone(), rx),
                ));
            }
        }
        let mut table_in: HashMap<String, table::Input> = HashMap::new();
        let mut producer_out: HashMap<String, Sender> = HashMap::new();
        // A table the leases read as it commits takes its source's rows from storage.
        let tailed: BTreeSet<&String> = match (&plan.split, &self.split) {
            (Some(split), Some(SplitSide::Home(_))) => split.tailed.iter().collect(),
            _ => BTreeSet::new(),
        };
        for t in &wiring.tables {
            let Some(ps) = wiring
                .listed_producer
                .get(t)
                .filter(|_| !tailed.contains(t))
            else {
                continue;
            };
            let mut inputs = Vec::new();
            for p in ps {
                let (tx, rx) = edge(EdgeKind::Stored, &self.memory);
                producer_out.insert(p.clone(), tx);
                inputs.push(rx);
            }
            let input = match index.table(t).map(|s| &s.source) {
                Ok(TableSource::Writers { .. }) => table::Input::Writers {
                    writers: ps.iter().flat_map(|p| writer_names(&index, p)).collect(),
                    inputs,
                },
                _ => table::Input::Producer(inputs.pop().expect("one producer")),
            };
            table_in.insert(t.clone(), input);
        }
        let mut done_tx = HashMap::new();
        for id in &plan.listed {
            let node = index.node(id)?;
            match node.kind {
                NodeKind::View { .. } => view::check(&ctx, &index, node).await?,
                NodeKind::Call { .. } => misses::check_cost(&ctx, &index, node).await?,
                _ => {}
            }
        }
        for t in &wiring.tables {
            let (tx, rx) = watch::channel(false);
            ctx.done.lock().unwrap().insert(t.clone(), rx);
            done_tx.insert(t.clone(), tx);
        }

        if !plan.follow {
            for (i, l) in plan.loops.iter().enumerate() {
                let members = returning_calls(&index, &l.nodes);
                tokio::spawn(watch_loop(ctx.clone(), i, members));
            }
        }
        for id in &plan.listed {
            let node = index.node(id)?;
            if let NodeKind::Call {
                shape: Shape::RowStream,
                ..
            } = &node.kind
                && plan.loop_of(id).is_some()
            {
                let logs = self.live_logs(&index, node, &mut consumer_in, &mut set);
                ctx.loop_logs.lock().unwrap().insert(id.clone(), logs);
            }
        }
        for t in &wiring.tables {
            if let (Some(split), Some(SplitSide::Home(inbox))) = (&plan.split, &self.split)
                && split.tables.contains(t)
            {
                let outs = table_out.remove(t).unwrap_or_default();
                let done = done_tx.remove(t).unwrap();
                let ranges = split.ranges.iter().map(|r| r.lo).collect();
                let (ctx2, table, inbox) = (ctx.clone(), t.clone(), inbox.clone());
                set.spawn(blamed(blame_table(&index, t), async move {
                    let merged = crate::execution::split::merge(
                        inbox,
                        table.clone(),
                        ranges,
                        ctx2.config.batch_rows,
                        outs,
                    );
                    let r = tokio::select! {
                        r = merged => r,
                        _ = ctx2.cancelled() => Err(Error::Cancelled),
                    };
                    if r.is_ok() {
                        ctx2.finished_at.lock().unwrap().insert(table);
                    }
                    let _ = done.send(r.is_ok());
                    r
                }));
                continue;
            }
            let stage = table::TableStage::new(
                &index,
                t,
                wiring.columns.get(t).cloned().unwrap_or_default(),
            )?;
            let input = table_in.remove(t).unwrap_or(table::Input::Stored);
            let outs = table_out.remove(t).unwrap_or_default();
            let done = done_tx.remove(t).unwrap();
            let (ctx2, table) = (ctx.clone(), t.clone());
            set.spawn(blamed(blame_table(&index, t), async move {
                let r = stage.run(ctx2.clone(), input, outs).await;
                if r.is_ok() {
                    ctx2.finished_at.lock().unwrap().insert(table);
                }
                let _ = done.send(r.is_ok());
                r
            }));
        }
        for id in &plan.listed {
            let node = index.node(id)?;
            let out = producer_out.remove(id);
            let op = blame(&index, id);
            match &node.kind {
                NodeKind::Call {
                    shape: Shape::ExpandStream,
                    row_table: Some(parent),
                    ..
                } if plan.loop_of(id).is_some() => {
                    let input = consumer_in
                        .remove(&format!("{id}<{parent}"))
                        .ok_or_else(|| Error::Planning(format!("{id} has no input")))?;
                    let stage = loop_rows::LoopRowsStage::new(&index, node)?;
                    let logs = self.live_logs(&index, node, &mut consumer_in, &mut set);
                    let ctx2 = ctx.clone();
                    set.spawn(blamed(op.clone(), async move {
                        stage.run(ctx2, input, logs, out).await
                    }));
                }
                NodeKind::Call {
                    shape: Shape::Expand | Shape::ExpandStream,
                    row_table: Some(parent),
                    ..
                } => {
                    let input = consumer_in
                        .remove(&format!("{id}<{parent}"))
                        .ok_or_else(|| Error::Planning(format!("{id} has no input")))?;
                    let stage = expand::ExpandStage::new(&ctx, &index, node)?;
                    let ctx2 = ctx.clone();
                    set.spawn(blamed(op.clone(), async move {
                        stage.run(ctx2, input, out).await
                    }));
                }
                NodeKind::Call {
                    shape: Shape::Source,
                    ..
                } if index.op_of(node).is_none_or(|o| o.options.resume.is_none()) => {
                    let stage = source::SourceStage::new(&ctx, &index, node)?;
                    let ctx2 = ctx.clone();
                    let tail = wiring
                        .listed_producer
                        .iter()
                        .find(|(t, p)| p.contains(id) && tailed.contains(t))
                        .map(|(t, _)| t.clone());
                    set.spawn(blamed(op.clone(), async move {
                        stage.run(ctx2.clone(), out).await?;
                        // Its rows are in Lance: the leases may end once they read this.
                        if let Some(t) = tail {
                            let v = ctx2.latest_version(&t).await?.unwrap_or(0);
                            ctx2.control.report_produced(&t, v).await?;
                        }
                        Ok(())
                    }));
                }
                NodeKind::Call {
                    shape: Shape::Row | Shape::RowStream,
                    ..
                } => {}
                NodeKind::Call {
                    shape: Shape::Actor,
                    ..
                } => {
                    let stage = actor::ActorStage::new(&ctx, &index, node)?;
                    let ctx2 = ctx.clone();
                    set.spawn(blamed(op.clone(), async move { stage.run(ctx2).await }));
                }
                // A source with `resume=` runs as a streaming call with no streams, which
                // restarts from its last yield of the resume type (design §5).
                NodeKind::Call { shape, .. }
                    if shape.is_single_call() || *shape == Shape::Source =>
                {
                    let stage = stream::StreamStage::new(&ctx, &index, node)?;
                    let logs = self.live_logs(&index, node, &mut consumer_in, &mut set);
                    let ctx2 = ctx.clone();
                    set.spawn(blamed(op.clone(), async move {
                        stage.run(ctx2, logs, out).await
                    }));
                }
                NodeKind::Call { shape, .. } => {
                    return Err(Error::Planning(format!(
                        "node {id}: {shape:?} calls (streaming, N→1, row+stream) are not implemented yet"
                    ))
                    .into());
                }
                NodeKind::Of { table: base, .. } => {
                    let input = consumer_in
                        .remove(&format!("{id}<{base}"))
                        .ok_or_else(|| Error::Planning(format!("{id} has no input")))?;
                    let stage = of::OfStage::new(&ctx, &index, node)?;
                    let ctx2 = ctx.clone();
                    set.spawn(blamed(op.clone(), async move {
                        stage.run(ctx2, input, out).await
                    }));
                }
                NodeKind::View { .. } => {
                    let stage = view::ViewStage::new(&ctx, &index, node)?;
                    let mut edges = Vec::new();
                    for t in view::streams(&index, &plan, node)? {
                        let rx = consumer_in
                            .remove(&format!("{id}<{t}"))
                            .ok_or_else(|| Error::Planning(format!("{id} has no input {t}")))?;
                        edges.push((t, rx));
                    }
                    let ctx2 = ctx.clone();
                    set.spawn(blamed(op.clone(), async move {
                        stage.run(ctx2, edges, out).await
                    }));
                }
                NodeKind::Graph { .. } => {}
            }
        }
        drop(consumer_in);
        drop(producer_out);

        let mut first_err: Option<Failure> = None;
        // A cancel ends every stage, whatever each one waits for (a worker, a backoff, a
        // table it reads).
        let mut cancel = std::pin::pin!(ctx.cancelled());
        loop {
            let r = tokio::select! {
                r = set.join_next() => match r {
                    Some(r) => r,
                    None => break,
                },
                _ = &mut cancel, if first_err.is_none() => {
                    first_err = Some(Error::Cancelled.into());
                    set.abort_all();
                    continue;
                }
            };
            let r = r
                .map_err(|e| Error::Worker(format!("stage panicked: {e}")).into())
                .and_then(|r| r);
            if let Err(e) = r
                && first_err.is_none()
            {
                first_err = Some(e);
                set.abort_all();
            }
        }
        // Batching queues hold the context through their dispatch: dropping them ends them.
        ctx.batchers.lock().unwrap().clear();
        let sinks: Vec<(String, Arc<CommitSink>)> = ctx.sinks.lock().unwrap().drain().collect();
        let closed = futures::future::join_all(sinks.into_iter().map(|(name, sink)| async {
            let r = match Arc::try_unwrap(sink) {
                Ok(s) => s.close().await.map(|_| ()),
                Err(s) => s.finish().await,
            };
            (name, r)
        }))
        .await;
        let caches: Vec<String> = closed
            .iter()
            .filter_map(|(name, _)| Some(name.strip_prefix("cache:")?.to_string()))
            .collect();
        // The key indexes of the caches written are folded while the calls are recorded.
        let control = &ctx.control;
        let index_caches = futures::future::join_all(caches.iter().map(|op| async move {
            if let Err(e) = control.index_cache(op).await {
                tracing::warn!("cache index for {op}: {e}");
            }
        }));
        for (name, r) in closed {
            if let Err(error) = r {
                let op = match name.strip_prefix("cache:") {
                    Some(op) => op.to_string(),
                    None => blame_table(&index, &name),
                };
                first_err.get_or_insert(Failure { op, error });
            }
        }
        // Coverage is recorded with the calls, all at once, once the job succeeded.
        let pending = match first_err.is_none()
            && !ctx.failed_rows.load(std::sync::atomic::Ordering::Relaxed)
        {
            true => std::mem::take(&mut *ctx.after_job.lock().unwrap()),
            false => Vec::new(),
        };
        let covered = futures::future::join_all(pending.iter().map(|p| async {
            if let Err(e) = p.record(&ctx).await {
                tracing::warn!(table = %p.table, "recording coverage: {e}");
            }
        }));
        // A loop is one call in `fg.calls` (design §3.10), its key the call key; a hit too.
        let ran = plan
            .loops
            .iter()
            .filter(|_| first_err.is_none() && !plan.follow);
        for (key, hit) in ran
            .map(|l| (l.key, false))
            .chain(hits.iter().map(|k| (*k, true)))
        {
            let now = crate::execution::stages::fg_catalog_now();
            ctx.system.call(fg_store::system::CallEvent {
                id: fg_core::new_call_id(),
                job: ctx.job_id.clone(),
                op: "loop".into(),
                op_key: String::new(),
                call_key: Some(key.to_hex()),
                partition: 0,
                worker: String::new(),
                attempt: 1,
                started: now,
                finished: Some(now),
                status: "succeeded".into(),
                rows_in: 1,
                rows_out: u64::from(!hit),
                rows_cached: u64::from(hit),
                cursor: None,
                gpu_seconds: 0.0,
                args: None,
                times: None,
            });
        }
        drop(stop_flushing);
        if let Err(e) = flusher.await.map_err(Error::storage).and_then(|r| r) {
            first_err.get_or_insert(e.into());
        }
        let blobs_indexed = ctx.tables.blobs_indexed();
        // A cancelled job does not wait for its records' commit log.
        let system = async {
            ctx.system.flush().await?;
            tokio::select! {
                biased;
                r = ctx.system.settle() => r,
                () = ctx.cancelled() => Ok(()),
            }
        };
        if let (Err(e), _, _, _) = tokio::join!(system, covered, index_caches, blobs_indexed) {
            first_err.get_or_insert(e.into());
        }
        if !ctx.disk_cached.is_empty()
            && let Err(e) = ctx.keep_data_files().await
        {
            tracing::warn!("disk cache of {}: {e}", ctx.job_id);
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

impl NodeRuntime {
    /// Live logs of a node's stream inputs produced in this job, each fed from its edge.
    fn live_logs(
        &self,
        index: &GraphIndex<'_>,
        node: &fg_protocol::NodeSpec,
        consumer_in: &mut HashMap<String, Receiver>,
        set: &mut JoinSet<Result<(), Failure>>,
    ) -> LiveLogs {
        let mut logs = HashMap::new();
        for arg in stream::stream_args(node) {
            let Some(mut rx) = consumer_in.remove(&format!("{}<{}", node.id, arg.table)) else {
                continue;
            };
            let log = Arc::new(fg_graph::streaming::LiveLog::new(&self.memory));
            // Later passes read the committed version, unless the rows or the column are
            // not stored: then every pass reads the log.
            let column_stored = match &arg.column {
                Some((c, _)) => index
                    .column_node(&arg.table, c)
                    .is_none_or(|n| index.stores(n)),
                None => index.unstored_columns(&arg.table).is_empty(),
            };
            let kept = match (
                index.producers(&arg.table).iter().all(|p| index.stores(p)),
                column_stored,
            ) {
                (false, _) => Kept::Nothing,
                (true, false) => Kept::Rows,
                (true, true) => Kept::All,
            };
            logs.insert(arg.table.clone(), (log.clone(), kept));
            set.spawn(blamed(blame(index, &node.id), async move {
                let r = async {
                    while let Some(m) = rx.recv().await? {
                        // An edit of a row already in the log rewrites it, and a running
                        // call that read past the edit rewinds (`StreamStage::attempt`).
                        if m.kind.is_deleted() {
                            let ids = crate::execution::util::strings(&m.batch, "_id");
                            log.delete(&ids.into_iter().flatten().collect())?;
                        } else {
                            log.push(m.batch)?;
                        }
                    }
                    Ok(())
                }
                .await;
                log.close();
                r
            }));
        }
        logs
    }
}

/// When a feedback loop stops its never-returning calls (design §3.10): once every call that
/// returns has returned, or every one still running reads only rows those calls produce
/// (the RL batcher after the trainer returned), so they are cancelled and the rest drains.
async fn watch_loop(ctx: Arc<Ctx>, i: usize, members: Vec<(String, Vec<String>)>) {
    let calls: Vec<String> = members.iter().map(|(n, _)| n.clone()).collect();
    let mut rxs: Vec<watch::Receiver<Option<bool>>> = {
        let done = ctx.calls_done.lock().unwrap();
        calls
            .iter()
            .filter_map(|c| done.get(c).map(|tx| tx.subscribe()))
            .collect()
    };
    loop {
        let finished: Vec<String> = {
            let done = ctx.calls_done.lock().unwrap();
            calls
                .iter()
                .filter(|c| done.get(*c).is_some_and(|tx| tx.borrow().is_some()))
                .cloned()
                .collect()
        };
        let running: Vec<&(String, Vec<String>)> = members
            .iter()
            .filter(|(n, _)| !finished.contains(n))
            .collect();
        let fed_only_by_rows = running
            .iter()
            .all(|(n, upstream)| upstream.iter().all(|u| u == n || finished.contains(u)));
        if !finished.is_empty() && fed_only_by_rows || running.is_empty() {
            ctx.loops_done[i].send_replace(true);
            return;
        }
        let changes = rxs.iter_mut().map(|rx| Box::pin(rx.changed()));
        let _ = futures::future::select_all(changes).await;
    }
}

/// For each call of a loop that returns (N→M, N→1): the other such calls upstream of it
/// inside the loop.
fn returning_calls(index: &GraphIndex<'_>, nodes: &BTreeSet<String>) -> Vec<(String, Vec<String>)> {
    let single = |id: &str| matches!(index.node(id).map(|n| &n.kind), Ok(NodeKind::Call { shape, .. }) if shape.is_single_call());
    nodes
        .iter()
        .filter(|n| single(n))
        .map(|n| {
            let mut seen = BTreeSet::new();
            let mut stack = vec![n.clone()];
            let mut upstream = Vec::new();
            while let Some(x) = stack.pop() {
                let Ok(node) = index.node(&x) else { continue };
                for d in index.deps(node) {
                    if !nodes.contains(d) || !seen.insert(d.to_string()) {
                        continue;
                    }
                    if single(d) {
                        upstream.push(d.to_string());
                    } else {
                        stack.push(d.to_string());
                    }
                }
            }
            (n.clone(), upstream)
        })
        .collect()
}

/// The writers of its table that `node` writes: itself, or each arm of a view copying tables.
fn writer_names(index: &GraphIndex<'_>, node: &str) -> Vec<String> {
    if let Some((name, _)) = index.writer_of(node) {
        return vec![name.to_string()];
    }
    match index.node(node).map(|n| &n.kind) {
        Ok(NodeKind::View { sources, .. }) => sources.iter().map(|a| a.name.clone()).collect(),
        _ => Vec::new(),
    }
}

/// The rank of the first writer `node` writes.
fn writer_rank(index: &GraphIndex<'_>, node: &str) -> u64 {
    if let Some((_, rank)) = index.writer_of(node) {
        return rank;
    }
    match index.node(node).map(|n| &n.kind) {
        Ok(NodeKind::View { sources, .. }) => sources.iter().map(|a| a.rank).min().unwrap_or(0),
        _ => 0,
    }
}

/// Which stages a job has and how they connect.
struct Wiring {
    /// Tables with a table stage.
    tables: BTreeSet<String>,
    /// Listed per-row column nodes per table.
    columns: BTreeMap<String, Vec<String>>,
    /// Table → listed nodes producing its rows (one, or its writers in rank order).
    listed_producer: BTreeMap<String, Vec<String>>,
    /// Table → listed nodes reading its rows through an edge.
    consumers: BTreeMap<String, Vec<String>>,
}

impl Wiring {
    /// Whether `node` gets `t`'s rows in table order: it reads `t` as a stream, or it is a
    /// row-local view whose own rows a listed node reads in order.
    fn reads_in_order(&self, index: &GraphIndex<'_>, node: &NodeSpec, t: &str) -> bool {
        if stream::stream_args(node).iter().any(|a| a.table == t) {
            return true;
        }
        let (NodeKind::View { .. }, Some(out)) = (&node.kind, index.table_of(&node.id)) else {
            return false;
        };
        self.consumers.get(out).is_some_and(|cs| {
            cs.iter()
                .filter_map(|c| index.node(c).ok())
                .any(|c| self.reads_in_order(index, c, out))
        })
    }

    fn new(index: &GraphIndex<'_>, plan: &JobPlan) -> Result<Wiring> {
        let mut w = Wiring {
            tables: BTreeSet::new(),
            columns: BTreeMap::new(),
            listed_producer: BTreeMap::new(),
            consumers: BTreeMap::new(),
        };
        // Tables with listed columns flow through their table stage, so a listed reader gets
        // their rows with those columns as they are computed.
        let computed_live: BTreeSet<String> = plan
            .listed
            .iter()
            .filter_map(|id| index.column_of(id).map(|(t, _)| t.to_string()))
            .collect();
        for id in &plan.listed {
            let node = index.node(id)?;
            // An actor writes its call log itself, behind the calls.
            let actor = matches!(
                node.kind,
                NodeKind::Call {
                    shape: Shape::Actor,
                    ..
                }
            );
            if let Some(t) = index.table_of(id).filter(|_| !actor) {
                w.tables.insert(t.to_string());
                let ps = w.listed_producer.entry(t.to_string()).or_default();
                ps.push(id.clone());
                ps.sort_by_key(|p| writer_rank(index, p));
            }
            if let NodeKind::Call {
                shape: Shape::Row | Shape::RowStream,
                row_table,
                ..
            } = &node.kind
            {
                let t = index
                    .column_of(id)
                    .map(|(t, _)| t.to_string())
                    .or_else(|| row_table.clone())
                    .ok_or_else(|| Error::Planning(format!("column node {id} has no table")))?;
                w.tables.insert(t.clone());
                w.columns.entry(t).or_default().push(id.clone());
            }
            if let NodeKind::View { .. } = &node.kind {
                for t in view::streams(index, plan, node)? {
                    w.tables.insert(t.clone());
                    let c = w.consumers.entry(t).or_default();
                    if !c.contains(id) {
                        c.push(id.clone());
                    }
                }
            }
            for input in index.inputs(node) {
                if !index.has_table(&input.table) {
                    continue;
                }
                w.tables.insert(input.table.clone());
                let live = plan.live_tables.contains(&input.table)
                    || computed_live.contains(&input.table)
                    || index
                        .producers(&input.table)
                        .iter()
                        .any(|p| plan.listed.contains(&p.id));
                let through_edge = match (&node.kind, input.kind) {
                    (
                        NodeKind::Call {
                            shape: Shape::Expand | Shape::ExpandStream,
                            ..
                        },
                        InputKind::Rows,
                    )
                    | (NodeKind::Of { .. }, InputKind::Of) => true,
                    (NodeKind::Call { shape, .. }, InputKind::Stream) => {
                        live && (shape.is_single_call()
                            || (matches!(shape, Shape::ExpandStream | Shape::RowStream)
                                && plan.loop_of(id).is_some()))
                    }
                    _ => false,
                };
                if through_edge {
                    let c = w.consumers.entry(input.table.clone()).or_default();
                    if !c.contains(id) {
                        c.push(id.clone());
                    }
                }
            }
        }
        for t in &plan.live_tables {
            w.tables.insert(t.clone());
        }
        // A table stage over a table nobody listed and nobody computes on needs no stage.
        let needed: BTreeSet<String> = w
            .tables
            .iter()
            .filter(|t| {
                w.listed_producer.contains_key(*t)
                    || w.columns.contains_key(*t)
                    || w.consumers.contains_key(*t)
                    || plan.live_tables.contains(*t)
            })
            .cloned()
            .collect();
        w.tables = needed;
        for t in &w.tables {
            if w.listed_producer.contains_key(t)
                && index
                    .producers(t)
                    .iter()
                    .any(|p| !plan.listed.contains(&p.id))
            {
                return Err(Error::Planning(format!("{t} has an unlisted producer")));
            }
        }
        Ok(w)
    }

    fn stored(&self, index: &GraphIndex<'_>, node: &str) -> bool {
        index.node(node).map(|n| index.stores(n)).unwrap_or(true)
    }
}

/// A `store=False` node runs inside the nodes that read it (design §3.4): when every listed
/// reader is a call that hits the cache, or is skipped itself, it does not run, unless
/// `refresh=` names its op.
async fn skip_unread(mut plan: JobPlan, control: &Arc<dyn ControlPlane>) -> Result<JobPlan> {
    if plan.follow {
        return Ok(plan);
    }
    let index = GraphIndex::new(&plan.graph)?;
    let refreshed = |node: &NodeSpec| {
        let producer = match &node.kind {
            NodeKind::Of { table, .. } => index.producers(table).first().copied(),
            _ => Some(node),
        };
        producer
            .and_then(|n| index.op_of(n))
            .is_some_and(|o| plan.refreshes(&o.name))
    };
    let mut hits = BTreeSet::new();
    for (id, call) in &plan.calls {
        let node = index.node(id)?;
        let refreshed = refreshed(node);
        if plan.listed.contains(id)
            && (index.stores(node) || index.table_of(id).is_none())
            && call.by.is_none()
            && plan.loop_of(id).is_none()
            && !refreshed
            && control
                .find_call(call.call_key)
                .await?
                .is_some_and(|c| c.status == fg_protocol::CallStatus::Succeeded)
        {
            hits.insert(id.clone());
        }
    }
    let mut skipped: BTreeSet<String> = BTreeSet::new();
    loop {
        let before = skipped.len();
        for id in &plan.listed {
            let node = index.node(id)?;
            let unstored = !index.stores(node) || index.projects_unstored(node);
            if !unstored || skipped.contains(id) || refreshed(node) {
                continue;
            }
            let Some(out) = index.table_of(id) else {
                continue;
            };
            let readers: Vec<&String> = plan
                .listed
                .iter()
                .filter(|r| {
                    index
                        .node(r)
                        .is_ok_and(|n| index.inputs(n).iter().any(|i| i.table == out))
                })
                .collect();
            let hit = |r: &&String| hits.contains(*r) || skipped.contains(*r);
            // A store=False view over fixed inputs, read only by views that do not stream
            // it: they compute it when they read it, so its own stage would compute it twice.
            let read_as_sql = match &node.kind {
                NodeKind::View { inputs, .. } => {
                    inputs.iter().all(|t| {
                        !plan.live_tables.contains(t)
                            && index
                                .producers(t)
                                .iter()
                                .all(|p| !plan.listed.contains(&p.id))
                    }) && readers.iter().all(|r| {
                        index.node(r).is_ok_and(|n| {
                            matches!(n.kind, NodeKind::View { .. })
                                && view::streams(&index, &plan, n)
                                    .is_ok_and(|s| !s.iter().any(|t| t == out))
                        })
                    })
                }
                _ => false,
            };
            if !readers.is_empty() && (read_as_sql || readers.iter().all(hit)) {
                skipped.insert(id.clone());
            }
        }
        if skipped.len() == before {
            break;
        }
    }
    plan.listed.retain(|id| !skipped.contains(id));
    Ok(plan)
}

/// A job's latest version of each table that only it changes while it runs: read with no
/// listing. Seeded from the plan's heads and its new tables (which have none); advanced by each
/// commit of the job. Loops and follow jobs read each round's or edit's latest, live
/// tables take edits, system tables and caches take other jobs' rows: those are listed.
/// A job split into partition leases has other leases writing its tables: it lists.
pub(crate) struct Known {
    versions: Mutex<HashMap<String, Option<u64>>>,
    tracked: std::collections::HashSet<String>,
}

impl Known {
    fn new(plan: &JobPlan) -> Known {
        let on = plan.loops.is_empty() && !plan.follow && plan.partition.is_none();
        let tracked: std::collections::HashSet<String> = plan
            .graph
            .tables
            .iter()
            .map(|t| t.name.clone())
            .filter(|t| on && !plan.live_tables.contains(t))
            .filter(|t| !t.starts_with("fg.") && fg_store::sql::project_table(t).is_none())
            .collect();
        // A table is known to have no version only when it is new in the plan.
        let versions = tracked
            .iter()
            .filter_map(|t| match plan.heads.get(t) {
                Some(v) => Some((t.clone(), Some(*v))),
                None => plan.new_tables.contains(t).then(|| (t.clone(), None)),
            })
            .collect();
        Known {
            versions: Mutex::new(versions),
            tracked,
        }
    }

    /// `Some(None)`: known to have no version; `None`: not known (list it).
    fn get(&self, table: &str) -> Option<Option<u64>> {
        self.versions.lock().unwrap().get(table).copied()
    }

    /// The version a listing found.
    fn learn(&self, table: &str, version: Option<u64>) {
        if self.tracked.contains(table) {
            self.versions
                .lock()
                .unwrap()
                .insert(table.to_string(), version);
        }
    }

    /// A version this job committed: its latest unless a later one is known.
    pub(crate) fn committed(&self, table: &str, version: u64) {
        if !self.tracked.contains(table) {
            return;
        }
        let mut versions = self.versions.lock().unwrap();
        let v = versions.entry(table.to_string()).or_insert(None);
        *v = Some(v.map_or(version, |o| o.max(version)));
    }
}
