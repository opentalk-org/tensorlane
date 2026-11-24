//! One project as the coordinator holds it: store, catalog, tables, the job coordinator and
//! the SQL engine, with the operations clients call. The in-process runtime (test mode)
//! and `fg server` both serve clients through this type, so the two modes share every
//! code path except how the plan reaches a node runtime.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{File, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use datafusion::execution::SendableRecordBatchStream;
use fg_core::{Error, Key, PartitionRange, Result};
use fg_protocol::{ControlPlane, GraphSpec, JobPlan, Progress, RunRequest};
use fg_store::catalog::{Catalog, WorkerRow, now_micros};
use fg_store::sql::{Params, SqlEngine};
use fg_store::system::{ErrorEvent, SystemWriter};
use fg_store::tables::Tables;
use fg_store::{Credentials, Store};
use tokio::sync::watch;

use crate::{Coordinator, JobOutcome};

/// The writes of one job to one table in a commit log: `(job, table)`, the entries' indexes
/// and their writes in log order.
/// Writes of one job to one table that become one commit, and the log entries they are.
struct LogGroup {
    job: String,
    members: Vec<usize>,
    writes: Vec<fg_store::partitions::Write>,
    prepared: bool,
}

/// Entries of a built log that are not in Lance: refused under a stale lease, or stale.
fn not_applied(built: &[fg_store::partitions::Built]) -> usize {
    built
        .iter()
        .filter(|b| !matches!(b, fg_store::partitions::Built::Applied(_)))
        .count()
}

/// Entries of a built log refused under a stale lease, for good.
fn refused(built: &[fg_store::partitions::Built]) -> usize {
    built
        .iter()
        .filter(|b| matches!(b, fg_store::partitions::Built::Refused(_)))
        .count()
}

/// Which lease generations the commit logs show were superseded, for building logs no
/// coordinator fenced: a generation of a job is stale when a log holds an entry of that job
/// under a higher generation over an overlapping partition range (a lease handed off or
/// re-leased), or, for writes of the job's own generation (no range), under a higher one
/// with no range either (the job leased again).
struct Superseded {
    /// Per job: every generation the logs (and the catalog's leases) name, with its range.
    leases: HashMap<String, Vec<(u64, Option<PartitionRange>)>>,
    /// Partition leases the catalog records as handed off or put back in the queue.
    moved: std::collections::HashSet<(String, u64)>,
}

impl Superseded {
    fn of<'a>(footers: impl Iterator<Item = &'a fg_store::partitions::LogFooter>) -> Superseded {
        let mut leases: HashMap<String, Vec<(u64, Option<PartitionRange>)>> = HashMap::new();
        for e in footers.flat_map(|f| &f.entries) {
            let known = leases.entry(e.job.clone()).or_default();
            if !known.contains(&(e.generation, e.partitions)) {
                known.push((e.generation, e.partitions));
            }
        }
        Superseded {
            leases,
            moved: Default::default(),
        }
    }

    /// A partition lease the catalog records; `moved`: handed off or put back in the queue.
    fn lease(&mut self, job: &str, generation: u64, range: PartitionRange, moved: bool) {
        let known = self.leases.entry(job.to_string()).or_default();
        if !known.contains(&(generation, Some(range))) {
            known.push((generation, Some(range)));
        }
        if moved {
            self.moved.insert((job.to_string(), generation));
        }
    }

    fn check(&self, job: &str, generation: u64) -> Result<()> {
        if self.moved.contains(&(job.to_string(), generation)) {
            return Err(Error::PermissionDenied(format!(
                "lease generation {generation} of {job}: the lease moved"
            )));
        }
        let leases = self.leases.get(job).map_or(&[][..], Vec::as_slice);
        // A generation only merged into others' entries has no range of its own here: no
        // log shows it superseded.
        for &(g, range) in leases.iter().filter(|l| l.0 == generation) {
            let newer = leases.iter().find(|&&(h, r)| {
                h > g
                    && match (range, r) {
                        (Some(a), Some(b)) => a.overlaps(&b),
                        (None, None) => true,
                        _ => false,
                    }
            });
            if let Some((h, _)) = newer {
                return Err(Error::PermissionDenied(format!(
                    "lease generation {g} of {job}: superseded by generation {h} in the commit logs"
                )));
            }
        }
        Ok(())
    }
}

pub struct ProjectHost {
    pub name: String,
    pub store: Store,
    pub catalog: Catalog,
    pub tables: Arc<Tables>,
    pub coordinator: Arc<Coordinator>,
    pub sql: Arc<SqlEngine>,
    /// Where the catalog is (node runtimes open it to read system tables and recipes).
    pub catalog_url: String,
    /// Final status of jobs started by this host, for `wait`.
    ends: Mutex<HashMap<String, watch::Sender<Option<String>>>>,
    /// Locks held on the jobs this process runs itself (`own`), released when it exits.
    owned: Mutex<HashMap<String, File>>,
    appends: Arc<crate::appends::Appends>,
    /// Held by a run of retention, so runs of one project never overlap.
    gc: tokio::sync::Mutex<()>,
    /// Per table, held from an edit's commit until it is announced: a journal drops an
    /// edit older than the latest it has, so edits reach every journal in commit order.
    edit_order: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

/// Test mode's fleet: its project, and this process as the one node runtime, holding every
/// running job.
struct InProcess {
    project: fg_store::system::ProjectRow,
    node: fg_store::system::NodeRow,
    coordinator: Arc<Coordinator>,
}

impl fg_store::system::Fleet for InProcess {
    fn projects(
        &self,
        _: fg_store::system::Scope,
    ) -> futures::future::BoxFuture<'_, Result<Vec<fg_store::system::ProjectRow>>> {
        Box::pin(async move { Ok(vec![self.project.clone()]) })
    }

    fn nodes(
        &self,
        _: fg_store::system::Scope,
    ) -> futures::future::BoxFuture<'_, Result<Vec<fg_store::system::NodeRow>>> {
        Box::pin(async move {
            let leases = self
                .coordinator
                .running()
                .into_keys()
                .map(|job| fg_store::system::LeaseRow {
                    org: self.project.org.clone(),
                    project: self.project.name.clone(),
                    job,
                    generation: None,
                    lo: None,
                    hi: None,
                })
                .collect();
            Ok(vec![fg_store::system::NodeRow {
                leases,
                ..self.node.clone()
            }])
        })
    }

    fn running(&self) -> futures::future::BoxFuture<'_, Result<fg_store::system::Running>> {
        Box::pin(async move { Ok(self.coordinator.running()) })
    }
}

/// Apply retention to `host` at each tick, until it is closed.
async fn collect_on(
    host: Weak<ProjectHost>,
    retention: Duration,
    ticks: impl futures::Stream<Item = ()>,
) {
    let mut ticks = std::pin::pin!(ticks);
    while futures::StreamExt::next(&mut ticks).await.is_some() {
        let Some(host) = host.upgrade() else {
            return;
        };
        match host.collect(retention).await {
            Ok(r) => tracing::info!(
                project = %host.name,
                versions = r.versions_removed,
                bytes = r.bytes_removed,
                "applied retention"
            ),
            Err(e) => tracing::warn!(project = %host.name, "applying retention failed: {e}"),
        }
    }
}

/// Whether a coordinator may have built part of a commit log before: it died in the middle
/// of the build, and some of the log's commits are in Lance (`fg_store::partitions::Mark`).
#[derive(Clone, Copy)]
enum Build {
    First,
    Again,
}

/// The catalog URL of a project: `catalog` if given (e.g. Postgres), else SQLite next to a
/// local store, else SQLite in the local cache directory.
fn catalog_url(project: &str, store: &Store, cache_dir: &Path, catalog: Option<&str>) -> String {
    if let Some(c) = catalog {
        return c.to_string();
    }
    match store.local_dir() {
        Some(d) => format!("sqlite://{}", d.join("_catalog.sqlite").display()),
        None => format!(
            "sqlite://{}",
            cache_dir.join(format!("{project}.sqlite")).display()
        ),
    }
}

impl ProjectHost {
    pub async fn open(
        project: &str,
        store_uri: &str,
        cache_dir: &Path,
        catalog: Option<&str>,
        credentials: Option<Arc<Credentials>>,
        memory: fg_core::Budget,
    ) -> Result<ProjectHost> {
        let store = Store::open_with(store_uri, cache_dir, credentials).await?;
        std::fs::create_dir_all(cache_dir)?;
        let url = catalog_url(project, &store, cache_dir, catalog);
        let catalog = Catalog::open(&url, project, store.uri()).await?;
        let catalog_url = url;
        let tables = Arc::new(Tables::new(store.clone()));
        tables.load_placement(&catalog).await?;
        fg_store::system::index_by_job(&tables).await?;
        let sql = Arc::new(SqlEngine::new(tables.clone(), catalog.clone(), memory));
        let coordinator = Arc::new(Coordinator::new(
            catalog.clone(),
            tables.clone(),
            sql.clone(),
        ));
        let host = ProjectHost {
            name: project.to_string(),
            store,
            catalog,
            tables,
            coordinator,
            sql,
            catalog_url,
            ends: Mutex::default(),
            owned: Mutex::default(),
            appends: Arc::default(),
            edit_order: Mutex::default(),
            gc: tokio::sync::Mutex::default(),
        };
        host.recover_logs().await?;
        Ok(host)
    }

    /// Serve the fleet tables of test mode, where this process runs everything with
    /// `budget` as its memory limit.
    pub async fn serve_in_process(&self, budget: &fg_core::Budget) -> Result<()> {
        let now = now_micros();
        let fleet = InProcess {
            project: fg_store::system::ProjectRow {
                org: fg_store::auth::LOCAL_ORG.into(),
                name: self.name.clone(),
                store: self.store.uri().to_string(),
                created: self.catalog.created().await?,
                opened: Some(now),
            },
            node: fg_store::system::NodeRow {
                id: "in-process".into(),
                host: fg_protocol::transport::tls::hostname().unwrap_or_default(),
                labels: vec![],
                cpu: std::thread::available_parallelism().map_or(1, |n| n.get()) as f64,
                gpu: fg_core::machine_gpus() as f64,
                memory: fg_core::machine_memory() as u64,
                budget: budget.limit() as u64,
                started: now,
                alive: true,
                leases: vec![],
                version: Some(fg_core::update::VERSION.into()),
            },
            coordinator: self.coordinator.clone(),
        };
        self.sql.serve_fleet(Arc::new(fleet));
        Ok(())
    }

    /// Apply retention now, one run at a time per project.
    pub async fn collect(&self, retention: Duration) -> Result<fg_store::cache::GcReport> {
        self.collect_now(retention, None).await
    }

    /// `fg gc [TARGET]`: retention, and retention 0 for `target` (a table or view,
    /// `cache:<op>`, or a job, dropped first).
    pub async fn collect_now(
        &self,
        retention: Duration,
        target: Option<&str>,
    ) -> Result<fg_store::cache::GcReport> {
        let _one = self.gc.lock().await;
        let now_for = match target {
            Some(t) => fg_store::cache::targets(&self.tables, &self.catalog, t).await?,
            None => BTreeSet::new(),
        };
        fg_store::cache::collect(&self.tables, &self.catalog, retention, &now_for).await
    }

    /// Apply retention (`FG_RETENTION`) every `GC_INTERVAL` while the host is open, from one
    /// interval on.
    pub fn retain(self: &Arc<Self>) -> Result<()> {
        let retention = fg_store::cache::retention(std::env::var("FG_RETENTION").ok().as_deref())?;
        let start = tokio::time::Instant::now() + fg_store::cache::GC_INTERVAL;
        let mut every = tokio::time::interval_at(start, fg_store::cache::GC_INTERVAL);
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let ticks = futures::stream::unfold(every, |mut every| async {
            every.tick().await;
            Some(((), every))
        });
        tokio::spawn(collect_on(Arc::downgrade(self), retention, ticks));
        Ok(())
    }

    /// Register a node runtime's commit log and build the Lance versions of its entries
    /// (logs of several nodes build at once; each table's writes stay in order).
    /// `rows_are(job, table)`: whether rows the log upserts can exist already.
    /// `fresh(job, table, generation)` fences them: an entry under a stale lease is never applied
    /// and its result is the error. Returns each entry's result, in log order. A built log
    /// keeps only its footer and these results, so a node retrying it gets them again.
    pub async fn compact_log(
        &self,
        path: &str,
        fresh: impl Fn(&str, &str, u64) -> Result<()>,
        rows_are: impl Fn(&str, &str) -> fg_store::partitions::Rows,
    ) -> Result<Vec<fg_store::partitions::Built>> {
        self.build_log(path, Build::First, fresh, rows_are).await
    }

    async fn build_log(
        &self,
        path: &str,
        build: Build,
        fresh: impl Fn(&str, &str, u64) -> Result<()>,
        rows_are: impl Fn(&str, &str) -> fg_store::partitions::Rows,
    ) -> Result<Vec<fg_store::partitions::Built>> {
        let started = std::time::Instant::now();
        let (footer, log) = fg_store::partitions::read_log(&self.store, path).await?;
        if let Some(built) = footer.built {
            let rejected = not_applied(&built);
            self.catalog
                .record_log(path, &footer.node, built.len() - rejected, rejected)
                .await?;
            return Ok(built);
        }
        tracing::debug!(%path, "building a commit log");
        // A stale lease's entries go whole: its system records (fg.calls, fg.logs) with them,
        // and the cells it shares an entry with other leases' (each comes again alone).
        let mut stale: HashMap<(&str, u64), String> = HashMap::new();
        for e in &footer.entries {
            for g in e.generations() {
                if let Err(err) = fresh(&e.job, &e.table, g) {
                    stale.insert((e.job.as_str(), g), err.to_string());
                    break;
                }
            }
        }
        let verdicts: Vec<std::result::Result<(), String>> = footer
            .entries
            .iter()
            .map(|e| {
                match e
                    .generations()
                    .find_map(|g| stale.get(&(e.job.as_str(), g)))
                {
                    Some(err) => Err(err.clone()),
                    None => Ok(()),
                }
            })
            .collect();
        let fresh = fg_store::partitions::read_entries(&log, &footer, |i, _| verdicts[i].is_ok());
        let fresh_index: Vec<usize> = (0..verdicts.len())
            .filter(|&i| verdicts[i].is_ok())
            .collect();
        let mut out: Vec<fg_store::partitions::Built> = verdicts
            .iter()
            .map(|v| match v {
                Ok(()) => fg_store::partitions::Built::Applied(None),
                Err(e) => fg_store::partitions::Built::Refused(e.clone()),
            })
            .collect();
        // Consecutive row writes of one job to one table become one commit; each prepared
        // write is its own (it alone is stale when its files are). Each table's commits run
        // in log order; tables are independent of each other.
        let (node, seq) = (footer.node.as_str(), footer.seq);
        let lanes_built = async {
            let mut lanes: Vec<(String, Vec<LogGroup>)> = Vec::new();
            for ((e, w), i) in fresh?.into_iter().zip(fresh_index) {
                let prepared = matches!(w, fg_store::partitions::Write::Prepared(_));
                let lane = match lanes.iter().position(|l| l.0 == e.table) {
                    Some(l) => &mut lanes[l].1,
                    None => {
                        lanes.push((e.table.clone(), Vec::new()));
                        &mut lanes.last_mut().unwrap().1
                    }
                };
                match lane.last_mut() {
                    Some(g) if !prepared && !g.prepared && g.job == e.job => {
                        g.members.push(i);
                        g.writes.push(w);
                    }
                    _ => lane.push(LogGroup {
                        job: e.job,
                        members: vec![i],
                        writes: vec![w],
                        prepared,
                    }),
                }
            }
            futures::future::try_join_all(lanes.into_iter().map(|(table, groups)| {
                let rows_are = &rows_are;
                async move {
                    let done = match build {
                        Build::First => HashMap::new(),
                        Build::Again => {
                            fg_store::partitions::built_marks(&self.tables, &table, node, seq)
                                .await?
                        }
                    };
                    let appends = crate::appends::append_only(&table)
                        && groups.iter().all(|g| {
                            g.writes
                                .iter()
                                .all(|w| matches!(w, fg_store::partitions::Write::Append(_)))
                        });
                    if appends {
                        return self
                            .append_lane(&table, groups, node, seq, build, &done)
                            .await;
                    }
                    let mut results = Vec::new();
                    for g in groups {
                        let rows = rows_are(&g.job, &table);
                        let mark = fg_store::partitions::Mark {
                            node: node.to_string(),
                            seq,
                            entries: g.members.clone(),
                        };
                        let applied = match fg_store::partitions::apply(
                            &self.tables,
                            &table,
                            g.writes,
                            rows,
                            Some((&mark, &done)),
                        )
                        .await
                        {
                            Ok(a) => a,
                            Err(e) if g.prepared && fg_store::tables::is_stale(&e) => {
                                let stale = fg_store::partitions::Built::Stale(e.to_string());
                                results.extend(g.members.into_iter().map(|m| (m, stale.clone())));
                                continue;
                            }
                            Err(e) => return Err(e),
                        };
                        let system = table.starts_with("cache:") || table.starts_with("fg.");
                        if applied.version.is_some() {
                            self.tables.appended(&table);
                        }
                        let recorded = match (build, applied.version) {
                            (Build::Again, Some(v)) if !system => {
                                self.catalog.commits_of(&table, v).await? > 0
                            }
                            _ => false,
                        };
                        if let Some(v) = applied.version
                            && !system
                            && !recorded
                        {
                            self.coordinator
                                .committed(fg_protocol::CommitRecord {
                                    job_id: g.job,
                                    table: table.clone(),
                                    lance_version: v,
                                    rows: applied.rows,
                                    columns: applied.columns,
                                })
                                .await?;
                        }
                        let done = fg_store::partitions::Built::Applied(applied.version);
                        results.extend(g.members.into_iter().map(|m| (m, done.clone())));
                    }
                    Ok::<_, Error>(results)
                }
            }))
            .await
        };
        let built = match lanes_built.await {
            Ok(built) => built,
            // A failed build is final, as for its node, whose commits fail: no later open of
            // the project builds the log again. Lanes that finished are in Lance anyway.
            Err(e) => {
                let failed =
                    fg_store::partitions::Built::Refused(format!("building the log failed: {e}"));
                let failed = vec![failed; footer.entries.len()];
                fg_store::partitions::seal_log(&self.store, path, footer, failed).await?;
                return Err(e);
            }
        };
        for (m, b) in built.into_iter().flatten() {
            out[m] = b;
        }
        let rejected = not_applied(&out);
        let entries = footer.entries.len();
        let node = footer.node.clone();
        fg_store::partitions::seal_log(&self.store, path, footer, out.clone()).await?;
        self.catalog
            .record_log(path, &node, entries - rejected, rejected)
            .await?;
        let fenced = refused(&out);
        if fenced > 0 {
            tracing::warn!(%path, refused = fenced, "refused log entries under stale leases");
        }
        if rejected > fenced {
            tracing::debug!(%path, stale = rejected - fenced, "log entries prepared on an older version go again");
        }
        tracing::debug!(%path, entries, ms = started.elapsed().as_millis() as u64, "built a commit log into Lance");
        Ok(out)
    }

    /// A log's writes to an append-only table (`appends::append_only`), all appends: one
    /// commit, joined with other logs' on a first build. Returns each entry's result.
    async fn append_lane(
        &self,
        table: &str,
        groups: Vec<LogGroup>,
        node: &str,
        seq: u64,
        build: Build,
        done: &fg_store::partitions::Done,
    ) -> Result<Vec<(usize, fg_store::partitions::Built)>> {
        let mark = fg_store::partitions::Mark {
            node: node.to_string(),
            seq,
            entries: groups.iter().flat_map(|g| g.members.clone()).collect(),
        };
        let entries = mark.entries.clone();
        let rows: Vec<arrow_array::RecordBatch> = groups
            .into_iter()
            .flat_map(|g| g.writes)
            .filter_map(|w| match w {
                fg_store::partitions::Write::Append(b) => Some(b),
                _ => None,
            })
            .collect();
        let version = match (build, mark.done(done, 0)) {
            (Build::First, _) => {
                let appended = self.appends.append(&self.tables, table, rows, mark).await?;
                if appended.first && appended.version.is_some() {
                    self.tables.appended(table);
                }
                appended.version
            }
            (Build::Again, Some(v)) => Some(v),
            (Build::Again, None) => {
                let properties = fg_store::partitions::marks_property([(&mark, 0)]);
                let v = self
                    .tables
                    .append_rows_with(table, rows, properties)
                    .await?;
                if v.is_some() {
                    self.tables.appended(table);
                }
                v
            }
        };
        let built = fg_store::partitions::Built::Applied(version);
        Ok(entries.into_iter().map(|e| (e, built.clone())).collect())
    }

    /// Bring the catalog up to date with the store's commit logs when a project opens: an
    /// empty catalog is rebuilt from them (`rebuild`), and every log no coordinator built
    /// (it died between a node's PUT and the build) is built now, in the order the logs
    /// were written, fenced by the logs themselves (`Superseded`). A node retrying such a
    /// log gets its results, as for any built log.
    async fn recover_logs(&self) -> Result<()> {
        let is_log = |p: &String| p.ends_with(".fglog");
        if self.catalog.tables().await?.is_empty() {
            let paths: Vec<String> = self
                .store
                .list_objects(fg_store::partitions::LOG_DIR)
                .await?;
            let paths: Vec<String> = paths.into_iter().filter(is_log).collect();
            if paths.is_empty() {
                return Ok(());
            }
            let footers = self.footers(&paths).await?;
            self.rebuild(&footers).await?;
            let superseded = Superseded::of(footers.iter().map(|(_, f)| f));
            return self.build_unbuilt(&footers, &superseded).await;
        }
        // With a catalog: each node's logs after its newest registered one. A node waits for
        // a log's reply before it writes the next, so these are few: the unbuilt one, and logs
        // refused whole.
        let last: HashMap<String, String> = self
            .catalog
            .last_logs()
            .await?
            .into_iter()
            .filter_map(|p| Some((p.rsplit_once('/')?.0.to_string(), p)))
            .collect();
        let mut paths = Vec::new();
        for dir in self.store.list_dirs(fg_store::partitions::LOG_DIR).await? {
            let listed = match last.get(&dir) {
                Some(after) => self.store.list_objects_after(&dir, after).await?,
                None => self.store.list_objects(&dir).await?,
            };
            paths.extend(listed.into_iter().filter(is_log));
        }
        let footers = self.footers(&paths).await?;
        if footers.iter().all(|(_, f)| f.built.is_some()) {
            return Ok(());
        }
        // Their fence: these logs, and the catalog's partition leases of their jobs.
        let mut superseded = Superseded::of(footers.iter().map(|(_, f)| f));
        let count = self.catalog.partitions(None).await?;
        let mut jobs: Vec<&str> = footers
            .iter()
            .filter(|(_, f)| f.built.is_none())
            .flat_map(|(_, f)| f.entries.iter().map(|e| e.job.as_str()))
            .collect();
        jobs.sort_unstable();
        jobs.dedup();
        for job in jobs {
            for (generation, lo, hi, status) in self.catalog.leases(job).await? {
                let range = PartitionRange { count, lo, hi };
                superseded.lease(
                    job,
                    generation,
                    range,
                    matches!(status.as_str(), "moved" | "requeued"),
                );
            }
        }
        self.build_unbuilt(&footers, &superseded).await
    }

    /// Build the logs among `footers` no coordinator built, in the order they were written.
    async fn build_unbuilt(
        &self,
        footers: &[(String, fg_store::partitions::LogFooter)],
        superseded: &Superseded,
    ) -> Result<()> {
        let mut unbuilt: Vec<&(String, fg_store::partitions::LogFooter)> =
            footers.iter().filter(|(_, f)| f.built.is_none()).collect();
        unbuilt.sort_by_key(|(path, f)| (f.written, f.seq, path.clone()));
        for (path, f) in unbuilt {
            for e in &f.entries {
                if !e.table.starts_with("cache:")
                    && !e.table.starts_with("fg.")
                    && self.catalog.table(&e.table).await?.is_none()
                {
                    self.catalog.ensure_table(&e.table, "op_output").await?;
                }
            }
            let built = self
                .build_log(
                    path,
                    Build::Again,
                    |job, _, generation| superseded.check(job, generation),
                    |_, _| fg_store::partitions::Rows::MayExist,
                )
                .await?;
            tracing::warn!(%path, entries = built.len(), refused = refused(&built), "built a commit log no coordinator built before");
        }
        Ok(())
    }

    /// The footers of the logs at `paths`, in that order.
    async fn footers(
        &self,
        paths: &[String],
    ) -> Result<Vec<(String, fg_store::partitions::LogFooter)>> {
        use futures::{StreamExt, TryStreamExt};
        futures::stream::iter(paths.iter().cloned().map(|p| {
            let store = self.store.clone();
            async move {
                let (footer, _) = fg_store::partitions::read_footer(&store, &p).await?;
                Ok::<_, Error>((p, footer))
            }
        }))
        .buffered(32)
        .try_collect()
        .await
    }

    /// Rebuild the catalog's records from the store (design §7: logs are self-describing):
    /// tables from the datasets (op outputs when a log wrote them), their versions from
    /// Lance with the job and columns of the log entries that made them, the jobs that wrote
    /// them (succeeded when they tagged an output) with the code keys and `limit=` their
    /// entries carry, and the log index of the built logs.
    async fn rebuild(&self, footers: &[(String, fg_store::partitions::LogFooter)]) -> Result<()> {
        use std::collections::{BTreeMap, BTreeSet};
        let mut written: BTreeSet<String> = Default::default();
        let mut jobs: BTreeMap<String, (i64, i64)> = Default::default();
        let mut codes: BTreeSet<(&str, &str, &str, &str)> = Default::default();
        let mut limited: BTreeSet<&str> = Default::default();
        // Per table, the job and the computed columns of each version the logs made.
        type Made<'a> = (&'a str, Option<Vec<String>>);
        let mut made: BTreeMap<&str, BTreeMap<u64, Made>> = Default::default();
        for (path, footer) in footers {
            for e in &footer.entries {
                written.insert(e.table.clone());
                let span = jobs
                    .entry(e.job.clone())
                    .or_insert((footer.written, footer.written));
                span.0 = span.0.min(footer.written);
                span.1 = span.1.max(footer.written);
                for (part, code) in &e.codes {
                    codes.insert((&e.job, &e.table, part, code));
                }
                if e.limited {
                    limited.insert(&e.job);
                }
            }
            for (e, b) in footer.entries.iter().zip(footer.built.iter().flatten()) {
                if let fg_store::partitions::Built::Applied(Some(v)) = b {
                    let at = made.entry(&e.table).or_default();
                    let columns = match at.remove(v) {
                        Some((_, before)) => {
                            fg_store::partitions::cell_columns([before, e.columns.clone()])
                        }
                        None => e.columns.clone(),
                    };
                    at.insert(*v, (&e.job, columns));
                }
            }
            if let Some(built) = footer.built.as_deref() {
                let rejected = not_applied(built);
                self.catalog
                    .record_log(path, &footer.node, built.len() - rejected, rejected)
                    .await?;
            }
        }
        let mut names: std::collections::BTreeSet<String> = Default::default();
        for p in self.store.list_objects("tables").await? {
            if let Some(name) = p
                .strip_prefix("tables/")
                .and_then(|r| r.split('/').next())
                .and_then(|d| d.strip_suffix(".lance"))
            {
                names.insert(name.to_string());
            }
        }
        let mut tagged: std::collections::BTreeSet<String> = Default::default();
        for name in &names {
            let kind = if written.contains(name) {
                "op_output"
            } else {
                "editable"
            };
            self.catalog.ensure_table(name, kind).await?;
            for (version, tags) in self.tables.history(name).await? {
                let tag = tags.iter().find(|t| t.starts_with("job-"));
                if let Some(j) = tag {
                    tagged.insert(j.clone());
                }
                let (job, columns) = match made.get(name.as_str()).and_then(|m| m.get(&version)) {
                    Some((job, columns)) => (Some(*job), columns.as_deref()),
                    None => (tag.map(String::as_str), None),
                };
                self.catalog
                    .record_commit(name, version, job, 0, columns)
                    .await?;
            }
        }
        for (id, (first, last)) in &jobs {
            let ok = tagged.contains(id);
            self.catalog
                .insert_job(&fg_store::catalog::JobRow {
                    id: id.clone(),
                    name: None,
                    status: if ok { "succeeded" } else { "failed" }.into(),
                    submitted: *first,
                    started: Some(*first),
                    finished: Some(*last),
                    git_commit: None,
                    git_dirty_hash: None,
                    bundle: None,
                    client_host: None,
                    targets: "[]".into(),
                    pinned: false,
                    inputs: "[]".into(),
                    error: (!ok).then(|| "rebuilt from commit logs: no output tagged".to_string()),
                })
                .await?;
        }
        for (job, table, part, code) in codes {
            self.catalog.restore_code(job, table, part, code).await?;
        }
        for job in limited {
            self.catalog.mark_limited(job).await?;
        }
        tracing::warn!(
            logs = footers.len(),
            tables = names.len(),
            jobs = jobs.len(),
            "rebuilt an empty catalog from the store's commit logs"
        );
        Ok(())
    }

    pub fn control(&self) -> Arc<dyn ControlPlane> {
        self.coordinator.clone()
    }

    /// Declare an editable table (`p.table(name)`), kept in the store root at `location`
    /// (`None`: the project's store).
    /// `p.table(name)`: an editable table unless the project has `table` as another kind
    /// (an op's output, a view), which it returns.
    /// Declare `table` (editable unless the project has it as an op's output or a view):
    /// its kind when it is not editable, and whether machines keep it in their disk cache:
    /// `disk_cache` when given, else as set before.
    pub async fn declare(
        &self,
        table: &str,
        location: Option<&str>,
        disk_cache: Option<bool>,
    ) -> Result<(Option<String>, bool)> {
        let kind = match self.catalog.table(table).await? {
            Some(t) => (t.kind != "editable").then_some(t.kind),
            None => {
                self.catalog.ensure_table(table, "editable").await?;
                None
            }
        };
        self.place(table, location).await?;
        if let Some(kept) = disk_cache {
            self.catalog.set_disk_cached(table, kept).await?;
        }
        Ok((kind, self.catalog.disk_cached().await?.contains(table)))
    }

    /// The store root a definition names (`store=` a URI), created if this is the first
    /// one to name it, and checked: this process must see it and write it. Returns its
    /// root (its URI is a local directory's absolute path); `None` for the project's own
    /// store.
    pub async fn open_store(&self, uri: &str) -> Result<Option<Arc<Store>>> {
        let known: HashMap<String, String> = self.catalog.stores().await?.into_iter().collect();
        let s = self
            .tables
            .attach(
                uri,
                known.get(uri).map(String::as_str),
                self.catalog.project(),
            )
            .await?;
        if s.uri() == self.store.uri() {
            return Ok(None);
        }
        match known.get(s.uri()) {
            Some(id) if id != s.id() => {
                return Err(Error::Definition(format!(
                    "store {uri}: it holds store_id {}, but the project's store {} there is {id}: \
                     another store is at that path now",
                    s.id(),
                    s.uri()
                )));
            }
            Some(_) => {}
            None => self.catalog.record_store(s.uri(), s.id()).await?,
        }
        Ok(Some(s))
    }

    /// Keep `name` (a table or `cache:<op>`) in the store root at `location` (`None`: the
    /// project's store), moving what it holds there if it was kept elsewhere.
    async fn place(&self, name: &str, location: Option<&str>) -> Result<()> {
        let current = self.catalog.locations().await?;
        if current.get(name).map(String::as_str) == location {
            return Ok(());
        }
        let to = match location {
            Some(uri) => self.open_store(uri).await?,
            None => None,
        };
        let uri = to.as_ref().map(|s| s.uri().to_string());
        let copied = self.tables.relocate(name, to).await?;
        if copied > 0 {
            tracing::info!(%name, to = uri.as_deref().unwrap_or(self.store.uri()), copied, "moved to another store");
        }
        self.catalog.set_location(name, uri.as_deref()).await
    }

    /// The store roots other than the project's that `graph`'s datasets are in: where its
    /// definitions put them (`store=`), and for tables it does not define, where the
    /// catalog has them.
    pub async fn plan_stores(
        &self,
        graph: &fg_protocol::GraphSpec,
    ) -> Result<std::collections::BTreeMap<String, fg_protocol::StoreUse>> {
        let kept = self.catalog.locations().await?;
        let mut at: Vec<(String, Option<String>)> = graph
            .tables
            .iter()
            .map(|t| match t.source {
                fg_protocol::TableSource::Existing => (t.name.clone(), kept.get(&t.name).cloned()),
                _ => (t.name.clone(), t.location.clone()),
            })
            .collect();
        at.extend(
            graph
                .ops
                .iter()
                .filter(|o| o.options.store)
                .map(|o| (format!("cache:{}", o.name), o.location.clone())),
        );
        let mut out: std::collections::BTreeMap<String, fg_protocol::StoreUse> = Default::default();
        for (name, uri) in at {
            let Some(uri) = uri else { continue };
            if !out.contains_key(&uri) {
                let Some(s) = self.open_store(&uri).await? else {
                    continue;
                };
                out.insert(
                    uri.clone(),
                    fg_protocol::StoreUse {
                        id: s.id().to_string(),
                        datasets: Default::default(),
                    },
                );
            }
            out.get_mut(&uri).expect("inserted").datasets.insert(name);
        }
        Ok(out)
    }

    /// Record where every dataset a job's graph writes lives, moving those whose `store=`
    /// changed (design §8).
    async fn place_graph(&self, graph: &fg_protocol::GraphSpec) -> Result<()> {
        let kept = self.catalog.disk_cached().await?;
        for t in &graph.tables {
            if !matches!(t.source, fg_protocol::TableSource::Existing) {
                self.place(&t.name, t.location.as_deref()).await?;
                if t.named && t.disk_cache != kept.contains(&t.name) {
                    self.catalog.set_disk_cached(&t.name, t.disk_cache).await?;
                }
            }
        }
        for o in graph.ops.iter().filter(|o| o.options.store) {
            self.place(&format!("cache:{}", o.name), o.location.as_deref())
                .await?;
        }
        self.tables.load_placement(&self.catalog).await
    }

    /// The `index=` columns of a table at its definition (`p.table`, `p.view`): a column of
    /// the wrong type fails here, and the BTREEs of an existing table are built at once.
    pub async fn set_index(&self, table: &str, columns: &[String]) -> Result<()> {
        self.tables.set_index(table, columns, None).await
    }

    /// Record the definition of a view that stores no rows (`store=False`), so `p.sql` can
    /// compute it when read.
    pub async fn define_view(&self, name: &str, sql: &str, params: &str) -> Result<()> {
        self.catalog.ensure_table(name, "view").await?;
        self.catalog
            .define_view(&fg_store::catalog::ViewRow {
                name: name.to_string(),
                sql: sql.to_string(),
                params: params.to_string(),
                stored: false,
            })
            .await
    }

    /// A client's edit of an editable table, run in this process (test mode). On a cluster
    /// the data node runs it, and calls `reserve` and `commit_edit` here.
    pub async fn edit(
        &self,
        table: &str,
        req: fg_store::tables::EditRequest,
    ) -> Result<Option<u64>> {
        let batch: Vec<_> = req.batch().into_iter().collect();
        self.tables.settle_blobs(table, &batch).await?;
        self.tables.edit(self, table, req).await
    }

    /// Declare an editable table and reserve `n` positions; the first one.
    pub async fn reserve(&self, table: &str, n: u64) -> Result<u64> {
        self.catalog.ensure_table(table, "editable").await?;
        Ok(self.catalog.reserve_positions(table, n as i64).await? as u64)
    }

    /// Commit an edit written by the process holding its rows, record it, and `announce`
    /// its version, before the next edit of its table commits.
    pub async fn commit_edit(
        &self,
        edit: fg_store::tables::Edit,
        announce: impl AsyncFnOnce(u64),
    ) -> Result<fg_store::tables::Committed> {
        let (table, rows, positions) = (edit.table.clone(), edit.rows, edit.positions);
        let order = self
            .edit_order
            .lock()
            .unwrap()
            .entry(table.clone())
            .or_default()
            .clone();
        let _order = order.lock().await;
        let committed = self.tables.commit_edit(edit).await?;
        if let fg_store::tables::Committed::Version(v) = &committed {
            if let Some(n) = positions {
                let current = self.catalog.table(&table).await?.map_or(0, |t| t.next_pos);
                if (current as u64) < n {
                    self.catalog
                        .reserve_positions(&table, n as i64 - current)
                        .await?;
                }
            }
            if let Some(v) = v {
                self.catalog
                    .record_commit(&table, *v, None, rows, None)
                    .await?;
                self.tables.appended(&table);
                announce(*v).await;
            }
        }
        Ok(committed)
    }

    /// Plan a job. The caller runs the plan (in-process or by leasing it to a node) and
    /// reports its end with `finish`.
    pub async fn plan(&self, mut req: RunRequest) -> Result<JobPlan> {
        fg_store::sql::resolve_writers(&self.catalog, &mut req.graph).await?;
        // The job's code bundle and every literal's files are in the store before any node
        // reads them: they are written while the job is planned.
        let (settled, planned) = futures::join!(self.store.blobs().settle(), async {
            self.place_graph(&req.graph).await?;
            let stores = self.plan_stores(&req.graph).await?;
            Ok::<_, Error>((stores, self.coordinator.submit(req).await?))
        });
        let (stores, mut plan) = planned?;
        if let Err(e) = settled {
            // Submitted, the job is running in the catalog: it ends, failed.
            let why = format!("storing the job's code: {e}");
            self.record_error(&plan.job_id, e.kind(), &why).await;
            self.finish(&plan.job_id, JobOutcome::Failed(why)).await?;
            return Err(e);
        }
        plan.stores = stores;
        self.ends
            .lock()
            .unwrap()
            .insert(plan.job_id.clone(), watch::channel(None).0);
        Ok(plan)
    }

    /// Where the processes that run jobs themselves (test mode) lock one file per job: next
    /// to a SQLite catalog, the only kind such processes share.
    fn owners_dir(&self) -> Option<PathBuf> {
        let path = Path::new(self.catalog_url.strip_prefix("sqlite://")?);
        Some(path.parent()?.join("_running"))
    }

    /// Mark `job_id` as run by this process until it finishes or the process exits, so that
    /// `fail_orphans` in another process can tell.
    pub fn own(&self, job_id: &str) -> Result<()> {
        let Some(dir) = self.owners_dir() else {
            return Ok(());
        };
        std::fs::create_dir_all(&dir)?;
        let f = File::create(dir.join(job_id))?;
        f.try_lock().map_err(|e| Error::Io(e.into()))?;
        self.owned.lock().unwrap().insert(job_id.to_string(), f);
        Ok(())
    }

    /// Fail the queued and running jobs whose process exited without finishing them.
    pub async fn fail_orphans(&self) -> Result<()> {
        let Some(dir) = self.owners_dir() else {
            return Ok(());
        };
        const WHY: &str = "the process that ran this job exited before the job ended";
        let system = SystemWriter::new(self.tables.clone(), None);
        for job in self.catalog.jobs().await? {
            if !matches!(job.status.as_str(), "queued" | "running") {
                continue;
            }
            let path = dir.join(&job.id);
            let Ok(f) = File::open(&path) else { continue };
            match f.try_lock() {
                Ok(()) => {}
                Err(TryLockError::WouldBlock) => continue,
                Err(TryLockError::Error(e)) => return Err(Error::Io(e)),
            }
            // Another process may have failed it between the listing and the lock.
            if !self
                .catalog
                .job(&job.id)
                .await?
                .is_some_and(|j| matches!(j.status.as_str(), "queued" | "running"))
            {
                continue;
            }
            self.catalog
                .set_job_status(&job.id, "failed", Some(WHY))
                .await?;
            system.error(ErrorEvent {
                job: job.id.clone(),
                op: String::new(),
                call: None,
                row_id: None,
                attempts: 1,
                error_type: "ClientDied".into(),
                message: WHY.into(),
                traceback: String::new(),
                time: now_micros(),
            });
            std::fs::remove_file(&path)?;
        }
        system.settle().await
    }

    /// The `fg.errors` row of an error that ends a job and no op caused.
    async fn record_error(&self, job_id: &str, error_type: &str, message: &str) {
        let system = SystemWriter::new(self.tables.clone(), None);
        system.error(ErrorEvent {
            job: job_id.to_string(),
            op: String::new(),
            call: None,
            row_id: None,
            attempts: 1,
            error_type: error_type.into(),
            message: message.into(),
            traceback: String::new(),
            time: now_micros(),
        });
        if let Err(e) = system.settle().await {
            tracing::warn!(job = %job_id, "recording the failure of a job: {e}");
        }
    }

    /// Record the end of a job and wake its waiters.
    pub async fn finish(&self, job_id: &str, outcome: JobOutcome) -> Result<()> {
        let recorded = self.coordinator.record_outputs(job_id).await;
        let outcome = match (&recorded, outcome) {
            (Err(e), JobOutcome::Succeeded | JobOutcome::Partial | JobOutcome::Cancelled) => {
                let why = format!("recording the job's outputs: {e}");
                self.record_error(job_id, e.kind(), &why).await;
                JobOutcome::Failed(why)
            }
            (Ok(progress), JobOutcome::Succeeded) => rows_outcome(progress),
            (_, outcome) => outcome,
        };
        let status = match &outcome {
            JobOutcome::Succeeded => "succeeded",
            JobOutcome::Partial => "partial",
            JobOutcome::Failed(_) => "failed",
            JobOutcome::Cancelled => "cancelled",
        };
        let r = self
            .coordinator
            .finish(job_id, &outcome)
            .await
            .and(recorded.map(|_| ()));
        if self.owned.lock().unwrap().remove(job_id).is_some()
            && let Some(dir) = self.owners_dir()
        {
            let _ = std::fs::remove_file(dir.join(job_id));
        }
        if self.owned.lock().unwrap().is_empty() {
            self.store.release_disk_cache()?;
        }
        if let Some(tx) = self.ends.lock().unwrap().get(job_id) {
            tx.send_replace(Some(status.to_string()));
        }
        r
    }

    /// `(status, error)` of a job.
    pub async fn status(&self, job_id: &str) -> Result<(String, Option<String>)> {
        let j = self
            .catalog
            .job(job_id)
            .await?
            .ok_or_else(|| self.not_ours(&format!("job {job_id}")))?;
        Ok((j.status, j.error))
    }

    /// What `p.job`, `p.get` and the blob fetches of a project see of anything that is not
    /// in it, whether it exists in another project or nowhere (design §6).
    fn not_ours(&self, what: &str) -> Error {
        Error::PermissionDenied(format!("{what} is not in project {:?}", self.name))
    }

    /// `PermissionDenied` unless `job_id` is a job of this project.
    pub async fn own_job(&self, job_id: &str) -> Result<()> {
        self.status(job_id).await.map(|_| ())
    }

    /// Wait for a job to end (or `timeout` seconds); returns its status.
    pub async fn wait(&self, job_id: &str, timeout: Option<f64>) -> Result<String> {
        let deadline = timeout.map(|t| tokio::time::Instant::now() + Duration::from_secs_f64(t));
        let rx = self
            .ends
            .lock()
            .unwrap()
            .get(job_id)
            .map(|tx| tx.subscribe());
        if let Some(mut rx) = rx {
            let fut = rx.wait_for(|s| s.is_some());
            let ended = match deadline {
                Some(d) => tokio::time::timeout_at(d, fut)
                    .await
                    .is_ok_and(|r| r.is_ok()),
                None => fut.await.is_ok(),
            };
            let status = self.status(job_id).await?.0;
            if ended && matches!(status.as_str(), "queued" | "running") {
                return Err(Error::Storage(format!(
                    "job {job_id} ended but the catalog could not record its end"
                )));
            }
            return Ok(status);
        }
        // A job started by another process: follow its record.
        loop {
            let (status, _) = self.status(job_id).await?;
            if !matches!(status.as_str(), "queued" | "running")
                || deadline.is_some_and(|d| tokio::time::Instant::now() >= d)
            {
                return Ok(status);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub fn cancel(&self, job_id: &str) {
        self.coordinator.cancel(job_id);
    }

    pub async fn pin(&self, job_id: &str) -> Result<()> {
        self.coordinator.pin(job_id).await
    }

    /// Per-op counters as JSON.
    pub async fn progress(&self, job_id: &str) -> Result<String> {
        serde_json::to_string(&self.coordinator.progress_of(job_id).await?).map_err(Error::storage)
    }

    /// `fg diagram`: the project's definitions, or what `job` ran.
    pub async fn diagram(&self, job: Option<&str>, rows: usize) -> Result<String> {
        let live = match job {
            Some(j) => Some(self.coordinator.progress_of(j).await?),
            None => None,
        };
        crate::diagram(&self.catalog, &self.sql, job, rows, live).await
    }

    /// `p.diagram`: the definitions in `graph` (a `GraphSpec` as JSON), drawn without a job.
    pub async fn draw(&self, graph: &str, rows: usize) -> Result<String> {
        let mut spec: fg_protocol::GraphSpec =
            serde_json::from_str(graph).map_err(|e| Error::Protocol(e.to_string()))?;
        fg_store::sql::resolve_writers(&self.catalog, &mut spec).await?;
        crate::draw(&self.sql, &spec, rows).await
    }

    /// `p.diagram(json=True)`: the same, as `crate::graph`'s JSON.
    pub async fn draw_json(&self, graph: &str, rows: usize) -> Result<serde_json::Value> {
        let mut spec: fg_protocol::GraphSpec =
            serde_json::from_str(graph).map_err(|e| Error::Protocol(e.to_string()))?;
        fg_store::sql::resolve_writers(&self.catalog, &mut spec).await?;
        crate::draw_json(&self.sql, &spec, rows).await
    }

    /// `fg ui`: the project's definitions, or what `job` ran, as JSON (`crate::graph`).
    pub async fn graph(&self, job: Option<&str>, rows: usize) -> Result<serde_json::Value> {
        crate::graph(&self.catalog, &self.sql, job, rows).await
    }

    /// A read-only query, streamed. `params`: JSON list, object or null.
    /// `recipes`: the client's, as `SqlEngine::client_snapshot` takes them.
    pub async fn sql(
        &self,
        query: &str,
        params: Option<&str>,
        recipes: Option<&str>,
    ) -> Result<SendableRecordBatchStream> {
        let snap = self.sql.client_snapshot(recipes).await?;
        self.sql
            .query(query, &Params::from_json(params)?, &snap)
            .await
    }

    /// Store a file as a blob; returns its hash. It is durable once the commit or job that
    /// names it starts (`settle`).
    pub async fn put_blob(&self, path: &Path) -> Result<String> {
        self.store.blobs().put_file_later(path).await
    }

    /// `put_blob` for bytes in memory.
    pub async fn put_blob_bytes(&self, bytes: Vec<u8>) -> Result<String> {
        self.store.blobs().put_bytes_later(bytes).await
    }

    /// A local path holding a blob. One in this project's disk cache came from its store or
    /// was put into it, so it needs no lookup.
    pub async fn blob_path(&self, hash: &str) -> Result<PathBuf> {
        if let Some(p) = self.store.blobs().cached(hash) {
            return Ok(p);
        }
        self.own_blob(hash).await?;
        self.tables.blob_path(hash).await
    }

    /// A local path holding a blob that `p.get` hands to the client: it stays cached.
    pub async fn kept_blob_path(&self, hash: &str) -> Result<PathBuf> {
        self.store.blobs().keep([hash.to_string()]);
        self.blob_path(hash).await
    }

    async fn own_blob(&self, hash: &str) -> Result<()> {
        if self.tables.blob_exists(hash).await? {
            Ok(())
        } else {
            Err(self.not_ours(&format!("blob {hash}")))
        }
    }

    /// The Arrow IPC bytes of the return value of the call with this key base (`.result`).
    pub async fn call_result(&self, key_base: &str) -> Result<Option<Vec<u8>>> {
        match self.call_blob(key_base).await? {
            Some(h) => Ok(Some(self.store.blobs().read(&h).await?)),
            None => Ok(None),
        }
    }

    /// The blob holding the return value of the call with this key base, if it returned one.
    pub async fn call_blob(&self, key_base: &str) -> Result<Option<String>> {
        let base = Key::from_hex(key_base).ok_or_else(|| Error::Definition("bad key".into()))?;
        Ok(self
            .coordinator
            .latest_call(base)
            .await?
            .and_then(|c| c.result_blob))
    }

    pub async fn table_version(&self, table: &str) -> Result<Option<u64>> {
        self.tables.latest_version(table).await
    }

    /// What made a table (`editable`, `view`, `of`, `op_output`, `actor`), if it exists.
    pub async fn table_kind(&self, table: &str) -> Result<Option<String>> {
        Ok(self.catalog.table(table).await?.map(|t| t.kind))
    }

    /// Record a worker process in `fg.workers`.
    pub async fn register_worker(&self, w: &WorkerRow) -> Result<()> {
        self.catalog.upsert_worker(w).await
    }

    pub async fn secret(&self, name: &str) -> Result<Option<String>> {
        crate::secrets::SecretStore::open(self.catalog.clone())?
            .get(name)
            .await
    }

    pub async fn set_secret(&self, name: &str, value: &str) -> Result<()> {
        crate::secrets::SecretStore::open(self.catalog.clone())?
            .set(name, value)
            .await
    }

    /// `fg project rm`: every table, cache, blob and record of the project, refused while a
    /// job is queued or running.
    pub async fn remove_project(&self) -> Result<()> {
        let _one = self.gc.lock().await;
        fg_store::cache::remove_project(&self.tables, &self.catalog, &self.name).await
    }

    pub async fn remove_secret(&self, name: &str) -> Result<()> {
        crate::secrets::SecretStore::open(self.catalog.clone())?
            .remove(name)
            .await
    }

    /// Remove a column's recipe (`del t["c"]`): its cells read as NULL from now on.
    pub async fn delete_recipe(&self, table: &str, column: &str) -> Result<()> {
        self.catalog
            .define_recipe(
                table,
                column,
                "",
                &format!(
                    "{}{}",
                    fg_store::sql::DELETED,
                    fg_store::catalog::now_micros()
                ),
                None,
            )
            .await
    }

    /// The definitions job `job_id` was submitted with (JSON `GraphSpec`).
    pub async fn job_graph(&self, job_id: &str) -> Result<String> {
        self.own_job(job_id).await?;
        self.catalog
            .job_graph(job_id)
            .await?
            .map(|g| g.to_string())
            .ok_or_else(|| self.not_ours(&format!("job {job_id}")))
    }

    /// The code job `job_id` runs (JSON `CodeRef`), as its run request carried it.
    pub async fn job_code(&self, job_id: &str) -> Result<Option<String>> {
        self.catalog.job_code(job_id).await
    }

    /// `p.drop(name)`: the table or view leaves the current definitions and an empty version
    /// becomes its latest, so its name starts clean and its earlier versions stay readable
    /// until retention. Refused while a current definition or a running job reads it.
    pub async fn drop_table(&self, name: &str) -> Result<()> {
        if name.starts_with("job-") {
            let _one = self.gc.lock().await;
            return fg_store::cache::drop_job(&self.tables, &self.catalog, name)
                .await
                .map(|_| ());
        }
        if let Some(op) = name.strip_prefix("cache:") {
            if !self.catalog.ops().await?.iter().any(|o| o.name == op) {
                return Err(Error::NotFound(format!(
                    "p.drop({name:?}): no op {op:?} in fg.ops"
                )));
            }
            self.tables.delete(name, "true").await?;
            return Ok(());
        }
        let defs = fg_store::system::definitions(&self.catalog).await?;
        if !defs.tables.contains_key(name) {
            return Err(Error::NotFound(format!(
                "p.drop({name:?}): no table or view of that name in the current definitions (fg.tables)"
            )));
        }
        let readers: Vec<&str> = defs
            .tables
            .iter()
            .filter(|(n, d)| *n != name && d.reads_besides_writer(name))
            .map(|(n, _)| n.as_str())
            .collect();
        let written: Vec<&str> = defs
            .tables
            .iter()
            .filter(|(_, d)| d.writers().any(|w| w == name))
            .map(|(n, _)| n.as_str())
            .collect();
        if !readers.is_empty() {
            return Err(Error::Definition(format!(
                "p.drop({name:?}): {} read it; drop them or define them without it first",
                readers.join(", ")
            )));
        }
        let running: BTreeSet<String> = self
            .catalog
            .jobs()
            .await?
            .into_iter()
            .filter(|j| matches!(j.status.as_str(), "queued" | "running"))
            .map(|j| j.id)
            .collect();
        for job in &running {
            let Some(graph) = self.catalog.job_graph(job).await? else {
                continue;
            };
            let uses = serde_json::from_str::<GraphSpec>(&graph).is_ok_and(|g| {
                g.tables
                    .iter()
                    .any(|t| t.name == name || written.contains(&t.name.as_str()))
            });
            if uses {
                return Err(Error::Definition(format!(
                    "p.drop({name:?}): job {job} uses it; cancel it or wait for it first"
                )));
            }
        }
        // Its writer's rows leave each table it writes into.
        let filter = format!(
            "{} = '{}'",
            fg_core::SOURCE_COLUMN,
            name.replace('\'', "''")
        );
        for t in written {
            if self.tables.latest(t).await?.is_some()
                && let Some(v) = self.tables.delete(t, &filter).await?
            {
                self.catalog.record_commit(t, v, None, 0, None).await?;
                self.tables.appended(t);
            }
            self.catalog.delete_source(t, name).await?;
        }
        if let Some(v) = self.tables.delete(name, "true").await? {
            self.catalog.record_commit(name, v, None, 0, None).await?;
            self.tables.appended(name);
        }
        self.catalog.ensure_table(name, "editable").await?;
        self.catalog.drop_table(name).await
    }

    pub fn table_uri(&self, table: &str) -> String {
        self.tables.uri(table)
    }
}

impl fg_store::tables::EditCommitter for ProjectHost {
    fn reserve<'a>(
        &'a self,
        table: &'a str,
        n: u64,
    ) -> futures::future::BoxFuture<'a, Result<u64>> {
        Box::pin(ProjectHost::reserve(self, table, n))
    }

    fn commit(
        &self,
        edit: fg_store::tables::Edit,
    ) -> futures::future::BoxFuture<'_, Result<fg_store::tables::Committed>> {
        Box::pin(self.commit_edit(edit, async |_| {}))
    }
}

/// How a job that ran to its end ended, from its ops' final counters: failed when an op had
/// rows and every one of them failed, partial when some row failed (design §3.3).
fn rows_outcome(progress: &BTreeMap<String, Progress>) -> JobOutcome {
    let all_failed: Vec<String> = progress
        .iter()
        .filter(|(_, p)| p.failed > 0 && p.done + p.cached == 0)
        .map(|(op, p)| {
            format!(
                "{op} ({} row{})",
                p.failed,
                if p.failed == 1 { "" } else { "s" }
            )
        })
        .collect();
    if !all_failed.is_empty() {
        JobOutcome::Failed(format!(
            "every row of {} failed: see fg.errors",
            all_failed.join(", ")
        ))
    } else if progress.values().any(|p| p.failed > 0) {
        JobOutcome::Partial
    } else {
        JobOutcome::Succeeded
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, UInt64Array};
    use fg_store::tables::{RefTarget, SystemColumns, ref_tag, with_system_columns};
    use futures::TryStreamExt;

    use super::*;

    fn budget() -> fg_core::Budget {
        fg_core::Budget::new(1 << 30)
    }

    fn numbered(from: i64, n: i64) -> RecordBatch {
        let user = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from_iter_values(from..from + n)) as ArrayRef,
        )])
        .unwrap();
        with_system_columns(
            SystemColumns {
                ids: (from..from + n).map(|i| format!("r{i}")).collect(),
                positions: (from..from + n).map(|i| vec![i as u64]).collect(),
                job: Some("job-0".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    }

    async fn count(host: &ProjectHost, sql: &str) -> i64 {
        let out: Vec<RecordBatch> = host
            .sql
            .query(sql, &Params::None, &fg_store::sql::Snapshot::default())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        out[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0)
    }

    #[tokio::test]
    async fn system_tables_get_a_btree_on_job() {
        let dir = tempfile::tempdir().unwrap();
        let host = ProjectHost::open(
            "p",
            dir.path().join("store").to_str().unwrap(),
            &dir.path().join("cache"),
            None,
            None,
            budget(),
        )
        .await
        .unwrap();
        let system = SystemWriter::new(host.tables.clone(), None);
        system.call(fg_store::system::CallEvent {
            id: "c".into(),
            job: "j".into(),
            op: "o".into(),
            op_key: "k".into(),
            call_key: None,
            partition: 0,
            worker: "w".into(),
            attempt: 0,
            started: 0,
            finished: None,
            status: "running".into(),
            rows_in: 0,
            rows_out: 0,
            rows_cached: 0,
            cursor: None,
            gpu_seconds: 0.0,
            times: None,
            args: None,
        });
        system.flush().await.unwrap();
        let query = "SELECT op FROM fg.calls WHERE job = 'j'";
        let df = host
            .sql
            .dataframe(query, &Params::None, &fg_store::sql::Snapshot::default())
            .await
            .unwrap();
        let plan = df.create_physical_plan().await.unwrap();
        let plan = datafusion::physical_plan::displayable(plan.as_ref())
            .indent(true)
            .to_string();
        assert!(plan.contains("__fg_btree_job"), "{plan}");
    }

    /// Retention with no window, over and over, while a job appends (compacting the table
    /// every `COMPACT_AFTER` commits) and a reader counts its rows.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn retention_while_a_job_commits_and_reads_keeps_every_row() {
        let dir = tempfile::tempdir().unwrap();
        let host = ProjectHost::open(
            "p",
            dir.path().join("store").to_str().unwrap(),
            &dir.path().join("cache"),
            None,
            None,
            budget(),
        )
        .await
        .unwrap();
        host.declare("t", None, None).await.unwrap();
        let commits = fg_store::tables::COMPACT_AFTER as i64 * 3;
        let done = std::sync::atomic::AtomicBool::new(false);
        let writer = async {
            for i in 0..commits {
                let v = host
                    .tables
                    .append_rows("t", vec![numbered(i * 10, 10)])
                    .await
                    .unwrap()
                    .unwrap();
                host.tables.appended("t");
                // A job that read the table after its first 5 commits.
                if i == 4 {
                    host.tables.tag("t", "job-early", v).await.unwrap();
                }
            }
            done.store(true, std::sync::atomic::Ordering::SeqCst);
        };
        let reader = async {
            let mut seen = 0;
            while !done.load(std::sync::atomic::Ordering::SeqCst) {
                let n = count(&host, "SELECT count(*) FROM t").await;
                assert!(n >= seen, "{n} rows after {seen}");
                seen = n;
            }
        };
        let gc = async {
            let mut runs = 0;
            while !done.load(std::sync::atomic::Ordering::SeqCst) {
                host.collect(Duration::ZERO).await.unwrap();
                runs += 1;
            }
            runs
        };
        let ((), (), runs) = tokio::join!(writer, reader, gc);
        assert!(runs > 1, "gc ran {runs} times");
        host.collect(Duration::ZERO).await.unwrap();
        assert_eq!(count(&host, "SELECT count(*) FROM t").await, commits * 10);
        assert_eq!(
            count(&host, "SELECT count(DISTINCT _id) FROM t").await,
            commits * 10
        );
        let early = host.tables.tag_version("t", "job-early").await.unwrap();
        let ds = host.tables.latest("t").await.unwrap().unwrap();
        let ds = ds.checkout_version(early.unwrap()).await.unwrap();
        assert_eq!(ds.count_rows(None).await.unwrap(), 50);
    }

    fn job_row(id: &str, status: &str) -> fg_store::catalog::JobRow {
        let now = fg_store::catalog::now_micros();
        fg_store::catalog::JobRow {
            id: id.into(),
            name: None,
            status: status.into(),
            submitted: now,
            started: None,
            finished: (status != "running").then_some(now),
            git_commit: None,
            git_dirty_hash: None,
            bundle: None,
            client_host: None,
            targets: "[]".into(),
            pinned: false,
            inputs: "[]".into(),
            error: None,
        }
    }

    #[tokio::test]
    async fn retention_removes_a_collected_jobs_tag_once_its_version_is_not_the_latest() {
        let dir = tempfile::tempdir().unwrap();
        let host = ProjectHost::open(
            "p",
            dir.path().join("store").to_str().unwrap(),
            &dir.path().join("cache"),
            None,
            None,
            budget(),
        )
        .await
        .unwrap();
        host.declare("t", None, None).await.unwrap();
        let v = host
            .tables
            .append_rows("t", vec![numbered(0, 10)])
            .await
            .unwrap()
            .unwrap();
        host.catalog
            .insert_job(&job_row("job-f", "succeeded"))
            .await
            .unwrap();
        host.tables.tag("t", "job-f", v).await.unwrap();
        let report = host.collect(Duration::ZERO).await.unwrap();
        assert_eq!(report.jobs_collected, ["job-f"]);
        assert_eq!(
            host.tables.tag_version("t", "job-f").await.unwrap(),
            Some(v)
        );
        host.tables
            .append_rows("t", vec![numbered(10, 10)])
            .await
            .unwrap();
        host.collect(Duration::ZERO).await.unwrap();
        assert_eq!(host.tables.tag_version("t", "job-f").await.unwrap(), None);
        let ds = host.tables.latest("t").await.unwrap().unwrap();
        assert_eq!(ds.versions().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn retention_keeps_the_blobs_of_versions_inside_the_window() {
        let dir = tempfile::tempdir().unwrap();
        let host = ProjectHost::open(
            "p",
            dir.path().join("store").to_str().unwrap(),
            &dir.path().join("cache"),
            None,
            None,
            budget(),
        )
        .await
        .unwrap();
        host.declare("t", None, None).await.unwrap();
        let blob = host
            .store
            .blobs()
            .put_bytes(b"in the window".to_vec())
            .await
            .unwrap();
        // The window ends between the blob's write and the version that names it.
        let window_end = fg_store::catalog::now_micros();
        let file = datafusion::arrow::datatypes::Field::new(
            "f",
            datafusion::arrow::datatypes::DataType::Utf8,
            true,
        )
        .with_metadata([("fg.blob".to_string(), "1".to_string())].into());
        let user = RecordBatch::try_new(
            Arc::new(datafusion::arrow::datatypes::Schema::new(vec![file])),
            vec![Arc::new(StringArray::from(vec![blob.as_str()])) as ArrayRef],
        )
        .unwrap();
        let rows = with_system_columns(
            SystemColumns {
                ids: vec!["a".into()],
                positions: vec![vec![0]],
                job: Some("job-0".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap();
        let named = host
            .tables
            .append_rows("t", vec![rows])
            .await
            .unwrap()
            .unwrap();
        host.tables.delete("t", "_id = 'a'").await.unwrap();
        let window = (fg_store::catalog::now_micros() - window_end) as u64;
        host.collect(Duration::from_micros(window)).await.unwrap();
        let ds = host.tables.latest("t").await.unwrap().unwrap();
        assert!(
            ds.checkout_version(named).await.is_ok(),
            "inside the window"
        );
        assert!(host.store.blobs().exists(&blob).await.unwrap());
    }

    #[tokio::test]
    async fn retention_leaves_a_running_jobs_tag_on_the_version_it_reads() {
        let dir = tempfile::tempdir().unwrap();
        let host = ProjectHost::open(
            "p",
            dir.path().join("store").to_str().unwrap(),
            &dir.path().join("cache"),
            None,
            None,
            budget(),
        )
        .await
        .unwrap();
        host.declare("t", None, None).await.unwrap();
        host.tables
            .append_rows("t", vec![numbered(0, 10)])
            .await
            .unwrap();
        host.tables.delete("t", "_id = 'r0'").await.unwrap();
        host.catalog
            .insert_job(&job_row("job-r", "running"))
            .await
            .unwrap();
        let read = host.tables.latest("t").await.unwrap().unwrap();
        host.tables
            .tag("t", "job-r", read.version().version)
            .await
            .unwrap();
        host.collect(Duration::ZERO).await.unwrap();
        assert_eq!(
            host.tables.tag_version("t", "job-r").await.unwrap(),
            Some(read.version().version)
        );
        let rows: Vec<RecordBatch> = read
            .scan()
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 9);
    }

    #[tokio::test]
    async fn retention_is_applied_at_each_tick_while_the_host_is_open() {
        let dir = tempfile::tempdir().unwrap();
        let host = Arc::new(
            ProjectHost::open(
                "p",
                dir.path().join("store").to_str().unwrap(),
                &dir.path().join("cache"),
                None,
                None,
                budget(),
            )
            .await
            .unwrap(),
        );
        host.declare("t", None, None).await.unwrap();
        for i in 0..3 {
            host.tables
                .append_rows("t", vec![numbered(i * 10, 10)])
                .await
                .unwrap();
        }
        let versions = || async {
            let ds = host.tables.latest("t").await.unwrap().unwrap();
            ds.versions().await.unwrap().len()
        };
        assert_eq!(versions().await, 3);
        collect_on(
            Arc::downgrade(&host),
            Duration::ZERO,
            futures::stream::iter([()]),
        )
        .await;
        assert_eq!(versions().await, 1);
        assert_eq!(count(&host, "SELECT count(*) FROM t").await, 30);
        // A closed host ends the loop at its next tick.
        let closed = Arc::downgrade(&host);
        drop(host);
        collect_on(closed, Duration::ZERO, futures::stream::repeat(())).await;
    }

    #[tokio::test]
    async fn a_stale_lease_writes_no_references() {
        let dir = tempfile::tempdir().unwrap();
        let host = ProjectHost::open(
            "p",
            dir.path().join("store").to_str().unwrap(),
            &dir.path().join("cache"),
            None,
            None,
            budget(),
        )
        .await
        .unwrap();
        let user = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from_iter_values(0..10)) as ArrayRef,
        )])
        .unwrap();
        let rows = with_system_columns(
            SystemColumns {
                ids: (0..10).map(|i| format!("r{i}")).collect(),
                positions: (0..10).map(|i| vec![i]).collect(),
                job: Some("job-0".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap();
        let version = host
            .tables
            .append_rows("t", vec![rows])
            .await
            .unwrap()
            .unwrap();
        let runs = RecordBatch::try_from_iter([
            ("fragment", Arc::new(UInt64Array::from(vec![0])) as ArrayRef),
            ("offset", Arc::new(UInt64Array::from(vec![2])) as ArrayRef),
            ("rows", Arc::new(UInt64Array::from(vec![5])) as ArrayRef),
        ])
        .unwrap();
        let target = RefTarget {
            table: "t".into(),
            version,
            columns: vec![("x".into(), "x".into())],
            job: "job-1".into(),
        };
        let entry = |table: &str, generation: u64| fg_store::partitions::LogEntry {
            job: "job-1".into(),
            generation,
            merged: vec![],
            table: table.into(),
            kind: String::new(),
            partitions: None,
            rows: 0,
            offset: 0,
            len: 0,
            predicate: None,
            ..Default::default()
        };
        let refs = || fg_store::partitions::Write::Refs {
            runs: runs.clone(),
            target: target.clone(),
        };
        let footer = fg_store::partitions::LogFooter {
            format: 1,
            project: "p".into(),
            node: "n".into(),
            seq: 1,
            written: 0,
            entries: vec![],
            built: None,
        };
        let path = "logs/n/1.fglog";
        fg_store::partitions::write_log(
            &host.store,
            path,
            footer,
            vec![
                (entry("stale", 1), refs()),
                (entry("fresh", 2), refs()),
                (entry("fg.calls", 1), refs()),
            ],
        )
        .await
        .unwrap();
        let built = host
            .compact_log(
                path,
                // System records pass alone; they go with their lease's outputs.
                |_, table, generation| match generation {
                    _ if table.starts_with("fg.") => Ok(()),
                    2 => Ok(()),
                    _ => Err(Error::Planning("stale lease".into())),
                },
                |_, _| fg_store::partitions::Rows::MayExist,
            )
            .await
            .unwrap();
        assert!(
            matches!(built[0], fg_store::partitions::Built::Refused(_))
                && matches!(built[1], fg_store::partitions::Built::Applied(Some(_)))
                && matches!(built[2], fg_store::partitions::Built::Refused(_)),
            "{built:?}"
        );
        assert!(host.tables.latest("stale").await.unwrap().is_none());
        assert!(host.tables.latest("fg.calls").await.unwrap().is_none());
        let fresh = host.tables.latest("fresh").await.unwrap().unwrap();
        assert_eq!(RefTarget::of(&fresh), Some(target.clone()));
        let tags: Vec<String> = host
            .tables
            .latest("t")
            .await
            .unwrap()
            .unwrap()
            .tags()
            .list()
            .await
            .unwrap()
            .into_keys()
            .collect();
        assert_eq!(tags, vec![ref_tag("fresh", fresh.version().version)]);
        let index = |h: &ProjectHost| {
            let c = h.catalog.clone();
            async move { c.logs().await.unwrap() }
        };
        assert_eq!(index(&host).await, vec![(path.into(), "n".into(), 1, 2)]);
        // A log refused whole stays out of the index.
        let late = "logs/n/2.fglog";
        let footer = fg_store::partitions::LogFooter {
            format: 1,
            project: "p".into(),
            node: "n".into(),
            seq: 2,
            written: 0,
            entries: vec![],
            built: None,
        };
        fg_store::partitions::write_log(
            &host.store,
            late,
            footer,
            vec![(entry("stale", 1), refs()), (entry("fg.calls", 1), refs())],
        )
        .await
        .unwrap();
        let built = host
            .compact_log(
                late,
                |_, _, _| Err(Error::Planning("stale lease".into())),
                |_, _| fg_store::partitions::Rows::MayExist,
            )
            .await
            .unwrap();
        assert!(
            built
                .iter()
                .all(|b| matches!(b, fg_store::partitions::Built::Refused(_)))
        );
        assert_eq!(index(&host).await, vec![(path.into(), "n".into(), 1, 2)]);
        // A log the coordinator never built (it died first): the rebuild builds it, fenced
        // by the other logs (generation 1 is superseded by 2).
        let footer = fg_store::partitions::LogFooter {
            format: 1,
            project: "p".into(),
            node: "n".into(),
            seq: 3,
            written: 0,
            entries: vec![],
            built: None,
        };
        let unbuilt = vec![(entry("fresh", 2), refs()), (entry("stale", 1), refs())];
        fg_store::partitions::write_log(&host.store, "logs/n/3.fglog", footer, unbuilt)
            .await
            .unwrap();
        let before = host.tables.latest("fresh").await.unwrap().unwrap();
        drop(host);
        std::fs::remove_file(dir.path().join("store/_catalog.sqlite")).unwrap();
        for f in ["_catalog.sqlite-wal", "_catalog.sqlite-shm"] {
            let _ = std::fs::remove_file(dir.path().join("store").join(f));
        }
        let (store, cache) = (
            dir.path().join("store").to_str().unwrap().to_string(),
            dir.path().join("cache"),
        );
        let open = || ProjectHost::open("p", &store, &cache, None, None, budget());
        let rebuilt = open().await.unwrap();
        assert_eq!(
            index(&rebuilt).await,
            vec![
                (path.into(), "n".into(), 1, 2),
                ("logs/n/3.fglog".into(), "n".into(), 1, 1)
            ]
        );
        let after = rebuilt.tables.latest("fresh").await.unwrap().unwrap();
        assert_eq!(after.version().version, before.version().version + 1);
        assert!(rebuilt.tables.latest("stale").await.unwrap().is_none());
        let version = |h: ProjectHost| async move {
            h.tables
                .latest("fresh")
                .await
                .unwrap()
                .unwrap()
                .version()
                .version
        };
        // A restart with its catalog builds an unbuilt log too, once.
        let footer = fg_store::partitions::LogFooter {
            format: 1,
            project: "p".into(),
            node: "n".into(),
            seq: 5,
            written: 1,
            entries: vec![],
            built: None,
        };
        let unbuilt = vec![(entry("fresh", 2), refs())];
        fg_store::partitions::write_log(&rebuilt.store, "logs/n/5.fglog", footer, unbuilt)
            .await
            .unwrap();
        drop(rebuilt);
        let restarted = open().await.unwrap();
        assert_eq!(index(&restarted).await.len(), 3);
        assert_eq!(version(restarted).await, after.version().version + 1);
        let rebuilt = open().await.unwrap();
        let rebuilt_count = rebuilt.catalog.partitions(None).await.unwrap();
        assert_eq!(index(&rebuilt).await.len(), 3);
        assert_eq!(
            version(open().await.unwrap()).await,
            after.version().version + 1
        );

        // Cells of two leases in one entry go only if both are fresh; the fresh lease's
        // other entries go whatever its neighbour's fate.
        let footer = fg_store::partitions::LogFooter {
            format: 1,
            project: "p".into(),
            node: "n".into(),
            seq: 4,
            written: 0,
            entries: vec![],
            built: None,
        };
        let both = fg_store::partitions::LogEntry {
            merged: vec![1],
            ..entry("merged", 2)
        };
        let writes = vec![(both, refs()), (entry("fg.calls", 2), refs())];
        fg_store::partitions::write_log(&rebuilt.store, "logs/n/4.fglog", footer, writes)
            .await
            .unwrap();
        let built = rebuilt
            .compact_log(
                "logs/n/4.fglog",
                |_, _, generation| match generation {
                    2 => Ok(()),
                    _ => Err(Error::Planning("stale lease".into())),
                },
                |_, _| fg_store::partitions::Rows::MayExist,
            )
            .await
            .unwrap();
        assert!(
            matches!(built[0], fg_store::partitions::Built::Refused(_))
                && matches!(built[1], fg_store::partitions::Built::Applied(Some(_))),
            "{built:?}"
        );
        assert!(rebuilt.tables.latest("merged").await.unwrap().is_none());

        // A restart with its catalog fences an unbuilt log by the catalog's leases: lease 3
        // was handed off.
        rebuilt
            .catalog
            .record_lease("job-1", 3, 0, 512, "n", "moved")
            .await
            .unwrap();
        let ranged = |table: &str, generation| fg_store::partitions::LogEntry {
            partitions: Some(PartitionRange {
                count: rebuilt_count,
                lo: 0,
                hi: 512,
            }),
            ..entry(table, generation)
        };
        let footer = |seq| fg_store::partitions::LogFooter {
            format: 1,
            project: "p".into(),
            node: "n".into(),
            seq,
            written: seq as i64,
            entries: vec![],
            built: None,
        };
        let writes = vec![(ranged("moved", 3), refs())];
        fg_store::partitions::write_log(&rebuilt.store, "logs/n/6.fglog", footer(6), writes)
            .await
            .unwrap();
        // A log whose build fails stays failed: its entry bytes are not Arrow.
        let writes = vec![(entry("broken", 2), refs())];
        let written =
            fg_store::partitions::write_log(&rebuilt.store, "logs/n/7.fglog", footer(7), writes)
                .await
                .unwrap();
        let file = dir.path().join("store/logs/n/7.fglog");
        let mut bytes = std::fs::read(&file).unwrap();
        let e = &written.entries[0];
        bytes[e.offset as usize..(e.offset + e.len) as usize].fill(0xff);
        std::fs::write(&file, bytes).unwrap();
        assert!(
            rebuilt
                .compact_log(
                    "logs/n/7.fglog",
                    |_, _, _| Ok(()),
                    |_, _| fg_store::partitions::Rows::MayExist
                )
                .await
                .is_err()
        );
        drop(rebuilt);
        let restarted = open().await.unwrap();
        assert!(restarted.tables.latest("moved").await.unwrap().is_none());
        assert!(restarted.tables.latest("broken").await.unwrap().is_none());
        let (sealed, _) = fg_store::partitions::read_footer(&restarted.store, "logs/n/6.fglog")
            .await
            .unwrap();
        assert!(matches!(
            sealed.built.as_deref(),
            Some([fg_store::partitions::Built::Refused(_)])
        ));
    }

    #[tokio::test]
    async fn a_log_built_again_after_a_partial_build_writes_each_row_once() {
        build_again_after_a_partial_build(false).await;
        build_again_after_a_partial_build(true).await;
    }

    /// The coordinator died after a log's op cache and project table commits, before its
    /// fg.calls commit and the seal; the next one opens the project with the catalog it
    /// left (`catalog_kept`, before the project table's commit was recorded) or rebuilds it
    /// from the store.
    async fn build_again_after_a_partial_build(catalog_kept: bool) {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store");
        let (store_uri, cache) = (
            store.to_str().unwrap().to_string(),
            dir.path().join("cache"),
        );
        let open = || ProjectHost::open("p", &store_uri, &cache, None, None, budget());
        let host = open().await.unwrap();
        let rows = |from: i64| {
            let user = RecordBatch::try_from_iter([(
                "x",
                Arc::new(Int64Array::from_iter_values(from..from + 10)) as ArrayRef,
            )])
            .unwrap();
            with_system_columns(
                SystemColumns {
                    ids: (from..from + 10).map(|i| format!("r{i}")).collect(),
                    positions: (from..from + 10).map(|i| vec![i as u64]).collect(),
                    job: Some("job-1".into()),
                    parents: None,
                    call: None,
                },
                &user,
            )
            .unwrap()
        };
        host.tables.append_rows("t", vec![rows(0)]).await.unwrap();
        let records = || {
            RecordBatch::try_from_iter([(
                "x",
                Arc::new(Int64Array::from_iter_values(0..5)) as ArrayRef,
            )])
            .unwrap()
        };
        let entry = |table: &str| fg_store::partitions::LogEntry {
            job: "job-1".into(),
            generation: 1,
            merged: vec![],
            table: table.into(),
            kind: String::new(),
            partitions: None,
            rows: 0,
            offset: 0,
            len: 0,
            predicate: None,
            ..Default::default()
        };
        let mut writes = Vec::new();
        for (table, w) in [
            ("cache:op", fg_store::partitions::Write::Append(records())),
            ("fg.calls", fg_store::partitions::Write::Append(records())),
            ("t", fg_store::partitions::Write::Append(rows(10))),
        ] {
            for (w, _) in fg_store::partitions::prepare(&host.tables, table, vec![w])
                .await
                .unwrap()
            {
                writes.push((entry(table), w));
            }
        }
        assert!(matches!(
            writes[2].1,
            fg_store::partitions::Write::Prepared(_)
        ));
        let footer = fg_store::partitions::LogFooter {
            format: 1,
            project: "p".into(),
            node: "n".into(),
            seq: 7,
            written: 7,
            entries: vec![],
            built: None,
        };
        let path = "logs/n/00000000000000000007.fglog";
        fg_store::partitions::write_log(&host.store, path, footer, writes)
            .await
            .unwrap();
        let unbuilt = std::fs::read(store.join(path)).unwrap();
        host.catalog.ensure_table("t", "op_output").await.unwrap();
        host.catalog.checkpoint().await.unwrap();
        let catalog = std::fs::read(store.join("_catalog.sqlite")).unwrap();
        host.compact_log(
            path,
            |_, _, _| Ok(()),
            |_, _| fg_store::partitions::Rows::MayExist,
        )
        .await
        .unwrap();
        drop(host);
        std::fs::write(store.join(path), unbuilt).unwrap();
        std::fs::remove_dir_all(store.join("system/calls.lance")).unwrap();
        for f in [
            "_catalog.sqlite",
            "_catalog.sqlite-wal",
            "_catalog.sqlite-shm",
        ] {
            let _ = std::fs::remove_file(store.join(f));
        }
        if catalog_kept {
            std::fs::write(store.join("_catalog.sqlite"), catalog).unwrap();
        }
        let host = open().await.unwrap();
        let count = |table: &'static str| {
            let tables = host.tables.clone();
            async move {
                let ds = tables.latest(table).await.unwrap().unwrap();
                ds.count_rows(None).await.unwrap()
            }
        };
        assert_eq!(count("cache:op").await, 5);
        assert_eq!(count("fg.calls").await, 5);
        assert_eq!(count("t").await, 20);
        let t = host.tables.latest_version("t").await.unwrap().unwrap();
        assert_eq!(host.catalog.commits_of("t", t).await.unwrap(), 1);
        let (sealed, _) = fg_store::partitions::read_footer(&host.store, path)
            .await
            .unwrap();
        let built = sealed.built.unwrap();
        assert!(
            built.len() == 3
                && built
                    .iter()
                    .all(|b| matches!(b, fg_store::partitions::Built::Applied(Some(_)))),
            "{built:?}"
        );
    }

    #[tokio::test]
    async fn logs_built_at_once_append_in_one_commit_and_once_when_built_again() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store");
        let (store_uri, cache) = (
            store.to_str().unwrap().to_string(),
            dir.path().join("cache"),
        );
        let open = || ProjectHost::open("p", &store_uri, &cache, None, None, budget());
        let host = open().await.unwrap();
        let records = || {
            RecordBatch::try_from_iter([(
                "x",
                Arc::new(Int64Array::from_iter_values(0..5)) as ArrayRef,
            )])
            .unwrap()
        };
        let entry = |table: &str| fg_store::partitions::LogEntry {
            job: "job-1".into(),
            generation: 1,
            merged: vec![],
            table: table.into(),
            kind: String::new(),
            partitions: None,
            rows: 0,
            offset: 0,
            len: 0,
            predicate: None,
            ..Default::default()
        };
        let mut paths = Vec::new();
        for node in ["a", "b"] {
            let footer = fg_store::partitions::LogFooter {
                format: 1,
                project: "p".into(),
                node: node.into(),
                seq: 1,
                written: 1,
                entries: vec![],
                built: None,
            };
            let path = format!("logs/{node}/00000000000000000001.fglog");
            let writes = vec![
                (
                    entry("cache:op"),
                    fg_store::partitions::Write::Append(records()),
                ),
                (
                    entry("fg.calls"),
                    fg_store::partitions::Write::Append(records()),
                ),
            ];
            fg_store::partitions::write_log(&host.store, &path, footer, writes)
                .await
                .unwrap();
            paths.push((path.clone(), std::fs::read(store.join(&path)).unwrap()));
        }
        let (fresh, rows_are) = (
            |_: &str, _: &str, _| Ok(()),
            |_: &str, _: &str| fg_store::partitions::Rows::MayExist,
        );
        let (a, b) = futures::future::join(
            host.compact_log(&paths[0].0, fresh, rows_are),
            host.compact_log(&paths[1].0, fresh, rows_are),
        )
        .await;
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_eq!(a, b);
        assert_eq!(a, vec![fg_store::partitions::Built::Applied(Some(1)); 2]);
        drop(host);
        // The coordinator died before sealing either log.
        for (path, unbuilt) in &paths {
            std::fs::write(store.join(path), unbuilt).unwrap();
        }
        for f in [
            "_catalog.sqlite",
            "_catalog.sqlite-wal",
            "_catalog.sqlite-shm",
        ] {
            let _ = std::fs::remove_file(store.join(f));
        }
        let host = open().await.unwrap();
        for table in ["cache:op", "fg.calls"] {
            let ds = host.tables.latest(table).await.unwrap().unwrap();
            assert_eq!(ds.count_rows(None).await.unwrap(), 10, "{table}");
            assert_eq!(ds.version().version, 1, "{table}");
        }
    }

    #[tokio::test]
    async fn tables_are_compacted_as_logs_append_to_them() {
        let dir = tempfile::tempdir().unwrap();
        let host = ProjectHost::open(
            "p",
            dir.path().join("store").to_str().unwrap(),
            &dir.path().join("cache"),
            None,
            None,
            budget(),
        )
        .await
        .unwrap();
        // A system table, and a project table a job's rows go to.
        let tables = ["fg.tracebacks", "nums"];
        for i in 0..fg_store::tables::COMPACT_AFTER as i64 * 2 {
            let table = tables[i as usize % 2];
            let rows = RecordBatch::try_from_iter([
                (
                    "_id",
                    Arc::new(StringArray::from(vec![format!("r{i}")])) as ArrayRef,
                ),
                ("x", Arc::new(Int64Array::from(vec![i])) as ArrayRef),
            ])
            .unwrap();
            let entry = fg_store::partitions::LogEntry {
                job: "job-1".into(),
                generation: 1,
                merged: vec![],
                table: table.into(),
                kind: String::new(),
                partitions: None,
                rows: 0,
                offset: 0,
                len: 0,
                predicate: None,
                ..Default::default()
            };
            let footer = fg_store::partitions::LogFooter {
                format: 1,
                project: "p".into(),
                node: "n".into(),
                seq: i as u64,
                written: 0,
                entries: vec![],
                built: None,
            };
            let path = format!("logs/n/{i}.fglog");
            let writes = vec![(entry, fg_store::partitions::Write::Append(rows))];
            fg_store::partitions::write_log(&host.store, &path, footer, writes)
                .await
                .unwrap();
            host.compact_log(
                &path,
                |_, _, _| Ok(()),
                |_, _| fg_store::partitions::Rows::MayExist,
            )
            .await
            .unwrap();
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        for table in tables {
            loop {
                let ds = host.tables.latest(table).await.unwrap().unwrap();
                // Fragments the `_id` index covers and those it does not compact apart.
                if ds.get_fragments().len() < 16 {
                    assert_eq!(
                        ds.count_rows(None).await.unwrap(),
                        fg_store::tables::COMPACT_AFTER as usize
                    );
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "{table} not compacted"
                );
                tokio::task::yield_now().await;
            }
        }
    }

    #[test]
    fn the_logs_fence_a_superseded_lease() {
        let range = |lo, hi| {
            Some(PartitionRange {
                count: 1024,
                lo,
                hi,
            })
        };
        let entry = |job: &str, generation, partitions| fg_store::partitions::LogEntry {
            job: job.into(),
            generation,
            merged: vec![],
            table: "t".into(),
            kind: String::new(),
            partitions,
            rows: 0,
            offset: 0,
            len: 0,
            predicate: None,
            ..Default::default()
        };
        let footer = |entries| fg_store::partitions::LogFooter {
            format: 1,
            project: "p".into(),
            node: "n".into(),
            seq: 0,
            written: 0,
            entries,
            built: None,
        };
        let logs = [
            // The job's own generation 1; leases 2 and 3; lease 2's range handed off as 4.
            footer(vec![entry("j", 1, None), entry("j", 2, range(0, 512))]),
            footer(vec![entry("j", 3, range(512, 1024))]),
            footer(vec![entry("j", 4, range(0, 512)), entry("k", 9, None)]),
        ];
        let s = Superseded::of(logs.iter());
        assert!(s.check("j", 2).is_err(), "handed off: 4 holds its range");
        for fresh in [1, 3, 4] {
            assert!(s.check("j", fresh).is_ok(), "generation {fresh}");
        }
        // Another job's generations, and generations no entry names, fence nothing.
        assert!(s.check("k", 9).is_ok() && s.check("j", 7).is_ok());
        // The job leased again as a whole: its old generation goes.
        let again = [
            footer(vec![entry("j", 1, None)]),
            footer(vec![entry("j", 5, None)]),
        ];
        assert!(Superseded::of(again.iter()).check("j", 1).is_err());
    }
}
