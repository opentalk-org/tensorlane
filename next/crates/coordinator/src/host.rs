//! One project (coordinator, or the client process in test mode): store, catalog, tables, heads, SQL; `call` (8.0); test-mode `ControlPlane`; diagram glue.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::{Duration, SystemTime};

use arrow_array::{FixedSizeBinaryArray, LargeBinaryArray, RecordBatch};
use bytes::Bytes;
use datafusion::arrow::array::{Array, ArrayRef, StringArray};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::physical_plan::SendableRecordBatchStream;
use fg_core::{Error, Key, Result};
use fg_graph::{BoxKind, Described, GraphIndex, Sample, StepStatus, ViewFacts};
use fg_protocol::{
    Body, BodyIdx, CodeRef, ControlPlane, Declared, GraphSpec, IndexKind, IndexSpec, InputHead,
    NodeKind,
};
use fg_protocol::{
    Notice, Params, Progress, Publish, PublishAck, TableSpec, VersionRef, parse_args,
};
use fg_store::auth::registry::Access;
use fg_store::catalog::records::{DELETED, JobRow, RecipeRow, ViewRow, WorkerRow};
use fg_store::commit::{CommitBatch, Committer, Maintenance};
use fg_store::system::{Definitions, Fleet};
use fg_store::tables::write::{DeleteRows, Edit};
use fg_store::{
    Blobs, Catalog, Collected, Coverage, Credentials, IdPages, SqlEngine, Store, TableKind, Tables,
};
use futures::{TryStreamExt, future::BoxFuture};
use lance::index::DatasetIndexExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{broadcast, watch};

use crate::jobs::{JobRecords, inline_part, owners_dir};
use crate::plan::RunningCalls;
use crate::publish::{PublishDeps, Publisher};

pub struct ProjectHost {
    pub name: String,
    pub store: Arc<Store>,
    pub tables: Arc<Tables>,
    pub catalog: Arc<Catalog>, // plan gap: Catalog is not Clone; Arc
    pub committer: Arc<Committer>,
    pub coverage: Arc<Mutex<Coverage>>,
    pub sql: Arc<SqlEngine>,
    pub blobs: Arc<Blobs>,
    pub jobs: Arc<JobRecords>,
    pub publisher: Arc<Publisher>,
    pub id_pages: Option<Arc<IdPages>>,
    pub running_calls: RunningCalls,
    pub positions: CounterBlock,
    pub generations: Option<CounterBlock>,
    pub partitions: u32,
    pub notify: broadcast::Sender<Notice>,
    pub revoked: broadcast::Sender<String>,
    pub pages: broadcast::Sender<(String, fg_protocol::IndexPages, Bytes)>,
    pub test_mode: bool,
    pub catalog_url: String,
    pub(crate) kinds: RwLock<HashMap<String, String>>,
    pub(crate) txns: tokio::sync::Mutex<tokio::task::JoinSet<Result<()>>>,
    gc_lock: tokio::sync::Mutex<()>,
    fleet: OnceLock<Arc<dyn Fleet>>, // plan gap: `Server` sets its fleet by `serve_fleet`
    creds: Option<Credentials>,
    resolver: Option<Arc<dyn fg_store::credentials::StoreResolver>>,
    defs: RwLock<Arc<Definitions>>, // new: needed by nodes.rs (5.62)
    recovered_running: RwLock<BTreeSet<String>>,
    queued: RwLock<BTreeSet<String>>,
    pub(crate) pending_bundles: Mutex<HashMap<Key, tokio::task::JoinHandle<Result<()>>>>,
}

/// A durable counter block (5.53): values only below the durable end; next block at 3/4 used.
pub struct CounterBlock {
    catalog: Arc<Catalog>,
    project: String,
    name: String,
    size: u64,
    state: Mutex<(u64, u64)>, // next, end
    refill: Mutex<Option<tokio::task::JoinHandle<Result<Range<u64>>>>>,
}

impl CounterBlock {
    pub async fn open(catalog: Arc<Catalog>, project: &str, name: &str, size: u64) -> Result<Self> {
        let r = catalog.reserve_block(project, name, size).await?;
        let start = if name == "generation" && r.start == 0 {
            1
        } else {
            r.start
        };
        let (project, name, state) = (
            project.to_string(),
            name.to_string(),
            Mutex::new((start, r.end)),
        );
        Ok(CounterBlock {
            catalog,
            project,
            name,
            size,
            state,
            refill: Mutex::new(None),
        })
    }

    pub async fn take(&self, n: u64) -> Result<Range<u64>> {
        if n == 0 {
            let next = self.state.lock().unwrap().0;
            return Ok(next..next);
        }
        loop {
            {
                let (mut st, mut refill) =
                    (self.state.lock().unwrap(), self.refill.lock().unwrap());
                if let Some(end) = st.0.checked_add(n)
                    && end <= st.1
                {
                    let start = st.0;
                    st.0 = end;
                    if st.1 - st.0 < self.size / 4 && refill.is_none() {
                        let (c, p, m, s) = (
                            self.catalog.clone(),
                            self.project.clone(),
                            self.name.clone(),
                            self.size,
                        );
                        *refill = Some(tokio::spawn(
                            async move { c.reserve_block(&p, &m, s).await },
                        ));
                    }
                    return Ok(start..end);
                }
            }
            if n > self.size {
                let block = self
                    .catalog
                    .reserve_block(&self.project, &self.name, n)
                    .await?;
                return Ok(block);
            }
            let pending = self.refill.lock().unwrap().take();
            let block = match pending {
                Some(h) => h.await.map_err(|e| Error::Catalog(e.to_string()))??,
                None => {
                    self.catalog
                        .reserve_block(&self.project, &self.name, self.size)
                        .await?
                }
            };
            *self.state.lock().unwrap() = (block.start, block.end);
        }
    }

    fn stop(&self) {
        self.refill.lock().unwrap().take().inspect(|h| h.abort());
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct StoredRecipe {
    pub column: String,
    pub recipe: Key,
    pub node: String,
    pub call_site: Option<Key>,
    pub job: String,
    pub rows: u64,
}

// plan gap: `SqlEngine` needs a `CatalogView` and a `Fleet`: this host (weak); `Server`'s fleet once set, else empty rows.
struct HostView(Weak<ProjectHost>);

impl HostView {
    fn host(&self) -> Result<Arc<ProjectHost>> {
        self.0
            .upgrade()
            .ok_or_else(|| Error::Catalog("the project is closed".into()))
    }
    fn fleet(&self) -> Option<Arc<dyn Fleet>> {
        self.0.upgrade()?.fleet.get().cloned()
    }
}

impl fg_store::sql::engine::CatalogView for HostView {
    fn head(
        &self,
        table: &str,
        at: Option<&VersionRef>,
    ) -> BoxFuture<'_, Result<(InputHead, Body)>> {
        let (table, at) = (table.to_string(), at.cloned());
        Box::pin(async move { self.host()?.head(&table, at.as_ref()).await })
    }
    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>> {
        let job = job.to_string();
        Box::pin(async move { self.host()?.job_status_of(&job).await })
    }
    fn call_rows(&self, table: &str, call: &str) -> BoxFuture<'_, Result<Option<u64>>> {
        let (table, call) = (table.to_string(), call.to_string());
        Box::pin(async move {
            let host = self.host()?;
            let (_, _, rows) =
                fg_store::sql::refs::resolve_call_ref(&host.catalog, &host.name, &call, &table)
                    .await?;
            Ok(rows)
        })
    }
}

impl Fleet for HostView {
    fn edges(&self, who: &Access) -> RecordBatch {
        self.fleet().map_or_else(
            || RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty())),
            |f| f.edges(who),
        )
    }
    fn projects(&self, who: &Access) -> RecordBatch {
        self.fleet().map_or_else(
            || fg_store::system::projects_batch(&[]),
            |f| f.projects(who),
        )
    }
    fn nodes(&self, who: &Access) -> RecordBatch {
        self.fleet()
            .map_or_else(|| fg_store::system::nodes_batch(&[]), |f| f.nodes(who))
    }
    fn definitions(&self, who: &Access, project: &str) -> Arc<Definitions> {
        self.fleet().map_or_else(
            || {
                self.0
                    .upgrade()
                    .map(|h| h.definitions())
                    .unwrap_or_default()
            },
            |f| f.definitions(who, project),
        )
    }
}

// plan gap: `fg_store::sql::current::current` is crate-private: the latest recipe per column here.
fn latest(rows: Vec<RecipeRow>) -> Vec<RecipeRow> {
    rows.into_iter()
        .map(|r| ((r.table_name.clone(), r.column.clone()), r))
        .collect::<BTreeMap<_, _>>()
        .into_values()
        .collect()
}

// plan gap: the client's encoding of edit rows: one Arrow IPC stream in body row 0.
fn body_rows(body: Option<&Body>) -> Result<RecordBatch> {
    let bytes = body
        .ok_or_else(|| Error::Protocol("rows go in the body".into()))?
        .get(BodyIdx(0))?;
    fg_protocol::ipc_decode(datafusion::arrow::buffer::Buffer::from_vec(bytes.to_vec()))
}

fn reply<T: Serialize>(v: T) -> Result<(Value, Option<Body>)> {
    Ok((serde_json::to_value(v).map_err(Error::protocol)?, None))
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct Args {
    table: String,
    job: Option<String>,
    name: String,
    uri: String,
    sql: String,
    params: String,
    store: bool,
    timeout: Option<f64>,
    key_base: String,
    row: Option<WorkerRow>,
    code: Option<BTreeMap<String, String>>,
    value: String,
    column: String,
    old: String,
    new: String,
    ids: Vec<String>,
    hash: Option<Key>,
    query: String,
    sql_params: Option<Params>,
    recipes: Vec<RecipeRow>,
    views: Vec<ViewRow>,
    target: Option<String>,
    retention: Option<String>,
    graph: Option<GraphSpec>,
    rows: Option<usize>,
}

impl ProjectHost {
    pub async fn open(
        project: &str,
        store_uri: &str,
        cache_dir: &Path,
        catalog: Arc<Catalog>,
        creds: Option<Credentials>,
        budget: fg_core::Budget,
    ) -> Result<Arc<Self>> {
        Self::open_with(project, store_uri, cache_dir, catalog, creds, None, budget, true).await
    }

    pub(crate) async fn open_cluster(
        project: &str,
        store_uri: &str,
        cache_dir: &Path,
        catalog: Arc<Catalog>,
        creds: Option<Credentials>,
        resolver: Option<Arc<dyn fg_store::credentials::StoreResolver>>,
        budget: fg_core::Budget,
    ) -> Result<Arc<Self>> {
        Self::open_with(project, store_uri, cache_dir, catalog, creds, resolver, budget, false).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_with(
        project: &str,
        store_uri: &str,
        cache_dir: &Path,
        catalog: Arc<Catalog>,
        creds: Option<Credentials>,
        resolver: Option<Arc<dyn fg_store::credentials::StoreResolver>>,
        budget: fg_core::Budget,
        test_mode: bool,
    ) -> Result<Arc<Self>> {
        std::fs::create_dir_all(cache_dir)?;
        let cache =
            fg_store::BlockCache::open(&cache_dir.join("blocks"), fg_store::disk::DEFAULT_LIMIT)?;
        let store = Arc::new(Store::open(store_uri, creds.as_ref(), cache.clone()).await?);
        if test_mode {
            store.check_not_claimed().await?
        }
        let tables = Arc::new(Tables::new(store.clone()));
        if let Some(r) = &resolver {
            tables.set_resolver(r.clone());
        }
        tables
            .load_placement_with(&catalog, project, creds.as_ref())
            .await?;
        let kinds = catalog
            .tables(project)
            .await?
            .into_iter()
            .map(|t| (t.name, t.kind.as_str().to_string()))
            .collect();
        let defs = Definitions {
            recipes: latest(catalog.recipes(project).await?),
            views: catalog.views(project).await?,
            writers: BTreeMap::new(),
        }; // plan gap: no writers reader
        let coverage = Arc::new(Mutex::new(Coverage::load(catalog.coverage(project).await?)));
        let positions = CounterBlock::open(catalog.clone(), project, "pos", 1 << 40).await?;
        let generations = if test_mode {
            Some(CounterBlock::open(catalog.clone(), "", "generation", 1 << 20).await?)
        } else {
            None
        };
        let (partitions, blobs) = (
            catalog.partitions(project, None).await?,
            Arc::new(Blobs::new(store.clone(), None)),
        );
        let id_pages = if test_mode {
            None
        } else {
            Some(IdPages::open(&cache.dir("idpages"))?)
        };
        let committer = if test_mode {
            Committer::new(tables.clone())
        } else {
            Committer::new(tables.clone()).keeping()
        };
        let (committer, notify) = (Arc::new(committer), broadcast::channel(1024).0);
        let config = if test_mode {
            fg_core::Config::test_mode()
        } else {
            fg_core::Config::default()
        };
        let deps = PublishDeps {
            project: project.to_string(),
            store: store.clone(),
            tables: tables.clone(),
            catalog: catalog.clone(),
            coverage: coverage.clone(),
            blobs: blobs.clone(),
            id_pages: id_pages.clone(),
            config,
            link_bytes_per_s: fg_core::link_speed(),
            test_mode,
        };
        let (publisher, catalog_url) = (
            Publisher::new(committer.clone(), notify.clone(), deps),
            catalog.url().to_string(),
        );
        let host = Arc::new_cyclic(|me: &Weak<ProjectHost>| ProjectHost {
            sql: Arc::new(
                SqlEngine::new(tables.clone(), Arc::new(HostView(me.clone())), project)
                    .with_memory(budget.limit(), cache.dir("spill"))
                    .with_system(catalog.clone(), Arc::new(HostView(me.clone()))),
            ),
            name: project.to_string(),
            jobs: Arc::new(JobRecords::new(owners_dir(&catalog_url))),
            running_calls: RunningCalls::default(),
            revoked: broadcast::channel(64).0,
            pages: broadcast::channel(64).0,
            kinds: RwLock::new(kinds),
            txns: Default::default(),
            gc_lock: Default::default(),
            fleet: OnceLock::new(),
            defs: RwLock::new(Arc::new(defs)),
            recovered_running: RwLock::new(BTreeSet::new()),
            queued: RwLock::new(BTreeSet::new()),
            pending_bundles: Default::default(),
            store,
            tables,
            catalog,
            committer,
            coverage,
            blobs,
            publisher,
            id_pages,
            positions,
            generations,
            partitions,
            notify,
            test_mode,
            catalog_url,
            creds,
            resolver,
        });
        let since = host.catalog.last_versions(project).await?; // 6.33 over every table
        let mut names: BTreeSet<String> = host
            .kinds
            .read()
            .unwrap()
            .keys()
            .chain(since.keys())
            .cloned()
            .collect();
        let mut discovered: Vec<(String, TableKind)> = Vec::new();
        if names.is_empty() {
            let tbl_prefix = host.store.path("tables");
            if let Ok(listed) = host
                .store
                .object_store
                .list_with_delimiter(Some(&tbl_prefix))
                .await
            {
                for p in listed.common_prefixes {
                    if let Some(name) = p.filename().and_then(|s| s.strip_suffix(".lance"))
                        && !name.is_empty()
                    {
                        names.insert(name.to_string());
                        discovered.push((name.to_string(), TableKind::Editable));
                    }
                }
            }
            let sys_prefix = host.store.path("system");
            if let Ok(listed) = host
                .store
                .object_store
                .list_with_delimiter(Some(&sys_prefix))
                .await
            {
                for p in listed.common_prefixes {
                    if let Some(stem) = p.filename().and_then(|s| s.strip_suffix(".lance")) {
                        let table = match stem {
                            "calls" => Some("fg.calls"),
                            "calls_recent" => Some("calls_recent"),
                            "errors" => Some("fg.errors"),
                            "logs" => Some("fg.logs"),
                            _ => None,
                        };
                        if let Some(t) = table {
                            names.insert(t.to_string());
                        }
                    }
                }
            }
        }
        let recovered = host
            .publisher
            .recover(&names.into_iter().collect::<Vec<_>>(), &since)
            .await?;
        if !discovered.is_empty() || !recovered.outputs.is_empty() {
            let mut by_job: BTreeMap<String, BTreeMap<String, u64>> = BTreeMap::new();
            for (j, t, v) in &recovered.outputs {
                if t == "calls_recent" {
                    continue;
                }
                by_job
                    .entry(j.clone())
                    .or_default()
                    .entry(t.clone())
                    .and_modify(|cur| *cur = (*cur).max(*v))
                    .or_insert(*v);
            }
            let mut missing_jobs: Vec<(String, String)> = Vec::new();
            for (j, map) in by_job {
                if host.catalog.job(project, &j).await?.is_none() {
                    let outputs = serde_json::to_string(&map).map_err(Error::storage)?;
                    missing_jobs.push((j, outputs));
                }
            }
            if !discovered.is_empty() || !missing_jobs.is_empty() {
                let now = fg_store::catalog::db::now_micros();
                let mut tx = host.catalog.begin().await?;
                for (name, kind) in &discovered {
                    tx.ensure_table(project, name, *kind).await?;
                }
                for (id, outputs) in missing_jobs {
                    let row = JobRow {
                        id,
                        name: None,
                        status: "succeeded".into(),
                        submitted: now,
                        started: Some(now),
                        finished: Some(now),
                        git_commit: None,
                        git_dirty_hash: None,
                        bundle: None,
                        client_host: None,
                        targets: "[]".into(),
                        pinned: false,
                        inputs: "{}".into(),
                        outputs,
                        error: None,
                    };
                    tx.insert_job(project, &row).await?;
                }
                tx.commit().await?;
                if !discovered.is_empty() {
                    let mut ks = host.kinds.write().unwrap();
                    for (name, kind) in discovered {
                        ks.entry(name).or_insert_with(|| kind.as_str().to_string());
                    }
                }
            }
        }
        if !recovered.outputs.is_empty() || !recovered.prefixes.is_empty() {
            tracing::info!(
                project = %host.name,
                outputs = recovered.outputs.len(),
                prefixes = recovered.prefixes.len(),
                calls = recovered.calls.len(),
                "recovered uncommitted catalog metadata from manifests"
            );
        }
        if let Some(p) = &host.id_pages {
            drop(p.refill(&host.tables)); // 6.32 step 5: ready without waiting
        }
        Ok(host)
    }

    pub fn serve_fleet(&self, fleet: Arc<dyn Fleet>) {
        let _ = self.fleet.set(fleet);
    }
    // new (nodes.rs); refreshes short-lived credentials when present.
    pub async fn store_options(&self) -> Result<Option<BTreeMap<String, String>>> {
        match &self.creds {
            Some(c) => Ok(Some(c.options().await?)),
            None => Ok(None),
        }
    }

    pub(crate) async fn credentials_for(&self, uri: &str) -> Result<Option<Credentials>> {
        match &self.resolver {
            Some(r) => r.credentials_for(uri).await,
            None => Ok(None),
        }
    }

    pub(crate) async fn store_options_for(&self, uri: &str) -> Result<Option<BTreeMap<String, String>>> {
        if let Some(c) = self.credentials_for(uri).await? {
            return Ok(Some(c.options().await?));
        }
        if uri.trim_end_matches('/') == self.store.root.trim_end_matches('/') {
            return self.store_options().await;
        }
        Ok(None)
    }
    // new (nodes.rs).
    pub fn definitions(&self) -> Arc<Definitions> {
        self.defs.read().unwrap().clone()
    }

    pub(crate) async fn reload_definitions(&self) -> Result<()> {
        let (recipes, views) = (
            latest(self.catalog.recipes(&self.name).await?),
            self.catalog.views(&self.name).await?,
        );
        let writers = self.definitions().writers.clone();
        Ok(*self.defs.write().unwrap() = Arc::new(Definitions {
            recipes,
            views,
            writers,
        }))
    }

    /// The one dispatch of the project-scoped client methods (spec 8.0, dedup D1).
    pub async fn call(
        self: &Arc<Self>,
        method: &str,
        args: &serde_json::value::RawValue,
        body: Option<Body>,
    ) -> Result<(Value, Option<Body>)> {
        self.call_as(&Access::Local, method, args, body).await
    }

    pub(crate) async fn call_as(
        self: &Arc<Self>,
        access: &Access,
        method: &str,
        args: &serde_json::value::RawValue,
        body: Option<Body>,
    ) -> Result<(Value, Option<Body>)> {
        if method == "declare" {
            return reply(self.declare(&parse_args::<TableSpec>(args)?).await?);
        }
        let a: Args = parse_args(args)?;
        let missing = |what: &str| Error::Protocol(format!("{method}: no {what}"));
        let job = a.job.as_deref().unwrap_or("");
        match method {
            "open_store" => reply(self.open_store(&a.table, &a.uri).await?),
            "define_view" => reply(
                self.define_view(&a.name, &a.sql, &a.params, a.store)
                    .await?,
            ),
            "status" => reply(self.status(job).await?),
            "wait" => {
                let timeout = match a.timeout {
                    Some(t) if !t.is_finite() || t < 0.0 => {
                        return Err(Error::Definition(format!("invalid timeout {t}")));
                    }
                    Some(t) => Some(Duration::from_secs_f64(t)),
                    None => None,
                };
                reply(self.wait(job, timeout).await?)
            }
            "pin" => reply(self.pin(job).await?),
            "progress" => reply(self.progress(job).await?),
            "call_blob" => reply(self.call_blob(&a.key_base).await?),
            "table_kind" => reply(self.table_kind(&a.table)),
            "register_worker" => reply(
                self.register_worker(&a.row.ok_or_else(|| missing("row"))?, a.code.as_ref())
                    .await?,
            ),
            "secret" => Err(Error::PermissionDenied(
                "clients may not read plaintext secrets".into(),
            )),
            "set_secret" => reply(self.set_secret(&a.name, &a.value).await?),
            "remove_secret" => reply(self.remove_secret(&a.name).await?),
            "job_graph" => reply(self.job_graph(job).await?),
            "job_code" => reply(self.job_code(job).await?),
            "delete_recipe" => reply(self.delete_recipe(&a.table, &a.column).await?),
            "rename_column" => reply(self.rename_column(&a.table, &a.old, &a.new).await?),
            "rename_table" => reply(self.rename_table(&a.old, &a.new).await?),
            "store_uri" => reply(self.store_uri()),
            "append" => reply(
                self.edit(&a.table, Edit::Append(body_rows(body.as_ref())?))
                    .await?,
            ),
            "update" => reply(
                self.edit(&a.table, Edit::Update(body_rows(body.as_ref())?))
                    .await?,
            ),
            "delete" => reply(self.edit(&a.table, Edit::Delete(a.ids)).await?),
            "sync_literal" => reply(
                self.sync_literal(
                    &a.table,
                    body_rows(body.as_ref())?,
                    a.hash.ok_or_else(|| missing("hash"))?,
                )
                .await?,
            ),
            "upload_bundle" => reply(
                self.upload_bundle(
                    &a.hash.ok_or_else(|| missing("hash"))?.to_hex(),
                    Bytes::from(
                        body.ok_or_else(|| missing("body"))?
                            .get(BodyIdx(0))?
                            .to_vec(),
                    ),
                )
                .await?,
            ),
            "stored_recipes" => reply(self.stored_recipes(&a.table).await?),
            "sql" => {
                let batches: Vec<RecordBatch> = self
                    .sql_as_with(
                        access,
                        &a.query,
                        &a.sql_params.unwrap_or(Params::Positional(vec![])),
                        &a.recipes,
                        &a.views,
                    )
                    .await?
                    .try_collect()
                    .await
                    .map_err(Error::sql)?;
                let mut b = Body::builder();
                batches
                    .iter()
                    .try_for_each(|x| fg_protocol::ipc_bytes(x).map(|bytes| drop(b.push(bytes))))?;
                Ok((json!({"batches": batches.len()}), Some(b.finish())))
            }
            "gc" => reply(
                self.gc(
                    a.target.as_deref(),
                    fg_store::gc::retention(a.retention.as_deref())?,
                )
                .await?
                .to_json(),
            ),
            "drop" => reply(ProjectHost::drop(self, &a.name).await?),
            "draw" => reply(
                self.draw(&a.graph.ok_or_else(|| missing("graph"))?, a.rows.unwrap_or(0))
                    .await?,
            ),
            "graph" => reply(
                self.graph(
                    a.job.as_deref().filter(|j| !j.is_empty()),
                    a.rows.unwrap_or(0),
                )
                .await?,
            ),
            other => Err(Error::Protocol(format!("method {other:?} removed"))),
        }
    }

    /// Waits for every catalog transaction in flight; stops the counter refills (6.23).
    pub async fn close(&self) -> Result<()> {
        self.positions.stop();
        self.generations.iter().for_each(CounterBlock::stop);
        let (mut first, mut txns) = (Ok(()), self.txns.lock().await);
        while let Some(r) = txns.join_next().await {
            first = first.and(r.map_err(|e| Error::Catalog(e.to_string())).and_then(|r| r));
        }
        first
    }

    pub fn control(self: &Arc<Self>) -> Arc<dyn ControlPlane> {
        self.clone()
    }
    async fn submit(&self, batch: CommitBatch) -> Result<u64> {
        self.publisher
            .submit_batch(batch)
            .await
            .map_err(|_| Error::Cancelled)?
    }

    /// Kind, `store=` move (5.66), `index=` batches, `disk_cache` (3.31, 3.33).
    pub async fn declare(&self, spec: &TableSpec) -> Result<Declared> {
        let row = self.catalog.table(&self.name, &spec.name).await?;
        let mut tx = self.catalog.begin().await?;
        if row.is_none() {
            tx.ensure_table(&self.name, &spec.name, TableKind::Editable)
                .await?;
        }
        if let Some(v) = spec.disk_cache {
            tx.set_disk_cached(&self.name, &spec.name, v).await?;
        }
        if let Some(d) = &spec.doc {
            tx.set_table_doc(&self.name, &spec.name, d).await?;
        }
        tx.commit().await?;
        let disk_cache = match spec.disk_cache {
            Some(v) => v,
            None => self
                .catalog
                .disk_cached(&self.name)
                .await?
                .contains(&spec.name),
        };
        self.kinds
            .write()
            .unwrap()
            .entry(spec.name.clone())
            .or_insert_with(|| "editable".into());
        let exists = self.tables.head(&spec.name).await.is_ok();
        if self.catalog.locations(&self.name).await?.get(&spec.name) != spec.location.as_ref() {
            if let Some(j) = self.jobs.writer_of(&spec.name) {
                return Err(Error::Definition(format!(
                    "table {} is being written by job {j}; cancel it or wait",
                    spec.name
                )));
            }
            let to = self.attach(spec.location.as_deref()).await?;
            if exists {
                self.submit(CommitBatch::maintenance(
                    &spec.name,
                    Maintenance::Move(
                        to.as_ref()
                            .map_or_else(|| self.store.clone(), |(s, _)| s.clone()),
                    ),
                ))
                .await?;
            }
            self.place(&spec.name, to.as_ref()).await?;
        }
        if !exists {
            let kind = row.as_ref().map_or(TableKind::Editable, |r| r.kind);
            let schema = Arc::new(arrow_schema::Schema::new(
                fg_store::tables::columns::system_fields(),
            ));
            self.tables.declare(&spec.name, schema, kind).await?;
        }
        // plan gap: `TableSpec` carries no column types, so no `Maintenance::AddColumns`.
        let specs: Vec<IndexSpec> = spec
            .index
            .iter()
            .map(|c| IndexSpec {
                column: c.clone(),
                kind: IndexKind::BTree,
            })
            .collect();
        let had = self.publisher.has_index_specs(&spec.name);
        if !specs.is_empty() || had {
            self.publisher.set_index_specs(&spec.name, specs.clone());
        }
        for b in if exists && (!specs.is_empty() || had) {
            fg_store::tables::indexes::upkeep(&self.tables, &spec.name, &specs).await?
        } else {
            vec![]
        } {
            self.submit(b).await?;
        }
        Ok(Declared {
            kind: row.filter(|r| r.kind != TableKind::Editable).map(|r| {
                if r.kind == TableKind::View {
                    "view"
                } else {
                    "op"
                }
                .into()
            }),
            disk_cache,
        })
    }

    pub async fn define_view(
        &self,
        name: &str,
        sql: &str,
        params: &str,
        store: bool,
    ) -> Result<()> {
        let mut tx = self.catalog.begin().await?;
        tx.ensure_table(&self.name, name, TableKind::View).await?;
        tx.define_view(
            &self.name,
            &ViewRow {
                name: name.into(),
                sql: sql.into(),
                params: params.into(),
                stored: store,
            },
        )
        .await?;
        tx.commit().await?;
        self.kinds
            .write()
            .unwrap()
            .insert(name.to_string(), "view".into());
        self.reload_definitions().await
    }

    // plan gap: `Tables` has no `attach`: the root is opened here; None for the project's own store.
    async fn attach(&self, uri: Option<&str>) -> Result<Option<(Arc<Store>, String)>> {
        let Some(uri) = uri else { return Ok(None) };
        let creds = self.credentials_for(uri).await?;
        let s = Store::open(uri, creds.as_ref(), self.store.cache.clone()).await?;
        if s.local.is_none() {
            s.write_contract().await?;
        }
        let id = s.store_id().await?;
        if let Some((_, k)) = self
            .catalog
            .stores(&self.name)
            .await?
            .into_iter()
            .find(|(u, k)| *u == s.root && *k != id)
        {
            return Err(Error::Definition(format!(
                "store {uri} holds store_id {id}, not the project's {k}: another store is at that path now"
            )));
        }
        Ok((s.root != self.store.root).then(|| (Arc::new(s), id)))
    }

    async fn place(&self, name: &str, s: Option<&(Arc<Store>, String)>) -> Result<()> {
        let mut tx = self.catalog.begin().await?;
        if let Some((s, id)) = s {
            tx.record_store(&self.name, &s.root, id).await?;
        }
        tx.set_location(&self.name, name, s.map(|(s, _)| s.root.as_str()))
            .await?;
        tx.commit().await?;
        self.tables.load_placement(&self.catalog, &self.name).await
    }

    /// kept: C/host.rs:928, changed: returns the root string.
    pub async fn open_store(&self, table: &str, uri: &str) -> Result<Option<String>> {
        let s = self.attach(Some(uri)).await?;
        let root = s.as_ref().map(|(s, _)| s.root.clone());
        let current = self.catalog.locations(&self.name).await?.remove(table);
        if current != root {
            if let Some(j) = self.jobs.writer_of(table) {
                return Err(Error::Definition(format!(
                    "table {table} is being written by job {j}; cancel it or wait"
                )));
            }
            if self.tables.head(table).await.is_err() {
                self.place(table, s.as_ref()).await?;
            }
        }
        Ok(root)
    }

    async fn upkeep_indexes(&self, table: &str) -> Result<()> {
        let specs = match self.publisher.index_specs_for(table) {
            Some(s) => s,
            None => {
                let Ok(head) = self.tables.head(table).await else {
                    return Ok(());
                };
                let Ok(idxs) = head.dataset.load_indices().await else {
                    return Ok(());
                };
                let mut cols: BTreeSet<String> = BTreeSet::new();
                for i in idxs.iter() {
                    if let Some(c) = i.name.strip_prefix("__fg_btree_") {
                        cols.insert(c.to_string());
                    }
                }
                if cols.is_empty() && head.rows < fg_store::tables::indexes::ZONE_ROWS {
                    return Ok(());
                }
                cols.into_iter()
                    .map(|column| IndexSpec {
                        column,
                        kind: IndexKind::BTree,
                    })
                    .collect()
            }
        };
        for b in fg_store::tables::indexes::upkeep(&self.tables, table, &specs).await? {
            self.submit(b).await?;
        }
        Ok(())
    }

    /// Editable edit (6.17): `_pos` from `positions`, then `Publisher::submit_edit`.
    pub async fn edit(&self, table: &str, edit: Edit) -> Result<u64> {
        let positions = match &edit {
            Edit::Append(b) | Edit::Update(b) if b.num_rows() > 0 => {
                self.positions.take(b.num_rows() as u64).await?
            }
            _ => 0..0,
        };
        let v = self
            .publisher
            .submit_edit(table, edit, positions)
            .await
            .map_err(|_| Error::Cancelled)??;
        self.upkeep_indexes(table).await?;
        Ok(v)
    }

    /// The diff, its parts through `submit_parts_with_schemas`, the `literal-<hash24>` tag (5.44).
    pub async fn sync_literal(
        &self,
        table: &str,
        rows: RecordBatch,
        hash: Key,
    ) -> Result<Option<u64>> {
        let head = match self.tables.head(table).await {
            Ok(h) => h,
            Err(Error::NotFound(_)) => {
                let schema = Arc::new(arrow_schema::Schema::new(
                    fg_store::tables::columns::system_fields(),
                ));
                self.tables
                    .declare(table, schema, TableKind::Editable)
                    .await?
            }
            Err(e) => return Err(e),
        };
        let Some(parts) = fg_store::tables::write::sync_literal(&head, rows.clone(), hash).await?
        else {
            return Ok(None);
        };
        if rows.num_rows() > 0 {
            let _ = self.positions.take(rows.num_rows() as u64).await?;
        }
        let ids: Vec<String> = parts
            .iter()
            .flat_map(|(_, d, _)| match d {
                Some(DeleteRows::Ids(a)) => (0..a.len())
                    .filter(|i| !a.is_null(*i))
                    .map(|i| a.value(i).to_string())
                    .collect(),
                _ => vec![],
            })
            .collect();
        let files: Vec<_> = parts
            .into_iter()
            .filter(|(p, _, _)| !p.files.is_empty())
            .map(|(p, _, schema)| (p, None, schema))
            .collect();
        let mut version = if ids.is_empty() {
            None
        } else {
            Some(self.edit(table, Edit::Delete(ids)).await?)
        };
        if !files.is_empty() {
            version = Some(
                self.publisher
                    .submit_parts_with_schemas(table, None, files)
                    .await
                    .map_err(|_| Error::Cancelled)??,
            );
        }
        if let Some(v) = version {
            self.tables
                .tag_move(table, &format!("literal-{}", &hash.to_hex()[..24]), v)
                .await?;
            self.upkeep_indexes(table).await?;
        }
        Ok(version)
    }

    /// One pack's `blobs.lance` rows as one Append part (5.59); returns after the commit.
    pub async fn blob_rows(&self, pack: &str, rows: RecordBatch) -> Result<u64> {
        if matches!(self.tables.head("blobs.lance").await, Err(Error::NotFound(_))) {
            self.tables
                .declare(
                    "blobs.lance",
                    fg_store::blobs::blobs_schema(),
                    TableKind::Blobs,
                )
                .await?;
        }
        let part = inline_part("blobs.lance", Some(pack.to_string()));
        self.publisher
            .submit_parts("blobs.lance", None, vec![(part, Some(rows))])
            .await
            .map_err(|_| Error::Cancelled)?
    }

    pub async fn drop(&self, name: &str) -> Result<()> {
        let mut plan =
            fg_store::gc::drop_plan(&self.tables, &self.catalog, &self.name, name).await?;
        for b in std::mem::take(&mut plan.batches) {
            self.submit(b).await?;
        }
        plan.finish(&self.tables, &self.catalog, &self.name).await?;
        self.coverage.lock().unwrap().forget_table(name);
        self.reload_definitions().await
    }

    /// `del t[col]`: removes a computed column's recipe (cached values stay until GC),
    /// or drops an input column on an editable table via a metadata-only Lance projection.
    pub async fn delete_recipe(&self, table: &str, column: &str) -> Result<()> {
        if column.starts_with('_') {
            return Err(Error::Definition(
                "system columns starting with '_' cannot be deleted".into(),
            ));
        }
        if self.jobs.writer_of(table).is_some()
            || self.jobs.input_versions().iter().any(|(t, _)| t == table)
        {
            return Err(Error::Definition(format!(
                "del {table}[{column:?}]: a job is currently using {table}; cancel or wait first"
            )));
        }
        let has_recipe = self
            .definitions()
            .recipes
            .iter()
            .any(|r| r.table_name == table && r.column == column && !r.removed());
        if !has_recipe
            && let Ok(head) = self.tables.head(table).await
            && head.schema.field_with_name(column).is_ok()
        {
            let kind = self.catalog.table(&self.name, table).await?.map(|r| r.kind);
            if kind != Some(TableKind::Editable) {
                return Err(Error::Definition(format!(
                    "del {table}[{column:?}]: only computed columns or input columns of editable tables can be deleted"
                )));
            }
            self.submit(CommitBatch::maintenance(
                table,
                Maintenance::DropColumns(vec![column.to_string()]),
            ))
            .await?;
            return self.reload_definitions().await;
        }
        let defined = fg_store::catalog::db::now_micros();
        let row = RecipeRow {
            table_name: table.into(),
            column: column.into(),
            op_key: String::new(),
            version: format!("{DELETED}{defined}"),
            job: None,
            defined,
        };
        let mut tx = self.catalog.begin().await?;
        tx.define_recipe(&self.name, &row).await?;
        tx.commit().await?;
        self.reload_definitions().await
    }

    /// `t.rename(old, new)`: metadata-only column rename in Lance + recipe/coverage update.
    pub async fn rename_column(&self, table: &str, old: &str, new: &str) -> Result<()> {
        if old.is_empty() || new.is_empty() {
            return Err(Error::Definition("column names must be non-empty".into()));
        }
        if old.starts_with('_') || new.starts_with('_') {
            return Err(Error::Definition(
                "system columns starting with '_' cannot be renamed".into(),
            ));
        }
        if old == new {
            return Ok(());
        }
        if self.jobs.writer_of(table).is_some()
            || self.jobs.input_versions().iter().any(|(t, _)| t == table)
        {
            return Err(Error::Definition(format!(
                "{table}.rename({old:?}, {new:?}): a job is currently using {table}; cancel or wait first"
            )));
        }
        let head = self.tables.head(table).await?;
        if head.schema.field_with_name(old).is_err() {
            return Err(Error::NotFound(format!(
                "{table}.rename({old:?}, {new:?}): no column {old:?} on {table}"
            )));
        }
        if head.schema.field_with_name(new).is_ok() {
            return Err(Error::Definition(format!(
                "{table}.rename({old:?}, {new:?}): column {new:?} already exists on {table}"
            )));
        }
        let current_recipe = self
            .definitions()
            .recipes
            .iter()
            .find(|r| r.table_name == table && r.column == old && !r.removed())
            .cloned();
        if self
            .definitions()
            .recipes
            .iter()
            .any(|r| r.table_name == table && r.column == new && !r.removed())
        {
            return Err(Error::Definition(format!(
                "{table}.rename({old:?}, {new:?}): column {new:?} already has a recipe on {table}"
            )));
        }
        self.submit(CommitBatch::maintenance(
            table,
            Maintenance::RenameColumn {
                old: old.to_string(),
                new: new.to_string(),
            },
        ))
        .await?;
        let mut tx = self.catalog.begin().await?;
        if let Some(rec) = current_recipe {
            let defined = fg_store::catalog::db::now_micros();
            tx.define_recipe(
                &self.name,
                &RecipeRow {
                    table_name: table.into(),
                    column: old.into(),
                    op_key: String::new(),
                    version: format!("{DELETED}{defined}"),
                    job: None,
                    defined,
                },
            )
            .await?;
            tx.define_recipe(
                &self.name,
                &RecipeRow {
                    table_name: table.into(),
                    column: new.into(),
                    op_key: rec.op_key,
                    version: rec.version,
                    job: rec.job,
                    defined: defined + 1,
                },
            )
            .await?;
        }
        tx.rename_column(&self.name, table, old, new).await?;
        tx.commit().await?;
        *self.coverage.lock().unwrap() =
            Coverage::load(self.catalog.coverage(&self.name).await?);
        self.reload_definitions().await
    }

    /// `p.rename(old, new)`: renames a table or view in storage and catalog.
    pub async fn rename_table(&self, old: &str, new: &str) -> Result<()> {
        if old.is_empty()
            || new.is_empty()
            || new.starts_with('_')
            || new.contains('/')
            || new.contains('.')
        {
            return Err(Error::Definition(format!(
                "invalid table name {new:?}"
            )));
        }
        if old == new {
            return Ok(());
        }
        if !self.jobs.is_empty() || !self.publisher.is_idle() {
            return Err(Error::Definition(format!(
                "p.rename({old:?}, {new:?}): wait for or cancel running jobs first"
            )));
        }
        let tables = self.catalog.tables(&self.name).await?;
        let views = self.catalog.views(&self.name).await?;
        let drops = self.catalog.drops(&self.name).await?;
        let is_live = |name: &str| {
            let dropped = drops.get(name).copied();
            let in_tables = tables
                .iter()
                .find(|t| t.name == name)
                .is_some_and(|t| dropped.is_none_or(|d| d < t.created));
            let in_views = views
                .iter()
                .any(|v| v.name == name && dropped.is_none());
            in_tables || in_views
        };
        if !is_live(old) {
            return Err(Error::NotFound(format!(
                "p.rename({old:?}, {new:?}): no table or view {old:?} in fg.tables"
            )));
        }
        if is_live(new) {
            return Err(Error::Definition(format!(
                "p.rename({old:?}, {new:?}): table or view {new:?} already exists"
            )));
        }
        let reads_old = |sql: &str| {
            fg_store::sql::engine::table_data(sql).is_ok_and(|ts| ts.iter().any(|t| t == old))
        };
        let mut readers: Vec<String> = views
            .iter()
            .filter(|v| v.name != old && is_live(&v.name) && reads_old(&v.sql))
            .map(|v| v.name.clone())
            .collect();
        for t in &tables {
            if t.name != old
                && is_live(&t.name)
                && self
                    .catalog
                    .sources(&self.name, &t.name)
                    .await?
                    .iter()
                    .any(|s| s.name == old)
            {
                readers.push(t.name.clone());
            }
        }
        if !readers.is_empty() {
            readers.sort();
            readers.dedup();
            return Err(Error::Definition(format!(
                "p.rename({old:?}, {new:?}): {} read {old:?}; drop or redefine them first",
                readers.join(", ")
            )));
        }
        self.tables.rename_dataset(old, new).await?;
        self.publisher.rename_table(old, new);
        let mut tx = self.catalog.begin().await?;
        tx.rename_table(&self.name, old, new).await?;
        tx.commit().await?;
        {
            let mut kinds = self.kinds.write().unwrap();
            if let Some(k) = kinds.remove(old) {
                kinds.insert(new.to_string(), k);
            }
        }
        *self.coverage.lock().unwrap() =
            Coverage::load(self.catalog.coverage(&self.name).await?);
        self.reload_definitions().await
    }

    /// `p.gc(target)` (5.55, 5.60) under `gc_lock`; every batch through the queue.
    pub async fn gc(&self, target: Option<&str>, retention: Duration) -> Result<Collected> {
        let _one = self.gc_lock.lock().await;
        let live_versions: Vec<_> = self
            .jobs
            .input_versions()
            .into_iter()
            .filter_map(|(t, v)| Some((self.tables.uri(&t).ok()?, v)))
            .collect();
        let mut total = fg_store::gc::Collected::default();
        for pass in 0..3 {
            let open_fragments = self.publisher.open_fragments().await;
            let idle = self.jobs.is_empty() && self.publisher.is_idle();
            let live = fg_store::gc::Collect {
                live_versions: live_versions.clone(),
                open_fragments,
                idle,
                ..Default::default()
            };
            *live.live_files.lock() = self.publisher.live_files();
            let (batches, report) = fg_store::gc::collect(
                &self.tables,
                &self.catalog,
                &self.name,
                target,
                retention,
                SystemTime::now(),
                &live,
            )
            .await?;
            total.jobs_collected += report.jobs_collected;
            total.jobs_forgotten += report.jobs_forgotten;
            total.versions_removed += report.versions_removed;
            total.bytes_removed += report.bytes_removed;
            total.cache_entries_removed += report.cache_entries_removed;
            total.blobs_removed += report.blobs_removed;
            total.copies_removed += report.copies_removed;
            total.workers_removed += report.workers_removed;
            total.columns_dropped += report.columns_dropped;
            let mut had_takedown_work = false;
            for b in batches {
                if !b.rewrites.is_empty()
                    && b.rewrites
                        .iter()
                        .any(|g| g.old.iter().any(|r| r.deletion_file.is_some()))
                {
                    had_takedown_work = true;
                }
                if matches!(b.maintenance, Some(Maintenance::DropColumns(_)))
                    || (b.table == "blobs.lance" && (!b.deletes.is_empty() || !b.appends.is_empty()))
                {
                    had_takedown_work = true;
                }
                if b.table == "blobs.lance" && !b.deletes.is_empty() {
                    if let Ok(head) = self.tables.head("blobs.lance").await {
                        let mut dead = Vec::new();
                        for del in &b.deletes {
                            let fg_protocol::FragmentRef::Id(fid) = del.fragment else {
                                continue;
                            };
                            if let Ok(batch) =
                                crate::publish::read_physical(&head.dataset, fid, &["hash"]).await
                                && let Some(col) = batch
                                    .column_by_name("hash")
                                    .and_then(|c| c.as_any().downcast_ref::<FixedSizeBinaryArray>())
                            {
                                for &off in &del.offsets {
                                    let i = off as usize;
                                    if i < col.len()
                                        && !col.is_null(i)
                                        && let Ok(k) = <[u8; 32]>::try_from(col.value(i))
                                    {
                                        dead.push(Key(k));
                                    }
                                }
                            }
                        }
                        if !dead.is_empty() {
                            self.publisher.deleting(&dead);
                            self.blobs.forget(&dead);
                        }
                    }
                }
                self.submit(b).await?;
            }
            if !had_takedown_work || pass == 2 {
                break;
            }
        }
        Ok(total)
    }

    /// kept: C/host.rs:333-345. Its own `FG_RETENTION`, then `gc(None, ..)` hourly.
    pub fn retain(self: &Arc<Self>) -> Result<tokio::task::JoinHandle<()>> {
        let retention = fg_store::gc::retention(std::env::var("FG_RETENTION").ok().as_deref())?;
        let (me, every) = (Arc::downgrade(self), fg_store::gc::GC_INTERVAL);
        Ok(tokio::spawn(async move {
            let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            while let (_, Some(h)) = (ticks.tick().await, me.upgrade()) {
                match h.gc(None, retention).await {
                    Ok(r) => {
                        tracing::info!(project = %h.name, versions = r.versions_removed, "applied retention")
                    }
                    Err(e) => tracing::warn!(project = %h.name, "applying retention failed: {e}"),
                }
            }
        }))
    }

    pub async fn sql(
        &self,
        query: &str,
        params: &Params,
        recipes: &[RecipeRow],
    ) -> Result<SendableRecordBatchStream> {
        self.sql_as_with(&Access::Local, query, params, recipes, &[])
            .await
    }

    pub(crate) async fn sql_as_with(
        &self,
        access: &Access,
        query: &str,
        params: &Params,
        recipes: &[RecipeRow],
        extra_views: &[ViewRow],
    ) -> Result<SendableRecordBatchStream> {
        let stmt = fg_store::sql::engine::parse(query)?;
        if !self.test_mode && !fg_store::sql::engine::catalog_only(&stmt) {
            let names = fg_store::sql::rewrite::referenced_tables(&stmt).join(", ");
            return Err(Error::Sql(format!(
                "{names}: not catalog tables; a data node serves this query"
            )));
        }
        let mut views = self.catalog.views(&self.name).await?;
        for v in extra_views {
            if let Some(slot) = views.iter_mut().find(|x| x.name == v.name) {
                *slot = v.clone();
            } else {
                views.push(v.clone());
            }
        }
        let mut empty_tables = HashMap::new();
        if self.test_mode {
            let empty_schema = Arc::new(arrow_schema::Schema::new(
                fg_store::tables::columns::system_fields(),
            ));
            for t in self.catalog.tables(&self.name).await? {
                if t.kind != TableKind::View && self.tables.held(&t.name).is_none() {
                    empty_tables.insert(t.name, empty_schema.clone());
                }
            }
        }
        let mut ctx = fg_store::sql::engine::SqlContext::with_access(access.clone());
        ctx.recipes = recipes.to_vec();
        ctx.views = views;
        ctx.empty_tables = empty_tables;
        self.sql.sql_with(query, params, &ctx).await
    }

    /// Catalog `recipes` ⋈ `job_graphs` ⋈ `calls` (3.33).
    pub async fn stored_recipes(&self, table: &str) -> Result<Vec<StoredRecipe>> {
        let recipes: Vec<RecipeRow> = latest(self.catalog.recipes(&self.name).await?)
            .into_iter()
            .filter(|r| r.table_name == table)
            .collect();
        if recipes.is_empty() {
            return Ok(vec![]);
        }
        let mut out = vec![];
        for r in recipes.into_iter().filter(|r| !r.removed()) {
            let job = r.job.clone().unwrap_or_default();
            let g: Option<GraphSpec> = self
                .catalog
                .job_graph(&self.name, &job)
                .await?
                .and_then(|g| serde_json::from_str(&g).ok());
            let node_id = g
                .as_ref()
                .and_then(|g| {
                    Some(
                        g.table(table)?
                            .columns
                            .iter()
                            .find(|c| c.name == r.column)?
                            .node
                            .clone(),
                    )
                })
                .unwrap_or_default();
            let node_spec = g.as_ref().and_then(|g| g.node(&node_id));
            let node = node_spec
                .and_then(|n| serde_json::to_string(n).ok())
                .unwrap_or_default();
            let op = match node_spec.map(|n| &n.kind) {
                Some(NodeKind::Call { op, .. }) => op.clone(),
                _ => String::new(),
            };
            let call_site = self
                .catalog
                .job_code(&self.name, &job)
                .await?
                .and_then(|c| serde_json::from_str::<CodeRef>(&c).ok())
                .and_then(|c| Key::from_hex(&c.entry));
            let rows = self
                .catalog
                .calls(&self.name, &job)
                .await?
                .iter()
                .filter(|c| c.op == op)
                .map(|c| c.rows_out.max(0) as u64)
                .sum();
            out.push(StoredRecipe {
                column: r.column,
                recipe: Key::from_hex(&r.op_key).unwrap_or(Key([0; 32])),
                node,
                call_site,
                job,
                rows,
            });
        }
        Ok(out)
    }

    pub async fn draw(&self, graph: &GraphSpec, rows: usize) -> Result<Value> {
        let mut spec = graph.clone();
        fg_store::sql::writers::resolve_writers(&self.catalog, &self.name, &mut spec).await?;
        let mut d = describe(&spec, None)?;
        self.fill_statuses(&spec, &mut d).await?;
        sample(&mut d, &self.sql, rows).await;
        Ok(json_of(&d))
    }

    async fn fill_statuses(&self, spec: &GraphSpec, d: &mut Described) -> Result<()> {
        let index = GraphIndex::new(spec)?;
        let recipes: HashMap<(String, String), RecipeRow> =
            latest(self.catalog.recipes(&self.name).await?)
                .into_iter()
                .filter(|r| !r.removed())
                .map(|r| ((r.table_name.clone(), r.column.clone()), r))
                .collect();
        let mut col_nodes: HashMap<String, (&str, &str, &fg_protocol::NodeSpec)> = HashMap::new();
        let mut tables_needed: BTreeSet<&str> = BTreeSet::new();
        for n in &spec.nodes {
            if let Some((t, c)) = index.column_of(&n.id) {
                col_nodes.insert(format!("op:{t}.{c}"), (t, c, n));
                tables_needed.insert(t);
            }
        }
        let mut table_frags: HashMap<String, (u64, Vec<u64>)> = HashMap::new();
        for t in tables_needed {
            if let Ok(head) = self.tables.head(t).await {
                let frags = head
                    .dataset
                    .manifest()
                    .fragments
                    .iter()
                    .filter(|f| f.num_rows().unwrap_or(1) > 0)
                    .map(|f| f.id)
                    .collect();
                table_frags.insert(t.to_string(), (head.version, frags));
            }
        }
        let coverage = self.coverage.lock().unwrap();
        for b in &mut d.diagram.boxes {
            if b.kind != BoxKind::Op {
                continue;
            }
            if let Some(&(t, c, n)) = col_nodes.get(&b.key)
                && let NodeKind::Call { op, key_base, .. } = &n.kind
            {
                let op_hex = index.op(op).ok().map(|o| o.op_key.to_hex());
                b.status = Some(match recipes.get(&(t.to_string(), c.to_string())) {
                    Some(rec) if op_hex.as_deref().is_some_and(|k| k != rec.op_key) => {
                        StepStatus::CodeBehind
                    }
                    Some(_) => match table_frags.get(t) {
                        Some((ver, frags))
                            if coverage.uncovered(t, c, key_base, *ver, frags).is_empty() =>
                        {
                            StepStatus::Current
                        }
                        None => StepStatus::Current,
                        _ => StepStatus::DataBehind,
                    },
                    None => StepStatus::DataBehind,
                });
            }
        }
        Ok(())
    }

    pub async fn graph(&self, job: Option<&str>, rows: usize) -> Result<Value> {
        graph(&self.catalog, &self.name, &self.sql, job, rows).await
    }
    pub fn table_kind(&self, table: &str) -> Option<String> {
        self.kinds.read().unwrap().get(table).cloned()
    }

    pub async fn job_graph(&self, job: &str) -> Result<GraphSpec> {
        serde_json::from_str(
            &self
                .catalog
                .job_graph(&self.name, job)
                .await?
                .ok_or_else(|| Error::NotFound(format!("job {job}")))?,
        )
        .map_err(Error::protocol)
    }
    pub async fn job_code(&self, job: &str) -> Result<CodeRef> {
        serde_json::from_str(
            &self
                .catalog
                .job_code(&self.name, job)
                .await?
                .ok_or_else(|| Error::NotFound(format!("code of job {job}")))?,
        )
        .map_err(Error::protocol)
    }

    fn secrets(&self) -> Result<crate::secrets::SecretStore> {
        crate::secrets::SecretStore::open(self.catalog.clone(), &self.name)
    }
    pub async fn set_secret(&self, name: &str, value: &str) -> Result<()> {
        self.secrets()?.set(name, value).await
    }
    pub async fn secret(&self, name: &str) -> Result<Option<String>> {
        self.secrets()?.get(name).await
    }

    /// + `revoked`: `Server` pushes `SecretRevoked` (6.47).
    pub async fn remove_secret(&self, name: &str) -> Result<()> {
        self.secrets()?.remove(name).await?;
        let _ = self.revoked.send(name.to_string());
        Ok(())
    }

    /// `declare_code` then the `fg.workers` row in one txn (7.27).
    pub async fn register_worker(
        &self,
        w: &WorkerRow,
        code: Option<&BTreeMap<String, String>>,
    ) -> Result<()> {
        let mut tx = self.catalog.begin().await?;
        if let Some(code) = code.filter(|c| !c.is_empty()) {
            tx.declare_code(&self.name, &w.name, code).await?;
        }
        tx.upsert_worker(&self.name, w).await?;
        tx.commit().await
    }

    /// One pack per file (a known hash adds no rows), then its rows; hashes in path order.
    pub async fn put_blobs(&self, paths: &[PathBuf]) -> Result<Vec<String>> {
        let mut out = Vec::with_capacity(paths.len());
        for p in paths {
            let (key, pack, rows) = self.blobs.put_file(p).await?;
            if rows.num_rows() > 0 {
                if let Err(e) = self.blob_rows(&pack.name, rows).await {
                self.blobs.forget(&[key]);
                return Err(e);
            }
            }
            out.push(key.to_hex());
        }
        Ok(out)
    }

    pub async fn put_blob_bytes(&self, bytes: Vec<u8>) -> Result<String> {
        let key = Key(*blake3::hash(&bytes).as_bytes());
        let _ = self.blobs.cache(&key, &bytes).await;
        if self.blobs.known(&[key]).await?.first() != Some(&true) {
            let hashes = FixedSizeBinaryArray::try_from_iter(std::iter::once(key.0))
                .map_err(Error::storage)?;
            let (pack, rows) = self
                .blobs
                .put_pack(&hashes, &LargeBinaryArray::from_iter_values([&bytes[..]]))
                .await?;
            if let Err(e) = self.blob_rows(&pack.name, rows).await {
                self.blobs.forget(&[key]);
                return Err(e);
            }
        }
        Ok(key.to_hex())
    }

    /// Caches `bytes` locally right away (so `build_lease` reads it inline with 0 S3 RTTs)
    /// and persists it to `blobs.lance` in the background if not already known.
    pub async fn put_blob_bytes_bg(
        &self,
        bytes: Vec<u8>,
    ) -> Result<Option<tokio::task::JoinHandle<Result<()>>>> {
        let key = Key(*blake3::hash(&bytes).as_bytes());
        let _ = self.blobs.cache(&key, &bytes).await;
        if self.blobs.known(&[key]).await?.first() == Some(&true) {
            return Ok(None);
        }
        let (blobs, tables, publisher) = (
            self.blobs.clone(),
            self.tables.clone(),
            self.publisher.clone(),
        );
        let handle = tokio::spawn(async move {
            let hashes = FixedSizeBinaryArray::try_from_iter(std::iter::once(key.0))
                .map_err(Error::storage)?;
            let (pack, rows) = blobs
                .put_pack(&hashes, &LargeBinaryArray::from_iter_values([&bytes[..]]))
                .await?;
            if matches!(tables.head("blobs.lance").await, Err(Error::NotFound(_))) {
                tables
                    .declare(
                        "blobs.lance",
                        fg_store::blobs::blobs_schema(),
                        TableKind::Blobs,
                    )
                    .await?;
            }
            let part = inline_part("blobs.lance", Some(pack.name));
            let res = publisher
                .submit_parts("blobs.lance", None, vec![(part, Some(rows))])
                .await
                .map_err(|_| Error::Cancelled)?;
            if let Err(e) = res {
                blobs.forget(&[key]);
                return Err(e);
            }
            Ok(())
        });
        Ok(Some(handle))
    }

    pub async fn blob_path(&self, hash: &str) -> Result<PathBuf> {
        let key = Key::from_hex(hash).ok_or_else(|| Error::NotFound(format!("blob {hash}")))?;
        if let Ok(p) = self.blobs.path(&key).await {
            return Ok(p);
        }
        if let Ok(bh) = self.tables.head("blobs.lance").await {
            let unindexed: Vec<u64> = bh
                .dataset
                .manifest()
                .fragments
                .iter()
                .map(|f| f.id)
                .collect();
            let ch = fg_protocol::CacheHead {
                version: bh.version,
                manifest_size: bh.manifest.len() as u64,
                unindexed,
                tail: Vec::new(),
                manifest: None,
            };
            let _ = self.blobs.set_head(&ch, &Body::empty());
        }
        let loc = self
            .blobs
            .locate(&[key])
            .await?
            .into_iter()
            .next()
            .flatten()
            .ok_or_else(|| Error::NotFound(format!("blob {hash}")))?;
        let dir = self
            .store
            .cache
            .dir("spill")
            .parent()
            .map(|p| p.join("blobs"))
            .unwrap_or_else(|| std::env::temp_dir().join("fg-blobs"));
        tokio::fs::create_dir_all(&dir).await?;
        let dest = dir.join(key.to_hex());
        if tokio::fs::try_exists(&dest).await? {
            return Ok(dest);
        }
        static TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let seq = TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tmp = dir.join(format!(
            ".{}.{}.{seq}.tmp",
            key.to_hex(),
            std::process::id(),
        ));
        let mut f = tokio::fs::File::create(&tmp).await?;
        let mut off = 0u64;
        let chunk = fg_core::BLOB_CHUNK as u64;
        let pipe = self.blobs.fetch(&[]);
        while off < loc.len {
            let n = chunk.min(loc.len - off);
            let bytes = pipe
                .call(fg_store::blobs::BlobRange {
                    hash: key,
                    loc: Some(loc.clone()),
                    offset: off,
                    len: n,
                })
                .await?;
            tokio::io::AsyncWriteExt::write_all(&mut f, &bytes).await?;
            off += n;
        }
        tokio::io::AsyncWriteExt::flush(&mut f).await?;
        drop(f);
        let _ = tokio::fs::rename(&tmp, &dest).await;
        if tokio::fs::try_exists(&dest).await? {
            Ok(dest)
        } else {
            Ok(tmp)
        }
    }

    pub async fn call_blob(&self, key_base: &str) -> Result<Option<String>> {
        let base = Key::from_hex(key_base).ok_or_else(|| Error::Definition("bad key".into()))?;
        Ok(self
            .catalog
            .latest_call(&self.name, &base)
            .await?
            .and_then(|c| c.result_blob))
    }

    pub async fn job_call_blob(&self, job: &str, op: &str) -> Result<Option<String>> {
        let calls = self.catalog.calls(&self.name, job).await?;
        for c in calls.into_iter().rev() {
            if c.op != op {
                continue;
            }
            if c.status == "failed" {
                return Err(Error::Planning(format!(
                    "the call producing the Value of {op} failed"
                )));
            }
            if c.status == "succeeded" && c.result_blob.is_some() {
                return Ok(c.result_blob);
            }
        }
        Ok(None)
    }

    pub async fn job_call_done(&self, job: &str, op: &str) -> Result<bool> {
        let calls = self.catalog.calls(&self.name, job).await?;
        Ok(calls
            .iter()
            .any(|c| c.op == op && matches!(c.status.as_str(), "succeeded" | "failed")))
    }

    pub async fn call_result(&self, key_base: &str) -> Result<Option<Vec<u8>>> {
        Ok(match self.call_blob(key_base).await? {
            Some(h) => Some(tokio::fs::read(self.blob_path(&h).await?).await?),
            None => None,
        })
    }

    pub async fn upload_bundle(&self, hash: &str, bundle: Bytes) -> Result<()> {
        let key = Key(*blake3::hash(&bundle).as_bytes());
        if key.to_hex() != hash {
            return Err(Error::Definition(format!(
                "bundle {hash}: its bytes hash to another value"
            )));
        }
        if let Some(h) = self.put_blob_bytes_bg(bundle.to_vec()).await? {
            self.pending_bundles.lock().unwrap().insert(key, h);
        }
        Ok(())
    }

    pub fn store_uri(&self) -> &str {
        &self.store.root
    }

    /// Head at a version or job ref (6.19); test mode: `manifest` None = the shared head.
    // plan gap: a pinned version is answered with version and manifest size only (the reader opens it with `Tables::at`).
    pub async fn head(&self, table: &str, at: Option<&VersionRef>) -> Result<(InputHead, Body)> {
        let mut body = Body::builder();
        let rows = if table == "calls_recent" {
            self.publisher.pending_records().map(|b| body.push(b))
        } else {
            None
        };
        let size_of = |v: u64| async move {
            let versions = self.catalog.versions(&self.name, Some(table)).await?;
            Ok::<u64, Error>(
                versions
                    .iter()
                    .find(|r| r.version == v)
                    .map_or(0, |r| r.manifest_size),
            )
        };
        let (version, manifest_size) = match at {
            None if !self.test_mode => {
                let ih = self.tables.input_head(
                    &self.tables.head(table).await?,
                    None,
                    None,
                    &mut body,
                )?;
                return Ok((InputHead { rows, ..ih }, body.finish()));
            }
            None => self
                .tables
                .head(table)
                .await
                .map(|h| (h.version, h.manifest.len() as u64))?,
            Some(VersionRef::Version(v)) => (*v, size_of(*v).await?),
            Some(VersionRef::Tag(t)) => {
                let v = self
                    .tables
                    .tag_version(table, t)
                    .await?
                    .ok_or_else(|| Error::NotFound(format!("tag {t} of {table}")))?;
                (v, size_of(v).await?)
            }
            Some(VersionRef::Job(j)) => {
                if self.jobs.get(j).is_some() {
                    return Err(fg_store::sql::refs::job_running(j));
                }
                let known = self.publisher.job_version(j, table);
                match fg_store::sql::refs::resolve_job_ref(
                    &self.catalog,
                    &self.name,
                    j,
                    table,
                    known,
                )
                .await
                {
                    Ok(v) => v,
                    Err(e @ Error::NotFound(_))
                        if fg_store::sql::engine::project_table(table).is_none() =>
                    {
                        if let Some(v) = self.tables.tag_version(table, j).await? {
                            (v, size_of(v).await?)
                        } else {
                            return Err(e);
                        }
                    }
                    Err(e) => return Err(e),
                }
            }
            Some(VersionRef::Call(c)) => {
                fg_store::sql::refs::resolve_call_ref(&self.catalog, &self.name, c, table)
                    .await
                    .map(|(v, s, _)| (v, s))?
            }
        };
        Ok((
            InputHead {
                version,
                manifest: None,
                manifest_size,
                index_section: None,
                rows,
            },
            body.finish(),
        ))
    }

    pub(crate) fn fleet_projects(&self, access: &Access) -> Option<RecordBatch> {
        self.fleet.get().map(|f| f.projects(access))
    }

    pub(crate) fn mark_recovered_running(&self, job: &str) {
        self.recovered_running
            .write()
            .unwrap()
            .insert(job.to_string());
    }

    pub(crate) fn clear_recovered_running(&self, job: &str) {
        self.recovered_running.write().unwrap().remove(job);
    }

    pub(crate) fn mark_queued(&self, job: &str) {
        self.queued.write().unwrap().insert(job.to_string());
    }

    pub(crate) fn clear_queued(&self, job: &str) {
        self.queued.write().unwrap().remove(job);
    }

    pub(crate) fn live_status(&self, job: &str) -> Option<&'static str> {
        let rec = self.jobs.get(job)?;
        if !self.test_mode
            && !rec.hit_only
            && !self.publisher.has_lease(job)
            && !self.recovered_running.read().unwrap().contains(job)
            && self.queued.read().unwrap().contains(job)
        {
            Some("queued")
        } else {
            Some("running")
        }
    }

    async fn job_status_of(&self, job: &str) -> Result<Option<String>> {
        if let Some(s) = self.live_status(job) {
            return Ok(Some(s.into()));
        }
        Ok(self.catalog.job(&self.name, job).await?.map(|j| j.status))
    }
}

/// Test mode: the node runtime calls the commit path in process (3.32).
impl ControlPlane for ProjectHost {
    fn publish(
        &self,
        p: Publish,
        inline: Vec<Option<RecordBatch>>,
        body: Body,
    ) -> BoxFuture<'_, Result<PublishAck>> {
        Box::pin(async move {
            let (p, body) = crate::server::inline_ids(&self.tables, p, body).await?;
            self.publisher
                .submit(p, inline, body)
                .await
                .map_err(|_| Error::Cancelled)?
        })
    }
    fn progress(&self, job: &str, generation: u64, op: &str, p: Progress) {
        self.jobs.record_progress(job, generation, op, p);
        self.jobs
            .schedule_progress_persist(&self.catalog, &self.name, job);
    }
    fn committed(&self) -> broadcast::Receiver<Notice> {
        self.notify.subscribe()
    }
    fn head(
        &self,
        table: &str,
        at: Option<&VersionRef>,
    ) -> BoxFuture<'_, Result<(InputHead, Body)>> {
        let (table, at) = (table.to_string(), at.cloned());
        Box::pin(async move { ProjectHost::head(self, &table, at.as_ref()).await })
    }
    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>> {
        let job = job.to_string();
        Box::pin(async move { self.job_status_of(&job).await })
    }
    fn job_call_blob(&self, job: &str, op: &str) -> BoxFuture<'_, Result<Option<Key>>> {
        let (job, op) = (job.to_string(), op.to_string());
        Box::pin(async move {
            Ok(ProjectHost::job_call_blob(self, &job, &op)
                .await?
                .and_then(|h| Key::from_hex(&h)))
        })
    }
    fn job_call_done(&self, job: &str, op: &str) -> BoxFuture<'_, Result<bool>> {
        let (job, op) = (job.to_string(), op.to_string());
        Box::pin(async move { ProjectHost::job_call_done(self, &job, &op).await })
    }
    fn is_cancelled(&self, job: &str) -> watch::Receiver<bool> {
        self.jobs
            .get(job)
            .map_or_else(|| watch::channel(true).1, |r| r.cancelled.subscribe())
    }
}

// ---- diagram glue (kept: C/diagram.rs)

// plan gap: no file names the diagram's `ViewFacts`: `reads` per view (it draws a view's edges); `set_based` left None.
fn describe(spec: &GraphSpec, current: Option<&BTreeSet<String>>) -> Result<Described> {
    let stmts = spec.nodes.iter().filter_map(|n| match &n.kind {
        NodeKind::View { sql, .. } => Some((n.id.clone(), fg_store::sql::engine::parse(sql).ok()?)),
        _ => None,
    });
    let views = stmts
        .map(|(id, s)| {
            (
                id,
                ViewFacts {
                    reads: fg_store::sql::rewrite::identifiers(&s),
                    ..Default::default()
                },
            )
        })
        .collect();
    fg_graph::describe(spec, &views, current)
}

/// kept: C/diagram.rs:31, + `project`. Definitions (`job` None) or what `job` ran.
// plan gap: today's boxes for editable tables and views with no job since, and each box's last run, are left out (budget).
pub async fn graph(
    catalog: &Catalog,
    project: &str,
    sql: &SqlEngine,
    job: Option<&str>,
    rows: usize,
) -> Result<Value> {
    let Some(id) = job else {
        let mut d = history(catalog, project).await?;
        sample(&mut d, sql, rows).await;
        return Ok(json_of(&d));
    };
    let g = catalog
        .job_graph(project, id)
        .await?
        .ok_or_else(|| Error::Definition(format!("no job {id} in this project")))?;
    draw(
        sql,
        &serde_json::from_str(&g).map_err(Error::protocol)?,
        rows,
    )
    .await
}

/// kept: C/diagram.rs:63.
pub async fn draw(sql: &SqlEngine, graph: &GraphSpec, rows: usize) -> Result<Value> {
    let mut d = describe(graph, None)?;
    sample(&mut d, sql, rows).await;
    Ok(json_of(&d))
}

fn json_of(d: &Described) -> Value {
    let boxes: Vec<Value> = d
        .diagram
        .boxes
        .iter()
        .map(|b| {
            let mut obj = serde_json::Map::new();
            obj.insert("key".into(), json!(b.key));
            obj.insert(
                "kind".into(),
                json!(if b.kind == BoxKind::Table { "table" } else { "op" }),
            );
            obj.insert("title".into(), json!(b.title));
            obj.insert("notes".into(), json!(b.notes));
            obj.insert("columns".into(), json!(b.columns));
            obj.insert("rows".into(), json!(b.rows));
            obj.insert("counters".into(), json!(d.counters.get(&b.key)));
            obj.insert("status".into(), json!(b.status.map(|s| s.as_str())));
            if let Some(doc) = &b.doc {
                obj.insert("doc".into(), json!(doc));
            }
            if let Some(sql) = &b.sql {
                obj.insert("sql".into(), json!(sql));
            }
            Value::Object(obj)
        })
        .collect();
    let edges: Vec<Value> = d
        .diagram
        .edges
        .iter()
        .map(|e| json!({"from": e.from, "to": e.to, "label": e.label}))
        .collect();
    let groups: Vec<Value> = d
        .groups
        .iter()
        .map(|g| json!({"id": g.id, "name": g.name, "parent": g.parent, "members": g.members}))
        .collect();
    json!({"boxes": boxes, "edges": edges, "groups": groups})
}

/// kept: C/diagram.rs:227, + `project`. Every job's graph merged (a later job's box wins), minus dropped names.
async fn history(catalog: &Catalog, project: &str) -> Result<Described> {
    let drops = catalog.drops(project).await?;
    let current: BTreeSet<String> = latest(catalog.recipes(project).await?)
        .iter()
        .filter(|r| !r.removed() && drops.get(&r.table_name).is_none_or(|d| *d < r.defined))
        .map(|r| format!("{}.{}", r.table_name, r.column))
        .collect();
    let mut all = vec![];
    // Output box key → the op of the latest job writing it.
    let mut writer: BTreeMap<String, String> = BTreeMap::new();
    // Edges from the op of a table writer (a `~` column) into the table, of every job.
    let mut writes = vec![];
    for job in catalog.jobs(project, usize::MAX).await? {
        let Some(Ok(spec)) = catalog
            .job_graph(project, &job.id)
            .await?
            .map(|g| serde_json::from_str::<GraphSpec>(&g))
        else {
            continue;
        };
        let mut d = describe(&spec, Some(&current))?;
        let renamed: BTreeMap<String, String> = d
            .diagram
            .boxes
            .iter()
            .filter(|b| b.kind == BoxKind::Op)
            .filter_map(|b| {
                let op = d.counters.get(&b.key)?;
                writer.insert(b.key.clone(), op.clone());
                Some((b.key.clone(), format!("{}@{op}", b.key)))
            })
            .collect();
        let key = |k: &mut String| {
            if let Some(n) = renamed.get(k.as_str()) {
                *k = n.clone();
            }
        };
        for g in &mut d.groups {
            (g.id, g.parent) = (
                format!("{}:{}", job.id, g.id),
                g.parent.take().map(|p| format!("{}:{p}", job.id)),
            );
            for member in &mut g.members {
                key(member);
            }
        }
        for b in &mut d.diagram.boxes {
            key(&mut b.key);
        }
        for e in &mut d.diagram.edges {
            key(&mut e.from);
            key(&mut e.to);
        }
        for f in &mut d.flows {
            if let Some(u) = f.upstream.as_mut() {
                key(u);
            }
            key(&mut f.downstream);
        }
        d.samples = std::mem::take(&mut d.samples)
            .into_iter()
            .map(|(mut k, v)| {
                key(&mut k);
                (k, v)
            })
            .collect();
        d.counters = std::mem::take(&mut d.counters)
            .into_iter()
            .map(|(mut k, v)| {
                key(&mut k);
                (k, v)
            })
            .collect();
        writes.extend(
            d.diagram
                .edges
                .iter()
                .filter(|e| e.from.contains(".~"))
                .cloned(),
        );
        all.push(d);
    }
    let mut d = fg_graph::merge(all);
    for b in &mut d.diagram.boxes {
        let Some((output, op)) = b.key.rsplit_once('@') else {
            continue;
        };
        if b.kind == BoxKind::Op && writer.get(output).is_some_and(|w| w != op) {
            b.notes.push("replaced".into());
            d.samples.remove(&b.key);
        }
    }
    for e in writes {
        let is_current = |k: &str| {
            d.diagram
                .boxes
                .iter()
                .any(|b| b.key == k && !b.notes.iter().any(|n| n == "replaced"))
        };
        if is_current(&e.from) && is_current(&e.to) && !d.diagram.edges.contains(&e) {
            d.diagram.edges.push(e);
        }
    }
    let live: BTreeSet<String> = catalog
        .tables(project)
        .await?
        .into_iter()
        .map(|t| t.name)
        .chain(catalog.views(project).await?.into_iter().map(|v| v.name))
        .collect();
    let dropped: BTreeSet<String> = drops
        .into_keys()
        .filter(|n| !live.contains(n) && !current.iter().any(|c| c.split('.').next() == Some(n)))
        .collect();
    let gone = |k: &str| {
        dropped.contains(
            k.trim_start_matches("op:")
                .split(['@', '.'])
                .next()
                .unwrap_or(k),
        )
    };
    d.diagram.boxes.retain(|b| !gone(&b.key));
    d.diagram.edges.retain(|e| !gone(&e.from) && !gone(&e.to));
    d.samples.retain(|k, _| !gone(k));
    d.counters.retain(|k, _| !gone(k));
    d.flows.retain(|f| !gone(&f.downstream));
    Ok(d)
}

/// kept: C/diagram.rs:336: each box's user columns, then `_id`, and its first `rows` rows; blobs as `blob:<8 hex>`.
// plan gap: R8's one query for all boxes has no engine call (one per box); tensors print as Arrow text (budget).
async fn sample(d: &mut Described, sql: &SqlEngine, rows: usize) {
    const HIDDEN: &[&str] = &[
        "_id", "_pos", "_parent", "_job", "_call", "_cursor", "_source",
    ];
    for b in &mut d.diagram.boxes {
        let (table, limit, yields, computed, only) = match d.samples.get(&b.key) {
            Some(Sample::Rows {
                table,
                yields,
                computed,
            }) => (table, rows, *yields, computed.clone(), None),
            Some(Sample::Columns { table }) => (table, 0, false, vec![], None),
            Some(Sample::Column { table, column }) if rows > 0 => {
                (table, rows, false, vec![], Some(column))
            }
            _ => continue,
        };
        let (cols, order) = (
            only.map_or("*".to_string(), |c| {
                format!("\"{}\", _id", c.replace('"', "\"\""))
            }),
            if limit == 0 { "" } else { " ORDER BY _pos" },
        );
        let Ok(stream) = sql
            .sql(
                &format!("SELECT {cols} FROM \"{table}\"{order} LIMIT {limit}"),
                &Params::Positional(vec![]),
            )
            .await
        else {
            continue;
        };
        let schema = stream.schema();
        let Ok(batches) = stream.try_collect::<Vec<_>>().await else {
            continue;
        };
        let shown = |n: &String| {
            !HIDDEN.contains(&n.as_str())
                && (only.is_some() || !n.starts_with('~'))
                && !(yields && n == "type")
                && !computed.contains(n)
        };
        let keep: Vec<usize> = (0..schema.fields().len())
            .filter(|i| shown(schema.field(*i).name()))
            .chain(schema.index_of("_id").ok())
            .collect();
        if only.is_some() && batches.iter().all(|b| b.num_rows() == 0) {
            continue;
        }
        b.columns = keep
            .iter()
            .map(|&i| schema.field(i).name().clone())
            .collect();
        b.rows = batches
            .iter()
            .flat_map(|batch| {
                let cols: Vec<Vec<String>> = keep
                    .iter()
                    .map(|&i| {
                        cells(
                            schema.field(i).metadata().contains_key("fg.blob"),
                            batch.column(i),
                        )
                    })
                    .collect();
                (0..batch.num_rows())
                    .map(move |r| cols.iter().map(|c| c[r].clone()).collect::<Vec<_>>())
            })
            .collect();
    }
}

fn cells(blob: bool, column: &ArrayRef) -> Vec<String> {
    let (hashes, f) = (
        column
            .as_any()
            .downcast_ref::<StringArray>()
            .filter(|_| blob),
        ArrayFormatter::try_new(column, &FormatOptions::default()).ok(),
    );
    (0..column.len())
        .map(|r| match (hashes, &f) {
            _ if column.is_null(r) => String::new(),
            (Some(h), _) => format!("blob:{}", &h.value(r)[..8.min(h.value(r).len())]),
            (None, f) => f
                .as_ref()
                .map_or_else(String::new, |f| f.value(r).to_string()),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blobs_show_their_hash_and_the_rest_as_arrow_prints_it() {
        let hashes: ArrayRef = Arc::new(StringArray::from(vec![Some("0123456789abcdef"), None]));
        assert_eq!(cells(true, &hashes), ["blob:01234567", ""]);
        assert_eq!(cells(false, &hashes), ["0123456789abcdef", ""]);
    }

    #[test]
    fn latest_keeps_the_newest_recipe_per_column() {
        let r = |v: &str| RecipeRow {
            table_name: "t".into(),
            column: "c".into(),
            op_key: String::new(),
            version: v.into(),
            job: None,
            defined: 0,
        };
        let got = latest(vec![r("a"), r("b")]);
        assert_eq!((got.len(), got[0].version.as_str()), (1, "b"));
    }
}
