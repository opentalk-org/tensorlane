//! Project-owned bindings for reads. The host passes a trusted principal
//! and typed arguments. Only the owner sees the catalog and source handles.
use std::{path::PathBuf, sync::Arc};
use tl_api::{Health, Query, Resources};
use tl_core::{Error, Map, Result, invalid, repo_path, runtime};
mod branches;
pub use branches::BranchPages;
mod build;
pub use build::Build;
mod edit;
pub(super) mod inputs;
mod observation;
mod predicates;
mod preview;
mod run;
mod schedule;
mod service;
pub use service::StartActor;
mod summary;
mod trace;
pub use observation::HistoryPages;
pub use run::Launch;
const EXECUTION_SLOTS: usize = 4;
const QUERY_SLOTS: usize = 8;
use tl_repo::GitRepository;
use tl_run::{Caller, StoreId};
use tl_sql::{Batches, CatalogView, PreparedQuery};
use tl_store::{ArtifactReader, QueryAccess, ReadSnapshot, Scoped, Store};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

/// Worker bound by the deployment. Queries carry no owner or catalog capability.
pub type QueryNode<S> =
    Arc<dyn Fn(PreparedQuery, Vec<CatalogView>, QueryAccess<S>) -> Result<Batches> + Send + Sync>;

pub struct Project<S> {
    store: Store<S>,
    repository: PathBuf,
    store_directory: PathBuf,
    launch: Option<Launch<S>>,
    build: Option<Build>,
    actor: Option<StartActor<S>>,
    slots: Arc<Semaphore>,
    admissions: Arc<Semaphore>,
    runs: observation::Runs,
    sql: Option<QueryNode<S>>,
    syntax: tl_lang::PythonSyntax,
    queries: Arc<Semaphore>,
    state: watch::Sender<Health>,
}

pub struct QueryResult {
    batches: Batches,
    _snapshot: Arc<ReadSnapshot>,
    _active: Active,
}

impl QueryResult {
    /// Borrow the stream together with its snapshot and admission permit.
    pub fn batches(&mut self) -> &mut Batches {
        &mut self.batches
    }
}

pub fn authorize_query(store: &StoreId, reader: &impl Scoped, views: &[CatalogView]) -> Result<()> {
    if reader.store() != store {
        return Err(Error::PermissionDenied("query reader outside authorized store".into()));
    }
    if views.iter().any(|view| &view.store != store) {
        return Err(Error::PermissionDenied("query view outside authorized store".into()));
    }
    Ok(())
}

struct Active {
    state: watch::Sender<Health>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for Active {
    fn drop(&mut self) {
        self.state.send_modify(|s| s.active_queries -= 1);
    }
}

impl<S> Project<S>
where
    Store<S>: ArtifactReader + Clone + Send + 'static,
{
    pub fn new(store: Store<S>, repository: PathBuf, store_directory: PathBuf) -> Result<Self> {
        let term = store.head("main")?.owner_term;
        let state =
            Health { store: store.store().clone(), owner_term: term, active_queries: 0, active_runs: 0 };
        Ok(Self {
            store,
            repository,
            store_directory,
            launch: None,
            build: None,
            actor: None,
            slots: Arc::new(Semaphore::new(EXECUTION_SLOTS)),
            admissions: Arc::new(Semaphore::new(8)),
            runs: Default::default(),
            syntax: Default::default(),
            sql: None,
            queries: Arc::new(Semaphore::new(QUERY_SLOTS)),
            state: watch::channel(state).0,
        })
    }

    pub fn with_query_node(mut self, query: QueryNode<S>) -> Self {
        self.sql = Some(query);
        self
    }

    pub fn store(&self) -> &StoreId {
        self.store.store()
    }

    fn authorize(&self, caller: &Caller) -> Result<()> {
        if caller.principal.is_empty() || &caller.store != self.store() {
            return Err(Error::PermissionDenied("wrong project scope".into()));
        }
        Ok(())
    }

    /// Coalesced live snapshots. No catalog operations per watcher or update.
    pub fn health(&self, caller: &Caller) -> Result<watch::Receiver<Health>> {
        self.authorize(caller)?;
        Ok(self.state.subscribe())
    }

    /// Sample existing semaphores only when a client inspects the project.
    pub fn resources(&self, caller: &Caller) -> Result<Resources> {
        self.authorize(caller)?;
        let execution_slots = if self.launch.is_some() { EXECUTION_SLOTS } else { 0 };
        let query_slots = if self.sql.is_some() { QUERY_SLOTS } else { 0 };
        Ok(Resources {
            health: self.state.borrow().clone(),
            execution_slots,
            available_slots: self.slots.available_permits().min(execution_slots),
            query_slots,
            available_queries: self.queries.available_permits().min(query_slots),
        })
    }

    async fn reserve(&self) -> Result<Active> {
        // Each session stream can contribute only one waiter. Leave it on
        // that stream so cancellation drops the reservation and no catalog
        // work or result buffers are acquired before capacity is available.
        let permit = self.queries.clone().acquire_owned().await.map_err(runtime)?;
        let active = Active { state: self.state.clone(), _permit: permit };
        self.state.send_modify(|s| s.active_queries += 1);
        Ok(active)
    }

    pub async fn sql(&self, caller: &Caller, branch: String, request: Query) -> Result<QueryResult> {
        self.query(caller, branch, request, None).await.map(|(_, result)| result)
    }

    pub async fn inspect(
        &self,
        caller: &Caller,
        branch: String,
        request: Query,
        read: tl_api::Inspection,
    ) -> Result<(tl_api::Snapshot, QueryResult)> {
        self.query(caller, branch, request, Some(read)).await
    }

    async fn query(
        &self,
        caller: &Caller,
        branch: String,
        request: Query,
        read: Option<tl_api::Inspection>,
    ) -> Result<(tl_api::Snapshot, QueryResult)> {
        self.authorize(caller)?;
        repo_path(&branch)?;
        if branch.starts_with("failed/") {
            return Err(invalid("expected a successful data branch"));
        }
        let sql = self.sql.clone().ok_or_else(|| runtime("no query node joined"))?;
        let active = self.reserve().await?;
        let store = self.store.clone();
        let repository = self.repository.clone();
        // Keep the reservation in the task even if its client departs during
        // a blocking Git or catalog read. Never block a session's I/O loop.
        tokio::task::spawn_blocking(move || {
            let snapshot = Arc::new(match &read {
                Some(r) => store.read_at(&branch, Some(&r.commit), r.live)?,
                None => store.read_branch(&branch)?,
            });
            let mut info = tl_api::Snapshot::default();
            let query = PreparedQuery::parse(&request)?;
            let (views, access) =
                bindings(&store, &snapshot, repository, &query, read.as_ref().map(|r| (r, &mut info)))?;
            authorize_query(store.store(), &access, &views)?;
            let batches = sql(query, views, access)?;
            Ok((info, QueryResult { batches, _snapshot: snapshot, _active: active }))
        })
        .await
        .map_err(|_| runtime("query binding task failed"))?
    }
}

fn bindings<S>(
    store: &Store<S>,
    snapshot: &Arc<ReadSnapshot>,
    repository: PathBuf,
    query: &PreparedQuery,
    mut inspect: Option<(&tl_api::Inspection, &mut tl_api::Snapshot)>,
) -> Result<(Vec<CatalogView>, QueryAccess<S>)>
where
    Store<S>: Clone,
{
    let base = snapshot.base();
    let manifest = &base.manifest;
    if let Some((_, info)) = &mut inspect {
        info.commit = manifest.id.clone();
        info.git_sha = manifest.git.git_sha.clone();
        info.run_id = manifest.git.run_id.clone();
    }
    // An unborn branch has no table names, but literal SELECTs are valid.
    if base.destination.is_none() {
        return Ok((Vec::new(), store.clone().query_access(snapshot.clone(), &Default::default())?));
    }
    let header = inputs::authorize(base)?;
    let mut requested = query.tables().filter_map(|(alias, name)| alias.is_none().then_some(name)).peekable();
    if requested.peek().is_none() {
        return Ok((Vec::new(), store.clone().query_access(snapshot.clone(), &Default::default())?));
    }
    let repo = GitRepository::open(&repository)?;
    let compiled = inputs::resolved(&repo, header)?;
    let mut bindings = compiled.names;
    let tracing = inspect.as_ref().is_some_and(|(r, _)| r.trace);
    let names: Map<_, _> = requested
        .filter(|name| !bindings.unresolved.contains(*name))
        .filter_map(|name| {
            if tracing {
                bindings.tables.get_key_value(name).map(|(k, v)| (k.clone(), v.clone()))
            } else {
                bindings.tables.remove_entry(name)
            }
        })
        .filter(|(_, table)| !table.ephemeral && table.temp.is_empty())
        .collect();
    let selected = names
        .values()
        .flat_map(|t| {
            std::iter::once(&t.row)
                .chain(t.columns.values())
                .map(|r| (r.node.clone(), r.port.clone().unwrap_or_default()))
        })
        .collect();
    let mut access = store.clone().query_access(snapshot.clone(), &selected)?;
    let mut page = None;
    if let Some((read, _)) = &inspect
        && read.block.is_some()
        && names.len() != 1
    {
        return Err(invalid("page requires exactly one stored table in this snapshot"));
    }
    let available = access.tables();
    let mut tables = Map::new();
    for (name, table) in names {
        let row = (table.row.node, table.row.port.unwrap_or_default());
        let Some(base) = available.get(&row) else { continue };
        let width = base.schema.len();
        if table.row.column.is_some() || table.columns.len() != table.schema.len() {
            return Err(Error::PlanStale);
        }
        let direct = table.schema == base.schema
            && table.schema.iter().enumerate().all(|(i, f)| {
                table.columns.get(&f.name).is_some_and(|c| {
                    c.node == row.0 && c.port.as_deref().unwrap_or("") == row.1 && c.column == Some(i)
                })
            });
        let system = || tl_graph::ROW_COLUMNS.map(|(name, ty)| tl_graph::Field::new(name, ty));
        let mut fields = table.schema;
        let root = &base.root;
        let mut rows = root.rows;
        if let Some((read, info)) = &mut inspect {
            if let Some(block) = read.block {
                let (range, count) = store.inspection_page(root, block, read.position)?;
                if read.trace {
                    let pos = read.position.ok_or_else(|| invalid("row trace requires a position"))?;
                    let links = access.row_lineage(&row, range.start, pos, &compiled.graph)?;
                    info.lineage = Some(trace::describe(&compiled.graph, &bindings, &row.0, links));
                }
                page = Some(range);
                rows = count;
            }
            let mut columns = Map::new();
            for f in &fields {
                let source = table.columns.get(&f.name).ok_or(Error::PlanStale)?;
                let key = (source.node.clone(), source.port.clone().unwrap_or_default());
                let version = available
                    .get(&key)
                    .and_then(|t| {
                        let i = source.column?;
                        // A single-field port can also prove its value using the
                        // entire logical table. Keep multi-field unknowns explicit.
                        t.root
                            .columns
                            .get(i)
                            .or_else(|| (i == 0 && t.schema.len() == 1).then_some(&t.root.content))
                    })
                    .cloned();
                columns.insert(
                    f.name.clone(),
                    tl_api::ColumnInfo {
                        producer: source.node.0.clone(),
                        version,
                        key: f.key,
                        display_type: f.ty.to_string(),
                    },
                );
            }
            info.tables.insert(
                name.clone(),
                tl_api::TableInfo {
                    rows: root.rows,
                    blocks: root.blocks,
                    block: page.as_ref().map_or(0, |p| p.start),
                    next: page.as_ref().map_or(root.blocks, |p| p.end),
                    operation: Some(base.operation.clone()),
                    producer: row.0.0.clone(),
                    port: row.1.clone(),
                    domain: root.domain.clone(),
                    columns,
                },
            );
        }
        let layout = if direct {
            fields.extend(system());
            tl_sql::InputSchema::stored(fields, root.rows, &base.inline_rows)?
        } else {
            // The row producer supplies identity and cardinality. A view can
            // omit, reorder or rename its fields, including across aligned ports.
            let mut inline = Map::new();
            let mut schema = base.schema.clone();
            schema.extend(system());
            let mut sources = vec![(root.content.clone(), schema)];
            let mut slots = Map::from([(row, 0usize)]);
            let mut columns = Vec::with_capacity(fields.len() + tl_graph::ROW_COLUMNS.len());
            for (i, field) in fields.iter().enumerate() {
                let input = table.columns.get(&field.name).ok_or(Error::PlanStale)?;
                let ordinal = input.column.ok_or(Error::PlanStale)?;
                let key = (input.node.clone(), input.port.clone().unwrap_or_default());
                let Some(producer) = available.get(&key) else {
                    // Preserve the name for type checking. Reading it must
                    // fail, while unrelated projections can remain usable.
                    columns.push(None);
                    continue;
                };
                let stored = producer.schema.get(ordinal).ok_or(Error::PlanStale)?;
                if producer.root.domain != root.domain
                    || producer.root.rows != root.rows
                    || producer.root.blocks != root.blocks
                    || stored.ty != field.ty
                    || stored.key != field.key
                {
                    return Err(Error::PlanStale);
                }
                if let Some(count) = producer.inline_rows.get(&ordinal) {
                    inline.insert(i, *count);
                }
                let index = *slots.entry(key).or_insert_with(|| {
                    sources.push((producer.root.content.clone(), producer.schema.clone()));
                    sources.len() - 1
                });
                columns.push(Some((index, ordinal)));
            }
            columns.extend((0..tl_graph::ROW_COLUMNS.len()).map(|i| Some((0, width + i))));
            fields.extend(system());
            tl_sql::InputSchema::stored(fields, root.rows, &inline)?
                .with_extensions(rows, sources, columns)?
        };
        tables.insert(name, (root.content.clone(), layout));
    }
    if inspect.is_some() {
        access.bound_reads(page);
    }
    Ok((
        vec![CatalogView { store: store.store().clone(), commit: manifest.id.clone(), alias: None, tables }],
        access,
    ))
}
