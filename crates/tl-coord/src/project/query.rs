//! Bind the requested logical tables and their protected physical reads.
use super::{
    Arc, ArtifactReader, AssignedQuery, CatalogView, Error, Map, QueryAccess, ReadSnapshot, Result, Scoped,
    SignedReads, Store, inputs, invalid, trace,
};
use tl_api::Query;
use tl_run::Caller;

/// Blocks of a whole input that tell which of its columns hold large values.
const KNOWN_BLOCKS: u64 = 256;

pub(super) fn bindings<S>(
    store: &Store<S>,
    snapshot: &Arc<ReadSnapshot>,
    repository: &inputs::Archives,
    requested: Vec<&str>,
    query: Option<&super::PreparedQuery>,
    mut inspect: Option<(&tl_api::Inspection, &mut tl_api::Snapshot)>,
) -> Result<(Vec<CatalogView>, QueryAccess<S>)>
where
    Store<S>: Clone,
{
    let writers = query.is_some_and(|q| q.needs_writers());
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
    let operations = query.is_some_and(|q| q.tables().any(|key| key == (None, "ops")));
    // Only requested stored tables take the inspection budget. The `ops`
    // catalog needs the compiled program but scans metadata pages, which an
    // inspection budget would reject as an incompatible catalog grant.
    let inspected = !requested.is_empty();
    if !inspected && !operations {
        return Ok((Vec::new(), store.clone().query_access(snapshot.clone(), &Default::default())?));
    }
    let compiled = inputs::resolved(repository, header)?;
    let mut bindings = compiled.names;
    let tracing = inspect.as_ref().is_some_and(|(r, _)| r.trace);
    let names: Map<_, _> = requested
        .into_iter()
        .filter(|name| !bindings.unresolved.contains(*name))
        .filter_map(|name| {
            if tracing || writers || operations {
                bindings.tables.get_key_value(name).map(|(k, v)| (k.clone(), v.clone()))
            } else {
                bindings.tables.remove_entry(name)
            }
        })
        .filter(|(_, table)| !table.ephemeral)
        .map(|(name, table)| (name, table.stored()))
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
    if operations {
        access.describe_operations(&compiled.graph, &bindings)?;
    }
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
        let row = (table.row.node.clone(), table.row.port.clone().unwrap_or_default());
        let Some(base) = available.get(&row) else {
            if access.unmaterialized(&row) {
                return Err(invalid(format!(
                    "table \"{name}\" was not stored (auto-dropped intermediate); add 'store' to its declaration or run '{name}' directly"
                )));
            }
            if access.outdated(&row) {
                return Err(Error::PlanStale);
            }
            if let Some(note) = access.evicted(&row) {
                return Err(Error::VersionGone(evicted_message(&name, note)));
            }
            continue;
        };
        let root = &base.root;
        let mut rows = root.rows;
        if let Some((read, info)) = &mut inspect {
            if let Some(block) = read.block {
                let (range, count) = store.tables().inspection_page(root, block, read.position)?;
                if read.trace {
                    let pos = read.position.ok_or_else(|| invalid("row trace requires a position"))?;
                    let origin = trace::origin(read, info, &table.columns, &row, available)?;
                    let links = access.row_lineage(&origin, range.start, pos, &compiled.graph)?;
                    info.lineage = Some(trace::describe(&compiled.graph, &bindings, &origin.0, links));
                }
                page = Some(range);
                rows = count;
            }
            let mut columns = Map::new();
            for f in &table.schema {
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
        // The Workbench shows large values on demand. A whole input is known by
        // its first blocks: reading further than those is what `tl sql` is for.
        let mut references = Vec::new();
        if inspect.is_some() && inspected {
            let blocks = page.clone().unwrap_or(0..root.blocks.min(KNOWN_BLOCKS));
            for (i, field) in table.schema.iter().enumerate() {
                let Some(source) = table.columns.get(&field.name) else { continue };
                let key = (source.node.clone(), source.port.clone().unwrap_or_default());
                if field.ty.by_reference() != field.ty
                    && let (Some(column), Some(stored)) = (source.column, available.get(&key))
                    && stored.root.domain == root.domain
                    && let Some(inline) = store.tables().inline_page(&stored.root.content, &blocks, column)?
                {
                    // Blocks past the known ones can still hold inline values.
                    let partial = page.is_none() && blocks.end < root.blocks;
                    references.push((i, if partial { inline.max(1) } else { inline }));
                }
            }
        }
        let mut view = base.binding(table, available)?;
        for (column, inline) in references {
            view.read_by_reference(column, inline);
        }
        let schema = if writers {
            let (writers, parents) =
                access.writers(&row, &compiled.graph, query.is_some_and(|q| q.needs_parents()))?;
            let writers = writer_names(&bindings, writers);
            tl_sql::InputSchema::bind_writers(view, rows, writers, parents)?
        } else {
            tl_sql::InputSchema::bind(view, Some(rows))?
        };
        tables.insert(name, schema);
    }
    if inspect.is_some() && inspected {
        access.bound_reads(page);
    }
    Ok((
        vec![CatalogView { store: store.store().clone(), commit: manifest.id.clone(), alias: None, tables }],
        access,
    ))
}

type ForeignRead = (String, CatalogView, tl_pack::QueryGrants);

impl<S> super::Project<S>
where
    Store<S>: tl_pack::ArtifactReader + Clone + Send + 'static,
{
    pub async fn federated(
        &self,
        caller: &super::Caller,
        branch: String,
        request: super::Query,
        jobs: super::Foreign,
    ) -> Result<super::QueryResult> {
        let sql = self.sql.clone().ok_or_else(|| invalid("missing embedded query node"))?;
        let (_, output) = self
            .bind_query(caller, branch, request, None, (None, None, jobs), move |_, parsed, views, access| {
                sql(parsed, views, access)
            })
            .await?;
        Ok(output)
    }

    pub(super) fn foreign_inputs(
        store: &Store<S>,
        query: &super::PreparedQuery,
        versions: &mut Map<Option<&str>, Vec<&str>>,
        foreign: super::Foreign,
    ) -> Result<Vec<ForeignRead>> {
        let mut results = Vec::new();
        for (alias, table, job) in foreign {
            let key = versions.keys().copied().find(|k| *k == Some(&alias)).ok_or(Error::PlanStale)?;
            let names = versions.get_mut(&key).ok_or(Error::PlanStale)?;
            let index = names.iter().position(|name| *name == table).ok_or(Error::PlanStale)?;
            names.swap_remove(index);
            if names.is_empty() {
                versions.remove(&key);
            }
            if query.needs_writers() {
                return Err(invalid("writer history requires a single SQL origin"));
            }
            let origin = store.history().tracked(&alias)?;
            let (_, mut views, grants) = Self::validated(job, &origin, &table, None)?;
            let mut view = views.pop().ok_or(Error::PlanStale)?;
            let prefix = results.len().to_string();
            let scope = |root: &mut String| {
                if !grants.contains(root) {
                    return Err(Error::PlanStale);
                }
                *root = format!("{prefix}/{root}");
                Ok(())
            };
            for (root, schema) in view.tables.values_mut() {
                scope(root)?;
                schema.scope_roots(scope)?;
            }
            view.alias = Some(alias);
            results.push((prefix, view, grants));
        }
        Ok(results)
    }
}

pub(super) fn writer_names(
    bindings: &tl_graph::SourceMap,
    writers: Vec<(u64, tl_graph::TargetPort, Option<String>, Option<String>)>,
) -> Vec<tl_work::Writer> {
    writers
        .into_iter()
        .map(|(end, port, job, call)| {
            let label = bindings
                .tables
                .iter()
                .filter(|(k, t)| {
                    !bindings.unresolved.contains(*k)
                        && !t.ephemeral
                        && t.temp.is_empty()
                        && t.row.node == port.node
                        && t.row.port.as_deref().unwrap_or_default()
                            == port.port.as_deref().unwrap_or_default()
                })
                .min_by_key(|(k, t)| (!bindings.definitions.contains_key(*k), t.columns.len()))
                .map_or(port.node.0, |(k, _)| k.clone());
            (end, label, job, call)
        })
        .collect()
}

pub struct QueryResult<T = tl_sql::Batches> {
    pub media: Option<tl_store::MediaGrant>,
    /// The columns the query computed. None means that any may be.
    pub computed: Option<tl_core::Set<String>>,
    pub(super) batches: T,
    pub(super) _snapshot: std::sync::Arc<tl_store::ReadSnapshot>,
    pub(super) _active: super::Active,
}

impl<T> QueryResult<T> {
    /// Borrow the stream together with its snapshot and admission permit.
    pub fn batches(&mut self) -> &mut T {
        &mut self.batches
    }
}

/// Whether a limited caller may read all that a query names. Only the tables
/// it names are ever bound, whatever the statement does with them.
pub(super) fn permitted(
    scope: &tl_run::Scope,
    query: &super::PreparedQuery,
    read: Option<&tl_api::Inspection>,
    pin: Option<&(Option<String>, tl_run::CommitId)>,
) -> Result<()> {
    let denied = |message: &str| Err(Error::PermissionDenied(message.into()));
    if scope.branches.is_some() && (read.is_some() || pin.is_some()) {
        return denied("this token allows some branches only: read them by name, not by commit");
    }
    if scope.tables.is_some() && read.is_some_and(|read| read.trace) {
        return denied("a trace leads into tables this token does not allow");
    }
    for (version, table) in query.tables() {
        if let Some(version) = version {
            scope.branch(version)?;
        }
        if table.contains(':') {
            scope.table(table)?;
        } else if !scope.reads_all() {
            return denied("this token is limited, and system tables show the whole project");
        }
    }
    Ok(())
}

pub fn authorize_query(store: &tl_run::StoreId, reader: &impl Scoped, views: &[CatalogView]) -> Result<()> {
    if reader.store() != store {
        return Err(Error::PermissionDenied("query reader outside authorized store".into()));
    }
    if views.iter().any(|view| &view.store != store) {
        return Err(Error::PermissionDenied("query view outside authorized store".into()));
    }
    Ok(())
}

/// Commit-scoped and shared reads. Each resolves its scope, then binds
/// through the same authorized query path as a branch read.
impl<S> super::Project<S>
where
    Store<S>: ArtifactReader + Clone + Send + 'static,
{
    pub async fn assign_query(
        &self,
        caller: &Caller,
        branch: String,
        request: Query,
        read: Option<tl_api::Inspection>,
        pin: Option<(Option<String>, tl_run::CommitId)>,
    ) -> Result<(tl_api::Snapshot, QueryResult<AssignedQuery>)>
    where
        QueryAccess<S>: SignedReads,
    {
        self.authorized_query(caller, branch, request, read, (pin, None, vec![])).await
    }

    pub async fn shared_query(
        &self,
        caller: &Caller,
        branch: String,
        request: Query,
        commit: tl_run::CommitId,
        table: String,
    ) -> Result<(tl_api::Snapshot, QueryResult<AssignedQuery>)>
    where
        QueryAccess<S>: SignedReads,
    {
        self.authorized_query(caller, branch, request, None, (Some((None, commit)), Some(table), vec![]))
            .await
    }
}

/// Collection withdrew this table's payload: say when and why, and how to
/// get it back, instead of reporting an unknown input.
pub(crate) fn evicted_message(name: &str, note: Option<&tl_store::EvictionNote>) -> String {
    let why = note.map_or(String::new(), |n| format!(" at {} ({})", n.at, n.reason));
    format!("table \"{name}\" was evicted by GC{why}; plan or run it to rebuild")
}
