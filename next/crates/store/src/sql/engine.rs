//! DataFusion over one project's tables (spec 5.47, 5.61). A query is parsed once
//! (`parse`, with `FgDialect`); parameter binding, version references and view
//! registration work on that AST; `SessionState::statement_to_plan` plans it. Read-only.
//! Heads come from `CatalogView` (the coordinator's catalog, or a node's control plane), so
//! nodes hold no catalog and make no catalog query.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::common::{ScalarValue, TableReference};
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::{Expr, col, lit};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::parser::{DFParser, Statement};
use datafusion::sql::sqlparser::ast::{
    self, ExcludeSelectItem, Ident, Query, Select, SelectItem, SelectItemQualifiedWildcardKind,
    SetExpr, TableFactor,
};
use fg_core::{Error, Result, SYSTEM_COLUMNS};
use fg_protocol::{Body, InputHead};
use futures::StreamExt;
use futures::future::BoxFuture;
use lance::Dataset;
use parking_lot::Mutex;

pub use fg_protocol::{Params, VersionRef};

use crate::auth::registry::Access;
use crate::catalog::db::Catalog;
use crate::catalog::records::{DELETED, KeptRow, RecipeRow, ViewRow};
use crate::sql::current::current;
use crate::sql::external::parse_external;
use crate::sql::provider::lance_provider;
use crate::sql::rewrite::{bind_params, referenced_tables, rewrite_versions, single_name};
use crate::system::{CATALOG_TABLES, Fleet};
use crate::tables::Tables;
use crate::tables::columns::{internal_recipe_column, is_internal, system_fields};

/// What SQL needs from the catalog (spec 5.47).
pub trait CatalogView: Send + Sync {
    /// The head and its body (manifest bytes, tail rows; spec 3.31 `InputHead`).
    fn head(
        &self,
        table: &str,
        at: Option<&VersionRef>,
    ) -> BoxFuture<'_, Result<(InputHead, Body)>>;
    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>>;
    /// Optional row-prefix limit from `resolve_call_ref` for `FOR VERSION AS OF '<call-id>'`.
    fn call_rows(&self, _table: &str, _call: &str) -> BoxFuture<'_, Result<Option<u64>>> {
        Box::pin(async { Ok(None) })
    }
}

/// Per-query SQL execution context: caller [`Access`] scope (never hardcoded to `Local`!),
/// recipes (including `DELETED` tombstones and `keep=` kept versions), unstored view
/// definitions, declared empty table schemas, and allowed external URI prefixes.
#[derive(Clone, Debug)]
pub struct SqlContext {
    pub access: Access,
    pub recipes: Vec<RecipeRow>,
    /// True on data nodes (which hold no catalog) when `recipes` is the complete current set
    /// so stale/deleted recipe cells are hidden even when `recipes` is empty.
    pub recipes_complete: bool,
    /// `keep=` rows (`op_key -> keeps`) and extra accepted recipe versions per `"table.column"`.
    pub kept: Vec<KeptRow>,
    pub kept_versions: HashMap<String, Vec<String>>,
    /// Unstored view definitions (for data nodes without a catalog).
    pub views: Vec<ViewRow>,
    /// Declared empty table schemas (`table -> SchemaRef`) for tables with no dataset yet.
    pub empty_tables: HashMap<String, SchemaRef>,
    /// External URI prefixes permitted for non-local, non-owner org-scoped callers.
    pub allowed_external_prefixes: Vec<String>,
}

impl Default for SqlContext {
    fn default() -> Self {
        Self::local()
    }
}

impl SqlContext {
    pub fn local() -> Self {
        SqlContext {
            access: Access::Local,
            recipes: Vec::new(),
            recipes_complete: false,
            kept: Vec::new(),
            kept_versions: HashMap::new(),
            views: Vec::new(),
            empty_tables: HashMap::new(),
            allowed_external_prefixes: Vec::new(),
        }
    }

    pub fn with_access(access: Access) -> Self {
        SqlContext {
            access,
            ..Self::local()
        }
    }
}

/// The column carrying the driving relation's `_pos` through a row-local query (kept).
pub const POS_CARRY: &str = "__fg_pos";

/// Datasets an engine keeps open, by (table, version).
const OPENED: usize = 256;

pub struct SqlEngine {
    tables: Arc<Tables>,
    catalog: Arc<dyn CatalogView>,
    project: String,
    system: Option<(Arc<Catalog>, Arc<dyn Fleet>)>,
    projects: Option<Arc<dyn Projects>>,
    opened: Mutex<HashMap<(String, u64), Dataset>>,
    queries: AtomicU64,
    memory: Option<(usize, PathBuf)>,
}
// Note: the plan's `ctx: SessionContext` field is not kept: each query gets its own context
// (`session`), so two queries reading different versions of one name never share a
// registration.

/// Cross-project table names (`org.project.table` with `share`, kept).
pub trait Projects: Send + Sync {
    fn engine<'a>(&'a self, project: &'a str) -> BoxFuture<'a, Result<Arc<SqlEngine>>>;
}

fn is_info_schema(name: &str) -> bool {
    name.split_once('.')
        .is_some_and(|(s, _)| s.eq_ignore_ascii_case("information_schema"))
}

/// `project.table` or `org.project.table`: the project as named, and the table (kept).
pub fn project_table(name: &str) -> Option<(&str, &str)> {
    let (project, table) = name.rsplit_once('.')?;
    let head = project.split('.').next().unwrap_or_default();
    let other = project.matches('.').count() <= 1
        && !name.contains("@@")
        && !head.eq_ignore_ascii_case("fg")
        && !head.eq_ignore_ascii_case("information_schema")
        && parse_external(name).is_none();
    other.then_some((project, table))
}

/// How DataFusion names a relation: `fg.jobs` and `project.table` in a schema,
/// `org.project.table` in a catalog, the rest bare (kept).
fn reference(name: &str) -> TableReference {
    match name
        .strip_prefix("fg.")
        .map(|s| ("fg", s))
        .or_else(|| project_table(name))
    {
        Some((project, table)) => match project.split_once('.') {
            Some((org, project)) => TableReference::full(org, project, table),
            None => TableReference::partial(project, table),
        },
        None => TableReference::bare(name),
    }
}

/// The one parse of a query (spec 5.47): `rewrite::prepare` (version refs and external
/// names, which sqlparser 0.62 cannot parse, become quoted names), then
/// `DFParser::parse_sql_with_dialect(.., &FgDialect)`; exactly one statement.
pub fn parse(sql: &str) -> Result<Statement> {
    let sql = crate::sql::rewrite::prepare(sql)?;
    let mut stmts = DFParser::parse_sql_with_dialect(&sql, &crate::sql::json::FgDialect::default())
        .map_err(Error::sql)?;
    let (Some(s), true) = (stmts.pop_front(), stmts.is_empty()) else {
        return Err(Error::Sql("expected one SQL statement".into()));
    };
    Ok(s)
}

/// True when every table the statement reads is a catalog- or memory-backed `fg.*` table
/// or `information_schema.*` (spec 8.2); false for a query naming no table.
pub fn catalog_only(stmt: &Statement) -> bool {
    let names = referenced_tables(stmt);
    !names.is_empty()
        && names
            .iter()
            .all(|n| CATALOG_TABLES.contains(&n.as_str()) || is_info_schema(n))
}

/// Table names a query reads besides the catalog-backed system tables: what only a data node
/// serves (kept, `S/sql/engine.rs:1095`).
pub fn table_data(sql: &str) -> Result<Vec<String>> {
    let stmt = parse(sql)?;
    Ok(referenced_tables(&stmt)
        .into_iter()
        .filter(|r| !CATALOG_TABLES.contains(&r.as_str()) && !is_info_schema(r))
        .collect())
}

/// Accepted recipe versions (comma-separated hexes for `__fg_current`) per `table.column`.
type RecipeMap = HashMap<String, String>;

impl SqlEngine {
    pub fn new(tables: Arc<Tables>, catalog: Arc<dyn CatalogView>, project: &str) -> Self {
        SqlEngine {
            tables,
            catalog,
            project: project.to_string(),
            system: None,
            projects: None,
            opened: Mutex::new(HashMap::new()),
            queries: AtomicU64::new(0),
            memory: None,
        }
    }

    /// Every context gets a `FairSpillPool` of `bytes` and spills to `spill_dir` (spec 5.61).
    pub fn with_memory(self, bytes: usize, spill_dir: PathBuf) -> Self {
        SqlEngine {
            memory: Some((bytes, spill_dir)),
            ..self
        }
    }

    pub fn queries(&self) -> u64 {
        self.queries.load(Ordering::Relaxed)
    }

    /// Coordinator: the `fg.*` catalog and fleet tables (system.rs) on this engine.
    pub fn with_system(self, catalog: Arc<Catalog>, fleet: Arc<dyn Fleet>) -> Self {
        SqlEngine {
            system: Some((catalog, fleet)),
            ..self
        }
    }

    pub fn serve_projects(&mut self, projects: Arc<dyn Projects>) {
        self.projects = Some(projects);
    }

    pub fn tables(&self) -> &Arc<Tables> {
        &self.tables
    }

    /// The coordinator's catalog (None on a node).
    fn system_catalog(&self) -> Option<&Catalog> {
        self.system.as_ref().map(|(c, _)| c.as_ref())
    }

    /// Local/test-mode convenience query (`Access::Local`). Cluster callers MUST use
    /// [`Self::sql_with`] with the caller's real [`Access`].
    pub async fn sql(&self, query: &str, params: &Params) -> Result<SendableRecordBatchStream> {
        self.sql_with(query, params, &SqlContext::local()).await
    }

    /// Runs `query` with full [`SqlContext`] (caller [`Access`], unplanned/node recipes,
    /// `keep=` versions, unstored views, declared empty table schemas, and external URI policy).
    pub async fn sql_with(
        &self,
        query: &str,
        params: &Params,
        sql_ctx: &SqlContext,
    ) -> Result<SendableRecordBatchStream> {
        let (recipes, catalog_kept) = if let Some(c) = self.system_catalog() {
            let stored = c.recipes(&self.project).await?;
            let kept = c.kept(&self.project).await?;
            (Some(current(&stored, &sql_ctx.recipes)), kept)
        } else if sql_ctx.recipes_complete || !sql_ctx.recipes.is_empty() {
            (Some(current(&[], &sql_ctx.recipes)), Vec::new())
        } else {
            (None, Vec::new())
        };
        let recipes_map = recipes.map(|rs| build_recipe_map(rs, &catalog_kept, sql_ctx));
        self.run(query, params, recipes_map, sql_ctx).await
    }

    /// A view's SQL over in-memory inputs (set-based views at their end, spec 6.25).
    pub async fn sql_over(
        &self,
        query: &str,
        inputs: BTreeMap<String, MemTable>,
    ) -> Result<SendableRecordBatchStream> {
        let providers = inputs
            .into_iter()
            .map(|(k, v)| (k, Arc::new(v) as Arc<dyn TableProvider>))
            .collect();
        self.sql_over_providers(query, providers).await
    }

    /// A view's SQL over arbitrary table providers (lazy Lance tables and in-memory batches).
    pub async fn sql_over_providers(
        &self,
        query: &str,
        inputs: BTreeMap<String, Arc<dyn TableProvider>>,
    ) -> Result<SendableRecordBatchStream> {
        self.queries.fetch_add(1, Ordering::Relaxed);
        let mut stmt = parse(query)?;
        let ctx = session(self.memory.as_ref());
        self.register_refs(&ctx, &mut stmt, &SqlContext::local())
            .await?;
        for (name, t) in inputs {
            ensure_schema(&ctx, &reference(&name))?;
            ctx.register_table(reference(&name), t)
                .map_err(Error::sql)?;
        }
        self.execute(&ctx, stmt).await
    }

    async fn run(
        &self,
        query: &str,
        params: &Params,
        recipes: Option<RecipeMap>,
        sql_ctx: &SqlContext,
    ) -> Result<SendableRecordBatchStream> {
        self.queries.fetch_add(1, Ordering::Relaxed);
        let mut stmt = parse(query)?;
        if !matches!(&stmt, Statement::Statement(s) if matches!(**s, ast::Statement::Query(_))) {
            return Err(Error::Sql(
                "only SELECT queries are allowed: SQL over Fieldgraph is read-only".into(),
            ));
        }
        bind_params(&mut stmt, params)?;
        let ctx = session(self.memory.as_ref());
        self.register_all(&ctx, &mut stmt, recipes.as_ref(), sql_ctx, 0)
            .await?;
        self.execute(&ctx, stmt).await
    }

    /// Plans and runs one statement; a join past the memory budget gets the spec 5.61 text.
    async fn execute(
        &self,
        ctx: &SessionContext,
        stmt: Statement,
    ) -> Result<SendableRecordBatchStream> {
        let plan = ctx
            .state()
            .statement_to_plan(stmt)
            .await
            .map_err(Error::sql)?;
        let df = ctx.execute_logical_plan(plan).await.map_err(Error::sql)?;
        let budget = self.memory.as_ref().map(|(b, _)| *b);
        let full =
            |e: &DataFusionError| matches!(e.find_root(), DataFusionError::ResourcesExhausted(_));
        let stream = df.execute_stream().await.map_err(|e| {
            if full(&e) {
                Error::Sql(join_text(budget))
            } else {
                Error::sql(e)
            }
        })?;
        let schema = stream.schema();
        let empty_schema = schema.clone();
        let mapped = futures::stream::unfold(
            (stream, false, false),
            move |(mut s, yielded, done)| {
                let empty_schema = empty_schema.clone();
                async move {
                    if done {
                        return None;
                    }
                    match s.next().await {
                        Some(Ok(b)) => Some((Ok(b), (s, true, false))),
                        Some(Err(e)) => {
                            let err = if full(&e) {
                                DataFusionError::Execution(join_text(budget))
                            } else {
                                e
                            };
                            Some((Err(err), (s, true, true)))
                        }
                        None if !yielded => Some((
                            Ok(arrow::array::RecordBatch::new_empty(empty_schema)),
                            (s, true, true),
                        )),
                        None => None,
                    }
                }
            },
        );
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, mapped)))
    }

    /// Registers every relation `stmt` reads on `ctx`, then hides system columns of `*`.
    fn register_all<'a>(
        &'a self,
        ctx: &'a SessionContext,
        stmt: &'a mut Statement,
        recipes: Option<&'a RecipeMap>,
        sql_ctx: &'a SqlContext,
        depth: usize,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if depth > 32 {
                return Err(Error::Sql("views nest more than 32 deep (a cycle?)".into()));
            }
            if let Some((catalog, fleet)) = &self.system {
                crate::system::register_system(
                    ctx,
                    catalog,
                    &self.tables,
                    fleet.clone(),
                    &self.project,
                    &sql_ctx.access,
                )?;
            }
            self.register_refs(ctx, stmt, sql_ctx).await?;
            let mut fg_columns: HashMap<String, Vec<String>> = HashMap::new();
            for name in referenced_tables(stmt) {
                if self
                    .register_name(ctx, &name, recipes, sql_ctx, depth)
                    .await?
                    && let Ok(t) = ctx.table_provider(reference(&name)).await
                {
                    fg_columns.insert(
                        name,
                        SYSTEM_COLUMNS[1..]
                            .iter()
                            .filter(|c| t.schema().field_with_name(c).is_ok())
                            .map(|c| c.to_string())
                            .collect(),
                    );
                }
            }
            if let Statement::Statement(s) = stmt
                && let ast::Statement::Query(q) = s.as_mut()
            {
                hide_in_query(q, &fg_columns);
            }
            Ok(())
        })
    }

    /// `FOR VERSION AS OF` names (spec 5.47): `rewrite_versions` already stripped `@@<ref>`
    /// and returned `(table, version)`; register under `versioned_name(&table, &version)`.
    /// Propagates `resolve_call_ref`'s row prefix limit, and resolves job/call refs in the
    /// current project's catalog first even for `sibling.table`.
    async fn register_refs(
        &self,
        ctx: &SessionContext,
        stmt: &mut Statement,
        sql_ctx: &SqlContext,
    ) -> Result<()> {
        for (table, version) in rewrite_versions(stmt)? {
            let name = crate::sql::rewrite::versioned_name(&table, &version);
            if let Some(ext) = parse_external(&table) {
                let VersionRef::Version(n) = version else {
                    return Err(Error::Sql(format!(
                        "{table}: external tables take a numeric snapshot id"
                    )));
                };
                crate::sql::external::register(
                    ctx,
                    &name,
                    &ext,
                    Some(n),
                    &sql_ctx.access,
                    &sql_ctx.allowed_external_prefixes,
                )
                .await?;
                continue;
            }
            match &version {
                VersionRef::Tag(s) => {
                    return Err(Error::Sql(format!(
                        "FOR VERSION AS OF '{s}': not a job or call id"
                    )));
                }
                VersionRef::Version(n) => {
                    return Err(Error::Sql(format!(
                        "{table} FOR VERSION AS OF {n}: numeric snapshots are for external tables"
                    )));
                }
                VersionRef::Job(_) | VersionRef::Call(_) => {}
            }
            let (ds, owner, call_rows) = match project_table(&table) {
                Some((p, t)) => {
                    let other = self.sibling(p).await?;
                    // Resolve job/call refs in the current project's catalog first (the job
                    // that read `sibling.table` lives in the current project's catalog!).
                    let resolved = self.resolve_ref_locally(&table, &version).await?;
                    match resolved {
                        Some((v, rows)) => {
                            let Some((ds, _, _)) =
                                other.open_at(t, Some(&VersionRef::Version(v))).await?
                            else {
                                return Err(Error::NotFound(format!("table {table}")));
                            };
                            (ds, other, rows)
                        }
                        None => {
                            let rows = match &version {
                                VersionRef::Call(c) => other.resolve_call_rows(t, c).await?,
                                _ => None,
                            };
                            let Some((ds, _, _)) = other.open_at(t, Some(&version)).await? else {
                                return Err(Error::NotFound(format!("table {table}")));
                            };
                            (ds, other, rows)
                        }
                    }
                }
                None => {
                    let rows = match &version {
                        VersionRef::Call(c) => self.resolve_call_rows(&table, c).await?,
                        _ => None,
                    };
                    let Some((ds, _, _)) = self.open_at(&table, Some(&version)).await? else {
                        return Err(Error::NotFound(format!("table {table}")));
                    };
                    let provider = self.stored(ds).await?;
                    register_dataset(ctx, &name, provider, None, rows)?;
                    continue;
                }
            };
            let provider = owner.stored(ds).await?;
            register_dataset(ctx, &name, provider, None, call_rows)?;
        }
        Ok(())
    }

    /// Resolves a job or call ref for `table` (including `sibling.table`) in this project's
    /// catalog (or via the coordinator control plane on data nodes); returns `Ok(None)` if the
    /// job/call is not in this project.
    async fn resolve_ref_locally(
        &self,
        table: &str,
        version: &VersionRef,
    ) -> Result<Option<(u64, Option<u64>)>> {
        if let Some(c) = self.system_catalog() {
            return match version {
                VersionRef::Job(job) => {
                    match crate::sql::refs::resolve_job_ref(c, &self.project, job, table, None)
                        .await
                    {
                        Ok((v, _)) => Ok(Some((v, None))),
                        Err(Error::NotFound(_)) => Ok(None),
                        Err(e) => Err(e),
                    }
                }
                VersionRef::Call(call) => {
                    match crate::sql::refs::resolve_call_ref(c, &self.project, call, table).await {
                        Ok((v, _, rows)) => Ok(Some((v, rows))),
                        Err(Error::NotFound(_)) => Ok(None),
                        Err(e) => Err(e),
                    }
                }
                _ => Ok(None),
            };
        }
        match version {
            VersionRef::Job(_) => match self.catalog.head(table, Some(version)).await {
                Ok((head, _)) => Ok(Some((head.version, None))),
                Err(Error::NotFound(_)) => Ok(None),
                Err(e) => Err(e),
            },
            VersionRef::Call(call) => match self.catalog.head(table, Some(version)).await {
                Ok((head, _)) => {
                    let rows = self.catalog.call_rows(table, call).await?;
                    Ok(Some((head.version, rows)))
                }
                Err(Error::NotFound(_)) => Ok(None),
                Err(e) => Err(e),
            },
            _ => Ok(None),
        }
    }

    async fn resolve_call_rows(&self, table: &str, call: &str) -> Result<Option<u64>> {
        if let Some(c) = self.system_catalog() {
            return match crate::sql::refs::resolve_call_ref(c, &self.project, call, table).await {
                Ok((_, _, rows)) => Ok(rows),
                Err(Error::NotFound(_)) => Ok(None),
                Err(e) => Err(e),
            };
        }
        self.catalog.call_rows(table, call).await
    }

    /// One relation by name; true when it is a fieldgraph table (its system columns hide).
    async fn register_name(
        &self,
        ctx: &SessionContext,
        name: &str,
        recipes: Option<&RecipeMap>,
        sql_ctx: &SqlContext,
        depth: usize,
    ) -> Result<bool> {
        if name.contains("@@") {
            return Ok(true); // registered by `register_refs`
        }
        if is_info_schema(name) {
            self.register_information_schema_tables(ctx, recipes, sql_ctx)
                .await?;
            return Ok(false);
        }
        if CATALOG_TABLES.contains(&name) {
            return self.system.as_ref().map(|_| false).ok_or_else(|| {
                Error::Sql(format!(
                    "{name} is served by the coordinator, not by a data node"
                ))
            });
        }
        if let Some(sys) = crate::system::system_table(name) {
            self.register_lance_system(ctx, name, sys).await?;
            return Ok(false);
        }
        if let Some(ext) = parse_external(name) {
            crate::sql::external::register(
                ctx,
                name,
                &ext,
                None,
                &sql_ctx.access,
                &sql_ctx.allowed_external_prefixes,
            )
            .await?;
            return Ok(false);
        }
        if let Some((p, t)) = project_table(name) {
            let other = self.sibling(p).await?;
            let Some((ds, _, _)) = other.open_at(t, None).await? else {
                return Ok(false);
            };
            register_dataset(ctx, name, other.stored(ds).await?, None, None)?;
            return Ok(true);
        }
        // Unstored views: check `sql_ctx.views` first (so data nodes can serve them), then catalog.
        let view = match sql_ctx.views.iter().find(|v| v.name == name).cloned() {
            Some(v) => Some(v),
            None => match self.system_catalog() {
                Some(c) => c.view(&self.project, name).await?,
                None => None,
            },
        };
        let opened = self.open_at(name, None).await?;
        if let Some(view) = view
            && (!view.stored || opened.is_none())
        {
            let params: BTreeMap<String, serde_json::Value> =
                serde_json::from_str(&view.params).unwrap_or_default();
            let mut inner = parse(&view.sql)?;
            bind_params(&mut inner, &Params::Named(params))?;
            self.register_all(ctx, &mut inner, recipes, sql_ctx, depth + 1)
                .await?;
            let plan = ctx
                .state()
                .statement_to_plan(inner)
                .await
                .map_err(Error::sql)?;
            let df = ctx.execute_logical_plan(plan).await.map_err(Error::sql)?;
            let df = if view.stored {
                df.limit(0, Some(0)).map_err(Error::sql)?
            } else {
                df
            };
            ctx.register_table(reference(name), df.into_view())
                .map_err(Error::sql)?;
            return Ok(true);
        }
        if let Some((ds, _, _)) = opened {
            register_dataset(
                ctx,
                name,
                self.stored(ds).await?,
                recipes.map(|r| (name, r)),
                None,
            )?;
            return Ok(true);
        }
        // Declared empty table schemas passed in `sql_ctx` (works on both nodes and coordinator).
        if let Some(schema) = sql_ctx.empty_tables.get(name) {
            let empty = MemTable::try_new(schema.clone(), vec![vec![]]).map_err(Error::sql)?;
            ctx.register_table(reference(name), Arc::new(empty))
                .map_err(Error::sql)?;
            return Ok(true);
        }
        // A table the catalog knows with no rows yet reads as empty, system columns only.
        let known = if let Some(c) = self.system_catalog() {
            c.table(&self.project, name).await?.is_some()
        } else {
            false
        };
        if known {
            let empty = MemTable::try_new(Arc::new(Schema::new(system_fields())), vec![vec![]])
                .map_err(Error::sql)?;
            ctx.register_table(reference(name), Arc::new(empty))
                .map_err(Error::sql)?;
        }
        Ok(known)
    }

    /// Registers the project's known user tables and views so DataFusion's built-in
    /// `information_schema.*` tables list them.
    async fn register_information_schema_tables(
        &self,
        ctx: &SessionContext,
        recipes: Option<&RecipeMap>,
        sql_ctx: &SqlContext,
    ) -> Result<()> {
        let mut names: BTreeSet<String> = BTreeSet::new();
        if let Some(c) = self.system_catalog() {
            for row in c.tables(&self.project).await? {
                if matches!(
                    row.kind,
                    crate::tables::TableKind::Editable
                        | crate::tables::TableKind::View
                        | crate::tables::TableKind::Output
                        | crate::tables::TableKind::Of
                        | crate::tables::TableKind::Actor
                ) {
                    names.insert(row.name);
                }
            }
            for v in c.views(&self.project).await? {
                names.insert(v.name);
            }
        }
        for v in &sql_ctx.views {
            names.insert(v.name.clone());
        }
        for t in sql_ctx.empty_tables.keys() {
            names.insert(t.clone());
        }
        for name in names {
            let r = reference(&name);
            if ctx.table_provider(r.clone()).await.is_ok() {
                continue;
            }
            if let Some((ds, _, _)) = self.open_at(&name, None).await? {
                register_dataset(
                    ctx,
                    &name,
                    self.stored(ds).await?,
                    recipes.map(|m| (name.as_str(), m)),
                    None,
                )?;
            } else if let Some(schema) = sql_ctx.empty_tables.get(&name) {
                let empty =
                    MemTable::try_new(schema.clone(), vec![vec![]]).map_err(Error::sql)?;
                ctx.register_table(r, Arc::new(empty))
                    .map_err(Error::sql)?;
            } else {
                let empty =
                    MemTable::try_new(Arc::new(Schema::new(system_fields())), vec![vec![]])
                        .map_err(Error::sql)?;
                ctx.register_table(r, Arc::new(empty))
                    .map_err(Error::sql)?;
            }
        }
        Ok(())
    }

    /// `fg.calls` (the table ∪ `calls_recent` ∪ pending records, deduped by `(id, op)` with
    /// deterministic ordering preferring terminal/newest rows, spec 5.48), `fg.errors`,
    /// `fg.logs`: Lance tables every engine reads.
    async fn register_lance_system(
        &self,
        ctx: &SessionContext,
        name: &str,
        sys: &str,
    ) -> Result<()> {
        let opened = self.open_at(name, None).await?.map(|(ds, _, _)| ds);
        if sys != "calls" {
            let provider: Arc<dyn TableProvider> = match opened {
                Some(ds) => lance_provider(ds),
                None => empty_system(if sys == "errors" {
                    crate::system::errors_schema()
                } else {
                    crate::system::logs_schema()
                })?,
            };
            return register_system_table(ctx, name, provider, None);
        }
        let recent = self.open_at("calls_recent", None).await?;
        let pending = match recent.as_ref().map(|(_, head, body)| (head.rows, body)) {
            Some((Some(i), body)) => Some(fg_protocol::ipc_decode(arrow::buffer::Buffer::from(
                body.get(i)?.to_vec(),
            ))?),
            // No `Committed` reached this process (test mode, not the job's owner): the
            // records named by the head's `fg.pending_from` (signatures §38).
            Some((None, _)) => match self.tables.held("calls_recent") {
                Some(h) => Some(self.tables.pending_records(&h).await?),
                None => None,
            },
            None => None,
        };
        let raw: Arc<dyn TableProvider> = match (opened, recent) {
            (Some(c), Some((r, _, _))) => crate::sql::provider::calls_provider(c, r, pending),
            (Some(c), None) => lance_provider(c),
            (None, Some((r, _, _))) => crate::sql::provider::recent_calls_provider(r, pending),
            (None, None) => empty_system(crate::system::calls_schema())?,
        };
        ctx.register_table("__fg_raw_calls", raw)
            .map_err(Error::sql)?;
        let df = ctx
            .sql(
                "SELECT DISTINCT ON (id, op) * FROM \"__fg_raw_calls\" \
                 ORDER BY id, op, \
                 CASE status WHEN 'running' THEN 1 ELSE 0 END ASC, \
                 finished DESC NULLS LAST, \
                 rows_out DESC NULLS LAST, \
                 started DESC NULLS LAST",
            )
            .await
            .map_err(Error::sql)?;
        register_system_table(ctx, name, df.into_view(), Some("id"))
    }

    /// The engine of `project` (`project` or `org.project`).
    async fn sibling(&self, project: &str) -> Result<Arc<SqlEngine>> {
        let none = || {
            Error::Sql(format!(
                "{project}: only the project's own tables are readable here (test mode holds one project)"
            ))
        };
        self.projects
            .as_ref()
            .ok_or_else(none)?
            .engine(project)
            .await
    }

    /// The dataset of `table` at `at` (None: the head), opened once per (table, version);
    /// None for an absent table read at its head.
    async fn open_at(
        &self,
        table: &str,
        at: Option<&VersionRef>,
    ) -> Result<Option<(Dataset, InputHead, Body)>> {
        let (head, body) = match self.catalog.head(table, at).await {
            Ok(h) => h,
            Err(Error::NotFound(_)) if at.is_none() => return Ok(None),
            Err(e) => return Err(e),
        };
        let key = (table.to_string(), head.version);
        if let Some(ds) = self.opened.lock().get(&key).cloned() {
            return Ok(Some((ds, head, body)));
        }
        let ds = self.tables.open(table, &head, &body).await?;
        let mut opened = self.opened.lock();
        if opened.len() >= OPENED {
            opened.clear();
        }
        opened.insert(key, ds.clone());
        Ok(Some((ds, head, body)))
    }

    /// How a stored table is read: its Lance dataset, or for a view kept as position
    /// references, its input at the version they name.
    async fn stored(&self, ds: Dataset) -> Result<Arc<dyn TableProvider>> {
        let Some(target) = crate::tables::refs::RefTarget::of(&ds) else {
            return Ok(lance_provider(ds));
        };
        let at = VersionRef::Version(target.version);
        let gone = || Error::VersionGone(format!("{} at version {}", target.table, target.version));
        let (input, _, _) = self
            .open_at(&target.table, Some(&at))
            .await?
            .ok_or_else(gone)?;
        Ok(crate::sql::provider::ref_provider(ds, input, target)?)
    }
}

fn join_text(budget: Option<usize>) -> String {
    let b = budget
        .map(|b| format!("{} MB", b >> 20))
        .unwrap_or_else(|| "the memory budget".into());
    format!("query needs more than {b} of memory for a join; FG_SQL_MEMORY raises it")
}

/// An empty Lance system table: its frozen columns plus `_id` and `_pos`.
fn empty_system(user: SchemaRef) -> Result<Arc<dyn TableProvider>> {
    let mut fields: Vec<arrow::datatypes::Field> = user
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    if user.field_with_name("_id").is_err() {
        fields.push(arrow::datatypes::Field::new(
            "_id",
            arrow::datatypes::DataType::Utf8,
            true,
        ));
    }
    if user.field_with_name("_pos").is_err() {
        fields.push(arrow::datatypes::Field::new(
            "_pos",
            crate::tables::columns::pos_type(),
            true,
        ));
    }
    Ok(Arc::new(
        MemTable::try_new(Arc::new(Schema::new(fields)), vec![vec![]]).map_err(Error::sql)?,
    ))
}

/// Registers a Lance system table (`fg.calls`, `fg.errors`, `fg.logs`), hiding internal
/// `__fg_*` columns and supplying missing `_id` / `_pos` columns when a dataset lacks them.
fn register_system_table(
    ctx: &SessionContext,
    name: &str,
    provider: Arc<dyn TableProvider>,
    id_fallback: Option<&str>,
) -> Result<()> {
    ensure_schema(ctx, &reference(name))?;
    let df = ctx.read_table(provider).map_err(Error::sql)?;
    let schema = df.schema().clone();
    let names: HashSet<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let mut exprs: Vec<Expr> = schema
        .fields()
        .iter()
        .filter(|f| !is_internal(f.name()))
        .map(|f| col(format!("\"{}\"", f.name())))
        .collect();
    if !names.contains("_id") {
        let id_expr = match id_fallback {
            Some(c) if names.contains(c) => col(format!("\"{c}\"")).alias("_id"),
            _ => lit(ScalarValue::Utf8(None)).alias("_id"),
        };
        exprs.push(id_expr);
    }
    if !names.contains("_pos") {
        exprs.push(
            datafusion::logical_expr::cast(
                lit(ScalarValue::Null),
                crate::tables::columns::pos_type(),
            )
            .alias("_pos"),
        );
    }
    let view_df = df.select(exprs).map_err(Error::sql)?;
    ctx.register_table(reference(name), view_df.into_view())
        .map_err(Error::sql)?;
    Ok(())
}

/// The schema (and catalog) a qualified reference needs, created when absent.
fn ensure_schema(ctx: &SessionContext, r: &TableReference) -> Result<()> {
    let (catalog, schema) = match r {
        TableReference::Bare { .. } => return Ok(()),
        TableReference::Partial { schema, .. } => ("datafusion".to_string(), schema.to_string()),
        TableReference::Full {
            catalog, schema, ..
        } => (catalog.to_string(), schema.to_string()),
    };
    if ctx.catalog(&catalog).is_none() {
        ctx.register_catalog(&catalog, Arc::new(MemoryCatalogProvider::new()));
    }
    if let Some(c) = ctx.catalog(&catalog)
        && c.schema(&schema).is_none()
    {
        c.register_schema(&schema, Arc::new(MemorySchemaProvider::new()))
            .map_err(Error::sql)?;
    }
    Ok(())
}

/// Builds `table.column -> comma-separated accepted recipe versions` combining current
/// recipes with any `keep=` kept versions (`catalog_kept`, `sql_ctx.kept`, `sql_ctx.kept_versions`).
fn build_recipe_map(
    recipes: Vec<RecipeRow>,
    catalog_kept: &[KeptRow],
    sql_ctx: &SqlContext,
) -> RecipeMap {
    let mut keeps_by_op: HashMap<&str, Vec<&str>> = HashMap::new();
    for k in catalog_kept.iter().chain(&sql_ctx.kept) {
        keeps_by_op
            .entry(k.op_key.as_str())
            .or_default()
            .push(k.keeps.as_str());
    }
    let mut map = RecipeMap::new();
    for r in recipes {
        let key = format!("{}.{}", r.table_name, r.column);
        let mut versions = vec![r.version.clone()];
        if let Some(extra) = keeps_by_op.get(r.op_key.as_str()) {
            for v in extra {
                if !versions.iter().any(|x| x == *v) {
                    versions.push((*v).to_string());
                }
            }
        }
        if let Some(extra) = sql_ctx.kept_versions.get(&key) {
            for v in extra {
                if !versions.iter().any(|x| x == v) {
                    versions.push(v.clone());
                }
            }
        }
        map.insert(key, versions.join(","));
    }
    map
}

/// Registers a table hiding internal `__fg_*` columns; with `recipes`, cells computed under a
/// recipe other than the current (or `keep=`) ones read as NULL, and recipe columns with no
/// cell yet read as NULL (kept, design §3.3). When `row_limit` is `Some(n)` (from a
/// `FOR VERSION AS OF '<call-id>'` cursor), slices the relation to the first `n` rows in
/// `_pos` order.
fn register_dataset(
    ctx: &SessionContext,
    name: &str,
    provider: Arc<dyn TableProvider>,
    recipes: Option<(&str, &RecipeMap)>,
    row_limit: Option<u64>,
) -> Result<()> {
    ensure_schema(ctx, &reference(name))?;
    let df = ctx.read_table(provider).map_err(Error::sql)?;
    let schema = df.schema().clone();
    let names: HashSet<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let mut exprs: Vec<Expr> = Vec::new();
    for f in schema.fields().iter().filter(|f| !is_internal(f.name())) {
        let n = f.name();
        let quoted = col(format!("\"{n}\""));
        let rc = internal_recipe_column(n);
        let e = match recipes {
            Some((table, recipes)) if names.contains(rc.as_str()) => {
                match recipes.get(&format!("{table}.{n}")) {
                    Some(cur) if !cur.starts_with(DELETED) => crate::sql::current::udf()
                        .call(vec![quoted, col(format!("\"{rc}\"")), lit(cur.clone())])
                        .alias_with_metadata(
                            n,
                            (!f.metadata().is_empty()).then(|| {
                                datafusion::common::metadata::FieldMetadata::from(f.metadata())
                            }),
                        ),
                    _ => continue,
                }
            }
            // A column no row has a value in yet reads as type Null.
            _ if f.metadata().contains_key(crate::tables::schema::NO_VALUES) => {
                lit(ScalarValue::Null).alias(n)
            }
            _ => quoted,
        };
        exprs.push(e);
    }
    if let Some((table, recipes)) = recipes {
        let prefix = format!("{table}.");
        let missing = recipes
            .iter()
            .filter(|(_, v)| !v.starts_with(DELETED))
            .filter_map(|(k, _)| k.strip_prefix(&prefix));
        exprs.extend(
            missing
                .filter(|c| !names.contains(c))
                .map(|c| lit(ScalarValue::Null).alias(c)),
        );
    }
    let mut view_df = df.select(exprs).map_err(Error::sql)?;
    if let Some(limit) = row_limit {
        if names.contains("_pos") {
            view_df = view_df
                .sort(vec![col("\"_pos\"").sort(true, true)])
                .map_err(Error::sql)?;
        }
        view_df = view_df
            .limit(0, Some(limit as usize))
            .map_err(Error::sql)?;
    }
    ctx.register_table(reference(name), view_df.into_view())
        .map_err(Error::sql)?;
    Ok(())
}

/// A context with the fieldgraph functions, `information_schema`, and the spill pool of
/// `memory` (spec 5.61); DataFusion's defaults without one.
fn session(memory: Option<&(usize, PathBuf)>) -> SessionContext {
    let config = SessionConfig::new()
        .with_information_schema(true)
        .with_target_partitions(1);
    let mut runtime = RuntimeEnvBuilder::new();
    if let Some((bytes, dir)) = memory {
        runtime = runtime
            .with_memory_pool(Arc::new(FairSpillPool::new(*bytes)))
            .with_temp_file_path(dir.clone());
    }
    let mut state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .with_runtime_env(runtime.build_arc().unwrap_or_default())
        .build();
    if let Err(e) = crate::sql::json::register(&mut state) {
        tracing::warn!("json functions not registered: {e}");
    }
    let ctx = SessionContext::new_with_state(state);
    crate::sql::functions::register(&ctx);
    ctx.register_udf(crate::sql::current::udf());
    ctx
}

// ---- `*` means `_id` plus user columns (kept, design §3.3): wildcards over fieldgraph
// tables exclude the other system columns.

fn hide_in_query(q: &mut Query, fg: &HashMap<String, Vec<String>>) {
    for cte in q.with.iter_mut().flat_map(|w| &mut w.cte_tables) {
        hide_in_query(&mut cte.query, fg);
    }
    hide_in_set(&mut q.body, fg);
}

fn hide_in_set(s: &mut SetExpr, fg: &HashMap<String, Vec<String>>) {
    match s {
        SetExpr::Select(sel) => hide_in_select(sel, fg),
        SetExpr::Query(q) => hide_in_query(q, fg),
        SetExpr::SetOperation { left, right, .. } => {
            hide_in_set(left, fg);
            hide_in_set(right, fg);
        }
        _ => {}
    }
}

fn hide_in_select(sel: &mut Select, fg: &HashMap<String, Vec<String>>) {
    let mut all_fg = !sel.from.is_empty();
    let mut fg_names: HashMap<String, Vec<String>> = HashMap::new();
    for f in sel.from.iter_mut().flat_map(|t| {
        std::iter::once(&mut t.relation).chain(t.joins.iter_mut().map(|j| &mut j.relation))
    }) {
        match f {
            TableFactor::Table { name, alias, .. } if fg.contains_key(&single_name(name)) => {
                let n = single_name(name);
                fg_names.insert(
                    alias.as_ref().map_or(n.clone(), |a| a.name.value.clone()),
                    fg[&n].clone(),
                );
            }
            TableFactor::Derived { subquery, .. } => {
                all_fg = false;
                hide_in_query(subquery, fg);
            }
            _ => all_fg = false,
        }
    }
    let idents = |cols: &[String]| -> Vec<Ident> { cols.iter().map(Ident::new).collect() };
    let every: Vec<String> = fg_names
        .values()
        .flatten()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    for item in &mut sel.projection {
        match item {
            SelectItem::Wildcard(opts) if all_fg && !every.is_empty() => {
                add_exclude(&mut opts.opt_exclude, &idents(&every))
            }
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(name),
                opts,
            ) => {
                if let Some(cols) = fg_names.get(&name.to_string())
                    && !cols.is_empty()
                {
                    add_exclude(&mut opts.opt_exclude, &idents(cols));
                }
            }
            _ => {}
        }
    }
}

fn add_exclude(ex: &mut Option<ExcludeSelectItem>, hidden: &[Ident]) {
    let mut list = match ex.take() {
        None => Vec::new(),
        Some(ExcludeSelectItem::Single(i)) => vec![i],
        Some(ExcludeSelectItem::Multiple(v)) => v,
    };
    for h in hidden {
        if !list.iter().any(|i| i.to_string() == h.value) {
            list.push(h.clone().into());
        }
    }
    *ex = Some(ExcludeSelectItem::Multiple(list));
}
