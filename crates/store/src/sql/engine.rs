use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::catalog::Catalog;
use crate::catalog::DELETED;
use crate::system::{
    CATALOG_TABLES, FLEET_TABLES, Fleet, Scope, catalog_table, empty_system_table, fleet_table,
};
use crate::tables::{Tables, internal_recipe_column, is_internal, system_fields};
use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::catalog::{CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, TableReference};
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::logical_expr::{Expr, LogicalPlan, Projection};
use datafusion::logical_expr::{col, lit};
use datafusion::prelude::{DataFrame, SessionConfig, SessionContext};
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::sqlparser::ast::{
    ExcludeSelectItem, Ident, ObjectNamePart, Query, Select, SelectItem,
    SelectItemQualifiedWildcardKind, SetExpr, Statement, TableFactor, Visit, Visitor,
};
use fg_core::{Budget, Error, Result, SYSTEM_COLUMNS};
use lance::Dataset;

use futures::TryStreamExt;
use futures::future::BoxFuture;

use crate::sql::external::{self, parse_external};
use crate::sql::provider::Extra;
use crate::sql::rewrite::{VersionRef, bind_params, rewrite_versions, split_versioned};

#[derive(Clone, Debug, Default)]
pub enum Params {
    #[default]
    None,
    Positional(Vec<serde_json::Value>),
    Named(serde_json::Map<String, serde_json::Value>),
}

/// Which version of each table a query sees, and the overrides a view stage uses. Tables not
/// listed are read at their latest committed version.
#[derive(Clone, Debug, Default)]
pub struct Snapshot {
    pub versions: HashMap<String, u64>,
    /// Recipe version per `table.column`; `None` = the current recipes in the catalog.
    pub recipes: Option<HashMap<String, String>>,
    /// Relations read from these batches instead of storage (a live input's rows).
    pub memory: HashMap<String, Vec<RecordBatch>>,
    /// Relations restricted to these `_id`s (maintaining a view from a version diff).
    pub only: HashMap<String, Vec<String>>,
    /// Relations cut to their first rows in `_pos` order (the roots `limit=` caps).
    pub caps: HashMap<String, u64>,
    /// The relation whose `_pos` the result carries as `__fg_pos` (positions of row-local
    /// views are inherited, design §3.3).
    pub driving: Option<String>,
    /// The relation read with its rows' addresses as `_rowaddr` (a view's references).
    pub addressed: Option<String>,
    /// Whose rows `fg.projects` and `fg.nodes` show.
    pub scope: Scope,
    /// Columns of tables the client defines with a declared row type: before their first
    /// rows, they read as empty tables with these columns.
    pub declared: HashMap<String, SchemaRef>,
}

/// The column carrying the driving relation's `_pos` through a row-local query.
pub const POS_CARRY: &str = "__fg_pos";

/// DataFusion over one project's tables. Read-only: a query never starts computation.
/// Every query's sorts and aggregates spill to disk past the node's memory budget; a hash
/// join's build side does not spill and fails the query past it.
pub struct SqlEngine {
    tables: Arc<Tables>,
    catalog: Catalog,
    memory: Budget,
    fleet: std::sync::OnceLock<Arc<dyn Fleet>>,
    projects: std::sync::OnceLock<Arc<dyn Projects>>,
}

/// The other projects whose tables SQL names: `project.table` of the organization, and
/// `org.project.table` that another organization shares (`fg share`).
pub trait Projects: Send + Sync {
    /// The engine of `project` (`project` or `org.project`), to read its `table`.
    fn engine<'a>(
        &'a self,
        project: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, Result<Arc<SqlEngine>>>;
}

/// `project.table` or `org.project.table`: the project as named, and the table.
pub fn project_table(name: &str) -> Option<(&str, &str)> {
    let (project, table) = name.rsplit_once('.')?;
    let head = project.split('.').next().unwrap_or_default();
    let other = project.matches('.').count() <= 1
        && !name.contains("@@")
        && !head.eq_ignore_ascii_case("fg")
        && parse_external(name).is_none();
    other.then_some((project, table))
}

/// How DataFusion names a relation: `fg.jobs` and `project.table` in a schema,
/// `org.project.table` in a catalog, the rest bare.
fn reference(name: &str) -> TableReference {
    if let Some(sys) = name.strip_prefix("fg.") {
        return TableReference::partial("fg", sys);
    }
    match project_table(name) {
        Some((project, table)) => match project.split_once('.') {
            Some((org, project)) => TableReference::full(org, project, table),
            None => TableReference::partial(project, table),
        },
        None => TableReference::bare(name),
    }
}

fn derr(e: datafusion::error::DataFusionError) -> Error {
    Error::sql(e)
}

/// A column a query names that a table without columns (no rows yet, and no declared row
/// type) lacks: the error says why the table has none.
async fn no_columns(
    e: datafusion::error::DataFusionError,
    columnless: &[(String, Catalog, String)],
) -> Error {
    let datafusion::error::DataFusionError::SchemaError(schema, _) = e.find_root() else {
        return derr(e);
    };
    let datafusion::common::SchemaError::FieldNotFound {
        field,
        valid_fields,
    } = schema.as_ref()
    else {
        return derr(e);
    };
    let found = match &field.relation {
        None => columnless.first(),
        Some(r) => columnless
            .iter()
            .find(|(t, ..)| r.resolved_eq(&reference(t)))
            .or_else(|| {
                // An alias: of one columnless table when that relation has only system columns.
                let system = valid_fields
                    .iter()
                    .filter(|c| c.relation.as_ref() == Some(r))
                    .all(|c| SYSTEM_COLUMNS.contains(&c.name.as_str()));
                (system && columnless.len() == 1).then(|| &columnless[0])
            }),
    };
    let Some((name, catalog, local)) = found else {
        return derr(e);
    };
    let missing = format!("No field named {}", field.quoted_flat_name());
    Error::Sql(match crate::system::yielding_op(catalog, local).await {
        Ok(Some((op, true))) => format!(
            "table {name} has no columns yet: op {op} declares its row type, but its first job has not created the table ({missing})"
        ),
        Ok(Some((op, false))) => format!(
            "table {name} has no columns: op {op} has no rows committed and declares no row type ({missing})"
        ),
        _ => format!("table {name} has no columns: it has no rows yet ({missing})"),
    })
}

impl Params {
    /// The parameters of a `p.sql` request: a JSON list, dict or null.
    pub fn from_json(params: Option<&str>) -> Result<Params> {
        match params.map(serde_json::from_str::<serde_json::Value>) {
            None | Some(Ok(serde_json::Value::Null)) => Ok(Params::None),
            Some(Ok(serde_json::Value::Array(a))) => Ok(Params::Positional(a)),
            Some(Ok(serde_json::Value::Object(o))) => Ok(Params::Named(o)),
            Some(_) => Err(Error::Sql("params must be a list or a dict".into())),
        }
    }
}

/// Bind parameters into the SQL text.
pub fn bind(sql: &str, params: &Params) -> Result<String> {
    match params {
        Params::None => Ok(sql.to_string()),
        Params::Positional(p) => bind_params(sql, p, &Default::default()),
        Params::Named(n) => bind_params(sql, &[], n),
    }
}

impl SqlEngine {
    pub fn new(tables: Arc<Tables>, catalog: Catalog, memory: Budget) -> SqlEngine {
        SqlEngine {
            tables,
            catalog,
            memory,
            fleet: std::sync::OnceLock::new(),
            projects: std::sync::OnceLock::new(),
        }
    }

    /// Where `project.table` finds the other projects; set once, by the process that serves
    /// the project's queries. Without it, SQL reads this project's tables only.
    pub fn serve_projects(&self, projects: Arc<dyn Projects>) {
        let _ = self.projects.set(projects);
    }

    pub fn tables(&self) -> &Arc<Tables> {
        &self.tables
    }

    /// The engine of `project` (`project` or `org.project`), to read its `table`.
    pub async fn sibling(&self, project: &str, table: &str) -> Result<Arc<SqlEngine>> {
        match self.projects.get() {
            Some(p) => p.engine(project, table).await,
            None => Err(Error::Sql(format!(
                "{project}.{table}: only the project's own tables are readable here (test mode holds one project)"
            ))),
        }
    }

    /// Where `fg.edges` gets live counters and `fg.projects` and `fg.nodes` their rows; set
    /// once, by the process that serves the project's queries.
    pub fn serve_fleet(&self, fleet: Arc<dyn Fleet>) {
        let _ = self.fleet.set(fleet);
    }

    /// A runtime whose memory-hungry operators spill to disk past the budget's limit.
    fn runtime(&self) -> Result<Arc<RuntimeEnv>> {
        RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(FairSpillPool::new(self.memory.limit())))
            .build_arc()
            .map_err(derr)
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// The current recipe version of each `table.column`.
    async fn current_recipes(&self) -> Result<HashMap<String, String>> {
        Ok(self
            .catalog
            .current_recipes()
            .await?
            .into_iter()
            .map(|r| (format!("{}.{}", r.table_name, r.column), r.version))
            .collect())
    }

    /// The snapshot of a `p.sql` query: the latest versions, with the recipes the client
    /// defined (JSON `{"table.column": version}`) over the catalog's current ones, so a column
    /// no job has computed yet reads as NULL (design §3.3).
    pub async fn client_snapshot(&self, defined: Option<&str>) -> Result<Snapshot> {
        let Some(defined) = defined else {
            return Ok(Snapshot::default());
        };
        let defined: HashMap<String, serde_json::Value> = serde_json::from_str(defined)
            .map_err(|e| Error::Protocol(format!("recipes of a query: {e}")))?;
        let kept = self.catalog.kept().await?;
        let kept_calls = self.catalog.kept_calls().await?;
        // `table` (no `.`): a declared row type, of an op's yields or of `t.of(T)`.
        let (declared, defined): (Vec<_>, Vec<_>) =
            defined.into_iter().partition(|(k, _)| !k.contains('.'));
        let declared = declared
            .into_iter()
            .map(|(t, d)| {
                let hex = d["schema"].as_str().unwrap_or_default();
                let schema = match d["op"].as_str() {
                    Some(op) => crate::tables::declared_schema(op, hex)?,
                    None => crate::tables::of_schema(&t, hex)?,
                };
                Ok((t, Arc::new(schema)))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        let defined = defined.into_iter().map(|(col, d)| {
            let field = |k: &str| d[k].as_str().unwrap_or_default().to_string();
            let to = kept
                .get(&(field("op"), field("key")))
                .and_then(|k| fg_core::Key::from_hex(k));
            let base = match (to, d["rest"].as_str()) {
                (Some(to), Some(rest)) => fg_core::Key::call_base(&to, rest).to_hex(),
                _ => field("base"),
            };
            let base = kept_calls.get(&base).cloned().unwrap_or(base);
            (col, base)
        });
        let mut recipes: HashMap<String, String> = self
            .catalog
            .current_recipes()
            .await?
            .into_iter()
            .map(|r| (format!("{}.{}", r.table_name, r.column), r.version))
            .collect();
        recipes.extend(defined);
        Ok(Snapshot {
            recipes: Some(recipes),
            declared,
            ..Snapshot::default()
        })
    }

    /// Run a query, streamed back.
    pub async fn query(
        &self,
        sql: &str,
        params: &Params,
        snapshot: &Snapshot,
    ) -> Result<SendableRecordBatchStream> {
        let df = self.dataframe(sql, params, snapshot).await?;
        df.execute_stream().await.map_err(derr)
    }

    pub async fn dataframe(
        &self,
        sql: &str,
        params: &Params,
        snapshot: &Snapshot,
    ) -> Result<DataFrame> {
        let bound = bind(sql, params)?;
        self.frame(&bound, snapshot, self.runtime()?, 0).await
    }

    fn frame<'a>(
        &'a self,
        sql: &'a str,
        snapshot: &'a Snapshot,
        runtime: Arc<RuntimeEnv>,
        depth: usize,
    ) -> BoxFuture<'a, Result<DataFrame>> {
        Box::pin(async move {
            if depth > 32 {
                return Err(Error::Sql("views nest more than 32 deep (a cycle?)".into()));
            }
            let (rewritten, _) = rewrite_versions(sql)?;
            let ctx = SessionContext::new_with_config_rt(
                SessionConfig::new()
                    .with_information_schema(false)
                    .with_target_partitions(1),
                runtime.clone(),
            );
            crate::sql::functions::register(&ctx);
            ctx.catalog("datafusion")
                .expect("default catalog")
                .register_schema("fg", Arc::new(MemorySchemaProvider::new()))
                .map_err(derr)?;
            let state = ctx.state();
            let mut stmt = state
                .sql_to_statement(&rewritten, &datafusion::config::Dialect::Generic)
                .map_err(derr)?;
            if !matches!(&stmt, DfStatement::Statement(s) if matches!(**s, Statement::Query(_))) {
                return Err(Error::Sql(
                    "only SELECT queries are allowed: SQL over Fieldgraph is read-only".into(),
                ));
            }

            let relations = relations(&stmt);
            let recipes = match &snapshot.recipes {
                Some(r) => r.clone(),
                None => self.current_recipes().await?,
            };
            let mut fg_tables = HashSet::new();
            // Tables with no rows and no columns yet (kept to explain a missing column).
            let mut columnless = Vec::new();
            for name in &relations {
                let Some((project, _)) = project_table(name) else {
                    continue;
                };
                let (catalog, schema) = project.split_once('.').unwrap_or(("datafusion", project));
                let catalog = match ctx.catalog(catalog) {
                    Some(c) => c,
                    None => {
                        let c: Arc<dyn CatalogProvider> = Arc::new(MemoryCatalogProvider::new());
                        ctx.register_catalog(catalog, c.clone());
                        c
                    }
                };
                if catalog.schema(schema).is_none() {
                    catalog
                        .register_schema(schema, Arc::new(MemorySchemaProvider::new()))
                        .map_err(derr)?;
                }
            }
            for name in &relations {
                let carry = snapshot.driving.as_deref() == Some(name.as_str());
                if let Some(batches) = snapshot.memory.get(name) {
                    register_memory(&ctx, name, batches, carry)?;
                    fg_tables.insert(name.clone());
                    continue;
                }
                if let Some(sys) = name.strip_prefix("fg.") {
                    if FLEET_TABLES.contains(&sys) {
                        let fleet = self.fleet.get().map(|f| f.as_ref());
                        let batch = fleet_table(&self.catalog, fleet, snapshot.scope, sys).await?;
                        let raw = format!("__fg_raw_{sys}");
                        let mem =
                            MemTable::try_new(batch.schema(), vec![vec![batch]]).map_err(derr)?;
                        ctx.register_table(raw.as_str(), Arc::new(mem))
                            .map_err(derr)?;
                        with_row_columns(&ctx, sys, &raw, name).await?;
                        continue;
                    }
                    self.register_system(&ctx, sys, 0).await?;
                    continue;
                }
                if let Some((table, version)) = split_versioned(name) {
                    let (table, version) = (&table, &version);
                    if let Some(ext) = parse_external(table) {
                        let VersionRef::Snapshot(n) = version else {
                            return Err(Error::Sql(format!(
                                "{table}: external tables take a numeric snapshot id"
                            )));
                        };
                        external::register(&ctx, name, &ext, Some(*n)).await?;
                        continue;
                    }
                    let (owner, local) = match project_table(table) {
                        Some((p, t)) => (Some(self.sibling(p, t).await?), t),
                        None => (None, table.as_str()),
                    };
                    let owner = owner.as_deref().unwrap_or(self);
                    let (ds, rows) = owner.resolve_version(local, version).await?;
                    let only = snapshot.only.get(table).map(Vec::as_slice);
                    let provider = owner.stored(ds).await?;
                    register_dataset(&ctx, name, provider, None, carry, only, rows)?;
                    fg_tables.insert(name.clone());
                    continue;
                }
                if let Some(ext) = parse_external(name) {
                    external::register(&ctx, name, &ext, None).await?;
                    continue;
                }
                // A table of this project, or `project.table` of another one: read as its own
                // project reads it, at the version this query pins under the full name.
                let (owner, local) = match project_table(name) {
                    Some((p, t)) => (Some(self.sibling(p, t).await?), t),
                    None => (None, name.as_str()),
                };
                let owner_recipes;
                let (owner, recipes) = match &owner {
                    Some(o) => {
                        owner_recipes = o.current_recipes().await?;
                        (o.as_ref(), &owner_recipes)
                    }
                    None => (self, &recipes),
                };
                let only = snapshot.only.get(name).map(Vec::as_slice);
                let ds = match snapshot.versions.get(name) {
                    Some(v) => Some(owner.tables.at(local, *v).await?),
                    None => owner.tables.latest(local).await?,
                };
                if let Some(view) = owner.catalog.view(local).await?
                    && (!view.stored || ds.is_none())
                {
                    // A view that stores no rows is computed when read. A stored one before
                    // its first commit has no rows yet, only the columns of its SQL: its
                    // inputs may lack cells its first run computes.
                    let params: serde_json::Map<String, serde_json::Value> =
                        serde_json::from_str(&view.params).unwrap_or_default();
                    let inner = bind(&view.sql, &Params::Named(params))?;
                    let nested = match std::ptr::eq(owner, self) {
                        true => Snapshot {
                            driving: None,
                            ..snapshot.clone()
                        },
                        false => Snapshot::default(),
                    };
                    let mut df = owner
                        .frame(&inner, &nested, runtime.clone(), depth + 1)
                        .await?;
                    if view.stored {
                        df = df.limit(0, Some(0)).map_err(derr)?;
                    }
                    ctx.register_table(reference(name), df.into_view())
                        .map_err(derr)?;
                    fg_tables.insert(name.clone());
                    continue;
                }
                match ds {
                    Some(ds) => register_dataset(
                        &ctx,
                        name,
                        match snapshot.addressed.as_deref() == Some(name.as_str()) {
                            true => crate::sql::provider::extra_provider(ds, Extra::RowAddr),
                            false => owner.stored(ds).await?,
                        },
                        Some((local, recipes)),
                        carry,
                        only,
                        snapshot.caps.get(name).copied(),
                    )?,
                    None if let Some(schema) = snapshot.declared.get(name) => {
                        let empty =
                            MemTable::try_new(schema.clone(), vec![vec![]]).map_err(derr)?;
                        ctx.register_table(reference(name), Arc::new(empty))
                            .map_err(derr)?;
                    }
                    None if owner.catalog.table(local).await?.is_some() => {
                        let empty =
                            MemTable::try_new(Arc::new(Schema::new(system_fields())), vec![vec![]])
                                .map_err(derr)?;
                        ctx.register_table(reference(name), Arc::new(empty))
                            .map_err(derr)?;
                        columnless.push((name.clone(), owner.catalog.clone(), local.to_string()));
                    }
                    None => continue,
                }
                fg_tables.insert(name.clone());
            }
            // The system columns each relation has (a view computed when read has none).
            let mut fg_columns: HashMap<String, Vec<String>> = HashMap::new();
            for name in &fg_tables {
                if let Ok(t) = ctx.table_provider(reference(name)).await {
                    let schema = t.schema();
                    let present = SYSTEM_COLUMNS[1..]
                        .iter()
                        .filter(|c| schema.field_with_name(c).is_ok())
                        .map(|c| c.to_string())
                        .collect();
                    fg_columns.insert(name.clone(), present);
                }
            }
            if let DfStatement::Statement(s) = &mut stmt {
                hide_system_columns(s, &fg_columns);
            }
            let mut plan = match state.statement_to_plan(stmt).await {
                Ok(plan) => plan,
                Err(e) => return Err(no_columns(e, &columnless).await),
            };
            if snapshot.driving.is_some() {
                plan = carry_positions(plan)?;
            }
            ctx.execute_logical_plan(plan).await.map_err(derr)
        })
    }

    /// Every row of a dataset, internal columns included, in `_pos` order. The sort spills
    /// to disk, so no table is ever held whole.
    pub async fn ordered(&self, ds: &Dataset) -> Result<SendableRecordBatchStream> {
        let ctx = SessionContext::new_with_config_rt(
            SessionConfig::new().with_target_partitions(1),
            self.runtime()?,
        );
        let df = ctx
            .read_table(crate::sql::provider::lance_provider(ds.clone()))
            .map_err(derr)?
            .sort(vec![col("_pos").sort(true, false)])
            .map_err(derr)?;
        df.execute_stream().await.map_err(derr)
    }

    /// An `_id` that occurs more than once in a dataset; the aggregate spills to disk.
    pub async fn duplicate_id(&self, ds: &Dataset) -> Result<Option<String>> {
        let ctx = SessionContext::new_with_config_rt(SessionConfig::new(), self.runtime()?);
        ctx.register_table("rows", crate::sql::provider::lance_provider(ds.clone()))
            .map_err(derr)?;
        let found: Vec<RecordBatch> = ctx
            .sql("SELECT _id FROM rows GROUP BY _id HAVING count(*) > 1 LIMIT 1")
            .await
            .map_err(derr)?
            .collect()
            .await
            .map_err(derr)?;
        Ok(found.iter().find(|b| b.num_rows() > 0).and_then(|b| {
            arrow::compute::cast(b.column(0), &DataType::Utf8)
                .ok()
                .map(|a| {
                    a.as_any()
                        .downcast_ref::<arrow::array::StringArray>()
                        .unwrap()
                        .value(0)
                        .to_string()
                })
        }))
    }

    /// Addresses of the rows of `table` at `version` that pass `filter`, in increasing
    /// order: the rows a reference view keeps.
    pub async fn addresses(
        &self,
        table: &str,
        version: u64,
        filter: Option<&str>,
    ) -> Result<SendableRecordBatchStream> {
        let quoted = format!("\"{}\"", table.replace('"', "\"\""));
        let filter = filter.map(|f| format!(" WHERE {f}")).unwrap_or_default();
        let sql = format!(
            "SELECT {ROWADDR} FROM {quoted}{filter} ORDER BY {ROWADDR}",
            ROWADDR = Extra::RowAddr.name()
        );
        let snapshot = Snapshot {
            versions: HashMap::from([(table.to_string(), version)]),
            addressed: Some(table.to_string()),
            ..Snapshot::default()
        };
        self.query(&sql, &Params::None, &snapshot).await
    }

    /// How a stored table is read: its Lance dataset, or for a view kept as position
    /// references, its input at the version they name.
    async fn stored(&self, ds: Dataset) -> Result<Arc<dyn TableProvider>> {
        match crate::tables::RefTarget::of(&ds) {
            Some(target) => {
                let input = self.tables.at(&target.table, target.version).await?;
                Ok(crate::sql::provider::ref_provider(ds, input, target)?)
            }
            None => Ok(crate::sql::provider::lance_provider(ds)),
        }
    }

    /// The rows of the Lance-backed system table `fg.<name>` (`calls`, `errors`, `logs`) from
    /// row `from` on, in append order, as queries see them (with `_id` and `_pos`).
    pub async fn system_since(&self, name: &str, from: u64) -> Result<Vec<RecordBatch>> {
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        ctx.catalog("datafusion")
            .expect("default catalog")
            .register_schema("fg", Arc::new(MemorySchemaProvider::new()))
            .map_err(derr)?;
        self.register_system(&ctx, name, from).await?;
        ctx.sql(&format!("SELECT * FROM fg.{name}"))
            .await
            .map_err(derr)?
            .collect()
            .await
            .map_err(derr)
    }

    /// The rows of a Lance-backed system table from row `from` on, each with its row number
    /// in `_rowoffset`.
    async fn system_rows(&self, ds: Dataset, from: u64) -> Result<Arc<dyn TableProvider>> {
        if from == 0 {
            return Ok(crate::sql::provider::extra_provider(ds, Extra::RowOffset));
        }
        let mut sc = ds.scan();
        sc.limit(None, Some(from as i64)).map_err(Error::storage)?;
        let schema = with_offset(Schema::from(ds.schema()).fields().to_vec());
        let mut next = from;
        let batches: Vec<RecordBatch> = sc
            .try_into_stream()
            .await
            .map_err(Error::storage)?
            .map_err(Error::storage)
            .and_then(|b| {
                let offsets =
                    arrow::array::UInt64Array::from_iter_values(next..next + b.num_rows() as u64);
                next += b.num_rows() as u64;
                let mut columns = b.columns().to_vec();
                columns.push(Arc::new(offsets));
                futures::future::ready(
                    RecordBatch::try_new(schema.clone(), columns).map_err(Error::storage),
                )
            })
            .try_collect()
            .await?;
        Ok(Arc::new(
            MemTable::try_new(schema, vec![batches]).map_err(derr)?,
        ))
    }

    /// `from`: the first row of a Lance-backed table to read (positions and row numbers
    /// count from it).
    async fn register_system(&self, ctx: &SessionContext, name: &str, from: u64) -> Result<()> {
        let full = format!("fg.{name}");
        let raw = format!("__fg_raw_{name}");
        if CATALOG_TABLES.contains(&name) {
            let batch = catalog_table(&self.catalog, &self.tables, name).await?;
            let mem = MemTable::try_new(batch.schema(), vec![vec![batch]]).map_err(derr)?;
            ctx.register_table(raw.as_str(), Arc::new(mem))
                .map_err(derr)?;
            return with_row_columns(ctx, name, &raw, &full).await;
        }
        match name {
            "calls" | "logs" => match self.tables.latest(&full).await? {
                Some(ds) => {
                    ctx.register_table(raw.as_str(), self.system_rows(ds, from).await?)
                        .map_err(derr)?;
                }
                None => {
                    let empty = empty_system_table(name)?;
                    let schema = with_offset(empty.schema().fields().to_vec());
                    let mem = MemTable::try_new(schema, vec![vec![]]).map_err(derr)?;
                    ctx.register_table(raw.as_str(), Arc::new(mem))
                        .map_err(derr)?;
                }
            },
            "errors" => match (
                self.tables.latest("fg.errors").await?,
                self.tables.latest("fg.tracebacks").await?,
            ) {
                (Some(e), Some(t)) => {
                    let e = ctx
                        .read_table(self.system_rows(e, from).await?)
                        .map_err(derr)?;
                    let t = ctx
                        .read_table(crate::sql::provider::lance_provider(t))
                        .map_err(derr)?;
                    let t = t
                        .select(vec![
                            col("_id").alias("__tb_hash"),
                            col("text").alias("traceback"),
                        ])
                        .map_err(derr)?;
                    let joined = e
                        .join(
                            t,
                            datafusion::logical_expr::JoinType::Left,
                            &["traceback_hash"],
                            &["__tb_hash"],
                            None,
                        )
                        .map_err(derr)?
                        .select(
                            [
                                "job",
                                "op",
                                "call",
                                "_id",
                                "attempts",
                                "error_type",
                                "message",
                                "traceback",
                                "time",
                                Extra::RowOffset.name(),
                            ]
                            .map(|c| col(format!("\"{c}\"")))
                            .to_vec(),
                        )
                        .map_err(derr)?;
                    ctx.register_table(raw.as_str(), joined.into_view())
                        .map_err(derr)?;
                }
                _ => {
                    let mut fields: Vec<FieldRef> = empty_system_table("errors")?
                        .schema()
                        .fields()
                        .iter()
                        .filter(|f| f.name() != "traceback_hash")
                        .cloned()
                        .collect();
                    fields.insert(7, Arc::new(Field::new("traceback", DataType::Utf8, true)));
                    let mem = MemTable::try_new(with_offset(fields), vec![vec![]]).map_err(derr)?;
                    ctx.register_table(raw.as_str(), Arc::new(mem))
                        .map_err(derr)?;
                }
            },
            other => return Err(Error::NotFound(format!("system table fg.{other}"))),
        }
        with_row_columns(ctx, name, &raw, &full).await
    }

    /// `FOR VERSION AS OF '<job or call>'`: the dataset, and for a call the number of rows
    /// (in table order) it read.
    async fn resolve_version(
        &self,
        table: &str,
        version: &VersionRef,
    ) -> Result<(Dataset, Option<u64>)> {
        match version {
            VersionRef::Id(id) if id.starts_with("job-") => {
                let Some(job) = self.catalog.job(id).await? else {
                    // Retention removed its history with its versions.
                    if self.catalog.is_collected(id).await? {
                        return Err(Error::VersionGone(format!(
                            "{table} as of job {id} was removed by garbage collection (pin a job to keep its versions)"
                        )));
                    }
                    return Err(Error::NotFound(format!("job {id}")));
                };
                if matches!(job.status.as_str(), "queued" | "running") {
                    return Err(Error::Sql(format!(
                        "job {id} is still {}; FOR VERSION AS OF needs a finished job",
                        job.status
                    )));
                }
                if self.tables.tag_version(table, id).await?.is_some() {
                    return Ok((self.tables.at_tag(table, id).await?, None));
                }
                if self.catalog.is_collected(id).await?
                    || self
                        .catalog
                        .tables_committed_by(id)
                        .await?
                        .iter()
                        .any(|t| t == table)
                {
                    return Err(Error::VersionGone(format!(
                        "{table} as of job {id} was removed by garbage collection (pin a job to keep its versions)"
                    )));
                }
                Err(Error::NotFound(format!(
                    "job {id} neither read nor wrote {table}"
                )))
            }
            VersionRef::Id(id) if id.starts_with("call-") => {
                let Some(call) = self.catalog.call(id).await? else {
                    return Err(Error::NotFound(format!("call {id}")));
                };
                if call.status == "running" {
                    return Err(Error::Sql(format!("call {id} is still running")));
                }
                if let Some(read) = call
                    .cursor
                    .as_deref()
                    .and_then(|c| cursor_position(c, table))
                {
                    let ds = self
                        .tables
                        .at(table, read.version)
                        .await
                        .map_err(|e| gone_or(e, &call.job, table))?;
                    return Ok((ds, read.rows));
                }
                if self.catalog.is_collected(&call.job).await? {
                    return Err(Error::VersionGone(format!(
                        "{table} as of call {id} (job {}) was removed by garbage collection",
                        call.job
                    )));
                }
                Err(Error::NotFound(format!("call {id} did not read {table}")))
            }
            VersionRef::Id(id) => Err(Error::Sql(format!(
                "FOR VERSION AS OF '{id}': not a job or call id"
            ))),
            VersionRef::Snapshot(n) => Err(Error::Sql(format!(
                "{table} FOR VERSION AS OF {n}: numeric snapshots are for external tables"
            ))),
        }
    }
}

fn gone_or(e: Error, job: &str, table: &str) -> Error {
    match e {
        Error::VersionGone(_) => Error::VersionGone(format!(
            "{table} as read by job {job} was removed by garbage collection"
        )),
        other => other,
    }
}

/// Where a call stopped reading one table: its version and, within the first pass, how many
/// rows in table order (`None`: the whole version).
#[derive(Debug, PartialEq, Eq)]
pub struct ReadPosition {
    pub version: u64,
    pub rows: Option<u64>,
}

/// A call's final read position on `table`, from its cursor: a JSON list (or object) of
/// `{param, table, version, pass, offset}` entries, the `_cursor` struct of design §8.
pub fn cursor_position(cursor: &str, table: &str) -> Option<ReadPosition> {
    let v: serde_json::Value = serde_json::from_str(cursor).ok()?;
    let entries: Vec<serde_json::Value> = match v {
        serde_json::Value::Array(a) => a,
        serde_json::Value::Object(o) => match o.get("streams") {
            Some(serde_json::Value::Array(a)) => a.clone(),
            _ => vec![serde_json::Value::Object(o)],
        },
        _ => return None,
    };
    let e = entries
        .iter()
        .filter(|e| e.get("table").and_then(|t| t.as_str()) == Some(table))
        .max_by_key(|e| {
            (
                e.get("pass").and_then(|p| p.as_u64()).unwrap_or(0),
                e.get("offset").and_then(|p| p.as_u64()).unwrap_or(0),
            )
        })?;
    let version = e.get("version")?.as_u64()?;
    let pass = e.get("pass").and_then(|p| p.as_u64()).unwrap_or(0);
    let rows = (pass == 0)
        .then(|| e.get("offset").and_then(|o| o.as_u64()))
        .flatten();
    Some(ReadPosition { version, rows })
}

/// `fields` and `_rowoffset`, as [`Extra::RowOffset`] adds it.
fn with_offset(mut fields: Vec<FieldRef>) -> SchemaRef {
    fields.push(Arc::new(Field::new(
        Extra::RowOffset.name(),
        DataType::UInt64,
        true,
    )));
    Arc::new(Schema::new(fields))
}

/// System tables get `_id` and `_pos` like every table (design §1 rule 1). The Lance-backed
/// ones (`calls`, `errors`, `logs`) take them from `_rowoffset`, a plain projection that
/// filters pass on to the scan; a window over the rows would read the whole table.
async fn with_row_columns(ctx: &SessionContext, name: &str, raw: &str, full: &str) -> Result<()> {
    let sql = match name {
        "calls" | "errors" | "logs" => {
            let id = match name {
                "calls" => ", id AS _id",
                "logs" => ", CAST(_rowoffset + 1 AS VARCHAR) AS _id",
                _ => "",
            };
            format!(
                "SELECT * EXCLUDE (_rowoffset){id}, \
                 make_array(arrow_cast(_rowoffset, 'Int64')) AS _pos FROM \"{raw}\""
            )
        }
        _ => {
            let id = match name {
                "jobs" | "nodes" => "id",
                "ops" => "name || ':' || op_key",
                "workers" => "name || ':' || process",
                "projects" => "org || '.' || name",
                "tables" => "name",
                "versions" => "table_name || '@' || CAST(version AS VARCHAR)",
                "edges" => "CAST(row_number() OVER () AS VARCHAR)",
                "recipes" => {
                    "table_name || '.' || \"column\" || ':' || CAST(row_number() OVER () AS VARCHAR)"
                }
                other => return Err(Error::NotFound(format!("system table fg.{other}"))),
            };
            format!(
                "SELECT *, {id} AS _id, \
                 make_array(arrow_cast(row_number() OVER () - 1, 'Int64')) AS _pos FROM \"{raw}\""
            )
        }
    };
    let df = ctx.sql(&sql).await.map_err(derr)?;
    ctx.register_table(full, df.into_view()).map_err(derr)?;
    Ok(())
}

/// Carry `__fg_pos` up through every projection, so each output row holds the position of
/// the driving row it came from.
fn carry_positions(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up(|node| match node {
        LogicalPlan::Projection(p) => {
            let has = p.schema.fields().iter().any(|f| f.name() == POS_CARRY);
            let source = p
                .input
                .schema()
                .iter()
                .find(|(_, f)| f.name() == POS_CARRY)
                .map(|(q, f)| Column::new(q.cloned(), f.name()));
            match (has, source) {
                (false, Some(c)) => {
                    let mut exprs = p.expr.clone();
                    exprs.push(Expr::Column(c).alias(POS_CARRY));
                    Ok(Transformed::yes(LogicalPlan::Projection(
                        Projection::try_new(exprs, p.input.clone())?,
                    )))
                }
                _ => Ok(Transformed::no(LogicalPlan::Projection(p))),
            }
        }
        other => Ok(Transformed::yes(other.recompute_schema()?)),
    })
    .map(|t| t.data)
    .map_err(derr)
}

fn register_memory(
    ctx: &SessionContext,
    name: &str,
    batches: &[RecordBatch],
    carry: bool,
) -> Result<()> {
    let schema = match batches.first() {
        Some(b) => b.schema(),
        None => Arc::new(Schema::new(system_fields())),
    };
    let mem = MemTable::try_new(schema.clone(), vec![batches.to_vec()]).map_err(derr)?;
    let df = ctx.read_table(Arc::new(mem)).map_err(derr)?;
    let mut exprs: Vec<Expr> = schema
        .fields()
        .iter()
        .filter(|f| !is_internal(f.name()))
        .map(|f| col(format!("\"{}\"", f.name())))
        .collect();
    if carry && schema.field_with_name("_pos").is_ok() {
        exprs.push(col("_pos").alias(POS_CARRY));
    }
    let view = df.select(exprs).map_err(derr)?.into_view();
    ctx.register_table(reference(name), view).map_err(derr)?;
    Ok(())
}

/// Register a table hiding internal `__fg_*` columns; with `recipes`, cells computed under a
/// recipe other than the current one read as NULL (design §3.3).
fn register_dataset(
    ctx: &SessionContext,
    name: &str,
    provider: Arc<dyn TableProvider>,
    recipes: Option<(&str, &HashMap<String, String>)>,
    carry: bool,
    only: Option<&[String]>,
    rows: Option<u64>,
) -> Result<()> {
    let mut df = ctx.read_table(provider).map_err(derr)?;
    if let Some(ids) = only {
        df = df
            .filter(col("_id").in_list(ids.iter().map(|i| lit(i.as_str())).collect(), false))
            .map_err(derr)?;
    }
    if let Some(n) = rows {
        df = df
            .sort(vec![col("_pos").sort(true, false)])
            .map_err(derr)?
            .limit(0, Some(n as usize))
            .map_err(derr)?;
    }
    let schema = df.schema().clone();
    let names: HashSet<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let mut exprs = Vec::new();
    for f in schema.fields() {
        let n = f.name();
        if is_internal(n) {
            continue;
        }
        let quoted = col(format!("\"{n}\""));
        let rc = internal_recipe_column(n);
        let meta = (!f.metadata().is_empty())
            .then(|| datafusion::common::metadata::FieldMetadata::from(f.metadata()));
        match recipes {
            Some((table, recipes)) if names.contains(rc.as_str()) => {
                match recipes.get(&format!("{table}.{n}")) {
                    Some(current) if current.starts_with(DELETED) => continue,
                    Some(current) => exprs.push(
                        crate::sql::current::udf()
                            .call(vec![quoted, col(format!("\"{rc}\"")), lit(current.clone())])
                            .alias_with_metadata(n, meta),
                    ),
                    None => continue,
                }
            }
            // A column no row has a value in yet is stored as Utf8; it reads as type Null,
            // which every function takes.
            _ if f.metadata().contains_key(crate::tables::NO_VALUES) => {
                exprs.push(lit(datafusion::common::ScalarValue::Null).alias(n))
            }
            _ => exprs.push(quoted),
        }
    }
    // Columns with a recipe but no computed cell yet read as NULL.
    if let Some((table, recipes)) = recipes {
        let prefix = format!("{table}.");
        for (k, v) in recipes {
            if let Some(c) = k.strip_prefix(&prefix)
                && !names.contains(c)
                && !v.starts_with(DELETED)
            {
                exprs.push(lit(datafusion::common::ScalarValue::Null).alias(c));
            }
        }
    }
    if carry {
        exprs.push(col("_pos").alias(POS_CARRY));
    }
    let view = df.select(exprs).map_err(derr)?.into_view();
    ctx.register_table(reference(name), view).map_err(derr)?;
    Ok(())
}

struct Relations(Vec<String>);

impl Visitor for Relations {
    type Break = ();
    fn pre_visit_relation(
        &mut self,
        relation: &datafusion::sql::sqlparser::ast::ObjectName,
    ) -> std::ops::ControlFlow<()> {
        let name = relation
            .0
            .iter()
            .map(|p| match p {
                ObjectNamePart::Identifier(i) => i.value.clone(),
                other => other.to_string(),
            })
            .collect::<Vec<_>>()
            .join(".");
        if !self.0.contains(&name) {
            self.0.push(name);
        }
        std::ops::ControlFlow::Continue(())
    }
}

fn relations(stmt: &DfStatement) -> Vec<String> {
    let mut r = Relations(Vec::new());
    if let DfStatement::Statement(s) = stmt {
        let _ = s.visit(&mut r);
    }
    r.0
}

/// The relations a query reads besides the catalog-backed system tables (`fg.jobs`,
/// `fg.ops`, `fg.recipes`, `fg.tables`, `fg.workers`): what only a node runtime serves.
/// Empty when the coordinator can answer the query from its catalog alone. A `WITH` name
/// counts as a relation: it may shadow a table it reads.
pub fn table_data(sql: &str) -> Result<Vec<String>> {
    let (rewritten, _) = rewrite_versions(sql)?;
    let stmt = SessionContext::new()
        .state()
        .sql_to_statement(&rewritten, &datafusion::config::Dialect::Generic)
        .map_err(derr)?;
    Ok(relations(&stmt)
        .into_iter()
        .filter(|r| {
            !r.strip_prefix("fg.")
                .is_some_and(|t| CATALOG_TABLES.contains(&t))
        })
        .collect())
}

/// `*` means `_id` plus user columns (design §3.3): wildcards over project tables exclude
/// the other system columns.
fn hide_system_columns(stmt: &mut Statement, fg_tables: &HashMap<String, Vec<String>>) {
    if let Statement::Query(q) = stmt {
        hide_in_query(q, fg_tables);
    }
}

fn hide_in_query(q: &mut Query, fg: &HashMap<String, Vec<String>>) {
    if let Some(with) = &mut q.with {
        for cte in &mut with.cte_tables {
            hide_in_query(&mut cte.query, fg);
        }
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

fn factor_name(f: &TableFactor) -> Option<(String, Option<String>)> {
    match f {
        TableFactor::Table { name, alias, .. } => {
            let n = name
                .0
                .iter()
                .map(|p| match p {
                    ObjectNamePart::Identifier(i) => i.value.clone(),
                    other => other.to_string(),
                })
                .collect::<Vec<_>>()
                .join(".");
            Some((n, alias.as_ref().map(|a| a.name.value.clone())))
        }
        _ => None,
    }
}

fn hide_in_select(sel: &mut Select, fg: &HashMap<String, Vec<String>>) {
    let mut all_fg = !sel.from.is_empty();
    // Qualifier → the system columns its relation has.
    let mut fg_names: HashMap<String, Vec<String>> = HashMap::new();
    for twj in &mut sel.from {
        let mut factors = vec![&mut twj.relation];
        for j in &mut twj.joins {
            factors.push(&mut j.relation);
        }
        for f in factors {
            match factor_name(f) {
                Some((n, alias)) if fg.contains_key(&n) => {
                    fg_names.insert(alias.unwrap_or(n.clone()), fg[&n].clone());
                }
                _ => all_fg = false,
            }
            if let TableFactor::Derived { subquery, .. } = f {
                hide_in_query(subquery, fg);
            }
        }
    }
    let idents = |cols: &[String]| -> Vec<Ident> { cols.iter().map(Ident::new).collect() };
    let mut every: Vec<String> = fg_names.values().flatten().cloned().collect();
    every.sort();
    every.dedup();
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

#[cfg(test)]
mod tests {
    use crate::tables::{SystemColumns, with_system_columns};
    use arrow::array::{ArrayRef, AsArray, Int64Array};
    use futures::TryStreamExt;

    use super::*;

    #[test]
    fn catalog_queries_read_no_table_data() {
        assert!(
            table_data("SELECT id, status FROM fg.jobs")
                .unwrap()
                .is_empty()
        );
        assert!(
            table_data("SELECT o.name FROM fg.ops o JOIN fg.jobs j ON true")
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            table_data("WITH clips AS (SELECT * FROM clips) SELECT * FROM clips").unwrap(),
            ["clips"]
        );
        assert_eq!(
            table_data("SELECT * FROM fg.jobs JOIN clips ON true").unwrap(),
            ["clips"]
        );
        assert_eq!(table_data("SELECT * FROM fg.calls").unwrap(), ["fg.calls"]);
        assert_eq!(table_data("SELECT * FROM fg.nodes").unwrap(), ["fg.nodes"]);
    }

    #[test]
    fn names_of_other_projects_tables() {
        assert_eq!(project_table("speech.clips"), Some(("speech", "clips")));
        assert_eq!(
            project_table("acme.speech.clips"),
            Some(("acme.speech", "clips"))
        );
        for own in [
            "clips",
            "fg.jobs",
            "FG.x.y",
            "iceberg.db.t",
            "speech.clips@@job-1",
            "a.b.c.d",
        ] {
            assert_eq!(project_table(own), None, "{own}");
        }
        assert_eq!(
            reference("acme.speech.clips"),
            TableReference::full("acme", "speech", "clips")
        );
        assert_eq!(
            reference("speech.clips"),
            TableReference::partial("speech", "clips")
        );
        assert_eq!(
            reference("speech.clips@@job-1"),
            TableReference::bare("speech.clips@@job-1")
        );
    }

    async fn setup() -> (fg_testing::TempStore, SqlEngine, Arc<Tables>) {
        setup_within(1 << 30).await
    }

    async fn setup_within(memory: usize) -> (fg_testing::TempStore, SqlEngine, Arc<Tables>) {
        let tmp = fg_testing::TempStore::new();
        let store = crate::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let catalog = Catalog::open(&tmp.catalog_url(), "p", store.uri())
            .await
            .unwrap();
        let tables = Arc::new(Tables::new(store));
        (
            tmp,
            SqlEngine::new(tables.clone(), catalog, Budget::new(memory)),
            tables,
        )
    }

    fn rows(ids: &[&str], x: &[i64]) -> RecordBatch {
        let user =
            RecordBatch::try_from_iter([("x", Arc::new(Int64Array::from(x.to_vec())) as ArrayRef)])
                .unwrap();
        with_system_columns(
            SystemColumns {
                ids: ids.iter().map(|s| s.to_string()).collect(),
                positions: (0..ids.len() as u64).map(|i| vec![i]).collect(),
                job: None,
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    }

    /// The physical plan of `sql`, as text.
    async fn plan(sql: &SqlEngine, query: &str) -> String {
        let df = sql
            .dataframe(query, &Params::None, &Snapshot::default())
            .await
            .unwrap();
        let plan = df.create_physical_plan().await.unwrap();
        datafusion::physical_plan::displayable(plan.as_ref())
            .indent(true)
            .to_string()
    }

    #[tokio::test]
    async fn filters_on_indexed_columns_read_the_indexes() {
        let (_tmp, sql, tables) = setup().await;
        let n = crate::tables::FRAGMENT_ROWS as i64 + 10;
        let ids: Vec<String> = (0..n).map(|i| format!("r{i}")).collect();
        let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
        let x: Vec<i64> = (0..n).collect();
        tables.append_rows("t", vec![rows(&ids, &x)]).await.unwrap();
        for (query, index) in [
            ("SELECT x FROM t WHERE x BETWEEN 5 AND 9", "__fg_zone_x"),
            ("SELECT x FROM t WHERE _id = 'r7'", "__fg_id_idx"),
        ] {
            let p = plan(&sql, query).await;
            assert!(
                p.contains("ScalarIndexQuery") && p.contains(index),
                "{query}: {p}"
            );
        }
        let p = plan(&sql, "SELECT x FROM t WHERE x + 1 = 5").await;
        assert!(!p.contains("ScalarIndexQuery"), "{p}");
    }

    /// Spills of a plan and of everything under it.
    fn spills(plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>) -> usize {
        let own = plan.metrics().and_then(|m| m.spill_count()).unwrap_or(0);
        own + plan.children().into_iter().map(spills).sum::<usize>()
    }

    #[tokio::test]
    async fn past_the_memory_budget_sorts_and_aggregates_spill_and_hash_joins_fail() {
        let (_tmp, sql, tables) = setup_within(24 << 20).await;
        let n = 1_000_000i64;
        let ids: Vec<String> = (0..n).map(|i| format!("row-{i:012}")).collect();
        let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
        tables
            .append_rows("t", vec![rows(&ids, &(0..n).collect::<Vec<_>>())])
            .await
            .unwrap();
        for (query, first) in [
            ("SELECT _id, x FROM t ORDER BY x DESC", n - 1),
            ("SELECT _id, max(x) AS x FROM t GROUP BY _id ORDER BY x", 0),
        ] {
            let df = sql
                .dataframe(query, &Params::None, &Snapshot::default())
                .await
                .unwrap();
            let task = Arc::new(df.task_ctx());
            let plan = df.create_physical_plan().await.unwrap();
            let out = datafusion::physical_plan::collect(plan.clone(), task)
                .await
                .unwrap();
            assert_eq!(out.iter().map(|b| b.num_rows()).sum::<usize>(), n as usize);
            let x = out[0]
                .column_by_name("x")
                .unwrap()
                .as_primitive::<arrow::datatypes::Int64Type>()
                .value(0);
            assert_eq!(x, first, "{query}");
            assert!(spills(&plan) > 0, "{query} did not spill");
        }
        // A hash join's build side does not spill: past the budget the query fails.
        let joined = sql
            .query(
                "SELECT count(*) FROM t AS a JOIN t AS b ON a._id = b._id",
                &Params::None,
                &Snapshot::default(),
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await;
        let err = joined.unwrap_err().to_string();
        assert!(err.contains("Resources exhausted"), "{err}");
    }

    #[tokio::test]
    async fn filters_on_computed_columns_read_their_indexes_under_the_current_recipe() {
        let (_tmp, sql, tables) = setup().await;
        let n = crate::tables::FRAGMENT_ROWS as i64 + 10;
        let ids: Vec<String> = (0..n).map(|i| format!("r{i}")).collect();
        let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
        let (old, current) = (fg_core::Key::of(b"old"), fg_core::Key::of(b"current"));
        let base = rows(&ids, &(0..n).collect::<Vec<_>>());
        let mut columns = base.columns().to_vec();
        let mut fields: Vec<_> = base.schema().fields().iter().cloned().collect();
        // `y` is `x % 100`, computed under the current recipe for even rows only.
        columns.push(Arc::new(Int64Array::from_iter_values(
            (0..n).map(|i| i % 100),
        )));
        fields.push(Arc::new(arrow::datatypes::Field::new(
            "y",
            arrow::datatypes::DataType::Int64,
            true,
        )));
        columns.push(crate::tables::key_array(
            (0..n).map(|i| Some(if i % 2 == 0 { current } else { old })),
        ));
        fields.push(Arc::new(arrow::datatypes::Field::new(
            crate::tables::internal_recipe_column("y"),
            crate::tables::key_type(),
            true,
        )));
        let batch =
            RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(fields)), columns).unwrap();
        tables.append_rows("t", vec![batch]).await.unwrap();
        let snapshot = Snapshot {
            recipes: Some(HashMap::from([("t.y".to_string(), current.to_hex())])),
            ..Snapshot::default()
        };
        for (query, expected) in [
            ("SELECT count(*) AS c FROM t WHERE y = 7", 0),
            (
                "SELECT count(*) AS c FROM t WHERE y BETWEEN 6 AND 8",
                (0..n)
                    .filter(|i| i % 2 == 0 && (6..=8).contains(&(i % 100)))
                    .count(),
            ),
            (
                "SELECT count(*) AS c FROM t WHERE y IN (4, 5) AND x < 1000",
                10,
            ),
        ] {
            let df = sql
                .dataframe(query, &Params::None, &snapshot)
                .await
                .unwrap();
            let physical = df.clone().create_physical_plan().await.unwrap();
            let p = datafusion::physical_plan::displayable(physical.as_ref())
                .indent(true)
                .to_string();
            assert!(p.contains("__fg_zone_y"), "{query}: {p}");
            let out = df.collect().await.unwrap();
            let c = out[0]
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .value(0);
            assert_eq!(c as usize, expected, "{query}");
        }
    }

    #[test]
    fn cursor_positions() {
        let c = r#"[{"param": "examples", "table": "t", "version": 4, "pass": 0, "offset": 50},
                    {"param": "validation", "table": "v", "version": 2, "pass": 3, "offset": 7}]"#;
        assert_eq!(
            cursor_position(c, "t"),
            Some(ReadPosition {
                version: 4,
                rows: Some(50)
            })
        );
        assert_eq!(
            cursor_position(c, "v"),
            Some(ReadPosition {
                version: 2,
                rows: None
            }),
            "a later pass read the whole version"
        );
        assert_eq!(cursor_position(c, "other"), None);
    }

    #[tokio::test]
    async fn system_positions_keep_filters_on_the_scan() {
        use arrow::util::display::array_value_to_string;
        let (_tmp, sql, tables) = setup().await;
        let n = crate::tables::FRAGMENT_ROWS as i64 + 10;
        crate::system::index_by_job(&tables).await.unwrap();
        let writer = crate::system::SystemWriter::new(tables, None);
        for i in 0..n {
            writer.log(crate::system::LogEvent {
                job: if i < n - 5 { "a" } else { "b" }.into(),
                op: "o".into(),
                worker: "w".into(),
                process: "p".into(),
                time: i,
                stream: "stdout".into(),
                line: i.to_string(),
            });
        }
        writer.flush().await.unwrap();
        let query = "SELECT _id, _pos, line FROM fg.logs WHERE job = 'b'";
        let p = plan(&sql, query).await;
        assert!(
            p.contains("ScalarIndexQuery") && p.contains("__fg_btree_job"),
            "{p}"
        );
        let check = |batches: Vec<RecordBatch>| {
            let mut seen = 0;
            for b in batches {
                let pos = b["_pos"].as_list::<i32>();
                for r in 0..b.num_rows() {
                    let text = |c: &str| array_value_to_string(&b[c], r).unwrap();
                    let line: i64 = text("line").parse().unwrap();
                    let at = pos.value(r);
                    assert_eq!(
                        at.as_primitive::<arrow::datatypes::Int64Type>().values(),
                        &[line]
                    );
                    assert_eq!(text("_id"), (line + 1).to_string());
                    seen += 1;
                }
            }
            seen
        };
        let stream = sql
            .query(query, &Params::None, &Snapshot::default())
            .await
            .unwrap();
        assert_eq!(check(stream.try_collect().await.unwrap()), 5);
        assert_eq!(
            check(sql.system_since("logs", n as u64 - 3).await.unwrap()),
            3
        );
        let stream = sql
            .query(
                "SELECT * FROM fg.logs LIMIT 1",
                &Params::None,
                &Snapshot::default(),
            )
            .await
            .unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        assert!(batches[0].schema().column_with_name("_rowoffset").is_none());
    }

    #[tokio::test]
    async fn star_hides_system_columns_and_time_travel_works() {
        let (_tmp, sql, tables) = setup().await;
        let v1 = tables
            .upsert_rows("t", vec![rows(&["a"], &[1])])
            .await
            .unwrap()
            .unwrap();
        // A finished job's tag: what `FOR VERSION AS OF 'job-…'` reads.
        sql.catalog
            .insert_job(&crate::catalog::JobRow {
                id: "job-x".into(),
                name: None,
                status: "succeeded".into(),
                submitted: 1,
                started: Some(1),
                finished: Some(2),
                git_commit: None,
                git_dirty_hash: None,
                bundle: None,
                client_host: None,
                targets: "[]".into(),
                pinned: false,
                inputs: "[]".into(),
                error: None,
            })
            .await
            .unwrap();
        tables.tag("t", "job-x", v1).await.unwrap();
        tables
            .upsert_rows("t", vec![rows(&["b"], &[2])])
            .await
            .unwrap();
        let batches: Vec<RecordBatch> = sql
            .query("SELECT * FROM t", &Params::None, &Snapshot::default())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let names: Vec<String> = batches[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, vec!["_id", "x"]);
        let b: Vec<RecordBatch> = sql
            .query("SELECT _id, _pos FROM t WHERE _id NOT IN (SELECT _id FROM t FOR VERSION AS OF 'job-x')", &Params::None, &Snapshot::default())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(b.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        let p: Vec<RecordBatch> = sql
            .query(
                "SELECT count(*) AS n FROM t WHERE x > ?",
                &Params::Positional(vec![0.into()]),
                &Snapshot::default(),
            )
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(p[0].num_rows(), 1);
        let j: Vec<RecordBatch> = sql
            .query(
                "SELECT id FROM fg.jobs",
                &Params::None,
                &Snapshot::default(),
            )
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(j.iter().map(|b| b.num_rows()).sum::<usize>(), 1, "job-x");
    }
}
