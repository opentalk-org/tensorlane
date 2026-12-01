//! SQL over tables and system tables (DataFusion). A query is rewritten on tokens first: `t FOR
//! VERSION AS OF v` becomes the table reference `"t@v"`, and parameters become literals. Tables
//! resolve through the overlay provider, so SQL and `get` see the same recipe visibility; `fg.*`
//! resolves through the system provider. Only queries run; `functions` adds what DataFusion lacks.
//! Results stream batch by batch (`stream`); `query` collects them for callers that want all.
//! Clients read a blob column as its content hash (`blob_hashes`, applied by `serve`).

use crate::catalog::Catalog;
use crate::objstore::Store;
use crate::overlay::OverlayTable;
use crate::serve::Session;
use crate::sqltext::{gate, hide_system, read_only};
use crate::{Ctx, functions, system};
use arrow_array::RecordBatch;
use async_trait::async_trait;
use datafusion::catalog::{SchemaProvider, TableProvider};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::prelude::{DataFrame, SQLOptions, SessionConfig, SessionContext};
use fg_model::ids::{JobId, Key, TableId};
use fg_model::record::TableKind;
use fg_model::{Error, Result};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use lance::deps::datafusion;
use std::collections::HashMap;
use std::sync::Arc;

pub use crate::sqltext::{Params, canonical, rewrite};

/// User tables by name, as `name` or `name@version`.
#[derive(Debug)]
struct Tables {
    store: Store,
    catalog: Catalog,
    names: Vec<String>,
    /// This query's pending recipes (`Session::pending`).
    pending: Vec<(TableId, String, Key)>,
    /// Each table is opened once per statement: `*`'s hidden columns and the plan read one version.
    /// Unstored views are planned in here when the session starts.
    opened: Arc<std::sync::Mutex<HashMap<String, Arc<dyn TableProvider>>>>,
}

/// An unstored view's catalog `definition` (`store=False`): its SQL, its parameters (JSON) and the
/// tables it reads, which a drop checks.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct Unstored {
    pub sql: String,
    pub params: String,
    pub reads: std::collections::BTreeSet<String>,
}

/// The edit defining unstored view `name` over `sql` with `params` (JSON), once it plans.
pub async fn define_view(
    store: &Store,
    catalog: &Catalog,
    name: &str,
    sql: &str,
    params: &str,
) -> Result<(TableId, crate::reconcile::CatalogEdit)> {
    let (ctx, bound) = (context(store, catalog).await?, Params::from_json(params)?);
    let bad = |e: &dyn std::fmt::Display| Error::Invalid(format!("view {name}: {e}"));
    ctx.state().create_logical_plan(&rewrite(sql, &bound)?).await.map_err(|e| bad(&e))?;
    let reads = crate::classify::view_reads(sql, &bound, &ctx)?;
    let (sql, params) = (sql.to_owned(), params.to_owned());
    let definition = serde_json::to_string(&Unstored { sql, params, reads }).map_err(|e| bad(&e))?;
    catalog.viewed(name, definition).await
}

impl Tables {
    async fn open(&self, name: &str) -> Result<Option<OverlayTable>> {
        let (name, version) = name.split_once('@').map_or((name, None), |(n, v)| (n, Some(v)));
        let earlier = match version.map(str::parse::<u64>) {
            Some(Ok(n)) => self.catalog.table_at(name, n).await?,
            _ => None,
        };
        let Some(t) = earlier.or(self.catalog.table_id(name).await?) else {
            return Ok(None);
        };
        let version = match version {
            None => None,
            Some(v) => Some(self::version(&self.catalog, t, name, v).await?),
        };
        let pending: Vec<_> = self.pending.iter().filter(|p| p.0 == t).map(|p| (p.1.clone(), p.2)).collect();
        OverlayTable::open(&self.store, &self.catalog, t, version, &pending).await.map(Some)
    }
}

/// Version `v` (a number, a job's last, or what a call read) of table `t`, called `name` in errors.
pub async fn version(catalog: &Catalog, t: TableId, name: &str, v: &str) -> Result<u64> {
    let versions = catalog.versions(t).await?;
    let read = crate::versions::read_by_call(catalog, &versions, name, v).await?;
    let v = read.as_deref().unwrap_or(v);
    let found = named(&versions, v);
    // Versions number up from 1: a missing one up to the latest was collected; so was a
    // missing job's, once the job itself is gone (dropped).
    let latest = versions.last().map_or(0, |r| r.version);
    let gone = match (v.parse::<u64>(), v.parse::<JobId>()) {
        (Ok(n), _) => (1..=latest).contains(&n),
        (_, Ok(job)) => found.is_none() && catalog.job(job).await?.is_none(),
        _ => false,
    };
    found.map(|r| r.version).ok_or_else(|| match gone {
        true => Error::Gone(format!("version {v} of table {name} was collected")),
        false => Error::NotFound(format!("version {v} of table {name}")),
    })
}

/// The version `v` (a number, or a job's last) names among `versions`.
fn named<'a>(versions: &'a [fg_model::record::Version], v: &str) -> Option<&'a fg_model::record::Version> {
    match (v.parse::<u64>(), v.parse::<JobId>()) {
        (Ok(n), _) => versions.iter().find(|r| r.version == n),
        (_, Ok(job)) => versions.iter().rfind(|r| r.job == Some(job)),
        _ => None,
    }
}

/// The versions stored views read with `FOR VERSION AS OF`, which GC keeps. A view's SQL comes
/// from the graph of the job that wrote its latest version.
pub async fn view_pins(catalog: &Catalog) -> Result<Vec<(TableId, u64)>> {
    use fg_logic::ir::{GraphSpec, Name, Node};
    let mut pins = vec![];
    for view in catalog.tables().await?.into_iter().filter(|t| t.kind == TableKind::View) {
        let Some(job) = catalog.versions(view.id).await?.into_iter().rev().find_map(|v| v.job) else {
            continue;
        };
        let Some(ir) = catalog.job(job).await?.and_then(|j| j.ir) else { continue };
        for (name, node) in GraphSpec::decode(ir.as_bytes())?.nodes {
            let (Name::View(v), Node::View { sql, params }) = (name, node) else { continue };
            for (table, version) in
                crate::sqltext::pinned(&sql, &crate::sqltext::Params::from_json(&params)?)?
            {
                let Some(t) = catalog.table_id(&table).await?.filter(|_| v == view.name) else { continue };
                let versions = catalog.versions(t).await?;
                let read = crate::versions::read_by_call(catalog, &versions, &table, &version).await?;
                pins.extend(named(&versions, read.as_deref().unwrap_or(&version)).map(|r| (t, r.version)));
            }
        }
    }
    Ok(pins)
}

#[async_trait]
impl SchemaProvider for Tables {
    fn table_names(&self) -> Vec<String> {
        self.names.clone()
    }

    async fn table(&self, name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
        if let Some(t) = self.opened.lock().expect("not poisoned").get(name) {
            return Ok(Some(t.clone()));
        }
        if !self.table_exist(name) {
            return Ok(None);
        }
        let table = self.open(name).await.map_err(|e| DataFusionError::External(Box::new(e)))?;
        let table = table.map(|t| Arc::new(t) as Arc<dyn TableProvider>);
        self.opened.lock().expect("not poisoned").extend(table.clone().map(|t| (name.to_owned(), t)));
        Ok(table)
    }

    fn table_exist(&self, name: &str) -> bool {
        self.names.iter().any(|n| n == name.split('@').next().unwrap_or(name))
    }

    /// A view planned in this session (`classify::plan_views`) stands in for table `name`.
    fn register_table(
        &self,
        name: String,
        t: Arc<dyn TableProvider>,
    ) -> DfResult<Option<Arc<dyn TableProvider>>> {
        Ok(self.opened.lock().expect("not poisoned").insert(name, t))
    }
}

/// Table `name` as written (`Tin`, `t@3`); a system table `fg.<t>` in schema `fg`.
pub fn table_ref(name: &str) -> datafusion::common::TableReference {
    match name.split_once('.') {
        Some(("fg", t)) => datafusion::common::TableReference::partial("fg", t),
        _ => datafusion::common::TableReference::bare(name),
    }
}

/// A session over the store: user tables, `fg.*` and the extra functions.
pub async fn context(store: &Store, catalog: &Catalog) -> Result<SessionContext> {
    context_as(store, catalog, &Session::default()).await
}

/// `context` for `session`: `fg.projects` and `fg.nodes` show only what it may see.
pub(crate) async fn context_as(
    store: &Store,
    catalog: &Catalog,
    session: &Session,
) -> Result<SessionContext> {
    // Strings stay `Utf8`, as stored and as clients read them; names match as written, as
    // `p.table` and `p.get` name them (`Users` is not `users`).
    let config = SessionConfig::new()
        .set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false)
        .set_bool("datafusion.sql_parser.enable_ident_normalization", false)
        .with_information_schema(true);
    let mut ctx = SessionContext::new_with_config(config);
    let rows = catalog.tables().await?;
    let names = rows.iter().filter(|t| t.kind != TableKind::System).map(|t| t.name.clone()).collect();
    let (store_, catalog_, pending) = (store.clone(), catalog.clone(), session.pending.clone());
    let opened = Arc::<std::sync::Mutex<HashMap<_, _>>>::default();
    let tables = Tables { store: store_, catalog: catalog_, names, pending, opened: opened.clone() };
    let default = ctx.catalog("datafusion").expect("the default catalog exists");
    default.register_schema("public", Arc::new(tables)).ctx("sql")?;
    default
        .register_schema("fg", Arc::new(system::Fg::new(store.clone(), catalog.clone(), session.clone())))
        .ctx("sql")?;
    functions::register(&mut ctx)?;
    crate::classify::plan_views(&ctx, catalog, &rows).await?;
    Ok(ctx)
}

/// Runs a query to completion.
pub async fn query(store: &Store, catalog: &Catalog, q: &str) -> Result<Vec<RecordBatch>> {
    query_with(store, catalog, q, &Params::None).await
}

pub async fn query_with(
    store: &Store,
    catalog: &Catalog,
    q: &str,
    params: &Params,
) -> Result<Vec<RecordBatch>> {
    stream(store, catalog, q, params).await?.try_collect().await
}

/// Runs a query, yielding each batch as DataFusion produces it: nothing collects the result.
pub async fn stream(
    store: &Store,
    catalog: &Catalog,
    q: &str,
    params: &Params,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    stream_as(store, catalog, &Session::default(), q, params).await
}

/// `stream` in `session` (`context_as`).
pub(crate) async fn stream_as(
    store: &Store,
    catalog: &Catalog,
    session: &Session,
    q: &str,
    params: &Params,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let batches = plan(store, catalog, session, q, params).await?.execute_stream().await.ctx("sql")?;
    // A result with no rows still sends one empty batch, so the reader learns its schema.
    let empty = Some(RecordBatch::new_empty(batches.schema()));
    let batches = batches.map(|b| b.ctx("sql").map(Some)).chain(futures::stream::iter([Ok(None)]));
    let once = batches.scan(empty, |empty, b| {
        let out = match b {
            Ok(None) => empty.take().map(Ok),
            Ok(Some(b)) => {
                *empty = None;
                Some(Ok(b))
            }
            Err(e) => Some(Err(e)),
        };
        futures::future::ready(Some(out))
    });
    Ok(once.filter_map(futures::future::ready).boxed())
}

/// `batch` with each blob column (field tag `fg` = `blob`) as its content hash: `p.get(hash)` opens
/// it, and its pack location stays internal.
pub(crate) fn blob_hashes(batch: RecordBatch) -> Result<RecordBatch> {
    use arrow_array::{Array, cast::AsArray};
    let blob = |f: &arrow_schema::Field| {
        f.metadata().get("fg").is_some_and(|t| t == "blob")
            && matches!(f.data_type(), arrow_schema::DataType::Struct(_))
    };
    if !batch.schema().fields().iter().any(|f| blob(f)) {
        return Ok(batch);
    }
    let (mut fields, mut columns) = (vec![], vec![]);
    for (f, c) in batch.schema().fields().iter().zip(batch.columns()) {
        if !blob(f) {
            fields.push(f.clone());
            columns.push(c.clone());
            continue;
        }
        let s = c.as_struct();
        let hash =
            s.column_by_name("hash").ok_or_else(|| Error::Corrupt(format!("blob column {}", f.name())))?;
        let nulls = arrow_buffer::NullBuffer::union(s.nulls(), hash.nulls());
        let hash = arrow_array::make_array(hash.to_data().into_builder().nulls(nulls).build()?);
        fields.push(Arc::new(arrow_schema::Field::new(f.name(), hash.data_type().clone(), true)));
        columns.push(hash);
    }
    let schema = arrow_schema::Schema::new_with_metadata(fields, batch.schema().metadata().clone());
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}

/// The planned query; only queries plan.
pub(crate) async fn plan(
    store: &Store,
    catalog: &Catalog,
    session: &Session,
    q: &str,
    params: &Params,
) -> Result<DataFrame> {
    let ctx = context_as(store, catalog, session).await?;
    let only_queries =
        SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
    // A table that cannot open keeps its kind through DataFusion: a collected version stays `Gone`.
    let invalid = |e: DataFusionError| match e.find_root() {
        DataFusionError::External(inner) => match inner.downcast_ref::<Error>() {
            Some(Error::Gone(m)) => Error::Gone(m.clone()),
            Some(Error::NotFound(m)) => Error::NotFound(m.clone()),
            _ => Error::Invalid(e.to_string()),
        },
        _ => Error::Invalid(e.to_string()),
    };
    let state = ctx.state();
    let dialect = state.config().options().sql_parser.dialect;
    let mut statement = state.sql_to_statement(&rewrite(q, params)?, &dialect).map_err(invalid)?;
    if let Some(fleet) = &session.fleet {
        let named = state.resolve_table_references(&statement).map_err(invalid)?;
        attach(&ctx, catalog, session, fleet.as_ref(), &named).await?;
    }
    if let Some(s) = gate(&mut statement)? {
        hide_system(&ctx, s).await;
    }
    let plan = state.statement_to_plan(statement).await.map_err(invalid)?;
    only_queries.verify_plan(&plan).map_err(|e| read_only(&e))?;
    ctx.execute_logical_plan(plan).await.map_err(invalid)
}

/// Registers the other projects of the cluster that `named` reaches: `project.t` in this
/// project's organization, `org.project.t` in any; each project as a schema of its organization's
/// catalog (and of the default one for this organization). A session of one organization naming
/// another's project is refused.
async fn attach(
    ctx: &SessionContext,
    catalog: &Catalog,
    session: &Session,
    fleet: &dyn crate::serve::Fleet,
    named: &[datafusion::common::TableReference],
) -> Result<()> {
    use datafusion::catalog::{CatalogProvider, MemoryCatalogProvider};
    use datafusion::common::TableReference as R;
    let own = crate::serve::org(catalog).await?;
    for r in named {
        let (org, project) = match r {
            R::Partial { schema, .. } if !["public", "fg"].contains(&schema.as_ref()) => {
                (own.as_str(), schema)
            }
            R::Full { catalog, schema, .. } => (catalog.as_ref(), schema),
            _ => continue,
        };
        if session.org.as_deref().is_some_and(|o| o != org) {
            return Err(Error::Denied(format!("this token's organization may not read {org}.{project}")));
        }
        let Some((store, cat)) = fleet.project(org, project).await? else { continue };
        let names = cat.tables().await?.into_iter().filter(|t| t.kind != TableKind::System).map(|t| t.name);
        let tables = Tables {
            store,
            catalog: cat,
            names: names.collect(),
            pending: vec![],
            opened: Default::default(),
        };
        let tables: Arc<dyn SchemaProvider> = Arc::new(tables);
        let in_org = match ctx.catalog(org) {
            Some(c) => c,
            None => {
                let c: Arc<dyn CatalogProvider> = Arc::new(MemoryCatalogProvider::new());
                ctx.register_catalog(org, c.clone());
                c
            }
        };
        in_org.register_schema(project, tables.clone()).ctx("sql")?;
        if org == own {
            let default = ctx.catalog("datafusion").expect("the default catalog exists");
            default.register_schema(project, tables).ctx("sql")?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/sql.rs"]
mod tests;
