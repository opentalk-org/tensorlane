//! Read-only SQL over user and `fg.*` tables via DataFusion, with overlay reads and blob hash projection.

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
use fg_model::ids::{Key, TableId};
use fg_model::record::TableKind;
use fg_model::{Error, Result};
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use lance::deps::datafusion;
use std::collections::HashMap;
use std::sync::{Arc, atomic::AtomicBool, atomic::Ordering::Relaxed};

pub use crate::sqltext::{Params, canonical, rewrite};

#[derive(Debug)]
struct Tables {
    store: Store,
    catalog: Catalog,
    names: Vec<String>,
    pending: Vec<(TableId, String, Key)>,
    opened: Arc<std::sync::Mutex<HashMap<String, Arc<dyn TableProvider>>>>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct Unstored {
    pub sql: String,
    pub params: String,
    pub reads: std::collections::BTreeSet<String>,
}

pub async fn define_view(
    store: &Store,
    catalog: &Catalog,
    name: &str,
    sql: &str,
    params: &str,
) -> Result<(TableId, crate::reconcile::CatalogEdit)> {
    define_view_as(store, catalog, &crate::serve::Pending::default(), name, sql, params).await
}

pub async fn define_view_as(
    store: &Store,
    catalog: &Catalog,
    pending: &crate::serve::Pending,
    name: &str,
    sql: &str,
    params: &str,
) -> Result<(TableId, crate::reconcile::CatalogEdit)> {
    let session = Session { pending: pending.clone(), ..Default::default() };
    let (ctx, bound) = (context_as(store, catalog, &session).await?, Params::from_json(params)?);
    let bad = |e: &dyn std::fmt::Display| Error::Invalid(format!("view {name}: {e}"));
    let failed =
        crate::classify::stand_in(&ctx, Some(catalog), vec![(name, sql, params, true)], None).await?;
    if let Some((_, _, e)) = failed.into_iter().next() {
        return Err(bad(&e));
    }
    let reads = crate::classify::view_reads(sql, &bound, &ctx)?;
    let def = serde_json::to_string(&Unstored { sql: sql.into(), params: params.into(), reads })
        .map_err(|e| bad(&e))?;
    catalog.viewed(name, def).await
}

impl Tables {
    async fn open(&self, name: &str) -> Result<Option<OverlayTable>> {
        let (name, version) = name.split_once('@').map_or((name, None), |(n, v)| (n, Some(v)));
        let earlier = match version.map(str::parse::<u64>) {
            Some(Ok(n)) => self.catalog.table_at(name, n).await?,
            _ => None,
        };
        let Some(t) = earlier.or(self.catalog.table_id(name).await?) else { return Ok(None) };
        let version = match version {
            None => None,
            Some(v) => Some(self::version(&self.catalog, t, name, v).await?),
        };
        let pending: Vec<_> = self.pending.iter().filter(|p| p.0 == t).map(|p| (p.1.clone(), p.2)).collect();
        OverlayTable::open(&self.store, &self.catalog, t, version, &pending).await.map(Some)
    }
}

pub async fn version(catalog: &Catalog, t: TableId, name: &str, v: &str) -> Result<u64> {
    crate::versions::named(catalog, t, name, v).await?.map_err(|gone| match gone {
        true => Error::Gone(format!("version {v} of table {name} was collected")),
        false => Error::NotFound(format!("version {v} of table {name}")),
    })
}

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
            for (table, version) in crate::sqltext::pinned(&sql, &Params::from_json(&params)?)? {
                let Some(t) = catalog.table_id(&table).await?.filter(|_| v == view.name) else { continue };
                pins.extend(crate::versions::named(catalog, t, &table, &version).await?.ok().map(|n| (t, n)));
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
        self.opened.lock().expect("not poisoned").contains_key(name)
            || self.names.iter().any(|n| n == name.split('@').next().unwrap_or(name))
    }
    fn register_table(
        &self,
        name: String,
        t: Arc<dyn TableProvider>,
    ) -> DfResult<Option<Arc<dyn TableProvider>>> {
        Ok(self.opened.lock().expect("not poisoned").insert(name, t))
    }
}

pub fn table_ref(name: &str) -> datafusion::common::TableReference {
    match name.split_once('.') {
        Some(("fg", t)) => datafusion::common::TableReference::partial("fg", t),
        _ => datafusion::common::TableReference::bare(name),
    }
}

pub async fn context(store: &Store, catalog: &Catalog) -> Result<SessionContext> {
    context_as(store, catalog, &Session::default()).await
}

pub async fn table_schema(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    version: u64,
) -> Result<arrow_schema::SchemaRef> {
    Ok(OverlayTable::open(store, catalog, t, Some(version), &[]).await?.schema())
}

pub(crate) async fn context_as(
    store: &Store,
    catalog: &Catalog,
    session: &Session,
) -> Result<SessionContext> {
    let config = SessionConfig::new()
        .set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false)
        .set_bool("datafusion.sql_parser.enable_ident_normalization", false)
        .with_information_schema(true);
    let mut ctx = SessionContext::new_with_config(config);
    let rows = catalog.tables().await?;
    let unstored = |t: &fg_model::record::Table| {
        t.kind == TableKind::View
            && t.definition.as_deref().is_some_and(|d| serde_json::from_str::<Unstored>(d).is_ok())
    };
    let names: Vec<String> =
        rows.iter().filter(|t| t.kind != TableKind::System && !unstored(t)).map(|t| t.name.clone()).collect();
    let tables: Arc<dyn SchemaProvider> = Arc::new(Tables {
        store: store.clone(),
        catalog: catalog.clone(),
        names: names.clone(),
        pending: session.pending.columns.clone(),
        opened: Default::default(),
    });
    let default = ctx.catalog("datafusion").expect("the default catalog exists");
    default.register_schema("public", tables.clone()).ctx("sql")?;
    let all_names: Vec<String> =
        rows.iter().filter(|t| t.kind != TableKind::System).map(|t| t.name.clone()).collect();
    functions::register_dotted_catalogs(&ctx, &tables, &all_names);
    let fg = Arc::new(system::Fg::new(store.clone(), catalog.clone(), session.clone()));
    default.register_schema("fg", fg).ctx("sql")?;
    functions::register(&mut ctx)?;
    crate::classify::plan_views(&ctx, catalog, &rows).await?;
    let views = session.pending.views.iter().map(|(n, s, p)| (n.as_str(), s.as_str(), p.as_str(), true));
    crate::classify::stand_in(&ctx, Some(catalog), views.collect(), None).await?;
    Ok(ctx)
}

pub async fn query(store: &Store, catalog: &Catalog, q: &str) -> Result<Vec<RecordBatch>> {
    query_with(store, catalog, q, &Params::None).await
}

pub async fn query_with(
    store: &Store,
    catalog: &Catalog,
    q: &str,
    params: &Params,
) -> Result<Vec<RecordBatch>> {
    stream_as(store, catalog, &Session::default(), q, params).await?.try_collect().await
}

pub(crate) async fn stream_as(
    store: &Store,
    catalog: &Catalog,
    session: &Session,
    q: &str,
    params: &Params,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let batches = plan(store, catalog, session, q, params).await?.execute_stream().await.ctx("sql")?;
    let (empty, sent) = (RecordBatch::new_empty(batches.schema()), Arc::new(AtomicBool::new(false)));
    let seen = sent.clone();
    let rows = batches.inspect(move |_| seen.store(true, Relaxed)).map(|b| b.ctx("sql"));
    let last = futures::stream::once(async move { (!sent.load(Relaxed)).then_some(Ok(empty)) });
    Ok(rows.chain(last.filter_map(futures::future::ready)).boxed())
}

pub(crate) fn blob_hashes(batch: RecordBatch) -> Result<RecordBatch> {
    if !batch.schema().fields().iter().any(|f| has_blob(f)) {
        return Ok(batch);
    }
    let (mut fields, mut columns) = (vec![], vec![]);
    for (f, c) in batch.schema().fields().iter().zip(batch.columns()) {
        let (nf, nc) = rewrite_blobs(f, c)?;
        fields.push(nf);
        columns.push(nc);
    }
    let schema = arrow_schema::Schema::new_with_metadata(fields, batch.schema().metadata().clone());
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}

fn is_blob_field(f: &arrow_schema::Field) -> bool {
    f.metadata().get("fg").is_some_and(|t| t == "blob")
        && matches!(f.data_type(), arrow_schema::DataType::Struct(_))
}

fn has_blob(f: &arrow_schema::Field) -> bool {
    is_blob_field(f)
        || match f.data_type() {
            arrow_schema::DataType::Struct(fs) => fs.iter().any(|c| has_blob(c)),
            arrow_schema::DataType::List(c) | arrow_schema::DataType::LargeList(c) => has_blob(c),
            _ => false,
        }
}

fn rewrite_blobs(
    f: &arrow_schema::FieldRef,
    c: &arrow_array::ArrayRef,
) -> Result<(arrow_schema::FieldRef, arrow_array::ArrayRef)> {
    use arrow_array::{Array, cast::AsArray};
    if !has_blob(f) {
        return Ok((f.clone(), c.clone()));
    }
    if is_blob_field(f) {
        let s = c.as_struct();
        let hash =
            s.column_by_name("hash").ok_or_else(|| Error::Corrupt(format!("blob column {}", f.name())))?;
        let nulls = arrow_buffer::NullBuffer::union(s.nulls(), hash.nulls());
        let hash = arrow_array::make_array(hash.to_data().into_builder().nulls(nulls).build()?);
        return Ok((Arc::new(arrow_schema::Field::new(f.name(), hash.data_type().clone(), true)), hash));
    }
    match f.data_type() {
        arrow_schema::DataType::Struct(fs) => {
            let s = c.as_struct();
            let (mut nf, mut nc) = (Vec::with_capacity(fs.len()), Vec::with_capacity(fs.len()));
            for (cf, cc) in fs.iter().zip(s.columns()) {
                let (rf, rc) = rewrite_blobs(cf, cc)?;
                nf.push(rf);
                nc.push(rc);
            }
            let fields = arrow_schema::Fields::from(nf);
            let out = arrow_array::StructArray::try_new(fields.clone(), nc, s.nulls().cloned())?;
            let rf = f.as_ref().clone().with_data_type(arrow_schema::DataType::Struct(fields));
            Ok((Arc::new(rf), Arc::new(out)))
        }
        arrow_schema::DataType::List(item) => {
            let l = c.as_list::<i32>();
            let (ri, rv) = rewrite_blobs(item, l.values())?;
            let out =
                arrow_array::ListArray::try_new(ri.clone(), l.offsets().clone(), rv, l.nulls().cloned())?;
            let rf = f.as_ref().clone().with_data_type(arrow_schema::DataType::List(ri));
            Ok((Arc::new(rf), Arc::new(out)))
        }
        arrow_schema::DataType::LargeList(item) => {
            let l = c.as_list::<i64>();
            let (ri, rv) = rewrite_blobs(item, l.values())?;
            let out = arrow_array::LargeListArray::try_new(
                ri.clone(),
                l.offsets().clone(),
                rv,
                l.nulls().cloned(),
            )?;
            let rf = f.as_ref().clone().with_data_type(arrow_schema::DataType::LargeList(ri));
            Ok((Arc::new(rf), Arc::new(out)))
        }
        _ => Ok((f.clone(), c.clone())),
    }
}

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

async fn attach(
    ctx: &SessionContext,
    catalog: &Catalog,
    session: &Session,
    fleet: &dyn crate::serve::Fleet,
    named: &[datafusion::common::TableReference],
) -> Result<()> {
    use datafusion::catalog::MemoryCatalogProvider;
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
        let names =
            cat.tables().await?.into_iter().filter(|t| t.kind != TableKind::System).map(|t| t.name).collect();
        let tables: Arc<dyn SchemaProvider> =
            Arc::new(Tables { store, catalog: cat, names, pending: vec![], opened: Default::default() });
        if ctx.catalog(org).is_none() {
            ctx.register_catalog(org, Arc::new(MemoryCatalogProvider::new()));
        }
        ctx.catalog(org).expect("registered").register_schema(project, tables.clone()).ctx("sql")?;
        if org == own {
            ctx.catalog("datafusion")
                .expect("the default catalog exists")
                .register_schema(project, tables)
                .ctx("sql")?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/sql.rs"]
mod tests;
