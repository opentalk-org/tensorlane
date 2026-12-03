//! Serve layer: authorized streaming SQL, `fg.tables` metadata, and pushdown `fg.versions`.

use crate::Ctx;
use crate::auth::{Access, Grant, authorize};
use crate::catalog::{Catalog, on};
use crate::objstore::Store;
use crate::sql::{self, Params};
use arrow_array::{
    ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray, new_null_array,
};
use arrow_schema::{DataType, SchemaRef, SortOptions};
use fg_model::Result;
use fg_model::fleet::Project;
use fg_model::ids::{JobId, Key, TableId};
use fg_model::record::{Query, TableKind};
use fg_model::rpc::TokenKind;
use futures::{StreamExt, future::BoxFuture, stream::BoxStream};
use lance::deps::datafusion::catalog::{Session as DfSession, TableProvider};
use lance::deps::datafusion::common::{ScalarValue, tree_node::TreeNodeRecursion};
use lance::deps::datafusion::error::{DataFusionError, Result as DfResult};
use lance::deps::datafusion::execution::{SendableRecordBatchStream, TaskContext};
use lance::deps::datafusion::logical_expr::{
    BinaryExpr, Expr, Operator, TableProviderFilterPushDown, TableType,
};
use lance::deps::datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, PhysicalExpr, PhysicalSortExpr, expressions::Column,
};
use lance::deps::datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties, SortOrderPushdownResult,
    execution_plan::Boundedness, execution_plan::EmissionType, stream::RecordBatchStreamAdapter,
};
use serde::Serialize;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;

pub const LOCAL_ORG: &str = "local";

pub async fn org(cat: &Catalog) -> Result<String> {
    let q = Query { order: Some("id".into()), limit: Some(1), ..Default::default() };
    Ok(cat.rows::<Project>(q).await?.pop().map_or_else(|| LOCAL_ORG.to_owned(), |p| p.org))
}

#[derive(Clone, Debug, Serialize)]
pub struct NodeLease {
    #[serde(skip)]
    pub node: String,
    pub org: String,
    pub project: String,
    pub job: JobId,
    pub generation: u64,
    pub sets: Vec<LeaseSet>,
}

#[derive(Clone, Debug, Serialize)]
pub struct LeaseSet {
    pub set: String,
    pub lo: u32,
    pub hi: u32,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Session {
    pub(crate) org: Option<String>,
    pub(crate) leases: Vec<NodeLease>,
    pub(crate) pending: Pending,
    pub(crate) fleet: Option<Arc<dyn Fleet>>,
}

#[derive(Clone, Debug, Default)]
pub struct Pending {
    pub columns: Vec<(TableId, String, Key)>,
    pub views: Vec<(String, String, String)>,
}

pub trait Fleet: Send + Sync + std::fmt::Debug {
    fn catalog(&self) -> &Catalog;
    fn project<'a>(&'a self, org: &'a str, name: &'a str) -> BoxFuture<'a, Result<Option<(Store, Catalog)>>>;
    fn remove<'a>(&'a self, org: &'a str, name: &'a str) -> BoxFuture<'a, Result<()>>;
    fn join(&self) -> BoxFuture<'_, Result<String>>;
    fn forget<'a>(&'a self, cert: &'a str) -> BoxFuture<'a, Result<()>>;
    fn update<'a>(&'a self, version: &'a str) -> BoxFuture<'a, Result<String>>;
}

pub async fn serve_sql(
    at: (&Store, &Catalog),
    grant: &Grant,
    q: &str,
    p: &Params,
    leases: &[NodeLease],
    pending: &Pending,
    fleet: Option<&Arc<dyn Fleet>>,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let s = serve_raw(at, grant, q, p, leases, pending, fleet).await?;
    Ok(s.map(|b| b.and_then(sql::blob_hashes)).boxed())
}

pub async fn serve_raw(
    (store, cat): (&Store, &Catalog),
    grant: &Grant,
    q: &str,
    p: &Params,
    leases: &[NodeLease],
    pending: &Pending,
    fleet: Option<&Arc<dyn Fleet>>,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    authorize(grant, &Access::Sql { org: &org(cat).await?, shared: &[] })?;
    let org = grant.org.clone().filter(|_| grant.kind != TokenKind::Owner);
    let session = Session { org, leases: leases.to_vec(), pending: pending.clone(), fleet: fleet.cloned() };
    sql::stream_as(store, cat, &session, q, p).await
}

#[cfg(test)]
#[path = "tests/serve.rs"]
mod tests;

/// Visible data columns `{name, type}` and live rows of every live table at its head (`fg.tables`).
pub(crate) async fn all_data_columns(
    store: &Store,
    c: &Catalog,
) -> Result<HashMap<String, (Vec<Value>, Option<u64>)>> {
    let sql = "SELECT t.name, h.table_id, h.lance FROM tables t JOIN heads h ON h.table_id = t.id
        WHERE t.dropped IS NULL AND t.kind <> 'system' AND substr(t.name, 1, 1) <> '_' AND h.lance > 0";
    let heads: Vec<(String, TableId, i64)> =
        on!(c, p => sqlx::query_as(sql).fetch_all(p).await).ctx("fg.tables")?;
    let list: Vec<(TableId, u64)> = heads.iter().map(|&(_, t, l)| (t, l as u64)).collect();
    let manifests = crate::lancefile::read_manifests(store, &list).await?;
    let mut out = HashMap::with_capacity(heads.len());
    for ((name, _, _), m) in heads.into_iter().zip(manifests) {
        let rows = m.fragments.iter().map(|f| f.num_rows().map(|n| n as u64)).sum::<Option<u64>>();
        let typed = m.schema.fields.iter().filter(|f| !f.name.starts_with('_')).map(|f| {
            let dt = f.data_type();
            let ty = match &dt {
                DataType::Int64 => Value::String("Int64".into()),
                DataType::Utf8 => Value::String("Utf8".into()),
                DataType::Float64 => Value::String("Float64".into()),
                DataType::Boolean => Value::String("Boolean".into()),
                DataType::Binary => Value::String("Binary".into()),
                _ => match serde_json::to_value(&dt) {
                    Ok(v @ Value::String(_)) => v,
                    _ => Value::String(dt.to_string()),
                },
            };
            serde_json::json!({ "name": f.name, "type": ty })
        });
        out.insert(name, (typed.collect(), rows));
    }
    Ok(out)
}

const VER_ROWS: &str = "CASE WHEN v.rows > 0 THEN v.rows ELSE coalesce((SELECT CAST(max(n) AS BIGINT) FROM \
    (SELECT sum(f.rows) AS n FROM files f WHERE f.table_id = v.table_id AND f.version = v.version \
     AND f.column_name IS NOT NULL GROUP BY f.column_name) c), 0) END";

/// Pushes `WHERE table_name = ...`, `ORDER BY version [DESC|ASC]` and `LIMIT` of `fg.versions` to SQL.
#[derive(Debug)]
pub(crate) struct VersionsTable {
    catalog: Catalog,
    schema: SchemaRef,
}

impl VersionsTable {
    pub(crate) fn new(catalog: Catalog) -> VersionsTable {
        let cols = "table_name utf8, version i64, job utf8?, committed ts?, rows i64";
        VersionsTable { catalog, schema: Arc::new(crate::system::schema(cols)) }
    }
}

pub(crate) async fn versions_batch(
    catalog: &Catalog,
    schema: SchemaRef,
    table: Option<&str>,
    desc: bool,
    limit: Option<usize>,
) -> Result<RecordBatch> {
    type Row = (String, i64, Option<String>, Option<i64>, i64);
    let dir = if desc { "DESC" } else { "ASC" };
    let r: Vec<Row> = if let Some(name) = table {
        let Some(tid) = catalog.table_id(name).await? else { return Ok(RecordBatch::new_empty(schema)) };
        if catalog.table_row(tid).await?.kind == TableKind::System {
            return Ok(RecordBatch::new_empty(schema));
        }
        let lim = if limit.is_some() { "LIMIT $2" } else { "" };
        let sql = format!(
            "SELECT v.version, v.job, v.committed, {VER_ROWS} FROM versions v \
             WHERE v.table_id = $1 AND v.kind <> 'system' ORDER BY v.version {dir} {lim}"
        );
        type One = (i64, Option<String>, Option<i64>, i64);
        let rows: Vec<One> = on!(catalog, p => {
            let mut q = sqlx::query_as::<_, One>(sqlx::AssertSqlSafe(&*sql)).bind(tid);
            if let Some(l) = limit { q = q.bind(l as i64); }
            q.fetch_all(p).await
        })
        .ctx("fg.versions")?;
        rows.into_iter().map(|(v, j, c, n)| (name.to_owned(), v, j, c, n)).collect()
    } else {
        let lim = if limit.is_some() { "LIMIT $1" } else { "" };
        let sql = format!(
            "SELECT t.name, v.version, v.job, v.committed, {VER_ROWS} FROM versions v \
             JOIN tables t ON t.id = v.table_id WHERE t.kind <> 'system' AND v.kind <> 'system' \
             ORDER BY t.name, v.version {dir} {lim}"
        );
        on!(catalog, p => {
            let mut q = sqlx::query_as::<_, Row>(sqlx::AssertSqlSafe(&*sql));
            if let Some(l) = limit { q = q.bind(l as i64); }
            q.fetch_all(p).await
        })
        .ctx("fg.versions")?
    };
    let (n, ts) = (r.len(), TimestampMicrosecondArray::from_iter(r.iter().map(|x| x.3)));
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(r.iter().map(|x| &x.0))),
        Arc::new(Int64Array::from_iter_values(r.iter().map(|x| x.1))),
        Arc::new(StringArray::from_iter(r.iter().map(|x| x.2.as_deref()))),
        Arc::new(ts.with_timezone("UTC")),
        Arc::new(Int64Array::from_iter_values(r.iter().map(|x| x.4))),
        new_null_array(&DataType::Utf8, n),
        new_null_array(&fg_model::ids::pos_type(), n),
    ];
    Ok(RecordBatch::try_new(schema, cols)?)
}

fn table_eq(expr: &Expr) -> Option<String> {
    let Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) = expr else { return None };
    match (left.as_ref(), right.as_ref()) {
        (Expr::Column(c), Expr::Literal(ScalarValue::Utf8(Some(s)), _))
        | (Expr::Literal(ScalarValue::Utf8(Some(s)), _), Expr::Column(c))
            if c.name == "table_name" =>
        {
            Some(s.clone())
        }
        _ => None,
    }
}

#[async_trait::async_trait]
impl TableProvider for VersionsTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DfResult<Vec<TableProviderFilterPushDown>> {
        let mut seen = false;
        let map = |f: &&Expr| match table_eq(f) {
            Some(_) if !std::mem::replace(&mut seen, true) => TableProviderFilterPushDown::Exact,
            _ => TableProviderFilterPushDown::Unsupported,
        };
        Ok(filters.iter().map(map).collect())
    }
    async fn scan(
        &self,
        _: &dyn DfSession,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let proj = projection.cloned().unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let (schema, table) = (Arc::new(self.schema.project(&proj)?), filters.iter().find_map(table_eq));
        let exec =
            VersionsExec::new(self.catalog.clone(), self.schema.clone(), schema, proj, table, false, limit);
        Ok(Arc::new(exec))
    }
}

#[derive(Debug, Clone)]
struct VersionsExec {
    catalog: Catalog,
    full: SchemaRef,
    schema: SchemaRef,
    proj: Vec<usize>,
    table: Option<String>,
    desc: bool,
    fetch: Option<usize>,
    props: Arc<PlanProperties>,
}

impl VersionsExec {
    fn new(
        catalog: Catalog,
        full: SchemaRef,
        schema: SchemaRef,
        proj: Vec<usize>,
        table: Option<String>,
        desc: bool,
        fetch: Option<usize>,
    ) -> VersionsExec {
        let mut eq = EquivalenceProperties::new(schema.clone());
        if table.is_some()
            && let Ok(i) = schema.index_of("version")
        {
            let opts = SortOptions { descending: desc, nulls_first: false };
            eq.add_orderings(LexOrdering::new([PhysicalSortExpr::new(
                Arc::new(Column::new("version", i)),
                opts,
            )]));
        }
        let props = Arc::new(PlanProperties::new(
            eq,
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        VersionsExec { catalog, full, schema, proj, table, desc, fetch, props }
    }
}

impl DisplayAs for VersionsExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "VersionsExec(table={:?}, desc={}, fetch={:?})", self.table, self.desc, self.fetch)
    }
}

impl ExecutionPlan for VersionsExec {
    fn name(&self) -> &str {
        "VersionsExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn fetch(&self) -> Option<usize> {
        self.fetch
    }
    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        Some(Arc::new(VersionsExec { fetch: limit, ..self.clone() }))
    }
    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> DfResult<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        if self.table.is_some()
            && self.fetch.is_none()
            && order.len() == 1
            && order[0].expr.downcast_ref::<Column>().is_some_and(|c| c.name() == "version")
        {
            let (cat, full, sc, proj, tbl) = (
                self.catalog.clone(),
                self.full.clone(),
                self.schema.clone(),
                self.proj.clone(),
                self.table.clone(),
            );
            let next = VersionsExec::new(cat, full, sc, proj, tbl, order[0].options.descending, None);
            return Ok(SortOrderPushdownResult::Exact { inner: Arc::new(next) });
        }
        Ok(SortOrderPushdownResult::Unsupported)
    }
    fn execute(&self, _: usize, _: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
        let (cat, full, proj, table, desc, fetch) = (
            self.catalog.clone(),
            self.full.clone(),
            self.proj.clone(),
            self.table.clone(),
            self.desc,
            self.fetch,
        );
        let fut = async move {
            let b = versions_batch(&cat, full, table.as_deref(), desc, fetch)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            Ok(b.project(&proj)?)
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), futures::stream::once(fut))))
    }
}
