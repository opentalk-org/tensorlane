//! The serve layer: SQL under a grant, as a stream. A request is authorized before any data is
//! read, so a refused peer gets only the error; results go out batch by batch.

use crate::auth::{Access, Grant, authorize};
use crate::catalog::Catalog;
use crate::objstore::Store;
use crate::sql::{self, Params};
use arrow_array::RecordBatch;
use fg_model::Result;
use fg_model::fleet::Project;
use fg_model::ids::{JobId, Key, TableId};
use fg_model::record::Query;
use fg_model::rpc::TokenKind;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use serde::Serialize;
use serde_json::Value;
use std::sync::Arc;

/// The organization of a store without a `projects` row (local mode).
pub const LOCAL_ORG: &str = "local";

/// The organization owning the catalog's project.
pub async fn org(cat: &Catalog) -> Result<String> {
    let q = Query { order: Some("id".into()), limit: Some(1), ..Default::default() };
    let project = cat.rows::<Project>(q).await?.pop();
    Ok(project.map_or_else(|| LOCAL_ORG.to_owned(), |p| p.org))
}

/// One lease a node holds, as `fg.nodes.leases` lists it; never stored.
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

/// What a SQL session sees: `org` scopes fleet tables (`None`: all), `leases` fill `fg.nodes.leases`,
/// `pending` is this query's, `fleet` the cluster's other projects.
#[derive(Clone, Debug, Default)]
pub(crate) struct Session {
    pub(crate) org: Option<String>,
    pub(crate) leases: Vec<NodeLease>,
    pub(crate) pending: Pending,
    pub(crate) fleet: Option<Arc<dyn Fleet>>,
}

/// A handle's unsubmitted definitions: `columns` read as current recipes, `views` planned if they can.
#[derive(Clone, Debug, Default)]
pub struct Pending {
    pub columns: Vec<(TableId, String, Key)>,
    pub views: Vec<(String, String, String)>,
}

/// The projects of a cluster, for SQL naming another (`project.t`) and for `fg.projects`.
pub trait Fleet: Send + Sync + std::fmt::Debug {
    /// The cluster's catalog, whose `projects` rows list every project.
    fn catalog(&self) -> &Catalog;
    /// The store and catalog of `org`'s project `name`, opened on first use; `None` when missing.
    fn project<'a>(&'a self, org: &'a str, name: &'a str) -> BoxFuture<'a, Result<Option<(Store, Catalog)>>>;
    /// Removes project `name` of `org`: its row, its coordinator and every object of its store.
    fn remove<'a>(&'a self, org: &'a str, name: &'a str) -> BoxFuture<'a, Result<()>>;
    /// A join URI a new node joins the cluster with (`fg cluster token`).
    fn join(&self) -> BoxFuture<'_, Result<String>>;
    /// Stops admitting the node whose certificate's common name is `cert` (`fg cluster rm`).
    fn forget<'a>(&'a self, cert: &'a str) -> BoxFuture<'a, Result<()>>;
    /// `fg update VERSION`: installs it, then the cluster restarts on it.
    fn update<'a>(&'a self, version: &'a str) -> BoxFuture<'a, Result<String>>;
}

/// Runs `q` for `grant`, streaming its batches; `leases` are the coordinator's live ones. Nothing is
/// written to the catalog.
pub async fn serve_sql(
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
    let (leases, pending, fleet) = (leases.to_vec(), pending.clone(), fleet.cloned());
    let session = Session { org, leases, pending, fleet };
    Ok(sql::stream_as(store, cat, &session, q, p).await?.map(|b| b.and_then(sql::blob_hashes)).boxed())
}

#[cfg(test)]
#[path = "tests/serve.rs"]
mod tests;

/// The visible data columns `{name, type}` of table `of` at its head (`fg.tables.columns`) and its
/// live rows (`fg.tables.rows`).
pub(crate) async fn data_columns(store: &Store, c: &Catalog, of: &str) -> Result<(Vec<Value>, Option<u64>)> {
    let Some(t) = c.table_id(of).await? else { return Ok((vec![], None)) };
    let Some(head) = c.head_row(t).await?.filter(|h| h.lance > 0) else { return Ok((vec![], None)) };
    let manifest = store.manifest(t, head.lance).await?;
    let rows = manifest.fragments.iter().map(|f| f.num_rows().map(|n| n as u64)).sum::<Option<u64>>();
    let schema = arrow_schema::Schema::from(&manifest.schema);
    let visible = schema.fields().iter().filter(|f| !f.name().starts_with('_'));
    let typed = visible.map(|f| match serde_json::to_value(f.data_type()) {
        Ok(Value::String(ty)) => serde_json::json!({ "name": f.name(), "type": ty }),
        _ => serde_json::json!({ "name": f.name(), "type": f.data_type().to_string() }),
    });
    Ok((typed.collect(), rows))
}

use arrow_array::{ArrayRef, Int64Array, StringArray, TimestampMicrosecondArray, new_null_array};
use arrow_schema::{DataType, SchemaRef, SortOptions};
use lance::deps::datafusion::catalog::{Session as DfSession, TableProvider};
use lance::deps::datafusion::common::{ScalarValue, tree_node::TreeNodeRecursion};
use lance::deps::datafusion::error::{DataFusionError, Result as DfResult};
use lance::deps::datafusion::execution::{SendableRecordBatchStream, TaskContext};
use lance::deps::datafusion::logical_expr::{
    BinaryExpr, Expr, Operator, TableProviderFilterPushDown, TableType,
};
use lance::deps::datafusion::physical_expr::expressions::Column;
use lance::deps::datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, PhysicalExpr, PhysicalSortExpr,
};
use lance::deps::datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use lance::deps::datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use lance::deps::datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties, SortOrderPushdownResult,
};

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
    use crate::Ctx;
    type Row = (String, i64, Option<String>, Option<i64>, i64);
    let dir = if desc { "DESC" } else { "ASC" };
    let (filter, ord) = match table {
        Some(_) => ("AND t.name = $1", format!("v.version {dir}")),
        None => ("", format!("t.name, v.version {dir}")),
    };
    let lim = match (limit, table) {
        (Some(_), Some(_)) => "LIMIT $2",
        (Some(_), None) => "LIMIT $1",
        (None, _) => "",
    };
    let sql = format!(
        "SELECT t.name, v.version, v.job, v.committed, CASE WHEN v.rows > 0 THEN v.rows ELSE coalesce((SELECT \
         CAST(max(n) AS BIGINT) FROM (SELECT sum(f.rows) AS n FROM files f WHERE f.table_id = v.table_id \
         AND f.version = v.version AND f.column_name IS NOT NULL GROUP BY f.column_name) c), 0) END \
         FROM versions v JOIN tables t ON t.id = v.table_id \
         WHERE t.kind <> 'system' AND v.kind <> 'system' {filter} ORDER BY {ord} {lim}"
    );
    let r: Vec<Row> = crate::catalog::on!(catalog, p => {
        let mut q = sqlx::query_as::<_, Row>(sqlx::AssertSqlSafe(&*sql));
        if let Some(t) = table { q = q.bind(t); }
        if let Some(l) = limit { q = q.bind(l as i64); }
        q.fetch_all(p).await
    })
    .ctx("fg.versions")?;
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
        Ok(filters
            .iter()
            .map(|f| match table_eq(f) {
                Some(_) if !std::mem::replace(&mut seen, true) => TableProviderFilterPushDown::Exact,
                _ => TableProviderFilterPushDown::Unsupported,
            })
            .collect())
    }
    async fn scan(
        &self,
        _: &dyn DfSession,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let proj = projection.cloned().unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let schema = Arc::new(self.schema.project(&proj)?);
        let table = filters.iter().find_map(table_eq);
        Ok(Arc::new(VersionsExec::new(
            self.catalog.clone(),
            self.schema.clone(),
            schema,
            proj,
            table,
            false,
            limit,
        )))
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
            let next = VersionsExec::new(
                self.catalog.clone(),
                self.full.clone(),
                self.schema.clone(),
                self.proj.clone(),
                self.table.clone(),
                order[0].options.descending,
                None,
            );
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
