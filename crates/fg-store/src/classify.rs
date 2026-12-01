//! View classification, over DataFusion's logical plan before optimization. A view is
//! **row-local** when each output row comes from one row of a driving input: projections,
//! filters, `UNION ALL` arms (one driving input per arm), unnests, `ORDER BY` without a limit
//! (applied at read), and inner or left equi-joins whose right side is a plain lookup (a parent or
//! `_id` join, or a fixed table). Everything that needs its inputs complete is **set-based**:
//! aggregates, `DISTINCT` and `UNION`, windows, limits, other joins and subqueries; `groups` names
//! the grouping columns its Z-set state is kept by. A plan without a table, or that is no query,
//! is refused. Whether a lookup side is fixed is the planner's call, from `lookups`.
//!
//! The view key hashes the SQL tokens without whitespace or comments, and the canonical params.

use crate::catalog::Catalog;
use arrow_schema::{Field, Schema};
use fg_model::record::{Table, TableKind};
use fg_model::{Error, Result};
use lance::deps::datafusion::catalog::{Session, TableProvider};
use lance::deps::datafusion::common::tree_node::TreeNode;
use lance::deps::datafusion::common::{DataFusionError, ScalarValue, TableReference};
use lance::deps::datafusion::datasource::{MemTable, TableType, ViewTable, provider_as_source};
use lance::deps::datafusion::logical_expr::{
    Distinct, Expr, JoinType, LogicalPlan, LogicalPlanBuilder, Projection, ident, lit,
};
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::BTreeSet;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ViewClass {
    /// `driving` has one table per `UNION ALL` arm; `lookups` are the right sides of joins.
    RowLocal {
        driving: Vec<String>,
        lookups: Vec<String>,
    },
    SetBased {
        groups: Vec<String>,
    },
    Refused(String),
}

fn set(groups: Vec<String>) -> ViewClass {
    ViewClass::SetBased { groups }
}

/// The table a lookup side scans: a scan under projections, filters and aliases only.
fn lookup(plan: &LogicalPlan) -> Option<String> {
    match plan {
        LogicalPlan::TableScan(s) => Some(s.table_name.table().to_owned()),
        LogicalPlan::Projection(p) => lookup(&p.input),
        LogicalPlan::SubqueryAlias(a) => lookup(&a.input),
        LogicalPlan::Filter(f) if !has_subquery(&f.predicate) => lookup(&f.input),
        _ => None,
    }
}

fn has_subquery(e: &Expr) -> bool {
    let sub = |e: &Expr| Ok(matches!(e, Expr::InSubquery(_) | Expr::Exists(_) | Expr::ScalarSubquery(_)));
    e.exists(sub).unwrap_or(true)
}

fn name(e: &Expr) -> String {
    match e {
        Expr::Column(c) => c.name.clone(),
        Expr::Alias(a) => a.name.clone(),
        e => e.schema_name().to_string(),
    }
}

/// The partition columns of a window expression.
fn partitions(e: &Expr) -> Vec<String> {
    match e {
        Expr::Alias(a) => partitions(&a.expr),
        Expr::WindowFunction(w) => w.params.partition_by.iter().map(name).collect(),
        _ => vec![],
    }
}

pub fn classify(plan: &LogicalPlan) -> ViewClass {
    use LogicalPlan as P;
    match plan {
        P::TableScan(s) => {
            ViewClass::RowLocal { driving: vec![s.table_name.table().to_owned()], lookups: vec![] }
        }
        P::Projection(p) => classify(&p.input),
        P::SubqueryAlias(a) => classify(&a.input),
        P::Unnest(u) => classify(&u.input),
        P::Repartition(r) => classify(&r.input),
        P::Filter(f) if has_subquery(&f.predicate) => set(vec![]),
        P::Filter(f) => classify(&f.input),
        P::Sort(s) if s.fetch.is_none() => classify(&s.input),
        P::Sort(_) | P::Limit(_) => set(vec![]),
        P::Aggregate(a) => {
            set(a.schema.fields()[..a.group_expr.len()].iter().map(|f| f.name().clone()).collect())
        }
        P::Distinct(Distinct::All(input)) => {
            set(input.schema().fields().iter().map(|f| f.name().clone()).collect())
        }
        P::Distinct(Distinct::On(on)) => set(on.on_expr.iter().map(name).collect()),
        P::Window(w) => {
            set(w.window_expr.iter().flat_map(partitions).collect::<BTreeSet<_>>().into_iter().collect())
        }
        P::Union(u) => {
            let (mut driving, mut lookups) = (vec![], vec![]);
            for arm in &u.inputs {
                match classify(arm) {
                    ViewClass::RowLocal { driving: d, lookups: l } => {
                        (driving.extend(d), lookups.extend(l)).1
                    }
                    ViewClass::SetBased { .. } => return set(vec![]),
                    refused => return refused,
                }
            }
            ViewClass::RowLocal { driving, lookups }
        }
        P::Join(j) => match (j.join_type, classify(&j.left), lookup(&j.right)) {
            (JoinType::Inner | JoinType::Left, ViewClass::RowLocal { driving, mut lookups }, Some(right))
                if !j.on.is_empty() || j.filter.is_some() =>
            {
                lookups.push(right);
                ViewClass::RowLocal { driving, lookups }
            }
            (_, refused @ ViewClass::Refused(_), _) => refused,
            _ => set(vec![]),
        },
        P::EmptyRelation(_) | P::Values(_) => ViewClass::Refused("a view reads no table".into()),
        P::RecursiveQuery(_) => ViewClass::Refused("recursive views are not supported".into()),
        other => ViewClass::Refused(format!("a view must be a query, not {}", other.display())),
    }
}

/// The tables a view's SQL reads with `params` bound: user tables, and the stored system datasets
/// (`fg.errors`, `fg.calls`, `fg.logs`), not the catalog's `fg.*` tables. A read `FOR VERSION AS
/// OF v` is `table@v`, `v` as written (`sqltext::rewrite`).
pub fn view_reads(
    sql: &str,
    params: &crate::sqltext::Params,
    ctx: &SessionContext,
) -> Result<BTreeSet<String>> {
    let bad = |e: &dyn std::fmt::Display| Error::Invalid(format!("view {sql:?}: {e}"));
    let state = ctx.state();
    let dialect = state.config().options().sql_parser.dialect;
    let text = crate::sqltext::rewrite(sql, params).map_err(|e| bad(&e))?;
    let statement = state.sql_to_statement(&text, &dialect).map_err(|e| bad(&e))?;
    let tables = state.resolve_table_references(&statement).map_err(|e| bad(&e))?;
    let name = |t: &TableReference| match t.schema() {
        None => Some(t.table().to_owned()),
        Some(_) => Some(t.to_string()).filter(|n| crate::system::DATASETS.iter().any(|d| d.0 == n)),
    };
    Ok(tables.iter().filter_map(name).collect())
}

/// Refuses a view of `graph` that names a column its inputs lack, before any op runs: each plans
/// over the store with the graph's computed columns pending (`ids` names their tables). Other
/// planning errors (a type known only once cells exist) are left to the view's run.
pub async fn check_views(
    store: &crate::objstore::Store,
    catalog: &crate::catalog::Catalog,
    graph: &fg_logic::ir::GraphSpec,
    ids: &(dyn Fn(&str) -> Option<fg_model::ids::TableId> + Sync),
) -> Result<()> {
    use fg_logic::ir::{Name, Node};
    let pending = graph.nodes.iter().filter_map(|n| match n {
        (Name::Column { table, column }, Node::Column { op, .. }) => {
            Some((ids(table)?, column.clone(), op.op_key))
        }
        _ => None,
    });
    let pending = crate::serve::Pending { columns: pending.collect(), views: vec![] };
    let session = crate::serve::Session { pending, ..Default::default() };
    let ctx = crate::sql::context_as(store, catalog, &session).await?;
    let views = graph.nodes.iter().filter_map(|n| match n {
        (Name::View(v), Node::View { sql, params }) => {
            Some((v.as_str(), sql.as_str(), params.as_str(), false))
        }
        _ => None,
    });
    // A missing field refuses only when every table the view reads has columns already.
    for (v, _, e) in stand_in(&ctx, Some(catalog), views.collect()).await? {
        let Some(Node::View { sql, params }) = graph.nodes.get(&Name::View(v.to_owned())) else { continue };
        let mut known = true;
        for t in view_reads(sql, &crate::sqltext::Params::from_json(params)?, &ctx)? {
            let id = catalog.table_id(t.split('@').next().unwrap_or(&t)).await?;
            known &= t.starts_with("fg.") || matches!(id, Some(id) if catalog.head(id).await?.is_some());
        }
        if known && matches!(e.find_root(), DataFusionError::SchemaError(..)) {
            return Err(Error::Invalid(format!("view {v}: {e}")));
        }
    }
    Ok(())
}

/// `plan` with its top projection keeping its input's `_pos` when that input has exactly one: a
/// row-local unstored view reads in its input's order (core-model §1, "`_pos` rules").
pub(crate) fn with_pos(plan: LogicalPlan) -> Result<LogicalPlan> {
    let LogicalPlan::Projection(p) = plan else { return Ok(plan) };
    let pos: Vec<_> = p.input.schema().columns().into_iter().filter(|c| c.name == "_pos").collect();
    if pos.len() != 1 || p.schema.fields().iter().any(|f| f.name() == "_pos") {
        return Ok(LogicalPlan::Projection(p));
    }
    let mut expr = p.expr.clone();
    expr.extend(pos.into_iter().map(Expr::Column));
    let p = Projection::try_new(expr, p.input).map_err(|e| Error::Invalid(e.to_string()))?;
    Ok(LogicalPlan::Projection(p))
}

/// A provider planning does not inline (a DataFrame view is), so a plan over it scans the dataset
/// by its name.
#[derive(Debug)]
pub(crate) struct Opaque(pub(crate) Arc<dyn TableProvider>);

#[async_trait::async_trait]
impl TableProvider for Opaque {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.0.schema()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(&self, s: &dyn Session, c: Option<&Vec<usize>>, f: &[Expr], l: Option<usize>) -> DfPlan {
        self.0.scan(s, c, f, l).await
    }
}

type DfPlan =
    lance::deps::datafusion::error::Result<Arc<dyn lance::deps::datafusion::physical_plan::ExecutionPlan>>;

/// A stored view's catalog `definition`, recorded when its table is created: its SQL and
/// parameters (JSON), so the table shows the columns it will have before its first commit.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredView {
    pub sql: String,
    pub params: String,
}

/// Plans the views of `rows` into `ctx`: an unstored one as its SQL; a stored one before its first
/// commit as no rows of the columns its SQL gives, so what reads it plans. A view over another
/// plans after it; a stored one that does not plan yet is left out, an unstored one fails.
pub(crate) async fn plan_views(ctx: &SessionContext, catalog: &Catalog, rows: &[Table]) -> Result<()> {
    let mut left = vec![];
    for t in rows.iter().filter(|t| t.kind == TableKind::View) {
        let Some(d) = t.definition.as_deref() else { continue };
        match serde_json::from_str::<crate::sql::Unstored>(d) {
            Ok(u) => left.push((t.name.clone(), u.sql, u.params, true)),
            Err(_) => match serde_json::from_str::<StoredView>(d) {
                Ok(s) if catalog.head(t.id).await?.is_none() => {
                    left.push((t.name.clone(), s.sql, s.params, false))
                }
                _ => {}
            },
        }
    }
    let views =
        left.iter().map(|(n, sql, params, unstored)| (n.as_str(), sql.as_str(), params.as_str(), *unstored));
    let failed = stand_in(ctx, Some(catalog), views.collect()).await?;
    failed.into_iter().find(|f| f.1).map_or(Ok(()), |(_, _, e)| Err(invalid(format!("sql: {e}"))))
}

/// Registers each of `views` (name, SQL, params JSON, whether unstored) in `ctx` once it plans, in
/// turn until none more does: an unstored one as its plan, a stored one as no rows of its columns.
/// Returns those that never planned, with their last error. A table widened to plan reads as it is
/// again after.
pub(crate) async fn stand_in<'a>(
    ctx: &SessionContext,
    catalog: Option<&Catalog>,
    mut left: Vec<(&'a str, &'a str, &'a str, bool)>,
) -> Result<Vec<(&'a str, bool, DataFusionError)>> {
    let mut was = vec![];
    loop {
        let (mut failed, mut before) = (vec![], left.len());
        for (name, sql, params, unstored) in std::mem::take(&mut left) {
            let text = crate::sqltext::rewrite(sql, &crate::sqltext::Params::from_json(params)?)?;
            let plan = match ctx.state().create_logical_plan(&text).await {
                Ok(plan) => with_pos(plan)?,
                Err(e) => {
                    if let Some(catalog) = catalog
                        && let Some(original) = widen(ctx, catalog, &text, &e).await?
                    {
                        was.push(original);
                        before += 1; // another round
                    }
                    left.push((name, sql, params, unstored));
                    failed.push((name, unstored, e));
                    continue;
                }
            };
            let table = match unstored {
                true => Arc::new(ViewTable::new(plan, Some(sql.to_owned()))),
                false => empty(stored_fields(&plan))?,
            };
            ctx.register_table(TableReference::bare(name), table).map_err(invalid)?;
        }
        if left.is_empty() || left.len() == before {
            for (t, original) in was.into_iter().rev() {
                ctx.register_table(TableReference::bare(t), original).map_err(invalid)?;
            }
            return Ok(failed);
        }
    }
}

/// Whether `sql` is a `Table.of(T)` view's, as the client generates it (K13).
pub fn is_of(sql: &str) -> bool {
    sql.starts_with("SELECT _id, ") && sql.contains(" WHERE __fg_type = '")
}

/// Gives the table that `sql` reads and may lack a field (the one `e`'s missing field names, or its
/// only one) that field as a NULL column, so a view over an op output plans before the rows that
/// bring the field: a table without a commit, or for a `Table.of(T)` view one of record types
/// (`__fg_type`), the union of their fields. Returns the table as it was, `None` when none takes it.
async fn widen(
    ctx: &SessionContext,
    catalog: &Catalog,
    sql: &str,
    e: &DataFusionError,
) -> Result<Option<(String, Arc<dyn TableProvider>)>> {
    let mut open = vec![];
    for t in
        view_reads(sql, &crate::sqltext::Params::None, ctx)?.into_iter().filter(|t| !t.contains(['@', '.']))
    {
        let Some(id) = catalog.table_id(&t).await? else { continue };
        let typed = || ctx.table_provider(TableReference::bare(t.as_str()));
        if catalog.head(id).await?.is_none()
            || (is_of(sql) && typed().await.is_ok_and(|p| p.schema().column_with_name("__fg_type").is_some()))
        {
            open.push(t);
        }
    }
    let Some((t, name)) = missing(e, &open) else { return Ok(None) };
    let Ok(have) = ctx.table_provider(TableReference::bare(t)).await else { return Ok(None) };
    if have.schema().field_with_name(&name).is_ok() {
        return Ok(None);
    }
    // The rows it has, with the field as NULL.
    let mut columns: Vec<Expr> = have.schema().fields().iter().map(|f| ident(f.name())).collect();
    columns.push(lit(ScalarValue::Null).alias(name));
    let plan = LogicalPlanBuilder::scan(TableReference::bare(t), provider_as_source(have.clone()), None)
        .and_then(|b| b.project(columns))
        .and_then(|b| b.build())
        .map_err(invalid)?;
    ctx.register_table(TableReference::bare(t), Arc::new(ViewTable::new(plan, None))).map_err(invalid)?;
    Ok(Some((t.to_owned(), have)))
}

/// The field planning failed with `e` for lack of, and which of the tables `open` (those that
/// may lack it, `widen`) takes it as NULL: the one its qualifier names, or the only one.
pub fn missing<'a>(e: &DataFusionError, open: &'a [String]) -> Option<(&'a str, String)> {
    use lance::deps::datafusion::common::SchemaError;
    let DataFusionError::SchemaError(err, _) = e.find_root() else { return None };
    let SchemaError::FieldNotFound { field, .. } = err.as_ref() else { return None };
    let named = field.relation.as_ref().and_then(|r| open.iter().find(|t| *t == r.table()));
    Some((named.or(open.first().filter(|_| open.len() == 1))?, field.name.clone()))
}

/// No rows of `fields`.
fn empty(fields: Vec<Field>) -> Result<Arc<dyn TableProvider>> {
    Ok(Arc::new(MemTable::try_new(Arc::new(Schema::new(fields)), vec![vec![]]).map_err(invalid)?))
}

fn invalid(e: impl std::fmt::Display) -> Error {
    Error::Invalid(e.to_string())
}

/// A stored view's columns as `plan` gives them, with `_pos`.
fn stored_fields(plan: &LogicalPlan) -> Vec<Field> {
    let pos = Field::new("_pos", fg_model::ids::pos_type(), true);
    let fields = plan.schema().fields().iter().map(|f| f.as_ref().clone().with_nullable(true));
    fields.chain(plan.schema().field_with_unqualified_name("_pos").is_err().then_some(pos)).collect()
}

/// Whether view `name`'s SQL reads `name` itself, at any version: a cycle a definition makes on its
/// own, which `Project.view` refuses (definitions.md, "Naming tables and writers").
pub fn reads_itself(name: &str, sql: &str, params: &str) -> Result<bool> {
    let config = lance::deps::datafusion::prelude::SessionConfig::new()
        .set_bool("datafusion.sql_parser.enable_ident_normalization", false);
    let ctx = SessionContext::new_with_config(config);
    let reads = view_reads(sql, &crate::sqltext::Params::from_json(params)?, &ctx)?;
    Ok(reads.iter().any(|r| r.split('@').next() == Some(name)))
}

#[cfg(test)]
#[path = "tests/classify.rs"]
mod tests;
