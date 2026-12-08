//! View SQL planning, dependency extraction, and schema checking over DataFusion.

use crate::catalog::Catalog;
use arrow_schema::{Field, Schema};
use fg_model::record::{Table, TableKind};
use fg_model::{Error, Result};
use lance::deps::datafusion::catalog::{Session, TableProvider};
use lance::deps::datafusion::common::tree_node::TreeNode;
use lance::deps::datafusion::common::{DataFusionError, ScalarValue, TableReference};
use lance::deps::datafusion::datasource::{MemTable, TableType, ViewTable, provider_as_source};
use lance::deps::datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Projection, ident, lit};
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::BTreeSet;
use std::sync::Arc;

/// The tables a view's SQL reads with `params` bound: user tables and stored system datasets; a read
/// `FOR VERSION AS OF v` is `table@v` (`sqltext::rewrite`).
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

/// Refuses a view of `graph` naming a column its inputs lack, before any op runs, planning with the
/// computed columns pending; returns `(table, column)` pairs read by each planned view.
pub async fn check_views(
    store: &crate::objstore::Store,
    catalog: &crate::catalog::Catalog,
    graph: &fg_logic::ir::GraphSpec,
    ids: &(dyn Fn(&str) -> Option<fg_model::ids::TableId> + Sync),
) -> Result<std::collections::BTreeMap<String, BTreeSet<(String, String)>>> {
    use fg_logic::ir::{Name, Node};
    let views: Vec<_> = graph
        .nodes
        .iter()
        .filter_map(|n| match n {
            (Name::View(v), Node::View { sql, params }) => {
                Some((v.as_str(), sql.as_str(), params.as_str(), false))
            }
            _ => None,
        })
        .collect();
    if views.is_empty() {
        return Ok(Default::default());
    }
    let pending = graph.nodes.iter().filter_map(|n| match n {
        (Name::Column { table, column }, Node::Column { op, .. }) => {
            Some((ids(table)?, column.clone(), op.op_key))
        }
        _ => None,
    });
    let pending = crate::serve::Pending { columns: pending.collect(), views: vec![] };
    let session = crate::serve::Session { pending, ..Default::default() };
    let ctx = crate::sql::context_as(store, catalog, &session).await?;
    let mut cols = std::collections::BTreeMap::new();
    // A missing field refuses only when every table the view reads has columns already.
    for (v, _, e) in stand_in(&ctx, Some(catalog), views, Some(&mut cols)).await? {
        let Some(Node::View { sql, params }) = graph.nodes.get(&Name::View(v.to_owned())) else { continue };
        let mut known = true;
        for t in view_reads(sql, &crate::sqltext::Params::from_json(params)?, &ctx)? {
            let name = t.split('@').next().unwrap_or(&t);
            let id = catalog.table_id(name).await?;
            let made = graph.nodes.keys().any(|n| n.table() == Some(name)); // defined by this job
            if id.is_none() && !made && !t.starts_with("fg.") {
                return Err(Error::Invalid(format!("view {v} reads {name}, which no table or view defines")));
            }
            known &= t.starts_with("fg.") || matches!(id, Some(id) if catalog.head(id).await?.is_some());
        }
        if known && matches!(e.find_root(), DataFusionError::SchemaError(..)) {
            return Err(Error::Invalid(format!("view {v}: {e}")));
        }
    }
    Ok(cols)
}

/// `plan` keeping its single input's `_pos`: a row-local unstored view reads in its input's order.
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

/// A provider planning does not inline, so a plan over it scans the dataset by name.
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

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredView {
    pub sql: String,
    pub params: String,
}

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
    let _ = stand_in(ctx, Some(catalog), views.collect(), None).await?;
    Ok(())
}

/// Registers each of `views` (name, SQL, params, unstored) in `ctx` once it plans, until none more
/// does; returns those never planned with their last error. A table widened to plan is restored.
pub(crate) async fn stand_in<'a>(
    ctx: &SessionContext,
    catalog: Option<&Catalog>,
    mut left: Vec<(&'a str, &'a str, &'a str, bool)>,
    mut cols: Option<&mut std::collections::BTreeMap<String, BTreeSet<(String, String)>>>,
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
            if let Some(cols) = cols.as_deref_mut() {
                cols.insert(name.to_owned(), scan_cols(ctx, &plan));
            }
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

fn scan_cols(ctx: &SessionContext, plan: &LogicalPlan) -> BTreeSet<(String, String)> {
    let plan = ctx.state().optimize(plan).unwrap_or_else(|_| plan.clone());
    let mut cols = BTreeSet::new();
    let _ = plan.apply(|n| {
        if let LogicalPlan::TableScan(s) = n {
            let (t, sc) = (s.table_name.table(), s.source.schema());
            let idx = s.projection.clone().unwrap_or_else(|| (0..sc.fields().len()).collect());
            cols.extend(idx.into_iter().map(|i| (t.to_owned(), sc.field(i).name().clone())));
        }
        Ok(lance::deps::datafusion::common::tree_node::TreeNodeRecursion::Continue)
    });
    cols
}

/// Whether `sql` is a `Table.of(T)` view's, as the client generates it (K13).
pub fn is_of(sql: &str) -> bool {
    sql.starts_with("SELECT _id, ") && sql.contains(" WHERE __fg_type = '")
}

/// Gives the table `sql` reads that may lack `e`'s missing field that field as NULL, so a view over an
/// uncommitted op output (or `Table.of(T)` record types' union) plans; the table as it was, or `None`.
async fn widen(
    ctx: &SessionContext,
    catalog: &Catalog,
    sql: &str,
    e: &DataFusionError,
) -> Result<Option<(String, Arc<dyn TableProvider>)>> {
    let mut open = vec![];
    for t in view_reads(sql, &crate::sqltext::Params::None, ctx)?
        .into_iter()
        .filter(|t| !t.contains('@') && !t.starts_with("fg."))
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

/// The field `e` lacks, and which of `open` (tables that may lack it) takes it: the qualified or only one.
pub fn missing<'a>(e: &DataFusionError, open: &'a [String]) -> Option<(&'a str, String)> {
    use lance::deps::datafusion::common::SchemaError;
    let DataFusionError::SchemaError(err, _) = e.find_root() else { return None };
    let SchemaError::FieldNotFound { field, .. } = err.as_ref() else { return None };
    let named = field.relation.as_ref().and_then(|r| open.iter().find(|t| *t == r.table()));
    Some((named.or(open.first().filter(|_| open.len() == 1))?, field.name.clone()))
}

fn empty(fields: Vec<Field>) -> Result<Arc<dyn TableProvider>> {
    Ok(Arc::new(MemTable::try_new(Arc::new(Schema::new(fields)), vec![vec![]]).map_err(invalid)?))
}

fn invalid(e: impl std::fmt::Display) -> Error {
    Error::Invalid(e.to_string())
}

fn stored_fields(plan: &LogicalPlan) -> Vec<Field> {
    let pos = Field::new("_pos", fg_model::ids::pos_type(), true);
    let fields = plan.schema().fields().iter().map(|f| f.as_ref().clone().with_nullable(true));
    fields.chain(plan.schema().field_with_unqualified_name("_pos").is_err().then_some(pos)).collect()
}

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
