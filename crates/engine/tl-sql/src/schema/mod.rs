//! Plan bound SQL against schemas alone, or against the tables of one query.
use crate::{
    CatalogView, bind,
    exec::{Pruned, Table},
    rewrite,
};
use datafusion::{
    arrow::datatypes::DataType as Arrow,
    catalog::TableProvider,
    common::{DataFusionError, TableReference, config::ConfigOptions},
    datasource::{empty::EmptyTable, provider_as_source},
    execution::{SessionState, SessionStateBuilder},
    logical_expr::{
        AggregateUDF, HigherOrderUDF, LogicalPlan, ScalarUDF, TableSource, WindowUDF, planner::ExprPlanner,
        registry::FunctionRegistry,
    },
    prelude::SessionConfig,
    sql::planner::{ContextProvider, SqlToRel},
};
use std::sync::{Arc, LazyLock};
use tl_api::Query;
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::Schema;

mod operators;
mod retry;
pub(crate) mod types;
pub(crate) mod untagged;
pub use retry::{RetryPredicate, check_retry_filter};
pub use types::{arrow as arrow_schema, fields as logical_schema};
use untagged::Untagged;

#[cfg(test)]
mod function_tests;

// A snapshot can bind a whole project, including unrelated columns whose
// physical layout is unknown. Construct providers only for referenced tables.
pub(crate) enum Tables<'a> {
    Stored { views: &'a [CatalogView], read: Pruned, widen: crate::blobs::Widen },
    Ready(Map<TableReference, Arc<dyn TableProvider>>),
}

impl Tables<'_> {
    pub fn resolve(&self, name: &TableReference) -> Result<Option<Arc<dyn TableProvider>>> {
        match self {
            Self::Ready(tables) => Ok(tables.get(name).cloned()),
            Self::Stored { views, read, widen } => {
                if name.catalog().is_some() {
                    return Ok(None);
                }
                for view in *views {
                    if view.alias.as_deref() == name.schema()
                        && let Some((root, schema)) = view.tables.get(name.table())
                    {
                        let table = Table::stored(root, schema, read.clone(), &widen.table(name, schema))?;
                        return Ok(Some(Arc::new(table)));
                    }
                }
                Ok(None)
            }
        }
    }
}

pub(crate) fn sql_error(err: DataFusionError) -> Error {
    if let DataFusionError::NotImplemented(reason) = err.find_root()
        && reason.contains("ScalarSubquery")
    {
        return Error::Schema(
            "SQL: this correlated subquery is not supported. Compare its columns with =, or use a join"
                .into(),
        );
    }
    // Only the first line of an error reaches the user.
    Error::Schema(format!("SQL: {}", err.to_string().replace("\ncaused by\n", ": ")))
}

// Share immutable functions and analyzer rules, never tables or a catalog.
// A view can only resolve the input schemas borrowed for this call.
static FUNCTIONS: LazyLock<Result<SessionState>> = LazyLock::new(|| session(SessionStateBuilder::new(), 4));

pub(crate) fn session(builder: SessionStateBuilder, partitions: usize) -> Result<SessionState> {
    let mut config = SessionConfig::new();
    config.options_mut().sql_parser.enable_ident_normalization = false;
    // DataFusion 55 derives nullability twice and disagrees with itself for
    // some CASE keys of a valid GROUP BY. Results are checked when rebound.
    config.options_mut().execution.skip_physical_aggregate_schema_check = true;
    let config = config.with_target_partitions(partitions).with_round_robin_repartition(false);
    let mut state = builder
        .with_config(config)
        .with_optimizer_rules(rewrite::logical_rules())
        .with_physical_optimizer_rules(rewrite::physical_rules())
        .with_default_features()
        .build();
    let concat = rewrite::map_concat(state.runtime_env().memory_pool.clone());
    state.register_udf(concat).map_err(sql_error)?;
    for function in rewrite::extremes() {
        state.register_udaf(Arc::new(function)).map_err(sql_error)?;
    }
    state.register_expr_planner(Arc::new(operators::JsonText)).map_err(sql_error)?;
    state.register_expr_planner(Arc::new(operators::Wide)).map_err(sql_error)?;
    datafusion_functions_json::register_all(&mut state).map_err(sql_error)?;
    Ok(state)
}

struct View<'a> {
    state: &'a SessionState,
    inputs: &'a Tables<'a>,
    untagged: bool,
}

impl ContextProvider for View<'_> {
    fn get_table_source(&self, name: TableReference) -> datafusion::common::Result<Arc<dyn TableSource>> {
        self.inputs
            .resolve(&name)
            .map_err(|e| DataFusionError::Plan(e.to_string()))?
            .map(|table| if self.untagged { Arc::new(Untagged::new(table)) } else { table })
            .map(provider_as_source)
            .ok_or_else(|| DataFusionError::Plan(format!("unknown SQL input {name}")))
    }
    fn get_table_function_source(
        &self,
        name: &str,
        args: Vec<datafusion::logical_expr::Expr>,
    ) -> datafusion::common::Result<Arc<dyn TableSource>> {
        use datafusion::catalog::TableFunctionArgs;
        let function = self
            .state
            .table_functions()
            .get(&name.to_ascii_lowercase())
            .ok_or_else(|| DataFusionError::Plan(format!("unknown SQL generator {name}")))?;
        let args = TableFunctionArgs::new(&args, self.state);
        function.create_table_provider_with_args(args).map(provider_as_source)
    }
    fn options(&self) -> &ConfigOptions {
        self.state.config_options()
    }
    fn get_expr_planners(&self) -> &[Arc<dyn ExprPlanner>] {
        self.state.expr_planners()
    }
    fn get_variable_type(&self, _: &[String]) -> Option<Arrow> {
        None
    }
    fn get_function_meta(&self, n: &str) -> Option<Arc<ScalarUDF>> {
        self.state.scalar_functions().get(n).cloned()
    }
    fn get_higher_order_meta(&self, n: &str) -> Option<Arc<HigherOrderUDF>> {
        self.state.higher_order_functions().get(n).cloned()
    }
    fn get_aggregate_meta(&self, n: &str) -> Option<Arc<AggregateUDF>> {
        self.state.aggregate_functions().get(n).cloned()
    }
    fn get_window_meta(&self, n: &str) -> Option<Arc<WindowUDF>> {
        self.state.window_functions().get(n).cloned()
    }
    fn udf_names(&self) -> Vec<String> {
        self.state.scalar_functions().keys().cloned().collect()
    }
    fn higher_order_function_names(&self) -> Vec<String> {
        self.state.higher_order_functions().keys().cloned().collect()
    }
    fn udaf_names(&self) -> Vec<String> {
        self.state.aggregate_functions().keys().cloned().collect()
    }
    fn udwf_names(&self) -> Vec<String> {
        self.state.window_functions().keys().cloned().collect()
    }
}

pub(crate) fn plan(
    state: &SessionState,
    query: crate::PreparedQuery,
    inputs: &Tables<'_>,
    untagged: bool,
) -> Result<LogicalPlan> {
    let statement = query.project(inputs)?;
    let provider = View { state, inputs, untagged };
    let plan = SqlToRel::new(&provider).sql_statement_to_plan(statement).map_err(sql_error)?;
    rewrite::named(plan).and_then(|plan| rewrite::marked(plan, state)).map_err(sql_error)
}

/// Some valid SQL has no plan in DataFusion 55. Find that out before a run does.
fn plannable(state: &SessionState, plan: &LogicalPlan) -> Result<()> {
    let optimized = state.optimize(plan).map_err(sql_error)?;
    let planner = state.query_planner();
    let planning = planner.create_physical_plan(&optimized, state);
    let mut planning = std::pin::pin!(tokio::task::unconstrained(planning));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    // Empty tables are ready at once. A run plans all views in one task: its poll budget must not count.
    for _ in 0..1 << 16 {
        if let std::task::Poll::Ready(planned) = planning.as_mut().poll(&mut context) {
            return planned.map(drop).map_err(sql_error);
        }
    }
    Err(tl_core::runtime("SQL planning waited for a table"))
}

fn analyze(query: &Query, schemas: &Map<String, Schema>, mode: &types::Mode) -> Result<LogicalPlan> {
    let pipeline = !matches!(mode, types::Mode::Native);
    let state = FUNCTIONS.as_ref().map_err(Clone::clone)?;
    let mut inputs: Map<TableReference, Arc<dyn TableProvider>> = Map::new();
    for (name, schema) in schemas {
        let key = if !pipeline && name.starts_with('"') {
            TableReference::parse_str(name)
        } else {
            TableReference::bare(name.as_str())
        };
        if inputs.insert(key, Arc::new(EmptyTable::new(types::arrow(schema)?))).is_some() {
            return Err(invalid(format!("ambiguous SQL input {name}")));
        }
    }
    let plan = plan(state, bind::statement(query, pipeline)?, &Tables::Ready(inputs), false)?;
    if pipeline {
        plannable(state, &plan)?;
    }
    state.analyzer().execute_and_check(plan, state.config_options(), |_, _| {}).map_err(sql_error)
}

pub(crate) fn describe(query: &Query, schemas: &Map<String, Schema>, mode: &types::Mode) -> Result<Schema> {
    let checked = analyze(query, schemas, mode)?;
    let schema = crate::blobs::result(&checked, checked.schema().inner().clone());
    types::fields(&schema)
}

/// Validate a cache filter and return the fields it reads from the current
/// target. A subquery's local fields are independent of identically named
/// target fields. Only correlated references cross that scope boundary.
pub fn predicate_columns(path: &str, expression: &str, inputs: &Map<String, Schema>) -> Result<Set<String>> {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::logical_expr::Expr;

    let escaped = path.replace('"', "\"\"");
    let statement = format!("SELECT 1 AS checked FROM __target AS \"{escaped}\" WHERE ({expression}\n)");
    let query = Query { statement, parameters: Default::default() };
    let plan = analyze(&query, inputs, &types::Mode::Decisions)?;
    let LogicalPlan::Projection(select) = &plan else { return Err(invalid("expected a filter query")) };
    let LogicalPlan::Filter(filter) = select.input.as_ref() else { return Err(invalid("expected a filter")) };
    let mut fields = Set::new();
    filter
        .predicate
        .apply(|expr| {
            let subquery = match expr {
                Expr::Column(c) => {
                    fields.insert(c.name.clone());
                    None
                }
                Expr::ScalarSubquery(q) => Some(q),
                Expr::InSubquery(q) => Some(&q.subquery),
                Expr::Exists(q) => Some(&q.subquery),
                _ => None,
            };
            if let Some(q) = subquery {
                for outer in &q.outer_ref_columns {
                    if let Expr::OuterReferenceColumn(_, column) = outer {
                        fields.insert(column.name.clone());
                    } else {
                        return Err(DataFusionError::Plan("unknown correlated cache field".into()));
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .map_err(sql_error)?;
    Ok(fields)
}

/// Infer a pipeline SELECT after the language frontend has bound its tables
/// and literals. This entry point has no catalog or scan capability.
pub fn validate_view(query: &str, inputs: &Map<String, Schema>) -> Result<Schema> {
    describe(&Query { statement: query.into(), parameters: Default::default() }, inputs, &types::Mode::View)
}
