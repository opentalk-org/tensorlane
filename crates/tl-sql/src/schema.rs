use super::{
    CatalogView, bind,
    input::{Reader, Table},
    types,
};
use datafusion::{
    arrow::datatypes::DataType as Arrow,
    catalog::TableProvider,
    common::{DFSchema, DataFusionError, TableReference, config::ConfigOptions},
    datasource::{empty::EmptyTable, provider_as_source},
    execution::{SessionState, SessionStateBuilder},
    logical_expr::{
        AggregateUDF, HigherOrderUDF, LogicalPlan, ScalarUDF, TableSource, WindowUDF,
        planner::{ExprPlanner, PlannerResult, RawBinaryExpr},
        registry::FunctionRegistry,
    },
    prelude::SessionConfig,
    sql::planner::{ContextProvider, SqlToRel},
};
use std::sync::{Arc, LazyLock};
use tl_api::Query;
use tl_core::{Error, Map, Result, invalid};
use tl_graph::Schema;

// A snapshot can bind a whole project, including unrelated columns whose
// physical layout is unknown. Construct providers only for referenced tables.
pub(super) enum Tables<'a> {
    Stored { views: &'a [CatalogView], read: Reader },
    Ready(Map<TableReference, Arc<dyn TableProvider>>),
}

impl Tables<'_> {
    pub fn resolve(&self, name: &TableReference) -> Result<Option<Arc<dyn TableProvider>>> {
        match self {
            Self::Ready(tables) => Ok(tables.get(name).cloned()),
            Self::Stored { views, read } => {
                if name.catalog().is_some() {
                    return Ok(None);
                }
                for view in *views {
                    if view.alias.as_deref() == name.schema()
                        && let Some((root, schema)) = view.tables.get(name.table())
                    {
                        return Ok(Some(Arc::new(Table::stored(root, schema, read.clone())?)));
                    }
                }
                Ok(None)
            }
        }
    }
}

pub(super) fn sql_error(err: DataFusionError) -> Error {
    Error::Schema(format!("SQL: {err}"))
}

// Share immutable functions and analyzer rules, never tables or a catalog.
// A view can only resolve the input schemas borrowed for this call.
static FUNCTIONS: LazyLock<Result<SessionState>> = LazyLock::new(|| session(SessionStateBuilder::new(), 1));

pub(super) fn session(builder: SessionStateBuilder, partitions: usize) -> Result<SessionState> {
    let mut config = SessionConfig::new();
    config.options_mut().sql_parser.enable_ident_normalization = false;
    let config = config.with_target_partitions(partitions).with_round_robin_repartition(false);
    let mut state = builder.with_config(config).with_default_features().build();
    state.register_expr_planner(Arc::new(JsonText)).map_err(sql_error)?;
    datafusion_functions_json::register_all(&mut state).map_err(sql_error)?;
    Ok(state)
}

// The upstream JSON planner returns a union for ->. Tensorlane exposes
// raw JSON text for -> and uses the upstream unquoted text for ->>.
#[derive(Debug)]
struct JsonText;
impl ExprPlanner for JsonText {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        _: &DFSchema,
    ) -> datafusion::common::Result<PlannerResult<RawBinaryExpr>> {
        if expr.op == datafusion::sql::sqlparser::ast::BinaryOperator::Arrow {
            let function = datafusion_functions_json::udfs::json_get_json_udf();
            Ok(PlannerResult::Planned(function.call(vec![expr.left, expr.right])))
        } else {
            Ok(PlannerResult::Original(expr))
        }
    }
}

struct View<'a> {
    state: &'a SessionState,
    inputs: &'a Tables<'a>,
}

impl ContextProvider for View<'_> {
    fn get_table_source(&self, name: TableReference) -> datafusion::common::Result<Arc<dyn TableSource>> {
        self.inputs
            .resolve(&name)
            .map_err(|e| DataFusionError::Plan(e.to_string()))?
            .map(provider_as_source)
            .ok_or_else(|| DataFusionError::Plan(format!("unknown SQL input {name}")))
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

pub(super) fn plan(
    state: &SessionState,
    query: &Query,
    inputs: &Tables<'_>,
    pipeline: bool,
) -> Result<LogicalPlan> {
    let statement = bind::statement(query, inputs, pipeline)?;
    let provider = View { state, inputs };
    SqlToRel::new(&provider).sql_statement_to_plan(statement).map_err(sql_error)
}

pub(super) fn describe(query: &Query, schemas: &Map<String, Schema>, pipeline: bool) -> Result<Schema> {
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
    let plan = plan(state, query, &Tables::Ready(inputs), pipeline)?;
    let checked =
        state.analyzer().execute_and_check(plan, state.config_options(), |_, _| {}).map_err(sql_error)?;
    types::fields(checked.schema().as_arrow())
}

pub(super) fn validate(query: &str, inputs: &Map<String, Schema>) -> Result<Schema> {
    describe(&Query { statement: query.into(), parameters: Default::default() }, inputs, true)
}
