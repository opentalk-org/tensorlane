use super::{
    CatalogView, bind,
    input::{Pruned, Table},
    types,
    untagged::Untagged,
};
use arrow_array::{ArrayRef, BooleanArray, RecordBatch, StringArray};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::{
    arrow::datatypes::DataType as Arrow,
    catalog::TableProvider,
    common::{DFSchema, DataFusionError, TableReference, config::ConfigOptions},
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
use tl_core::{Error, Map, Result, invalid};
use tl_graph::Schema;

mod operators;

// A snapshot can bind a whole project, including unrelated columns whose
// physical layout is unknown. Construct providers only for referenced tables.
pub(super) enum Tables<'a> {
    Stored { views: &'a [CatalogView], read: Pruned, widen: super::blobs::Widen },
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

pub(super) fn sql_error(err: DataFusionError) -> Error {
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

pub(super) fn session(builder: SessionStateBuilder, partitions: usize) -> Result<SessionState> {
    let mut config = SessionConfig::new();
    config.options_mut().sql_parser.enable_ident_normalization = false;
    // DataFusion 55 derives nullability twice and disagrees with itself for
    // some CASE keys of a valid GROUP BY. Results are checked when rebound.
    config.options_mut().execution.skip_physical_aggregate_schema_check = true;
    let config = config.with_target_partitions(partitions).with_round_robin_repartition(false);
    let mut state = builder
        .with_config(config)
        .with_optimizer_rules(crate::pushdown::rules())
        .with_physical_optimizer_rules(crate::padded::rules())
        .with_default_features()
        .build();
    let concat = super::map_concat::function(state.runtime_env().memory_pool.clone());
    state.register_udf(concat).map_err(sql_error)?;
    for function in crate::extremes::functions() {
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

pub(super) fn plan(
    state: &SessionState,
    query: crate::PreparedQuery,
    inputs: &Tables<'_>,
    untagged: bool,
) -> Result<LogicalPlan> {
    let statement = query.project(inputs)?;
    let provider = View { state, inputs, untagged };
    let plan = SqlToRel::new(&provider).sql_statement_to_plan(statement).map_err(sql_error)?;
    crate::correlated::named(plan).and_then(|plan| crate::predicate::marked(plan, state)).map_err(sql_error)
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

pub(super) fn describe(query: &Query, schemas: &Map<String, Schema>, mode: &types::Mode) -> Result<Schema> {
    let checked = analyze(query, schemas, mode)?;
    let schema = super::blobs::result(&checked, checked.schema().inner().clone());
    types::fields(&schema)
}

/// Validate a cache filter and return the fields it reads from the current
/// target. A subquery's local fields are independent of identically named
/// target fields. Only correlated references cross that scope boundary.
pub fn predicate_columns(
    path: &str,
    expression: &str,
    inputs: &Map<String, Schema>,
) -> Result<tl_core::Set<String>> {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::logical_expr::Expr;

    let escaped = path.replace('"', "\"\"");
    let statement = format!("SELECT 1 AS checked FROM __target AS \"{escaped}\" WHERE ({expression}\n)");
    let query = Query { statement, parameters: Default::default() };
    let plan = analyze(&query, inputs, &types::Mode::Decisions)?;
    let LogicalPlan::Projection(select) = &plan else { return Err(invalid("expected a filter query")) };
    let LogicalPlan::Filter(filter) = select.input.as_ref() else { return Err(invalid("expected a filter")) };
    let mut fields = tl_core::Set::new();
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

pub(super) fn validate(query: &str, inputs: &Map<String, Schema>) -> Result<Schema> {
    describe(&Query { statement: query.into(), parameters: Default::default() }, inputs, &types::Mode::View)
}

/// None selects the entire run. A predicate referencing assignment metadata
/// returns the matching node IDs and requires exact archived evidence.
pub fn check_retry_filter<'a>(
    expression: &str,
    job: &str,
    failures: impl Iterator<Item = (&'a str, &'a str, Option<&'a str>)>,
) -> Result<Option<tl_core::Map<String, tl_core::Set<String>>>> {
    let mut failures = failures.map(|(op, message, uid)| (Some(op), Some(message), uid)).collect::<Vec<_>>();
    if failures.is_empty() {
        failures.push((None, None, None));
    }
    let mut columns = vec![
        ("job", StringArray::from(vec![job; failures.len()])),
        ("op", StringArray::from_iter(failures.iter().map(|f| f.0))),
        ("message", StringArray::from_iter(failures.iter().map(|f| f.1))),
    ];
    if failures.iter().any(|f| f.2.is_some()) {
        columns.push(("_id", StringArray::from_iter(failures.iter().map(|f| f.2))));
    }
    let batch = RecordBatch::try_from_iter(
        columns.into_iter().map(|(name, values)| (name, Arc::new(values) as ArrayRef)),
    )
    .map_err(|e| invalid(e.to_string()))?;
    let (predicate, needs_failure) = retry_condition(expression, batch.schema())?;
    let values = evaluate(predicate.as_ref(), &batch)?;
    let mut selected = tl_core::Map::<String, tl_core::Set<String>>::new();
    for ((id, _, uid), ok) in failures.into_iter().zip(values) {
        if ok {
            if !needs_failure {
                return Ok(None);
            }
            if let Some(id) = id {
                selected.entry(id.to_owned()).or_default().extend(uid.map(str::to_owned));
            }
        }
    }
    if selected.is_empty() {
        return Err(invalid("retry filter excludes all failed work"));
    }
    Ok(Some(selected))
}

fn retry_condition(
    expression: &str,
    fields: arrow_schema::SchemaRef,
) -> Result<(Arc<dyn PhysicalExpr>, bool)> {
    let schema = DFSchema::try_from(fields.clone()).map_err(sql_error)?;
    let state = FUNCTIONS.as_ref().map_err(Clone::clone)?;
    let expression = tl_syntax::regrouped_condition(expression)?;
    let condition = state.create_logical_expr(&expression, &schema).map_err(sql_error)?;
    if condition.is_volatile() || matches!(condition, datafusion::logical_expr::Expr::Alias(_)) {
        return Err(invalid("expected a deterministic retry condition"));
    }
    let needs_failure = condition.column_refs().iter().any(|c| c.name != "job");
    let predicate = state.create_physical_expr(condition, &schema).map_err(sql_error)?;
    if predicate.data_type(&fields).map_err(sql_error)? != Arrow::Boolean {
        return Err(invalid("expected a Boolean retry condition"));
    }
    Ok((predicate, needs_failure))
}

fn evaluate(predicate: &dyn PhysicalExpr, batch: &RecordBatch) -> Result<Vec<bool>> {
    let values = predicate.evaluate(batch).and_then(|v| v.into_array(batch.num_rows())).map_err(sql_error)?;
    let values = values
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| invalid("expected a Boolean retry condition"))?;
    Ok(values.iter().map(|value| value == Some(true)).collect())
}

/// A predicate compiled against the archived input projections. No catalog
/// or unassigned columns are available during evaluation.
pub struct RetryPredicate<'a> {
    predicate: Arc<dyn PhysicalExpr>,
    schema: arrow_schema::SchemaRef,
    map: &'a tl_work::RetryMap,
}
impl<'a> RetryPredicate<'a> {
    pub fn bind(map: &'a tl_work::RetryMap) -> Result<Self> {
        let mut fields: Schema = map.columns.values().cloned().collect();
        fields.extend(
            ["job", "op", "message", "_id"].map(|k| tl_graph::Field::new(k, tl_graph::TypeSpec::Str)),
        );
        let schema = types::arrow(&fields)?;
        let (predicate, _) = retry_condition(&map.predicate, schema.clone())?;
        Ok(Self { predicate, schema, map })
    }

    pub fn select(
        &self,
        op: &str,
        positions: &[u32],
        names: &[String],
        pages: &[RecordBatch],
    ) -> Result<Vec<bool>> {
        let mut columns = Vec::with_capacity(self.map.columns.len() + 4);
        for (i, name) in self.map.columns.keys().enumerate() {
            let slot = names.binary_search(name).map_err(|_| Error::PlanStale)?;
            let page = pages.get(slot).filter(|p| p.num_columns() == 1).ok_or(Error::PlanStale)?;
            let data = page.column(0);
            let ty = self.schema.field(i).data_type();
            let value = if data.data_type() == ty {
                data.clone()
            } else if matches!((data.data_type(),ty),(Arrow::Timestamp(a,_),Arrow::Timestamp(b,None)) if a==b)
            {
                datafusion::arrow::compute::cast(data, ty).map_err(tl_core::runtime)?
            } else {
                return Err(Error::PlanStale);
            };
            columns.push(value);
        }
        let errors = positions
            .iter()
            .map(|i| self.map.failures.get(i).ok_or(Error::PlanStale))
            .collect::<Result<Vec<_>>>()?;
        columns.push(Arc::new(StringArray::from(vec![self.map.job.as_str(); positions.len()])));
        columns.push(Arc::new(StringArray::from(vec![op; positions.len()])));
        columns.push(Arc::new(StringArray::from_iter_values(errors.iter().map(|(_, m)| m))));
        columns.push(Arc::new(StringArray::from_iter_values(errors.iter().map(|(id, _)| id))));
        let batch = RecordBatch::try_new(self.schema.clone(), columns).map_err(tl_core::runtime)?;
        evaluate(self.predicate.as_ref(), &batch)
    }
}
