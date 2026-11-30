//! The SQL functions and rewrites DataFusion lacks: `map_concat`, JSON `->` and `->>` on string
//! columns, and `x IN (subquery)` outside a filter.

use crate::Ctx;
use arrow_array::{Array, ArrayRef, MapArray, StringArray, StructArray, cast::AsArray};
use arrow_schema::DataType;
use datafusion::arrow::compute::interleave;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema, ScalarValue};
use datafusion::error::Result as DfResult;
use datafusion::execution::FunctionRegistry;
use datafusion::functions_aggregate::expr_fn::array_agg;
use datafusion::functions_nested::expr_fn::array_has;
use datafusion::logical_expr::expr::InSubquery;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{ColumnarValue, ExprSchemable, ScalarFunctionArgs, ScalarUDF};
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Subquery};
use datafusion::logical_expr::{ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::BinaryOperator;
use fg_model::Result;
use lance::deps::datafusion;
use serde_json::Value;
use std::sync::Arc;

pub(crate) fn register(ctx: &mut SessionContext) -> Result<()> {
    SessionContext::register_udf(ctx, ScalarUDF::from(MapConcat::default()));
    SessionContext::register_udf(ctx, ScalarUDF::from(JsonGet::Json));
    SessionContext::register_udf(ctx, ScalarUDF::from(JsonGet::Text));
    ctx.register_expr_planner(Arc::new(JsonArrows)).ctx("sql")?;
    ctx.add_analyzer_rule(Arc::new(InListOfSubquery));
    Ok(())
}

/// `map_concat(a, b, …)`: the entries of every map; a later map wins a key.
#[derive(Debug, PartialEq, Eq, Hash)]
struct MapConcat(Signature);

impl Default for MapConcat {
    fn default() -> Self {
        MapConcat(Signature::variadic_any(Volatility::Immutable))
    }
}

impl ScalarUDFImpl for MapConcat {
    fn name(&self) -> &str {
        "map_concat"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, args: &[DataType]) -> DfResult<DataType> {
        Ok(args[0].clone())
    }
    fn invoke_with_args(&self, a: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let maps = ColumnarValue::values_to_arrays(&a.args)?;
        let maps: Vec<&MapArray> = maps.iter().map(|m| m.as_map()).collect();
        let (mut picks, mut offsets, mut nulls) = (vec![], vec![0i32], vec![]);
        for row in 0..a.number_rows {
            let mut entries: Vec<(ScalarValue, (usize, usize))> = vec![];
            for (m, map) in maps.iter().enumerate() {
                for e in map.value_offsets()[row] as usize..map.value_offsets()[row + 1] as usize {
                    let key = ScalarValue::try_from_array(map.keys(), e)?;
                    entries.retain(|(k, _)| *k != key);
                    entries.push((key, (m, e)));
                }
            }
            nulls.push(maps.iter().all(|m| m.is_valid(row)));
            picks.extend(entries.into_iter().map(|e| e.1));
            offsets.push(picks.len() as i32);
        }
        let column = |f: fn(&MapArray) -> &ArrayRef| -> DfResult<ArrayRef> {
            Ok(interleave(
                &maps.iter().map(|m| f(m).as_ref()).collect::<Vec<_>>(),
                &picks,
            )?)
        };
        let DataType::Map(field, sorted) = a.return_field.data_type().clone() else {
            unreachable!("map_concat returns a map")
        };
        let DataType::Struct(fields) = field.data_type().clone() else {
            unreachable!("map entries are structs")
        };
        let entries = StructArray::try_new(
            fields,
            vec![column(MapArray::keys)?, column(MapArray::values)?],
            None,
        )?;
        let offsets = arrow_buffer::OffsetBuffer::new(offsets.into());
        let map = MapArray::try_new(field, offsets, entries, Some(nulls.into()), sorted)?;
        Ok(ColumnarValue::Array(Arc::new(map)))
    }
}

/// `json -> key` and `json ->> key` on string columns.
#[derive(Debug, PartialEq, Eq, Hash)]
enum JsonGet {
    /// `->`: the value as JSON text.
    Json,
    /// `->>`: a string value unquoted, other values as JSON text, null as null.
    Text,
}

impl ScalarUDFImpl for JsonGet {
    fn name(&self) -> &str {
        match self {
            JsonGet::Json => "fg_json_get",
            JsonGet::Text => "fg_json_get_text",
        }
    }
    fn signature(&self) -> &Signature {
        static ANY: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| Signature::any(2, Volatility::Immutable));
        &ANY
    }
    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, a: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let args = ColumnarValue::values_to_arrays(&a.args)?;
        let docs = datafusion::arrow::compute::cast(&args[0], &DataType::Utf8)?;
        let keys = datafusion::arrow::compute::cast(&args[1], &DataType::Utf8)?;
        let (docs, keys) = (docs.as_string::<i32>(), keys.as_string::<i32>());
        let get = |(doc, key): (Option<&str>, Option<&str>)| {
            let doc: Value = serde_json::from_str(doc?).ok()?;
            let key = key?;
            let v = match &doc {
                Value::Array(a) => a.get(key.parse::<usize>().ok()?)?,
                d => d.get(key)?,
            };
            match (v, self) {
                (Value::String(s), JsonGet::Text) => Some(s.clone()),
                (Value::Null, JsonGet::Text) => None,
                (v, _) => Some(v.to_string()),
            }
        };
        let out: StringArray = docs.iter().zip(keys.iter()).map(get).collect();
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

#[derive(Debug)]
struct JsonArrows;

impl ExprPlanner for JsonArrows {
    fn plan_binary_op(
        &self,
        e: RawBinaryExpr,
        schema: &DFSchema,
    ) -> DfResult<PlannerResult<RawBinaryExpr>> {
        let text = matches!(
            e.left.get_type(schema)?,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        );
        let udf = match (&e.op, text) {
            (BinaryOperator::Arrow, true) => JsonGet::Json,
            (BinaryOperator::LongArrow, true) => JsonGet::Text,
            _ => return Ok(PlannerResult::Original(e)),
        };
        Ok(PlannerResult::Planned(
            ScalarUDF::from(udf).call(vec![e.left, e.right]),
        ))
    }
}

/// DataFusion plans `x IN (subquery)` only as a filter's join. In a projection (`CASE WHEN x IN
/// (...)`), an uncorrelated one becomes `array_has((SELECT array_agg(c) FROM ...), x)`, a scalar
/// subquery DataFusion joins once.
#[derive(Debug)]
struct InListOfSubquery;

impl AnalyzerRule for InListOfSubquery {
    fn name(&self) -> &str {
        "in_list_of_subquery"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> DfResult<LogicalPlan> {
        let rewrite = |e: Expr| -> DfResult<Transformed<Expr>> {
            let Expr::InSubquery(InSubquery {
                expr,
                subquery,
                negated,
            }) = e
            else {
                return Ok(Transformed::no(e));
            };
            if !subquery.outer_ref_columns.is_empty() {
                return Ok(Transformed::no(Expr::InSubquery(InSubquery {
                    expr,
                    subquery,
                    negated,
                })));
            }
            let values = Expr::Column(Column::from(subquery.subquery.schema().qualified_field(0)));
            let list = LogicalPlanBuilder::from(subquery.subquery.as_ref().clone())
                .aggregate(Vec::<Expr>::new(), vec![array_agg(values)])?
                .build()?;
            let list = Expr::ScalarSubquery(Subquery {
                subquery: Arc::new(list),
                ..subquery
            });
            let has = array_has(list, *expr);
            Ok(Transformed::yes(if negated { !has } else { has }))
        };
        let projections = |node: LogicalPlan| match node {
            LogicalPlan::Projection(_) => {
                let same_name = |e: Expr| {
                    let name = e.schema_name().to_string();
                    e.transform_up(rewrite)?
                        .map_data(|new| new.alias_if_changed(name))
                };
                node.map_expressions(same_name)?
                    .map_data(|p| p.recompute_schema())
            }
            node => Ok(Transformed::no(node)),
        };
        Ok(plan.transform_up(projections)?.data)
    }
}

#[cfg(test)]
#[path = "tests/functions.rs"]
mod tests;
