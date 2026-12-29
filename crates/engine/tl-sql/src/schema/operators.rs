//! How binary operators of the SQL text become expressions.
use datafusion::{
    arrow::datatypes::DataType as Arrow,
    common::{DFSchema, Result},
    logical_expr::{
        ExprSchemable,
        planner::{ExprPlanner, PlannerResult, RawBinaryExpr},
    },
    sql::sqlparser::ast::BinaryOperator as Op,
};

/// The upstream JSON planner returns a union for ->. Tensorlane exposes
/// raw JSON text for -> and uses the upstream unquoted text for ->>.
#[derive(Debug)]
pub(super) struct JsonText;
impl ExprPlanner for JsonText {
    fn plan_binary_op(&self, expr: RawBinaryExpr, _: &DFSchema) -> Result<PlannerResult<RawBinaryExpr>> {
        if expr.op == Op::Arrow {
            let function = datafusion_functions_json::udfs::json_get_json_udf();
            Ok(PlannerResult::Planned(function.call(vec![expr.left, expr.right])))
        } else {
            Ok(PlannerResult::Original(expr))
        }
    }
}

/// Numbers have 64 bits. `length(..)`, `extract(..)` and tensor elements give
/// narrower ones, whose product wraps around or loses digits. `row_number()`
/// and others are unsigned, so `1 - 2` wraps around as well.
#[derive(Debug)]
pub(super) struct Wide;
impl ExprPlanner for Wide {
    fn plan_binary_op(
        &self,
        mut expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        if matches!(expr.op, Op::Plus | Op::Minus | Op::Multiply | Op::Divide | Op::Modulo)
            // A date and a number of days keep their own rule.
            && [&expr.left, &expr.right].iter().all(|e| e.get_type(schema).is_ok_and(|ty| ty.is_numeric()))
        {
            for side in [&mut expr.left, &mut expr.right] {
                let wide = match side.get_type(schema)? {
                    Arrow::Int64 | Arrow::Float64 => continue,
                    ty if ty.is_integer() => Arrow::Int64,
                    ty if ty.is_floating() => Arrow::Float64,
                    _ => continue,
                };
                *side = std::mem::take(side).cast_to(&wide, schema)?;
            }
        }
        Ok(PlannerResult::Original(expr))
    }
}
