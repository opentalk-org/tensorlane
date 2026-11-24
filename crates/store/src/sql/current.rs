//! `__fg_current(value, recipe, 'v')`: the value where the cell's recipe is the current one,
//! else NULL. A function (not `CASE`) so the column keeps its field metadata, which tells
//! clients how to rebuild values.

use std::sync::Arc;

use arrow::array::{Array, BooleanArray, new_null_array};
use arrow::compute::kernels::zip::zip;
use arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{Result, ScalarValue, exec_err};
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
struct Current {
    signature: Signature,
}

impl ScalarUDFImpl for Current {
    fn name(&self) -> &str {
        "__fg_current"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(
            args.arg_fields[0].as_ref().clone().with_nullable(true),
        ))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let [value, recipe, current] = args.args.as_slice() else {
            return exec_err!("__fg_current takes 3 arguments");
        };
        let ColumnarValue::Scalar(ScalarValue::Utf8(Some(current))) = current else {
            return exec_err!("__fg_current needs a recipe literal");
        };
        let value = value.to_array(n)?;
        let recipe = recipe.to_array(n)?;
        let current = fg_core::Key::from_hex(current).map(|k| k.stored());
        let keep = BooleanArray::from(
            (0..n)
                .map(|i| current.is_some() && crate::tables::key_at(recipe.as_ref(), i) == current)
                .collect::<Vec<_>>(),
        );
        let nulls = new_null_array(value.data_type(), n);
        Ok(ColumnarValue::Array(zip(&keep, &value, &nulls)?))
    }
}

pub(crate) fn udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(Current {
        signature: Signature::any(3, Volatility::Immutable),
    })
}

/// `filter` with each comparison of a computed column with literals (`=`, `<`, `BETWEEN`,
/// `IN`, and `OR`s of them) on `__fg_current(value, recipe, 'v')` turned into the same
/// comparison on `value` beside `recipe = v`, so that Lance answers it from the column's
/// index. Both are false or NULL wherever the cell's recipe is not the current one.
pub(crate) fn unwrap_current(filter: Expr) -> Expr {
    use datafusion::logical_expr::{BinaryExpr, Operator};

    match filter {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => unwrap_current(*left).and(unwrap_current(*right)),
        other => match split(&other) {
            Some((on_value, check)) => on_value.and(check),
            None => other,
        },
    }
}

/// A comparison of one computed column with literals as the comparison on its value and
/// the check of its recipe.
fn split(e: &Expr) -> Option<(Expr, Expr)> {
    use datafusion::logical_expr::expr::{Between, InList};
    use datafusion::logical_expr::{BinaryExpr, Operator};

    let literal = |e: &Expr| matches!(e, Expr::Literal(..));
    match e {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Or,
            right,
        }) => {
            let (l, check) = split(left)?;
            let (r, other) = split(right)?;
            (check == other).then(|| (l.or(r), check))
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if matches!(
                op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
            ) && literal(right) =>
        {
            let (value, check) = current_of(left)?;
            Some((
                Expr::BinaryExpr(BinaryExpr::new(value, *op, right.clone())),
                check,
            ))
        }
        Expr::Between(b) if literal(&b.low) && literal(&b.high) => {
            let (value, check) = current_of(&b.expr)?;
            let between = Between::new(value, b.negated, b.low.clone(), b.high.clone());
            Some((Expr::Between(between), check))
        }
        Expr::InList(l) if l.list.iter().all(literal) => {
            let (value, check) = current_of(&l.expr)?;
            Some((
                Expr::InList(InList::new(value, l.list.clone(), l.negated)),
                check,
            ))
        }
        _ => None,
    }
}

/// For `__fg_current(value, recipe, 'v')`: `value` and `recipe = v` (as stored).
fn current_of(e: &Expr) -> Option<(Box<Expr>, Expr)> {
    let Expr::ScalarFunction(f) = e else {
        return None;
    };
    if f.func.name() != "__fg_current" {
        return None;
    }
    let [
        value,
        recipe,
        Expr::Literal(ScalarValue::Utf8(Some(hex)), _),
    ] = f.args.as_slice()
    else {
        return None;
    };
    let stored = fg_core::Key::from_hex(hex)?.stored();
    let check = recipe.clone().eq(Expr::Literal(
        ScalarValue::FixedSizeBinary(16, Some(stored.0.to_vec())),
        None,
    ));
    Some((Box::new(value.clone()), check))
}
