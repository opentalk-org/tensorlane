//! `__fg_current(value, recipe, 'v')`: the value where the cell's recipe is the current one,
//! else NULL. A function (not `CASE`) so the column keeps its field metadata, which tells
//! clients how to rebuild values. Kept from `S/sql/current.rs`, + `current` (UA082).

use std::{collections::BTreeMap, sync::Arc};

use arrow::{
    array::{Array, BooleanArray, new_null_array},
    compute::kernels::zip::zip,
    datatypes::{DataType, FieldRef},
};
use datafusion::{
    common::{Result, ScalarValue, exec_err},
    logical_expr::{
        BinaryExpr, ColumnarValue, Expr, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
        ScalarUDFImpl, Signature, Volatility,
        expr::{Between, InList},
    },
};
use fg_core::{Key, StoredKey};

use crate::catalog::records::RecipeRow;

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
        let (value, recipe) = (value.to_array(n)?, recipe.to_array(n)?);
        let allowed: Vec<StoredKey> = current
            .split(',')
            .filter_map(|hex| Key::from_hex(hex.trim()).map(StoredKey::from))
            .collect();
        let keep = BooleanArray::from(
            (0..n)
                .map(|i| {
                    !allowed.is_empty()
                        && crate::tables::columns::key_at(recipe.as_ref(), i)
                            .is_some_and(|k| allowed.contains(&k))
                })
                .collect::<Vec<_>>(),
        );
        Ok(ColumnarValue::Array(zip(
            &keep,
            &value,
            &new_null_array(value.data_type(), n),
        )?))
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
/// index.
pub(crate) fn unwrap_current(filter: Expr) -> Expr {
    match filter {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => unwrap_current(*left).and(unwrap_current(*right)),
        other => split(&other).map_or(other, |(on_value, check)| on_value.and(check)),
    }
}

/// An `OR` splits when both sides check the same recipe.
fn split(e: &Expr) -> Option<(Expr, Expr)> {
    use Operator::*;
    let literal = |e: &Expr| matches!(e, Expr::Literal(..));
    match e {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Or,
            right,
        }) => split(left)
            .zip(split(right))
            .filter(|((_, a), (_, b))| a == b)
            .map(|((l, c), (r, _))| (l.or(r), c)),
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: op @ (Eq | NotEq | Lt | LtEq | Gt | GtEq),
            right,
        }) if literal(right) => current_of(left)
            .map(|(v, c)| (Expr::BinaryExpr(BinaryExpr::new(v, *op, right.clone())), c)),
        Expr::Between(b) if literal(&b.low) && literal(&b.high) => {
            current_of(&b.expr).map(|(v, c)| {
                (
                    Expr::Between(Between::new(v, b.negated, b.low.clone(), b.high.clone())),
                    c,
                )
            })
        }
        Expr::InList(l) if l.list.iter().all(literal) => current_of(&l.expr)
            .map(|(v, c)| (Expr::InList(InList::new(v, l.list.clone(), l.negated)), c)),
        _ => None,
    }
}

/// For `__fg_current(value, recipe, 'v1,v2,...')`: `value` and `recipe = v` (or `recipe IN (...)`).
fn current_of(e: &Expr) -> Option<(Box<Expr>, Expr)> {
    let Expr::ScalarFunction(f) = e else {
        return None;
    };
    let [
        value,
        recipe,
        Expr::Literal(ScalarValue::Utf8(Some(hex_list)), _),
    ] = f.args.as_slice()
    else {
        return None;
    };
    if f.func.name() != "__fg_current" {
        return None;
    }
    let stored: Vec<Vec<u8>> = hex_list
        .split(',')
        .filter_map(|h| Key::from_hex(h.trim()).map(|k| StoredKey::from(k).0.to_vec()))
        .collect();
    if stored.is_empty() {
        return None;
    }
    let check = if stored.len() == 1 {
        recipe.clone().eq(Expr::Literal(
            ScalarValue::FixedSizeBinary(16, Some(stored.into_iter().next().unwrap())),
            None,
        ))
    } else {
        Expr::InList(InList::new(
            Box::new(recipe.clone()),
            stored
                .into_iter()
                .map(|b| Expr::Literal(ScalarValue::FixedSizeBinary(16, Some(b)), None))
                .collect(),
            false,
        ))
    };
    Some((Box::new(value.clone()), check))
}

/// The current-definition rows: per (table, column) the latest of the catalog recipes and the
/// client's unplanned ones (§2.5 `ProjectHost::sql` `recipes`), the later definition winning;
/// an unplanned row wins a tie. Removed columns (`RecipeRow::removed`) stay out.
pub(crate) fn current(recipes: &[RecipeRow], unplanned: &[RecipeRow]) -> Vec<RecipeRow> {
    let mut latest: BTreeMap<(&str, &str), &RecipeRow> = BTreeMap::new();
    for (r, client) in recipes
        .iter()
        .map(|r| (r, false))
        .chain(unplanned.iter().map(|r| (r, true)))
    {
        let k = (r.table_name.as_str(), r.column.as_str());
        if !latest
            .get(&k)
            .is_some_and(|old| old.defined > r.defined || (old.defined == r.defined && !client))
        {
            latest.insert(k, r);
        }
    }
    latest
        .into_values()
        .filter(|r| !r.removed())
        .cloned()
        .collect()
}
