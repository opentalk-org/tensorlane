//! What Fieldgraph's SQL has beyond DataFusion's: `map_concat`, `any_value`, and `x IN
//! (SELECT …)` in a SELECT list (DataFusion plans IN subqueries only in filters).

use std::sync::Arc;

use arrow::array::{Array, AsArray, LargeListArray, ListArray, MapArray, UInt32Array};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::DataType;
use arrow::row::{RowConverter, SortField};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, Result, exec_err, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, Expr, JoinType, LogicalPlan, LogicalPlanBuilder, Projection, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility, expr::InSubquery,
};
use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::SessionContext;

pub(crate) fn register(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::new_from_impl(MapConcat {
        signature: Signature::variadic_any(Volatility::Immutable),
    }));
    ctx.register_udf(ScalarUDF::new_from_impl(MapKeys {
        signature: Signature::any(1, Volatility::Immutable),
    }));
    let first_value = datafusion::functions_aggregate::first_last::first_value_udaf();
    ctx.register_udaf(first_value.as_ref().clone().with_aliases(["any_value"]));
    ctx.add_analyzer_rule(Arc::new(InSubqueryInSelect));
}

/// `map_keys(m)`: works on both Arrow `Map` and Fieldgraph's `List<Struct<key, value>>`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct MapKeys {
    signature: Signature,
}

impl ScalarUDFImpl for MapKeys {
    fn name(&self) -> &str {
        "map_keys"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let [dt] = args else {
            return plan_err!("map_keys takes 1 argument");
        };
        match dt {
            DataType::Map(entries, _) => match entries.data_type() {
                DataType::Struct(fields) if !fields.is_empty() => {
                    Ok(DataType::List(fields[0].clone()))
                }
                _ => plan_err!("map_keys: unexpected map entries {entries:?}"),
            },
            DataType::List(item) => match item.data_type() {
                DataType::Struct(fields) => {
                    let (_, f) = fields
                        .find("key")
                        .ok_or_else(|| datafusion::error::DataFusionError::Plan(
                            format!("map_keys: list struct has no 'key' field: {dt:?}"),
                        ))?;
                    Ok(DataType::List(f.clone()))
                }
                _ => plan_err!("map_keys takes a map, got {dt:?}"),
            },
            DataType::LargeList(item) => match item.data_type() {
                DataType::Struct(fields) => {
                    let (_, f) = fields
                        .find("key")
                        .ok_or_else(|| datafusion::error::DataFusionError::Plan(
                            format!("map_keys: list struct has no 'key' field: {dt:?}"),
                        ))?;
                    Ok(DataType::LargeList(f.clone()))
                }
                _ => plan_err!("map_keys takes a map, got {dt:?}"),
            },
            _ => plan_err!("map_keys takes a map, got {dt:?}"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let a = &arrays[0];
        match a.data_type() {
            DataType::Map(entries, _) => {
                let m = a.as_map();
                let DataType::Struct(fields) = entries.data_type() else {
                    return exec_err!("map_keys: invalid map");
                };
                Ok(ColumnarValue::Array(Arc::new(ListArray::try_new(
                    fields[0].clone(),
                    m.offsets().clone(),
                    m.keys().clone(),
                    m.logical_nulls(),
                )?)))
            }
            DataType::List(item) => {
                let l = a.as_list::<i32>();
                let DataType::Struct(fields) = item.data_type() else {
                    return exec_err!("map_keys: expected struct entries");
                };
                let (idx, f) = fields
                    .find("key")
                    .ok_or_else(|| datafusion::error::DataFusionError::Execution("map_keys: missing 'key' field".into()))?;
                let keys = l.values().as_struct().column(idx).clone();
                Ok(ColumnarValue::Array(Arc::new(ListArray::try_new(
                    f.clone(),
                    l.offsets().clone(),
                    keys,
                    l.logical_nulls(),
                )?)))
            }
            DataType::LargeList(item) => {
                let l = a.as_list::<i64>();
                let DataType::Struct(fields) = item.data_type() else {
                    return exec_err!("map_keys: expected struct entries");
                };
                let (idx, f) = fields
                    .find("key")
                    .ok_or_else(|| datafusion::error::DataFusionError::Execution("map_keys: missing 'key' field".into()))?;
                let keys = l.values().as_struct().column(idx).clone();
                Ok(ColumnarValue::Array(Arc::new(LargeListArray::try_new(
                    f.clone(),
                    l.offsets().clone(),
                    keys,
                    l.logical_nulls(),
                )?)))
            }
            dt => exec_err!("map_keys takes a map, got {dt:?}"),
        }
    }
}

/// `map_concat(m1, m2, …)`: every entry of the maps, a key's value from the last map that
/// has it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct MapConcat {
    signature: Signature,
}

impl ScalarUDFImpl for MapConcat {
    fn name(&self) -> &str {
        "map_concat"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [first @ DataType::Map(..), rest @ ..] if rest.iter().all(|t| t == first) => {
                Ok(first.clone())
            }
            _ => plan_err!("map_concat takes maps of one type, got {args:?}"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let maps: Vec<&MapArray> = arrays.iter().map(|a| a.as_map()).collect();
        let Some(first) = maps.first() else {
            return exec_err!("map_concat takes at least one map");
        };
        let entries: Vec<&dyn Array> = maps.iter().map(|m| m.entries() as &dyn Array).collect();
        let entries = arrow::compute::concat(&entries)?;
        let entries = entries.as_struct();
        let keys = RowConverter::new(vec![SortField::new(entries.column(0).data_type().clone())])?
            .convert_columns(&[entries.column(0).clone()])?;
        // Where each map's entries start in `entries`.
        let mut base = Vec::with_capacity(maps.len());
        let mut at = 0;
        for m in &maps {
            base.push(at - m.value_offsets()[0] as usize);
            at += m.entries().len();
        }
        let mut take: Vec<u32> = Vec::new();
        let mut lengths = Vec::with_capacity(n);
        for row in 0..n {
            let start = take.len();
            for (m, b) in maps.iter().zip(&base) {
                if m.is_null(row) {
                    continue;
                }
                let offsets = m.value_offsets();
                for e in offsets[row] as usize..offsets[row + 1] as usize {
                    let e = (e + b) as u32;
                    match take[start..]
                        .iter()
                        .position(|t| keys.row(*t as usize) == keys.row(e as usize))
                    {
                        Some(i) => take[start + i] = e,
                        None => take.push(e),
                    }
                }
            }
            lengths.push(take.len() - start);
        }
        let taken = arrow::compute::take(entries, &UInt32Array::from(take), None)?;
        let DataType::Map(field, sorted) = first.data_type() else {
            return exec_err!("map_concat takes maps");
        };
        let nulls = maps
            .iter()
            .map(|m| m.logical_nulls())
            .reduce(|a, b| arrow::buffer::NullBuffer::union(a.as_ref(), b.as_ref()))
            .flatten();
        Ok(ColumnarValue::Array(Arc::new(MapArray::try_new(
            field.clone(),
            OffsetBuffer::from_lengths(lengths),
            taken.as_struct().clone(),
            nulls,
            *sorted,
        )?)))
    }
}

/// Each uncorrelated `x IN (SELECT …)` of a SELECT list becomes the mark column of a left
/// mark join, as DataFusion does for one inside a filter.
#[derive(Debug)]
struct InSubqueryInSelect;

impl AnalyzerRule for InSubqueryInSelect {
    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        let mut n = 0;
        plan.transform_up_with_subqueries(|plan| {
            let LogicalPlan::Projection(p) = plan else {
                return Ok(Transformed::no(plan));
            };
            if !p.expr.iter().any(has_in_subquery) {
                return Ok(Transformed::no(LogicalPlan::Projection(p)));
            }
            let mut input = p.input;
            let mut exprs = Vec::with_capacity(p.expr.len());
            for e in p.expr {
                let name = e.schema_name().to_string();
                let e = e.transform_up(|e| match e {
                    Expr::InSubquery(InSubquery {
                        expr,
                        subquery,
                        negated,
                    }) if subquery.outer_ref_columns.is_empty() => {
                        n += 1;
                        let alias = format!("__fg_in_{n}");
                        let right =
                            LogicalPlanBuilder::from(Arc::unwrap_or_clone(subquery.subquery))
                                .alias(alias.as_str())?
                                .build()?;
                        let out = Column::new(Some(alias.as_str()), right.schema().field(0).name());
                        input = LogicalPlanBuilder::new_from_arc(input.clone())
                            .join_on(
                                right,
                                JoinType::LeftMark,
                                [Expr::eq(*expr, Expr::Column(out))],
                            )?
                            .build()
                            .map(Arc::new)?;
                        let mark = Expr::Column(Column::new(Some(alias.as_str()), "mark"));
                        Ok(Transformed::yes(if negated { !mark } else { mark }))
                    }
                    e => Ok(Transformed::no(e)),
                })?;
                exprs.push(if e.transformed {
                    e.data.alias_if_changed(name)?
                } else {
                    e.data
                });
            }
            Ok(Transformed::yes(LogicalPlan::Projection(
                Projection::try_new(exprs, input)?,
            )))
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "fg_in_subquery_in_select"
    }
}

fn has_in_subquery(e: &Expr) -> bool {
    e.exists(|e| Ok(matches!(e, Expr::InSubquery(_))))
        .unwrap_or(false)
}
