//! Equal blobs can differ in representation: one is inline and the other a
//! descriptor, or two descriptors state different places for one content. So
//! compare, group and join on the content hash and the length, which a
//! descriptor states without a read.
use super::mixed;
use arrow_array::{
    Array, ArrayRef, FixedSizeBinaryArray, ListArray, StructArray, builder::FixedSizeBinaryBuilder,
    cast::AsArray,
};
use datafusion::{
    arrow::{
        datatypes::{DataType, Field},
        error::ArrowError,
    },
    common::{
        Column, DFSchema, Result, ScalarValue,
        tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion},
    },
    functions_aggregate::expr_fn::first_value,
    logical_expr::{
        Aggregate, ColumnarValue, Distinct, DistinctOn, Expr, ExprSchemable, ExpressionPlacement,
        GroupingSet, LogicalPlan, LogicalPlanBuilder, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
        Signature, Subquery, Volatility, expr_fn::when, expr_rewriter::NamePreserver,
        utils::grouping_set_to_exprlist,
    },
};
use std::sync::{Arc, LazyLock};

const KEY: i32 = 40;
static FUNCTION: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
    Arc::new(ScalarUDF::from(BlobKey { signature: Signature::any(1, Volatility::Immutable) }))
});

/// Rewrite every comparison of a plan that reads a column with descriptors.
/// Any other plan, including one whose blobs are all inline, stays as it is.
pub(crate) fn keyed(plan: LogicalPlan) -> Result<LogicalPlan> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        found |= matches!(node, LogicalPlan::TableScan(_))
            && node.schema().fields().iter().any(|field| referenced(field.data_type()));
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    if !found {
        return Ok(plan);
    }
    plan.transform_up_with_subqueries(|node| {
        let mut scope = DFSchema::empty();
        for input in node.inputs() {
            scope.merge(input.schema());
        }
        let names = NamePreserver::new(&node);
        let node = node.map_expressions(|expr| {
            let name = names.save(&expr);
            Ok(expr.transform_up(|e| compared(e, &scope))?.update_data(|e| name.restore(e)))
        })?;
        let node = match node.data.recompute_schema()? {
            LogicalPlan::Aggregate(all) => grouped(all)?,
            LogicalPlan::Distinct(Distinct::All(input))
                if input.schema().fields().iter().any(|field| referenced(field.data_type())) =>
            {
                let columns = input.schema().columns().into_iter().map(Expr::Column).collect();
                grouped(Aggregate::try_new(input, columns, Vec::new())?)?
            }
            LogicalPlan::Distinct(Distinct::On(DistinctOn {
                on_expr,
                select_expr,
                sort_expr,
                input,
                schema,
            })) => {
                let on_expr: Vec<_> = on_expr.into_iter().map(|e| key(e, &scope)).collect();
                let sort_expr = sort_expr.map(|mut sorts| {
                    for sort in sorts.iter_mut().take(on_expr.len()) {
                        sort.expr = key(sort.expr.clone(), &scope);
                    }
                    sorts
                });
                LogicalPlan::Distinct(Distinct::On(DistinctOn {
                    on_expr,
                    select_expr,
                    sort_expr,
                    input,
                    schema,
                }))
            }
            LogicalPlan::Join(mut join) => {
                for (left, right) in &mut join.on {
                    if carries(left, &scope) && carries(right, &scope) {
                        (*left, *right) = (key(left.clone(), &scope), key(right.clone(), &scope));
                    }
                }
                LogicalPlan::Join(join)
            }
            node => node,
        };
        Ok(Transformed::yes(node))
    })
    .data()
}

/// Only a blob has a 52-byte fixed layout: `bytes` values are `Binary`.
fn referenced(ty: &DataType) -> bool {
    match ty {
        DataType::FixedSizeBinary(52) => true,
        DataType::List(item) => referenced(item.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| referenced(field.data_type())),
        _ => false,
    }
}

fn carries(expr: &Expr, scope: &DFSchema) -> bool {
    expr.get_type(scope).is_ok_and(|ty| referenced(&ty))
}

fn key(expr: Expr, scope: &DFSchema) -> Expr {
    if carries(&expr, scope) { FUNCTION.call(vec![expr]) } else { expr }
}

fn compared(expr: Expr, scope: &DFSchema) -> Result<Transformed<Expr>> {
    use Operator::{Eq, IsDistinctFrom, IsNotDistinctFrom, NotEq};
    let boxed = |expr: Box<Expr>| Box::new(key(*expr, scope));
    let every = |exprs: Vec<Expr>| exprs.into_iter().map(|e| key(e, scope)).collect::<Vec<_>>();
    let changed = match expr {
        Expr::BinaryExpr(mut test)
            if matches!(test.op, Eq | NotEq | IsDistinctFrom | IsNotDistinctFrom)
                && carries(&test.left, scope)
                && carries(&test.right, scope) =>
        {
            (test.left, test.right) = (boxed(test.left), boxed(test.right));
            Expr::BinaryExpr(test)
        }
        Expr::InList(mut test) if carries(&test.expr, scope) => {
            (test.expr, test.list) = (boxed(test.expr), every(test.list));
            Expr::InList(test)
        }
        Expr::InSubquery(mut test) if carries(&test.expr, scope) => {
            (test.expr, test.subquery) = (boxed(test.expr), keyed_rows(test.subquery)?);
            Expr::InSubquery(test)
        }
        Expr::SetComparison(mut test) if matches!(test.op, Eq | NotEq) && carries(&test.expr, scope) => {
            (test.expr, test.subquery) = (boxed(test.expr), keyed_rows(test.subquery)?);
            Expr::SetComparison(test)
        }
        Expr::Case(mut case) if case.expr.as_deref().is_some_and(|e| carries(e, scope)) => {
            case.expr = case.expr.map(boxed);
            case.when_then_expr = case.when_then_expr.into_iter().map(|(w, then)| (boxed(w), then)).collect();
            Expr::Case(case)
        }
        Expr::ScalarFunction(f) if f.name() == "nullif" && f.args.iter().all(|e| carries(e, scope)) => {
            let none = ScalarValue::try_from(&f.args[0].get_type(scope)?)?;
            let [value, other] = <[Expr; 2]>::try_from(f.args).map_err(|_| {
                datafusion::common::DataFusionError::Plan("nullif needs two arguments".into())
            })?;
            let same = key(value.clone(), scope).eq(key(other, scope));
            when(same, Expr::Literal(none, None)).otherwise(value)?
        }
        // These look a value up. Others return items and must keep them.
        Expr::ScalarFunction(mut f)
            if matches!(
                f.name(),
                "array_has" | "array_has_all" | "array_has_any" | "array_position" | "array_positions"
            ) && f.args.iter().any(|e| carries(e, scope)) =>
        {
            f.args = every(f.args);
            Expr::ScalarFunction(f)
        }
        Expr::AggregateFunction(mut f)
            if f.func.name() == "count" && f.params.distinct
                || matches!(f.func.name(), "approx_distinct" | "grouping") =>
        {
            f.params.args = every(f.params.args);
            Expr::AggregateFunction(f)
        }
        Expr::WindowFunction(mut f) => {
            f.params.partition_by = every(f.params.partition_by);
            if f.params.distinct && f.fun.name() == "count" {
                f.params.args = every(f.params.args);
            }
            Expr::WindowFunction(f)
        }
        expr => return Ok(Transformed::no(expr)),
    };
    Ok(Transformed::yes(changed))
}

/// The single column of a compared subquery, as keys.
fn keyed_rows(subquery: Subquery) -> Result<Subquery> {
    let rows = subquery.subquery.clone();
    let value = key(Expr::Column(rows.schema().columns().remove(0)), rows.schema());
    let rows = LogicalPlanBuilder::from(rows).project([value.alias("__blob_key")])?.build()?;
    Ok(subquery.with_plan(Arc::new(rows)))
}

/// Group by the key and return one of the equal values with every group.
fn grouped(all: Aggregate) -> Result<LogicalPlan> {
    let scope = all.input.schema().clone();
    let values: Vec<Expr> = grouping_set_to_exprlist(&all.group_expr)?.into_iter().cloned().collect();
    if !values.iter().any(|value| carries(value, &scope)) {
        return Ok(LogicalPlan::Aggregate(all));
    }
    let sets = matches!(all.group_expr[..], [Expr::GroupingSet(_)]);
    let every = |exprs: Vec<Expr>| exprs.into_iter().map(|e| key(e, &scope)).collect::<Vec<_>>();
    let group = all.group_expr.into_iter().map(|expr| match expr {
        Expr::GroupingSet(GroupingSet::Rollup(exprs)) => Expr::GroupingSet(GroupingSet::Rollup(every(exprs))),
        Expr::GroupingSet(GroupingSet::Cube(exprs)) => Expr::GroupingSet(GroupingSet::Cube(every(exprs))),
        Expr::GroupingSet(GroupingSet::GroupingSets(sets)) => {
            Expr::GroupingSet(GroupingSet::GroupingSets(sets.into_iter().map(every).collect()))
        }
        expr => key(expr, &scope),
    });
    let mut results = all.aggr_expr;
    let first = all.schema.fields().len();
    let mut kept = Vec::new();
    for (i, value) in values.iter().enumerate().filter(|(_, value)| carries(value, &scope)) {
        kept.push(i);
        results.push(first_value(value.clone().unalias(), Vec::new()).alias(format!("__blob_value{i}")));
    }
    let plan = LogicalPlan::Aggregate(Aggregate::try_new(all.input, group.collect(), results)?);
    let columns = plan.schema().columns();
    let named = all.schema.iter().enumerate().map(|(i, (relation, field))| {
        let column = |i: usize| Expr::Column(Column::clone(&columns[i]));
        let value = match kept.iter().position(|&k| k == i) {
            None => column(i),
            // A set that leaves the column out has no value for it.
            Some(at) if sets => {
                let none = ScalarValue::try_from(field.data_type())?;
                when(column(i).is_null(), Expr::Literal(none, None)).otherwise(column(first + at))?
            }
            Some(at) => column(first + at),
        };
        Ok(value.alias_qualified(relation.cloned(), field.name()))
    });
    let named = named.collect::<Result<Vec<_>>>()?;
    LogicalPlanBuilder::from(plan).project(named)?.build()
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct BlobKey {
    signature: Signature,
}

impl ScalarUDFImpl for BlobKey {
    fn name(&self) -> &str {
        "__blob_key"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(key_type(&args[0]))
    }
    /// Follow a record field to its scan. Left in place around an extracted
    /// field, a join key would lose the qualifier that its output is named by.
    fn placement(&self, args: &[ExpressionPlacement]) -> ExpressionPlacement {
        match args {
            [ExpressionPlacement::MoveTowardsLeafNodes] => ExpressionPlacement::MoveTowardsLeafNodes,
            _ => ExpressionPlacement::KeepInPlace,
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(match &args.args[0] {
            ColumnarValue::Array(values) => ColumnarValue::Array(hashed(values)?),
            ColumnarValue::Scalar(value) => {
                ColumnarValue::Scalar(ScalarValue::try_from_array(&hashed(&value.to_array()?)?, 0)?)
            }
        })
    }
}

/// Both sides of a comparison get the same type, whatever they allow.
fn key_type(ty: &DataType) -> DataType {
    let field = |field: &Field| Arc::new(Field::new(field.name(), key_type(field.data_type()), true));
    match ty {
        ty if *ty == mixed() || *ty == DataType::FixedSizeBinary(52) => DataType::FixedSizeBinary(KEY),
        DataType::List(item) => DataType::List(field(item)),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(|f| field(f)).collect()),
        ty => ty.clone(),
    }
}

fn hashed(values: &ArrayRef) -> std::result::Result<ArrayRef, ArrowError> {
    Ok(match (values.data_type(), key_type(values.data_type())) {
        (DataType::FixedSizeBinary(52), _) => Arc::new(stated(values.as_fixed_size_binary())?),
        (ty, _) if *ty == mixed() => Arc::new(digests(values.as_struct())?),
        (DataType::List(_), DataType::List(item)) => {
            let list = values.as_list::<i32>();
            let items = hashed(list.values())?;
            Arc::new(ListArray::try_new(item, list.offsets().clone(), items, list.nulls().cloned())?)
        }
        (DataType::Struct(_), DataType::Struct(fields)) => {
            let record = values.as_struct();
            let columns = record.columns().iter().map(hashed).collect::<std::result::Result<_, _>>()?;
            Arc::new(StructArray::try_new(fields, columns, record.nulls().cloned())?)
        }
        _ => values.clone(),
    })
}

/// A descriptor holds the hash, 12 bytes that say where the content is, and the length.
fn content(file: &[u8]) -> [u8; KEY as usize] {
    let mut key = [0; KEY as usize];
    key[..32].copy_from_slice(&file[..32]);
    key[32..].copy_from_slice(&file[44..]);
    key
}

fn stated(files: &FixedSizeBinaryArray) -> std::result::Result<FixedSizeBinaryArray, ArrowError> {
    let mut out = FixedSizeBinaryBuilder::with_capacity(files.len(), KEY);
    for file in files {
        match file {
            Some(file) => out.append_value(content(file))?,
            None => out.append_null(),
        }
    }
    Ok(out.finish())
}

fn digests(pair: &StructArray) -> std::result::Result<FixedSizeBinaryArray, ArrowError> {
    let (inline, files) = (pair.column(0).as_binary::<i32>(), pair.column(1).as_fixed_size_binary());
    let mut out = FixedSizeBinaryBuilder::with_capacity(pair.len(), KEY);
    for row in 0..pair.len() {
        if pair.is_valid(row) && inline.is_valid(row) {
            let value = inline.value(row);
            let mut key = [0; KEY as usize];
            key[..32].copy_from_slice(blake3::hash(value).as_bytes());
            key[32..].copy_from_slice(&(value.len() as u64).to_le_bytes());
            out.append_value(key)?;
        } else if pair.is_valid(row) && files.is_valid(row) {
            out.append_value(content(files.value(row)))?;
        } else {
            out.append_null();
        }
    }
    Ok(out.finish())
}
