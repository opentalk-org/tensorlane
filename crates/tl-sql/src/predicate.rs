//! `IN` and `EXISTS` subqueries as values. DataFusion plans them only as the
//! conditions of a `WHERE`, and there its mark join knows no NULL.
use datafusion::{
    common::{
        Column, DFSchema, DataFusionError, Result, ScalarValue,
        tree_node::{Transformed, TransformedResult, TreeNode},
    },
    execution::SessionState,
    functions_aggregate::expr_fn::count,
    logical_expr::{
        BinaryExpr, Expr, ExprSchemable, Filter, LogicalPlan, LogicalPlanBuilder, Operator,
        expr_fn::{exists, scalar_subquery, when},
        expr_rewriter::NamePreserver,
        utils::split_conjunction,
    },
    optimizer::{OptimizerRule, decorrelate_predicate_subquery::DecorrelatePredicateSubquery},
    prelude::{col, lit},
};
use std::sync::Arc;

/// A decision reads its target in position order. A subquery is planned as a
/// join, which does not keep that order.
pub(super) fn decisions(plan: LogicalPlan) -> Result<LogicalPlan> {
    // A subquery can read only constants. Use the planned expression, not the
    // presence of a stored table, to decide whether to sort.
    let scalar = |e: &Expr| e.exists(|e| Ok(matches!(e, Expr::ScalarSubquery(_))));
    let joined = plan.exists(|node| {
        Ok(matches!(node, LogicalPlan::Join(_))
            || node.expressions().iter().any(|e| scalar(e).unwrap_or(true)))
    })?;
    if !joined {
        return Ok(plan);
    }
    LogicalPlanBuilder::from(plan).sort([col("_pos").sort(true, false)])?.build()
}

fn is_test(expr: &Expr) -> bool {
    matches!(expr, Expr::InSubquery(_) | Expr::Exists(_))
}

fn has_test(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    for expr in plan.expressions() {
        found |= expr.exists(|e| Ok(is_test(e)))?;
    }
    Ok(found)
}

/// Join every `IN` or `EXISTS` that is read as a value once to the input of
/// its operator, without rescanning that input or multiplying its rows.
pub(super) fn marked(plan: LogicalPlan, state: &SessionState) -> Result<LogicalPlan> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        found |= has_test(node)?;
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    })?;
    if !found {
        return Ok(plan);
    }
    plan.transform_up_with_subqueries(|node| {
        // A rewritten input can have become nullable.
        let node = node.recompute_schema()?;
        if !has_test(&node)? {
            return Ok(Transformed::yes(node));
        }
        match node {
            LogicalPlan::Filter(filter) if !excludes(&filter.predicate)? => {
                let predicate = condition(filter.predicate, true, filter.input.schema())?;
                Ok(LogicalPlan::Filter(Filter::try_new(predicate, filter.input)?))
            }
            LogicalPlan::Join(_) => Ok(node),
            _ => values(node, state),
        }
        .map(Transformed::yes)
    })
    .data()
}

/// Whether an `IN` that can end up negated has no NULL-aware anti join. That
/// join compares one pair of columns, so a correlated subquery is too much.
/// For a constant on the left, its NULL rows would be filtered out first.
fn excludes(predicate: &Expr) -> Result<bool> {
    let excluded = |e: &Expr| {
        matches!(e, Expr::InSubquery(test)
            if !test.subquery.outer_ref_columns.is_empty() || !test.expr.any_column_refs())
    };
    for term in split_conjunction(predicate) {
        let plain = matches!(term, Expr::InSubquery(test) if !test.negated);
        if !plain && term.exists(|e| Ok(excluded(e)))? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `WHERE` drops UNKNOWN like FALSE, so a plain test needs no NULL there and
/// keeps its cheaper join. So does `NOT IN` as a condition of its own.
fn condition(expr: Expr, alone: bool, scope: &DFSchema) -> Result<Expr> {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op: op @ (Operator::And | Operator::Or), right }) => {
            let alone = alone && op == Operator::And;
            let left = condition(*left, alone, scope)?;
            let right = condition(*right, alone, scope)?;
            Ok(Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right))))
        }
        Expr::Not(inner) if alone && is_test(&inner) => Ok(Expr::Not(inner)),
        Expr::InSubquery(test) if alone || !test.negated => Ok(Expr::InSubquery(test)),
        Expr::Exists(test) if alone => Ok(Expr::Exists(test)),
        expr => expr.transform_up(|e| nullable(e, scope)).data()?.transform_up(counted).data(),
    }
}

/// Every row reads the same answer from an uncorrelated `EXISTS`, so count at
/// most one row once. A mark join would keep no column of that subquery, and
/// DataFusion 55 then loses the name of the mark.
fn counted(expr: Expr) -> Result<Transformed<Expr>> {
    let Expr::Exists(test) = &expr else { return Ok(Transformed::no(expr)) };
    if !test.subquery.outer_ref_columns.is_empty() {
        return Ok(Transformed::no(expr));
    }
    let rows = LogicalPlanBuilder::from(test.subquery.subquery.clone())
        .limit(0, Some(1))?
        .aggregate(Vec::<Expr>::new(), [count(lit(1))])?
        .build()?;
    let found = scalar_subquery(Arc::new(rows));
    Ok(Transformed::yes(if test.negated { found.eq(lit(0_i64)) } else { found.gt(lit(0_i64)) }))
}

fn values(node: LogicalPlan, state: &SessionState) -> Result<LogicalPlan> {
    let names = NamePreserver::new(&node);
    let columns = node.schema().columns();
    let [input] = node.inputs()[..] else {
        return Err(DataFusionError::Plan("IN and EXISTS subqueries need one input here".into()));
    };
    let mut input = input.clone();
    let mut exprs = Vec::new();
    for expr in node.expressions() {
        let name = names.save(&expr);
        let expr = expr.transform_up(|e| nullable(e, input.schema())).data()?.transform_up(counted).data()?;
        let expr = expr.transform_up(|e| {
            if !is_test(&e) {
                return Ok(Transformed::no(e));
            }
            let (joined, mark) = mark(e, input.clone(), state)?;
            input = joined;
            Ok(Transformed::yes(mark))
        });
        exprs.push(name.restore(expr.data()?));
    }
    let plan = node.with_new_exprs(exprs, vec![input])?;
    if plan.schema().fields().len() == columns.len() {
        return Ok(plan);
    }
    LogicalPlanBuilder::from(plan).project(columns.into_iter().map(Expr::from))?.build()
}

// DataFusion exposes its mark-join rule for embedded filter expressions. Ask
// it to rewrite one, then read the mark. Neither the enclosing filter nor the
// projection hiding marks executes.
fn mark(test: Expr, input: LogicalPlan, state: &SessionState) -> Result<(LogicalPlan, Expr)> {
    let kept = input.schema().columns();
    let filter = LogicalPlan::Filter(Filter::try_new(test.is_not_null(), Arc::new(input))?);
    let marked = match DecorrelatePredicateSubquery::new().rewrite(filter, state)?.data {
        LogicalPlan::Projection(view) => Arc::unwrap_or_clone(view.input),
        other => other,
    };
    if let LogicalPlan::Filter(filter) = marked
        && let Expr::IsNotNull(mark) = filter.predicate
        && !mark.exists(|e| Ok(is_test(e)))?
    {
        // Later rules drop the qualifier that tells two marks apart.
        let name = state.execution_props().alias_generator.next("__subquery_mark");
        let mut columns: Vec<_> = kept.into_iter().map(Expr::from).collect();
        columns.push(mark.alias(name.clone()));
        let input = LogicalPlanBuilder::from(filter.input).project(columns)?.build()?;
        return Ok((input, Expr::Column(Column::new_unqualified(name))));
    }
    Err(DataFusionError::Plan("this correlated subquery is supported only in WHERE".into()))
}

// DataFusion 55 mark joins give a two-valued match. IN also needs UNKNOWN
// when no match was found and at least one comparison was NULL. An empty
// subquery always yields FALSE, including for a NULL left operand.
fn nullable(expr: Expr, scope: &DFSchema) -> Result<Transformed<Expr>> {
    let Expr::InSubquery(mut test) = expr else { return Ok(Transformed::no(expr)) };
    let rows = &test.subquery.subquery;
    let mut terms = Vec::new();
    if test.expr.nullable(scope)? {
        terms.push(test.expr.as_ref().clone().is_null().and(exists(rows.clone())));
    }
    if rows.schema().field(0).is_nullable() {
        let value = Expr::Column(rows.schema().columns().remove(0));
        let nulls = LogicalPlanBuilder::from(rows.clone()).filter(value.is_null())?.build()?;
        terms.push(exists(Arc::new(nulls)));
    }
    let Some(unknown) = terms.into_iter().reduce(Expr::or) else {
        return Ok(Transformed::no(Expr::InSubquery(test)));
    };
    let negated = std::mem::take(&mut test.negated);
    let result = when(Expr::InSubquery(test), lit(true))
        .when(unknown, lit(ScalarValue::Boolean(None)))
        .otherwise(lit(false))?;
    Ok(Transformed::yes(if negated { !result } else { result }))
}
