//! DataFusion 55 turns a correlated subquery into a join under one alias.
//! There its columns are told apart by name alone, so `authors.id` could be
//! read as `books.id`. Give each compared column a name of its own first.
use datafusion::{
    common::{
        Column, DataFusionError, Result,
        tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion},
    },
    functions_aggregate::expr_fn::count,
    logical_expr::{
        Expr, FetchType, Filter, LogicalPlan, LogicalPlanBuilder, SkipType,
        expr_fn::{scalar_subquery, when},
        utils::split_conjunction_owned,
    },
    prelude::lit,
};
use std::sync::Arc;
use tl_core::Map;

pub(super) fn named(plan: LogicalPlan) -> Result<LogicalPlan> {
    let mut correlated = false;
    let mut prefix = String::from("__outer_key");
    plan.apply_with_subqueries(|node| {
        correlated |= node.contains_outer_reference();
        while node.schema().fields().iter().any(|field| field.name().starts_with(&prefix)) {
            prefix.push('_');
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if !correlated {
        return Ok(plan);
    }
    let mut count = 0;
    plan.transform_up_with_subqueries(|node| {
        let node = node.map_expressions(|expr| expr.transform_up(present))?.data.recompute_schema()?;
        let LogicalPlan::Filter(filter) = node else { return Ok(Transformed::yes(node)) };
        if !filter.predicate.contains_outer() {
            return Ok(Transformed::yes(LogicalPlan::Filter(filter)));
        }
        let mut names = Map::<Column, String>::new();
        let mut terms = Vec::new();
        for term in split_conjunction_owned(filter.predicate) {
            if !term.contains_outer() {
                terms.push(term);
                continue;
            }
            let renamed = term.transform_up(|expr| {
                let Expr::Column(column) = expr else { return Ok(Transformed::no(expr)) };
                let name = names.entry(column).or_insert_with(|| {
                    count += 1;
                    format!("{prefix}{count}")
                });
                Ok(Transformed::yes(Expr::Column(Column::new_unqualified(name.clone()))))
            });
            terms.push(renamed.data()?);
        }
        let mut columns: Vec<_> = filter.input.schema().columns().into_iter().map(Expr::from).collect();
        columns.extend(names.into_iter().map(|(column, name)| Expr::Column(column).alias(name)));
        let input = LogicalPlanBuilder::from(filter.input).project(columns)?.build()?;
        let predicate = terms.into_iter().reduce(Expr::and).unwrap_or_else(|| lit(true));
        Ok(Transformed::yes(LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(input))?)))
    })
    .data()
}

/// The select list of `EXISTS` cannot change its answer. An aggregate without
/// groups returns one row whatever it reads. DataFusion 55 joins a correlated
/// `IN` or `EXISTS` to the rows that match, so it finds none for no input. It
/// answers a scalar subquery for no input, so ask for that one row instead.
fn present(expr: Expr) -> Result<Transformed<Expr>> {
    match expr {
        Expr::ScalarSubquery(rows) => {
            supported(&rows.subquery)?;
            Ok(Transformed::no(Expr::ScalarSubquery(rows)))
        }
        Expr::InSubquery(test) if !test.subquery.outer_ref_columns.is_empty() => {
            let mut conditions = Vec::new();
            let Some(row) = single(&test.subquery.subquery, &mut conditions)? else {
                supported(&test.subquery.subquery)?;
                return Ok(Transformed::no(Expr::InSubquery(test)));
            };
            let same = Expr::eq(*test.expr, scalar(row)?);
            Ok(Transformed::yes(negate(test.negated, met(conditions, same)?)))
        }
        Expr::Exists(mut test) => {
            let mut conditions = Vec::new();
            let correlated = !test.subquery.outer_ref_columns.is_empty();
            let one = single(&test.subquery.subquery, &mut conditions)?;
            if one.is_some() && (correlated || conditions.is_empty()) {
                return Ok(Transformed::yes(negate(test.negated, met(conditions, lit(true))?)));
            }
            supported(&test.subquery.subquery)?;
            if correlated
                && let LogicalPlan::Limit(limit) = test.subquery.subquery.as_ref()
                && let SkipType::Literal(skip @ 1..) = limit.get_skip_type()?
            {
                // The join has no place for `OFFSET`, and would leave it out.
                let some = !matches!(limit.get_fetch_type()?, FetchType::Literal(Some(0)));
                let rows = LogicalPlanBuilder::from(limit.input.clone())
                    .aggregate(Vec::<Expr>::new(), [count(lit(1))])?
                    .build()?;
                let more = if some { scalar(rows)?.gt(lit(skip as u64)) } else { lit(false) };
                return Ok(Transformed::yes(negate(test.negated, more)));
            }
            let LogicalPlan::Projection(select) = test.subquery.subquery.as_ref() else {
                return Ok(Transformed::no(Expr::Exists(test)));
            };
            let rows = LogicalPlanBuilder::from(select.input.clone()).project([lit(1)])?.build()?;
            test.subquery = test.subquery.with_plan(Arc::new(rows));
            Ok(Transformed::yes(Expr::Exists(test)))
        }
        expr => Ok(Transformed::no(expr)),
    }
}

fn negate(negated: bool, expr: Expr) -> Expr {
    if negated { !expr } else { expr }
}

fn scalar(row: LogicalPlan) -> Result<Expr> {
    supported(&row)?;
    Ok(scalar_subquery(Arc::new(row)))
}

/// `answer` for the row that meets every condition. Without it there is no row.
fn met(conditions: Vec<LogicalPlan>, answer: Expr) -> Result<Expr> {
    let kept = conditions.into_iter().map(|row| Ok(scalar(row)?.is_true())).collect::<Result<Vec<_>>>()?;
    match kept.into_iter().reduce(Expr::and) {
        Some(kept) => when(kept, answer).otherwise(lit(false)),
        None => Ok(answer),
    }
}

/// The one row of an aggregate without groups, before the conditions that can
/// still drop it. Each of those becomes a row that holds its answer.
fn single(plan: &LogicalPlan, conditions: &mut Vec<LogicalPlan>) -> Result<Option<LogicalPlan>> {
    let input = match plan {
        LogicalPlan::Aggregate(all) if all.group_expr.is_empty() => return Ok(Some(plan.clone())),
        LogicalPlan::Projection(select) => &select.input,
        LogicalPlan::SubqueryAlias(alias) => &alias.input,
        LogicalPlan::Sort(sort) => &sort.input,
        LogicalPlan::Filter(filter) => &filter.input,
        LogicalPlan::Limit(limit) => &limit.input,
        _ => return Ok(None),
    };
    let Some(row) = single(input, conditions)? else { return Ok(None) };
    let condition = match plan {
        LogicalPlan::Filter(filter) => filter.predicate.clone(),
        LogicalPlan::Limit(limit) => match (limit.get_skip_type()?, limit.get_fetch_type()?) {
            (SkipType::Literal(0), FetchType::Literal(None | Some(1..))) => return Ok(Some(row)),
            (SkipType::Literal(_), FetchType::Literal(_)) => lit(false),
            _ => return Ok(None),
        },
        LogicalPlan::Sort(_) => return Ok(Some(row)),
        _ => return plan.with_new_exprs(plan.expressions(), vec![row]).map(Some),
    };
    conditions.push(LogicalPlanBuilder::from(row.clone()).project([condition.alias("kept")])?.build()?);
    Ok(Some(row))
}

/// DataFusion 55 answers for no input only at the top of a subquery. Below a
/// join or another aggregate the row of such an aggregate would be missing.
fn supported(mut plan: &LogicalPlan) -> Result<()> {
    loop {
        plan = match plan {
            LogicalPlan::Projection(select) => &select.input,
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::Sort(sort) => &sort.input,
            LogicalPlan::Filter(filter) => &filter.input,
            LogicalPlan::Limit(limit) => &limit.input,
            LogicalPlan::Aggregate(all) => {
                plan = &all.input;
                break;
            }
            _ => break,
        };
    }
    let lost = plan.exists(|node| match node {
        LogicalPlan::Aggregate(all) if all.group_expr.is_empty() => {
            all.input.exists(|node| Ok(node.contains_outer_reference()))
        }
        _ => Ok(false),
    })?;
    if lost {
        return Err(DataFusionError::Plan(
            "a correlated aggregate without GROUP BY is supported only as the result of its subquery".into(),
        ));
    }
    Ok(())
}
