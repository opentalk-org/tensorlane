//! An aggregate without groups returns a row even for no input. DataFusion 55
//! moves a condition that reads no column, such as `(SELECT max(id) FROM t) > 9`,
//! below it, where it empties the input but keeps that row.
use datafusion::{
    common::{
        Result,
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
    },
    logical_expr::{BinaryExpr, Expr, LogicalPlan},
    optimizer::{ApplyOrder, Optimizer, OptimizerConfig, OptimizerRule, push_down_filter::PushDownFilter},
};
use std::sync::Arc;

/// The standard rules, with the guarded one in place of the original and
/// [`Sides`] before it.
pub(super) fn rules() -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    let mut rules = Optimizer::new().rules;
    if let Some(i) = rules.iter().position(|rule| rule.name() == PushDownFilter::new().name()) {
        rules[i] = Arc::new(Guarded(PushDownFilter::new()));
        rules.insert(i, Arc::new(Sides));
    }
    rules
}

/// Write `2 < x` as `x > 2`. The pushdown merges the conditions on a column
/// without a look at the sides: `x = 2 AND 2 = x` became false, and
/// `x >= 2 AND 2 < x` kept 2.
#[derive(Debug)]
struct Sides;

impl OptimizerRule for Sides {
    fn name(&self) -> &str {
        "literals_on_the_right"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        match plan {
            LogicalPlan::Filter(mut filter) => {
                let predicate = turned(filter.predicate)?;
                filter.predicate = predicate.data;
                Ok(Transformed::new(LogicalPlan::Filter(filter), predicate.transformed, predicate.tnr))
            }
            LogicalPlan::Join(mut join) if join.filter.is_some() => {
                let filter = turned(join.filter.take().expect("checked above"))?;
                join.filter = Some(filter.data);
                Ok(Transformed::new(LogicalPlan::Join(join), filter.transformed, filter.tnr))
            }
            plan => Ok(Transformed::no(plan)),
        }
    }
}

fn turned(condition: Expr) -> Result<Transformed<Expr>> {
    let turned = condition.transform_up(|expr| match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if left.as_literal().is_some() && right.as_literal().is_none() =>
        {
            Ok(match op.swap() {
                Some(op) => Transformed::yes(Expr::BinaryExpr(BinaryExpr { left: right, op, right: left })),
                None => Transformed::no(Expr::BinaryExpr(BinaryExpr { left, op, right })),
            })
        }
        expr => Ok(Transformed::no(expr)),
    })?;
    // The plan below still has to be visited.
    Ok(Transformed::new(turned.data, turned.transformed, TreeNodeRecursion::Continue))
}

#[derive(Debug)]
struct Guarded(PushDownFilter);

impl OptimizerRule for Guarded {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.0.apply_order()
    }

    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        // The rule merges stacked filters before it looks below them.
        let mut below = &plan;
        while let LogicalPlan::Filter(filter) = below {
            below = &filter.input;
        }
        // No condition on a column can pass such an aggregate either way.
        if matches!(plan, LogicalPlan::Filter(_))
            && let LogicalPlan::Aggregate(rows) = below
            && (rows.group_expr.is_empty() || matches!(rows.group_expr[..], [Expr::GroupingSet(_)]))
        {
            return Ok(Transformed::no(plan));
        }
        self.0.rewrite(plan, config)
    }
}
