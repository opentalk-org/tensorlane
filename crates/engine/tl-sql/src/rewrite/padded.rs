//! An outer join fills the columns of one side with NULL where a row has no
//! match. DataFusion 55 still counts such a column as constant if that side
//! was filtered to one value, and then drops it from `ORDER BY`, `DISTINCT`
//! and window keys. DataFusion 56 has the fix but needs Arrow 60, which the
//! column format does not support yet. Remove this file with that upgrade.
use datafusion::{
    common::{Result, Statistics, config::ConfigOptions, tree_node::*},
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::JoinType,
    physical_expr::{EquivalenceProperties, PhysicalExpr, expressions::Column},
    physical_optimizer::{PhysicalOptimizerRule, optimizer::PhysicalOptimizer},
    physical_plan::{
        ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
        execution_plan::{CardinalityEffect, ChildrenPropertiesMode, ReplaceChildrenOptions},
        joins::{HashJoinExec, NestedLoopJoinExec, SortMergeJoinExec},
        statistics::StatisticsArgs,
    },
};
use std::{fmt, sync::Arc};

type Plan = Arc<dyn ExecutionPlan>;
type Rule = Arc<dyn PhysicalOptimizerRule + Send + Sync>;

/// The standard rules, between the two that have to come first and last.
pub(crate) fn rules() -> Vec<Rule> {
    let mut rules = PhysicalOptimizer::new().rules;
    rules.insert(0, Arc::new(Padding));
    rules.push(Arc::new(crate::rewrite::columnless::Columnless));
    rules
}

#[derive(Debug)]
struct Padding;

impl PhysicalOptimizerRule for Padding {
    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        plan.transform_up(|plan| {
            let Some(padded) = padded(&plan) else { return Ok(Transformed::no(plan)) };
            let mut changed = false;
            let mut children: Vec<_> = plan.children().into_iter().cloned().collect();
            for (child, _) in children.iter_mut().zip(padded).filter(|(_, padded)| *padded) {
                if !holds(child.equivalence_properties()) {
                    *child = Arc::new(Padded::new(child.clone())?);
                    changed = true;
                }
            }
            if !changed {
                return Ok(Transformed::no(plan));
            }
            let options = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
            plan.replace_children(children, options).map(Transformed::yes)
        })
        .data()
    }

    fn name(&self) -> &str {
        "outer_join_padding"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Which of the two sides of an outer join are filled with NULL.
fn padded(plan: &Plan) -> Option<[bool; 2]> {
    let join = plan
        .downcast_ref::<HashJoinExec>()
        .map(|join| *join.join_type())
        .or_else(|| plan.downcast_ref::<SortMergeJoinExec>().map(|join| join.join_type()))
        .or_else(|| plan.downcast_ref::<NestedLoopJoinExec>().map(|join| *join.join_type()))?;
    match join {
        JoinType::Left => Some([false, true]),
        JoinType::Right => Some([true, false]),
        JoinType::Full => Some([true, true]),
        _ => None,
    }
}

/// Equal columns stay equal when all are NULL. A constant does not hold, and
/// `coalesce(a, 0)` no longer equals `a`.
fn holds(facts: &EquivalenceProperties) -> bool {
    facts.constants().is_empty()
        && facts.eq_group().iter().all(|class| class.iter().all(|expr| expr.is::<Column>()))
}

/// Passes its input on without the equalities that padding breaks.
#[derive(Debug)]
struct Padded {
    input: Plan,
    properties: Arc<PlanProperties>,
}

impl Padded {
    fn new(input: Plan) -> Result<Self> {
        let old = input.equivalence_properties();
        let mut kept =
            EquivalenceProperties::new_with_orderings(input.schema(), old.oeq_class().iter().cloned());
        for class in old.eq_group().iter() {
            let mut columns = class.iter().filter(|expr| expr.is::<Column>());
            if let Some(first) = columns.next() {
                for other in columns {
                    kept.add_equal_conditions(first.clone(), other.clone())?;
                }
            }
        }
        let properties = PlanProperties::clone(input.properties()).with_eq_properties(kept).into();
        Ok(Self { input, properties })
    }
}

impl DisplayAs for Padded {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OuterJoinInput")
    }
}

impl ExecutionPlan for Padded {
    fn name(&self) -> &str {
        "OuterJoinInput"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Plan> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(self: Arc<Self>, mut children: Vec<Plan>, _: ReplaceChildrenOptions) -> Result<Plan> {
        Ok(Arc::new(Self::new(children.swap_remove(0))?))
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Plan>) -> Result<Plan> {
        self.replace_children(children, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute))
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        inputs: &[Arc<Statistics>],
        _: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(inputs[0].clone())
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }
}
