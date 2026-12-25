//! Arrow loses the number of rows when it reorders a page without columns, so
//! `row_number() OVER (ORDER BY random())` failed when no other column was
//! read. Such a sort carries one constant column.
use datafusion::{
    common::{Result, ScalarValue, config::ConfigOptions, tree_node::*},
    execution::{SendableRecordBatchStream, TaskContext},
    physical_expr::{PhysicalExpr, expressions::Literal},
    physical_optimizer::PhysicalOptimizerRule,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
        execution_plan::{CardinalityEffect, ChildrenPropertiesMode, ReplaceChildrenOptions},
        projection::ProjectionExec,
        sorts::{sort::SortExec, sort_preserving_merge::SortPreservingMergeExec},
    },
};
use std::{fmt, sync::Arc};

type Plan = Arc<dyn ExecutionPlan>;

#[derive(Debug)]
pub(super) struct Columnless;

impl PhysicalOptimizerRule for Columnless {
    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        plan.transform_up(|plan| {
            let sorts = plan.is::<SortExec>() || plan.is::<SortPreservingMergeExec>();
            if !sorts || !plan.schema().fields().is_empty() {
                return Ok(Transformed::no(plan));
            }
            let properties = plan.properties().clone();
            let input = plan.children()[0].clone();
            let constant: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Boolean(Some(true))));
            let input = Arc::new(ProjectionExec::try_new([(constant, "row".to_string())], input)?);
            let options = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
            let sorted = plan.replace_children(vec![input], options)?;
            let none: [(Arc<dyn PhysicalExpr>, String); 0] = [];
            let input = Arc::new(ProjectionExec::try_new(none, sorted)?);
            Ok(Transformed::yes(Arc::new(Sorted { input, properties })))
        })
        .data()
    }

    fn name(&self) -> &str {
        "columnless_sort"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The rows of `input` with the properties of the sort inside it, which a
/// projection cannot express without a column.
#[derive(Debug)]
struct Sorted {
    input: Plan,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for Sorted {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ColumnlessSort")
    }
}

impl ExecutionPlan for Sorted {
    fn name(&self) -> &str {
        "ColumnlessSort"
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
        Ok(Arc::new(Self { input: children.swap_remove(0), properties: self.properties.clone() }))
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Plan>) -> Result<Plan> {
        self.replace_children(children, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute))
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }
}
