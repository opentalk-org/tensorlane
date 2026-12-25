//! Choose which blob columns take the common tagged layout. SQL coerces a
//! 52-byte inline value and a descriptor to the same bytes, so two blob
//! columns with different layouts must never meet in one expression, set
//! operation or join. Columns that never meet a differently represented
//! column keep their narrow native layout.
use super::{InputSchema, layout, types};
use crate::{PreparedQuery, schema};
use datafusion::{
    arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef},
    catalog::TableProvider,
    common::{
        DFSchema, TableReference,
        tree_node::{TreeNode, TreeNodeRecursion},
    },
    datasource::empty::EmptyTable,
    logical_expr::{Distinct, Expr, LogicalPlan},
    prelude::SessionContext,
};
use std::sync::Arc;
use tl_core::{Map, Result, Set};

type Base = (TableReference, usize);

/// Per bound table, the column indexes that take the common layout. `all`
/// widens every blob column of every table, under whatever name execution
/// resolves it, so an untraceable query fails closed.
#[derive(Clone, Default)]
pub struct Widen {
    all: bool,
    columns: Map<TableReference, Set<usize>>,
}

impl Widen {
    pub fn table(&self, name: &TableReference, input: &InputSchema) -> Set<usize> {
        if self.all {
            return input
                .fields
                .iter()
                .enumerate()
                .filter(|(_, f)| f.ty.contains_blob())
                .map(|(i, _)| i)
                .collect();
        }
        self.columns.get(name).cloned().unwrap_or_default()
    }
}

pub(crate) fn bind(input: &InputSchema, schema: &SchemaRef, widen: &Set<usize>) -> Result<SchemaRef> {
    if widen.is_empty() {
        return Ok(schema.clone());
    }
    let mut fields = schema.fields.to_vec();
    for (i, (field, logical)) in fields.iter_mut().zip(&input.fields).enumerate() {
        if widen.contains(&i) && logical.ty.contains_blob() {
            let ty = layout(field.data_type(), false)?;
            *field = Arc::new(field.as_ref().clone().with_data_type(ty));
        }
    }
    Ok(Arc::new(ArrowSchema::new(fields)))
}

/// Trace which blob columns meet in one expression, set operation or join,
/// then widen every connected group whose native layouts differ. The trace
/// plans against the fully widened layout, which is what SQL coerces safely:
/// a narrow plan rejects or silently coerces the very pairs being found.
/// When the plan cannot be traced, widen every blob column.
pub(crate) fn widen(
    context: &SessionContext,
    query: &PreparedQuery,
    inputs: &[(TableReference, &InputSchema)],
) -> Result<Widen> {
    if !super::gate::needs_trace(&query.statement, inputs.iter().map(|(_, input)| *input)) {
        return Ok(Widen::default());
    }
    let all = Widen { all: true, columns: Map::new() };
    let mut narrow = Map::new();
    let mut tables: Map<TableReference, Arc<dyn TableProvider>> = Map::new();
    for (name, input) in inputs {
        let bound = types::bound(input)?;
        let wide = bind(input, &bound, &all.table(name, input))?;
        tables.insert(name.clone(), Arc::new(EmptyTable::new(wide)));
        narrow.insert(name.clone(), (*input, bound));
    }
    // Execution plans the same statement again and reports its own error.
    let Ok(plan) = schema::plan(&context.state(), query.clone(), &schema::Tables::Ready(tables), false)
    else {
        return Ok(all);
    };
    let Some(groups) = meetings(&plan, &narrow) else { return Ok(all) };
    // Merge groups sharing a column, then widen each component whose
    // members do not already share one native layout, or which meets a
    // non-blob binary value: a descriptor must never compare as content.
    let mut components: Vec<(Set<Base>, bool)> = Vec::new();
    for (group, foreign) in groups {
        let (joined, rest): (Vec<_>, Vec<_>) =
            components.into_iter().partition(|(c, _)| !c.is_disjoint(&group));
        components = rest;
        let foreign = foreign || joined.iter().any(|(_, f)| *f);
        components.push((joined.into_iter().flat_map(|(c, _)| c).chain(group).collect(), foreign));
    }
    let mut result = Widen::default();
    for (component, foreign) in components {
        let types: Set<_> =
            component.iter().map(|(t, i)| narrow[t].1.field(*i).data_type().to_string()).collect();
        if foreign || types.len() > 1 {
            for (table, i) in component {
                result.columns.entry(table).or_default().insert(i);
            }
        }
    }
    Ok(result)
}

type Narrow<'a> = Map<TableReference, (&'a InputSchema, SchemaRef)>;

// Every expression, including subquery bodies, joins every blob column whose
// values it reads. Each union position joins its inputs at that position.
// A group is foreign when it also involves a non-blob binary value.
fn meetings(plan: &LogicalPlan, narrow: &Narrow<'_>) -> Option<Vec<(Set<Base>, bool)>> {
    let mut groups = Vec::new();
    let mut known = true;
    let visit = plan.apply_with_subqueries(|node| {
        let inputs = node.inputs();
        let scope = inputs.iter().try_fold(DFSchema::empty(), |mut merged, input| {
            merged.merge(input.schema());
            Ok::<_, datafusion::error::DataFusionError>(merged)
        })?;
        for expr in node.expressions() {
            let mut group = Set::new();
            known &= expr_bases(&expr, &inputs, narrow, &mut group);
            groups.push((group, foreign(&expr, &scope) || operated(&expr, &inputs, narrow)));
        }
        if let LogicalPlan::Union(union) = node {
            for i in 0..union.schema.fields().len() {
                let mut group = Set::new();
                let mut foreign = false;
                for input in &union.inputs {
                    known &= bases(input, i, narrow, &mut group);
                    foreign |= binary(input.schema().field(i).data_type());
                }
                groups.push((group, foreign));
            }
        }
        Ok(if known { TreeNodeRecursion::Continue } else { TreeNodeRecursion::Stop })
    });
    let meets = |(group, foreign): &(Set<Base>, bool)| group.len() > 1 || (*foreign && !group.is_empty());
    (visit.is_ok() && known).then(|| groups.into_iter().filter(meets).collect())
}

// The trace plan binds every blob column in the tagged struct layout, so any
// binary-typed subexpression is a column, literal, cast or function result
// that is not a blob. An untyped subexpression counts as binary.
fn foreign(expr: &Expr, scope: &DFSchema) -> bool {
    use datafusion::logical_expr::ExprSchemable;
    expr.exists(|e| {
        Ok(!matches!(e, Expr::OuterReferenceColumn(..)) && e.get_type(scope).map_or(true, |t| binary(&t)))
    })
    .unwrap_or(true)
}

// A function or operator applied to a blob value would read descriptor bytes
// as content. Selections, null tests, `count` and blob-to-blob equality keep
// the value opaque. Mirrors the syntactic gate in `operands.rs`.
fn operated(expr: &Expr, inputs: &[&LogicalPlan], narrow: &Narrow<'_>) -> bool {
    use datafusion::logical_expr::Operator as Op;
    let carries = |e: &Expr| carries(e, inputs, narrow);
    expr.exists(|e| {
        Ok(match e {
            Expr::Column(_)
            | Expr::Alias(_)
            | Expr::Literal(..)
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::Not(_)
            | Expr::ScalarSubquery(_)
            | Expr::Exists(_)
            | Expr::InSubquery(_)
            | Expr::SetComparison(_)
            | Expr::OuterReferenceColumn(..) => false,
            Expr::Case(case) => case.expr.as_deref().is_some_and(carries),
            Expr::ScalarFunction(f) if f.name() == "coalesce" => false,
            Expr::BinaryExpr(b) if matches!(b.op, Op::And | Op::Or) => false,
            Expr::BinaryExpr(b)
                if matches!(b.op, Op::Eq | Op::NotEq | Op::IsDistinctFrom | Op::IsNotDistinctFrom) =>
            {
                carries(&b.left) != carries(&b.right)
            }
            Expr::AggregateFunction(a) => a.func.name() != "count" && a.params.args.iter().any(carries),
            Expr::WindowFunction(w) => w.params.args.iter().any(carries),
            other => {
                let mut any = false;
                let _ = other.apply_children(|child| {
                    any |= carries(child);
                    Ok(TreeNodeRecursion::Continue)
                });
                any
            }
        })
    })
    .unwrap_or(true)
}

// A value that may be a blob column, through selections that keep it.
// An untraceable column counts as a blob.
fn carries(expr: &Expr, inputs: &[&LogicalPlan], narrow: &Narrow<'_>) -> bool {
    match expr {
        // A derived scalar such as `count(b)` traces to `b` but is no blob.
        Expr::Column(c) => {
            let ty = inputs.iter().find_map(|input| {
                input.schema().maybe_index_of_column(c).map(|i| input.schema().field(i).clone())
            });
            let opaque = ty.is_none_or(|f| {
                matches!(f.data_type(), DataType::Struct(_) | DataType::List(_)) || binary(f.data_type())
            });
            let mut bases = Set::new();
            opaque && (!expr_bases(expr, inputs, narrow, &mut bases) || !bases.is_empty())
        }
        Expr::Alias(alias) => carries(&alias.expr, inputs, narrow),
        Expr::Case(case) => {
            case.when_then_expr.iter().any(|(_, then)| carries(then, inputs, narrow))
                || case.else_expr.as_deref().is_some_and(|e| carries(e, inputs, narrow))
        }
        Expr::ScalarFunction(f) if f.name() == "coalesce" => {
            f.args.iter().any(|a| carries(a, inputs, narrow))
        }
        _ => false,
    }
}

fn binary(mut ty: &DataType) -> bool {
    while let DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) = ty {
        ty = item.data_type();
    }
    matches!(
        ty,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_)
    )
}

fn expr_bases(expr: &Expr, inputs: &[&LogicalPlan], narrow: &Narrow<'_>, out: &mut Set<Base>) -> bool {
    let mut known = true;
    let _ = expr.apply(|e| {
        known &= match e {
            Expr::Column(c) => inputs
                .iter()
                .any(|input| input.schema().index_of_column(c).is_ok_and(|i| bases(input, i, narrow, out))),
            Expr::OuterReferenceColumn(..) => false,
            Expr::ScalarSubquery(q) => bases(&q.subquery, 0, narrow, out),
            Expr::InSubquery(q) => bases(&q.subquery.subquery, 0, narrow, out),
            Expr::SetComparison(q) => bases(&q.subquery.subquery, 0, narrow, out),
            _ => true,
        };
        Ok(if known { TreeNodeRecursion::Continue } else { TreeNodeRecursion::Stop })
    });
    known
}

fn tagged(mut field: &Field) -> bool {
    while let DataType::List(item) = field.data_type() {
        field = item;
    }
    field.metadata().contains_key("tensorlane.type")
}

// The input columns whose values can reach output column `i`.
fn bases(plan: &LogicalPlan, i: usize, narrow: &Narrow<'_>, out: &mut Set<Base>) -> bool {
    let one = |input: &LogicalPlan, out: &mut Set<Base>| bases(input, i, narrow, out);
    match plan {
        LogicalPlan::TableScan(scan) => {
            let index = scan.projection.as_ref().map_or(Some(i), |cols| cols.get(i).copied());
            match (narrow.get(&scan.table_name), index) {
                (Some((input, _)), Some(index)) => {
                    if input.fields.get(index).is_some_and(|f| f.ty.contains_blob()) {
                        out.insert((scan.table_name.clone(), index));
                    }
                    true
                }
                // Only an untagged column may come from an unbound source.
                _ => !tagged(plan.schema().field(i)),
            }
        }
        LogicalPlan::Projection(p) => p.expr.get(i).is_some_and(|e| expr_bases(e, &[&p.input], narrow, out)),
        LogicalPlan::Filter(p) => one(&p.input, out),
        LogicalPlan::Limit(p) => one(&p.input, out),
        LogicalPlan::Sort(p) => one(&p.input, out),
        LogicalPlan::SubqueryAlias(p) => one(&p.input, out),
        LogicalPlan::Repartition(p) => one(&p.input, out),
        LogicalPlan::Distinct(Distinct::All(input)) => one(input, out),
        LogicalPlan::Union(u) => u.inputs.iter().all(|input| one(input, out)),
        LogicalPlan::Join(join) => {
            let (qualifier, field) = plan.schema().qualified_field(i);
            [&join.left, &join.right].into_iter().any(|child| {
                child
                    .schema()
                    .index_of_column_by_name(qualifier, field.name())
                    .is_some_and(|index| bases(child, index, narrow, out))
            })
        }
        LogicalPlan::Window(w) => match i.checked_sub(w.input.schema().fields().len()) {
            None => one(&w.input, out),
            Some(k) => w.window_expr.get(k).is_some_and(|e| expr_bases(e, &[&w.input], narrow, out)),
        },
        // A grouping set expands one expression into several outputs, so
        // follow every expression. Otherwise outputs follow expressions.
        LogicalPlan::Aggregate(a) => {
            let mut all = a.group_expr.iter().chain(&a.aggr_expr);
            if a.group_expr.iter().any(|e| matches!(e, Expr::GroupingSet(_))) {
                all.all(|e| expr_bases(e, &[&a.input], narrow, out))
            } else {
                all.nth(i).is_none_or(|e| expr_bases(e, &[&a.input], narrow, out))
            }
        }
        LogicalPlan::Values(v) => v.values.iter().flatten().all(|e| expr_bases(e, &[], narrow, out)),
        LogicalPlan::EmptyRelation(_) => true,
        _ => false,
    }
}

#[cfg(test)]
#[path = "widen_tests.rs"]
mod tests;
