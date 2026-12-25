//! Equi-keyed semi and anti joins: `[NOT] EXISTS (SELECT … FROM $in1 WHERE
//! inner.k = outer.k)` or `k [NOT] IN (SELECT k FROM $in1 …)` as one top-level
//! WHERE conjunct. Each outer row's membership depends only on inner rows
//! with an equal key, so replaying one key partition of both inputs through
//! the original plan reproduces the complete query's rows for that key.
use super::keys::{Keys, Local, index};
use datafusion::sql::sqlparser::ast::*;
use std::ops::ControlFlow;
use tl_graph::SqlSpec;

/// `from` is the outer FROM without joins and `first` is the outer column
/// of the leading ORDER BY key.
pub(super) fn keys(
    s: &Select,
    from: &TableWithJoins,
    by: &[Expr],
    spec: &SqlSpec,
    first: usize,
    leading: &OrderByExpr,
) -> Option<Keys> {
    if !from.joins.is_empty() || spec.columns.len() != 2 {
        return None;
    }
    let (rest, inner, null_sensitive) = strip(s, &from.relation, spec, first)?;
    let mut scope =
        if by.is_empty() { Local::Window { key: &leading.expr, found: false } } else { Local::Aggregate };
    if rest.visit(&mut scope).is_break() {
        return None;
    }
    // A group or HAVING stays within one partition only when it is keyed.
    let keyed = by.iter().any(|e| index(&from.relation, e, spec, 0) == Some(first));
    if if by.is_empty() { rest.having.is_some() } else { !keyed } {
        return None;
    }
    Some(Keys {
        columns: vec![first, inner],
        descending: leading.options.asc == Some(false),
        // NOT IN is UNKNOWN for every unmatched row once the subquery holds
        // a NULL, and a NULL outer key depends on whether the subquery is
        // empty. Without an explicit NULL order the accelerator declines
        // Nullable key types, so NOT IN only partitions NULL-free keys.
        nulls_first: leading.options.nulls_first.filter(|_| !null_sensitive),
    })
}

/// Replace the single semi or anti conjunct by TRUE, so the remaining
/// SELECT is checked like a single-table query. Returns the inner key and
/// whether NULLs anywhere change the result.
fn strip(s: &Select, outer: &TableFactor, spec: &SqlSpec, first: usize) -> Option<(Select, usize, bool)> {
    let mut rest = s.clone();
    let mut conjuncts = Vec::new();
    split(rest.selection.as_mut()?, &mut conjuncts);
    let mut found = None;
    for e in conjuncts {
        let parsed = match e {
            Expr::Exists { subquery, .. } => (exists(subquery, outer, spec, first)?, false),
            Expr::InSubquery { expr, subquery, negated } => {
                (member(expr, subquery, outer, spec, first)?, *negated)
            }
            _ => continue,
        };
        if found.replace(parsed).is_some() {
            return None;
        }
        *e = Expr::Value(Value::Boolean(true).with_empty_span());
    }
    let (inner, null_sensitive) = found?;
    Some((rest, inner, null_sensitive))
}

// Only top-level AND conjuncts filter independently. A subquery under OR,
// NOT, CASE or a projection stays in the remainder and is rejected there.
fn split<'a>(e: &'a mut Expr, out: &mut Vec<&'a mut Expr>) {
    match e {
        Expr::Nested(inner) => split(inner, out),
        Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
            split(left, out);
            split(right, out);
        }
        other => out.push(other),
    }
}

fn conjuncts<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
    match e {
        Expr::Nested(inner) => conjuncts(inner, out),
        Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
            conjuncts(left, out);
            conjuncts(right, out);
        }
        other => out.push(other),
    }
}

/// A plain single-table SELECT over `$in1`. DISTINCT cannot change
/// membership, while LIMIT, grouping or joins could depend on other keys.
fn plain(q: &Query) -> Option<(&Select, &TableFactor)> {
    let SetExpr::Select(s) = &*q.body else { return None };
    let [from] = s.from.as_slice() else { return None };
    let ungrouped = matches!(&s.group_by, GroupByExpr::Expressions(by, o) if by.is_empty() && o.is_empty());
    let simple = q.with.is_none()
        && q.order_by.is_none()
        && q.limit_clause.is_none()
        && q.fetch.is_none()
        && from.joins.is_empty()
        && ungrouped
        && matches!(s.distinct, None | Some(Distinct::Distinct))
        && s.top.is_none()
        && s.into.is_none()
        && s.prewhere.is_none()
        && s.having.is_none()
        && s.qualify.is_none()
        && s.lateral_views.is_empty()
        && s.named_window.is_empty()
        && s.connect_by.is_empty()
        && s.sort_by.is_empty()
        && s.cluster_by.is_empty()
        && s.distribute_by.is_empty();
    simple.then_some((s, &from.relation))
}

fn qualifier(factor: &TableFactor) -> Option<&Ident> {
    let TableFactor::Table { name, alias, .. } = factor else { return None };
    Some(alias.as_ref().map_or(name.0.last()?.as_ident()?, |a| &a.name))
}

/// Every identifier binds to a `$in1` column. DataFusion resolves an
/// unknown unqualified name to the outer row, which would be a hidden
/// correlation, so anything unresolved rejects the shape.
struct Inner<'a> {
    factor: &'a TableFactor,
    spec: &'a SqlSpec,
}

impl Visitor for Inner<'_> {
    type Break = ();
    fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
        ControlFlow::Break(())
    }
    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        if matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_))
            && index(self.factor, e, self.spec, 1).is_none()
        {
            return ControlFlow::Break(());
        }
        Local::Scalar.pre_visit_expr(e)
    }
}

fn local(factor: &TableFactor, spec: &SqlSpec, node: &impl Visit) -> bool {
    node.visit(&mut Inner { factor, spec }).is_continue()
}

/// `EXISTS (SELECT … FROM $in1 i WHERE i.k = o.k [AND inner-only …])`.
fn exists(q: &Query, outer: &TableFactor, spec: &SqlSpec, first: usize) -> Option<usize> {
    let (s, factor) = plain(q)?;
    // A shared qualifier would bind the "outer" reference to the inner table.
    if qualifier(outer)?.value.eq_ignore_ascii_case(&qualifier(factor)?.value)
        || !local(factor, spec, &s.projection)
    {
        return None;
    }
    let outer_key = |e: &Expr| {
        matches!(e, Expr::CompoundIdentifier(ids) if ids.len() == 2)
            && index(outer, e, spec, 0) == Some(first)
    };
    let mut terms = Vec::new();
    conjuncts(s.selection.as_ref()?, &mut terms);
    let mut key = None;
    for term in terms {
        if let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = term {
            let pair = |a: &Expr, b: &Expr| outer_key(b).then(|| index(factor, a, spec, 1)).flatten();
            if let Some(inner) = pair(left, right).or_else(|| pair(right, left)) {
                if key.replace(inner).is_some() {
                    return None;
                }
                continue;
            }
        }
        if !local(factor, spec, term) {
            return None;
        }
    }
    key
}

/// `o.k [NOT] IN (SELECT i.k FROM $in1 i [WHERE inner-only …])`.
fn member(expr: &Expr, q: &Query, outer: &TableFactor, spec: &SqlSpec, first: usize) -> Option<usize> {
    let (s, factor) = plain(q)?;
    let [SelectItem::UnnamedExpr(column) | SelectItem::ExprWithAlias { expr: column, .. }] =
        s.projection.as_slice()
    else {
        return None;
    };
    if index(outer, expr, spec, 0) != Some(first) || !local(factor, spec, &s.selection) {
        return None;
    }
    index(factor, column, spec, 1)
}

#[cfg(test)]
#[path = "../../tests/incremental/semi.rs"]
mod tests;
