//! Prove that a RIGHT or FULL OUTER equijoin can replay key partitions.
//!
//! For `ON l.k = r.k AND residual`, every output row is either a match of
//! two rows with equal keys or exactly one unmatched input row padded with
//! nulls. SQL null never satisfies `=`, so a null-key row is always
//! unmatched and occurs once, inside the null partition. Running the whole
//! plan on each key partition therefore yields the same multiset, including
//! rows that become unmatched or matched again as the other side changes.
//!
//! Concatenating partitions preserves the fresh order only when the leading
//! ORDER BY expression equals the partition key on every output row:
//! `r.k` under RIGHT JOIN (the right side is never padded), or
//! `COALESCE(l.k, r.k)` in either argument order under both joins (a match
//! has equal keys, an unmatched row has exactly one non-null side and a
//! null-key row orders as NULL). `l.k` is padded for unmatched right rows
//! and is rejected.
use super::keys::{Keys, Local, equality, index};
use datafusion::sql::sqlparser::ast::*;
use std::ops::ControlFlow;
use tl_graph::SqlSpec;

pub(super) fn handles(join: &Join) -> bool {
    matches!(
        join.join_operator,
        JoinOperator::Right(_) | JoinOperator::RightOuter(_) | JoinOperator::FullOuter(_)
    )
}

/// Row-local scalar expressions plus an exact two-argument COALESCE.
struct RowLocal;

impl Visitor for RowLocal {
    type Break = ();
    fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
        ControlFlow::Break(())
    }
    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        match e {
            Expr::Function(f) if coalesce(f).is_some() => ControlFlow::Continue(()),
            _ => Local::Scalar.pre_visit_expr(e),
        }
    }
}

fn coalesce(f: &Function) -> Option<[&Expr; 2]> {
    let FunctionArguments::List(list) = &f.args else { return None };
    if !f.name.to_string().eq_ignore_ascii_case("coalesce")
        || f.uses_odbc_syntax
        || !matches!(f.parameters, FunctionArguments::None)
        || f.filter.is_some()
        || f.null_treatment.is_some()
        || f.over.is_some()
        || !f.within_group.is_empty()
        || list.duplicate_treatment.is_some()
        || !list.clauses.is_empty()
    {
        return None;
    }
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(a)), FunctionArg::Unnamed(FunctionArgExpr::Expr(b))] =
        list.args.as_slice()
    else {
        return None;
    };
    Some([a, b])
}

/// An unqualified ORDER BY name may bind an output alias or an input column.
/// Follow the alias only when no input column could claim the same name.
fn resolve<'a>(e: &'a Expr, s: &'a Select, spec: &SqlSpec, factors: [&TableFactor; 2]) -> Option<&'a Expr> {
    let Expr::Identifier(name) = e else { return Some(e) };
    let renamed = factors.into_iter().flat_map(|f| match f {
        TableFactor::Table { alias: Some(alias), .. } => {
            alias.columns.iter().map(|c| &c.name.value).collect()
        }
        _ => Vec::new(),
    });
    if spec.columns.iter().flatten().chain(renamed).any(|c| c.eq_ignore_ascii_case(&name.value)) {
        return None;
    }
    let mut aliased = s.projection.iter().filter_map(|p| match p {
        SelectItem::ExprWithAlias { expr, alias } if alias.value == name.value => Some(expr),
        _ => None,
    });
    let expr = aliased.next()?;
    aliased.next().is_none().then_some(expr)
}

/// Whether an output column computed by `item` can take the input's `name`.
/// Unquoted names ignore case.
pub(super) fn shadows(item: &SelectItem, name: &str) -> bool {
    match item {
        SelectItem::UnnamedExpr(_) => false,
        SelectItem::ExprWithAlias { alias, .. } => alias.value.eq_ignore_ascii_case(name),
        SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options) => {
            options.opt_rename.is_some()
                || options.opt_alias.is_some()
                || options.opt_replace.as_ref().is_some_and(|replaced| {
                    replaced.items.iter().any(|e| e.column_name.value.eq_ignore_ascii_case(name))
                })
        }
        _ => true,
    }
}

pub(super) fn keys(
    q: &Query,
    s: &Select,
    from: &TableWithJoins,
    join: &Join,
    spec: &SqlSpec,
) -> Option<Keys> {
    let (full, constraint) = match &join.join_operator {
        JoinOperator::Right(c) | JoinOperator::RightOuter(c) => (false, c),
        JoinOperator::FullOuter(c) => (true, c),
        _ => return None,
    };
    // USING merges the key columns under an unqualified name. Only an
    // explicit ON with qualified keys is proven here. DISTINCT, grouping and
    // windows are left to the full plan.
    if !matches!(constraint, JoinConstraint::On(_))
        || spec.columns.len() != 2
        || s.distinct.is_some()
        || s.having.is_some()
        || !matches!(&s.group_by, GroupByExpr::Expressions(by, options) if by.is_empty() && options.is_empty())
    {
        return None;
    }
    let order = q.order_by.as_ref()?;
    let OrderByKind::Expressions(items) = &order.kind else { return None };
    let leading = items.first()?;
    if order.interpolate.is_some()
        || items.iter().any(|e| e.with_fill.is_some())
        || order.visit(&mut RowLocal).is_break()
        || s.visit(&mut RowLocal).is_break()
    {
        return None;
    }
    let qualified = |e: &Expr, factor: &TableFactor, i: usize| {
        matches!(e, Expr::CompoundIdentifier(_)).then(|| index(factor, e, spec, i)).flatten()
    };
    let left = |e: &Expr| qualified(e, &from.relation, 0);
    let right = |e: &Expr| qualified(e, &join.relation, 1);
    let (l, r) = match resolve(&leading.expr, s, spec, [&from.relation, &join.relation])? {
        Expr::Function(f) => {
            let [a, b] = coalesce(f)?;
            let (l, r) = match (left(a), right(b)) {
                (Some(l), Some(r)) => (l, r),
                _ => (left(b)?, right(a)?),
            };
            equality(constraint, |e| left(e).filter(|i| *i == l), |e| right(e).filter(|i| *i == r))?
        }
        key if !full => {
            let r = right(key)?;
            equality(constraint, left, |e| right(e).filter(|i| *i == r))?
        }
        _ => return None,
    };
    Some(Keys {
        columns: vec![l, r],
        descending: leading.options.asc == Some(false),
        nulls_first: leading.options.nulls_first,
    })
}
