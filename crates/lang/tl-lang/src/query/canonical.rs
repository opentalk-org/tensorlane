//! Pure expression classification and AST canonicalization for SQL views.
use super::{ControlFlow, Error, Expr, Ident, Query, SelectItem, SetExpr, Source, VisitMut, VisitorMut};
use sqlparser::ast::{BinaryOperator, CaseWhen, FunctionArg, FunctionArgExpr, FunctionArguments, Value};
use tl_core::Map;
use tl_graph::SqlSpec;

// Every aggregate of the SQL engine. A missing one would run row by row. The
// tl-sql test `every_aggregate_and_volatile_function_is_known` compares them.
const AGGREGATES: &[&str] = &[
    "count",
    "sum",
    "avg",
    "mean",
    "min",
    "max",
    "median",
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "var",
    "var_pop",
    "var_population",
    "var_samp",
    "var_sample",
    "variance",
    "covar",
    "covar_pop",
    "covar_samp",
    "corr",
    "regr_slope",
    "regr_intercept",
    "regr_count",
    "regr_r2",
    "regr_avgx",
    "regr_avgy",
    "regr_sxx",
    "regr_syy",
    "regr_sxy",
    "array_agg",
    "string_agg",
    "group_concat",
    "bool_and",
    "bool_or",
    "every",
    "bit_and",
    "bit_or",
    "bit_xor",
    "first_value",
    "last_value",
    "nth_value",
    "approx_distinct",
    "approx_percentile_cont",
    "approx_percentile_cont_with_weight",
    "approx_median",
    "percentile_cont",
    "quantile_cont",
    "percentile_disc",
    "any_value",
    "histogram",
    "listagg",
    "json_agg",
    "jsonb_agg",
    "json_object_agg",
    "jsonb_object_agg",
    "grouping",
    "product",
    "sum_distinct",
];

pub(super) fn is_complex_function(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    AGGREGATES.contains(&lower.as_str()) || SqlSpec::observes_runtime(name)
}

/// True for pure row-local expressions that preserve row order and cardinality.
pub(super) fn pointwise(expr: &Expr) -> bool {
    match expr {
        Expr::Identifier(_) => true,
        Expr::Value(value) => matches!(
            value.value,
            Value::Number(..)
                | Value::SingleQuotedString(..)
                | Value::DoubleQuotedString(..)
                | Value::Boolean(_)
                | Value::Null
        ),
        Expr::Nested(inner) | Expr::UnaryOp { expr: inner, .. } | Expr::Cast { expr: inner, .. } => {
            pointwise(inner)
        }
        Expr::IsNull(e)
        | Expr::IsNotNull(e)
        | Expr::IsTrue(e)
        | Expr::IsNotTrue(e)
        | Expr::IsFalse(e)
        | Expr::IsNotFalse(e)
        | Expr::IsUnknown(e)
        | Expr::IsNotUnknown(e) => pointwise(e),
        Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => pointwise(a) && pointwise(b),
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            pointwise(expr) && pointwise(pattern)
        }
        Expr::Between { expr, low, high, .. } => pointwise(expr) && pointwise(low) && pointwise(high),
        Expr::InList { expr, list, .. } => pointwise(expr) && list.iter().all(pointwise),
        Expr::Case { operand, conditions, else_result, .. } => {
            operand.as_deref().is_none_or(pointwise)
                && conditions
                    .iter()
                    .all(|CaseWhen { condition, result }| pointwise(condition) && pointwise(result))
                && else_result.as_deref().is_none_or(pointwise)
        }
        Expr::BinaryOp { left, op, right } => {
            use BinaryOperator::*;
            let ok = matches!(
                op,
                Plus | Minus
                    | Multiply
                    | Divide
                    | Modulo
                    | Eq
                    | NotEq
                    | Lt
                    | LtEq
                    | Gt
                    | GtEq
                    | Spaceship
                    | And
                    | Or
                    | StringConcat
                    | BitwiseAnd
                    | BitwiseOr
                    | BitwiseXor
                    | PGBitwiseShiftLeft
                    | PGBitwiseShiftRight
                    | Arrow
                    | LongArrow
                    | HashArrow
                    | HashLongArrow
                    | AtArrow
                    | ArrowAt
            );
            ok && pointwise(left) && pointwise(right)
        }
        Expr::Function(f) => {
            let name = match f.name.0.as_slice() {
                [sqlparser::ast::ObjectNamePart::Identifier(id)] => id.value.as_str(),
                _ => return false,
            };
            f.over.is_none()
                && f.filter.is_none()
                && !is_complex_function(name)
                && match &f.args {
                    FunctionArguments::None => true,
                    FunctionArguments::List(list) => list.args.iter().all(|arg| match arg {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                        | FunctionArg::Named { arg: FunctionArgExpr::Expr(e), .. }
                        | FunctionArg::ExprNamed { arg: FunctionArgExpr::Expr(e), .. } => pointwise(e),
                        _ => false,
                    }),
                    FunctionArguments::Subquery(_) => false,
                }
        }
        _ => false,
    }
}

/// Rewrite schema-field placeholders `s{src}f{field}` in the canonical AST to
/// `c{rank}` ordered by schema column index, strip redundant parens, and sort
/// commutative `AND`/`OR` chains so predicate order never alters the text.
///
/// Inputs are bound by first use instead. Where that order differs from the
/// ranks, the text alone cannot tell which input is which column, so the
/// ranks in input order are returned as a part of the code.
pub(super) fn canonicalize(ast: &mut Query, sources: &[Source<'_>]) -> Vec<String> {
    let mut maps = Vec::with_capacity(sources.len());
    let mut bound = Vec::new();
    for source in sources {
        let used: Vec<usize> = source
            .columns
            .iter()
            .filter_map(|name| source.table.schema.iter().position(|f| f.name == *name))
            .collect();
        let mut fields = used.clone();
        fields.sort_unstable();
        fields.dedup();
        let ranks: Map<usize, usize> = fields.into_iter().enumerate().map(|(r, f)| (f, r)).collect();
        if !used.is_sorted() {
            bound.push(format!(
                "$in{}:{:?}",
                source.index,
                used.iter().map(|f| ranks[f]).collect::<Vec<_>>()
            ));
        }
        maps.push(ranks);
    }
    let _ = ast.visit(&mut Remap { maps: &maps });
    let _ = ast.visit(&mut Simplify);
    bound
}

struct Remap<'a> {
    maps: &'a [Map<usize, usize>],
}

impl Remap<'_> {
    fn rewrite_ident(&self, id: &mut Ident) {
        if !id.value.contains("_s") {
            return;
        }
        let mut out = String::with_capacity(id.value.len());
        let mut rest = id.value.as_str();
        while let Some(pos) = rest.find("_s") {
            out.push_str(&rest[..pos + 1]);
            let after = &rest[pos + 2..];
            if let Some((src_s, tail)) = after.split_once('f')
                && let Ok(src) = src_s.parse::<usize>()
                && let digits = tail.bytes().take_while(|b| b.is_ascii_digit()).count()
                && digits > 0
                && let Ok(field) = tail[..digits].parse::<usize>()
                && let Some(rank) = self.maps.get(src).and_then(|m| m.get(&field))
            {
                out.push('c');
                out.push_str(&rank.to_string());
                rest = &tail[digits..];
            } else {
                out.push('s');
                rest = after;
            }
        }
        out.push_str(rest);
        id.value = out;
    }
}

impl VisitorMut for Remap<'_> {
    type Break = Error;
    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Error> {
        if let Expr::Identifier(id) = expr {
            self.rewrite_ident(id);
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_table_factor(&mut self, _: &mut sqlparser::ast::TableFactor) -> ControlFlow<Error> {
        ControlFlow::Continue(())
    }
    fn pre_visit_relation(&mut self, name: &mut sqlparser::ast::ObjectName) -> ControlFlow<Error> {
        for part in &mut name.0 {
            if let sqlparser::ast::ObjectNamePart::Identifier(id) = part {
                self.rewrite_ident(id);
            }
        }
        ControlFlow::Continue(())
    }
    fn post_visit_query(&mut self, q: &mut Query) -> ControlFlow<Error> {
        if let SetExpr::Select(select) = q.body.as_mut() {
            for table in &mut select.from {
                for join in &mut table.joins {
                    use sqlparser::ast::{JoinConstraint, JoinOperator};
                    let constraint = match &mut join.join_operator {
                        JoinOperator::Inner(c)
                        | JoinOperator::Join(c)
                        | JoinOperator::Left(c)
                        | JoinOperator::LeftOuter(c)
                        | JoinOperator::Right(c)
                        | JoinOperator::RightOuter(c)
                        | JoinOperator::FullOuter(c)
                        | JoinOperator::CrossJoin(c) => c,
                        _ => continue,
                    };
                    if let JoinConstraint::Using(keys) = constraint {
                        for key in keys {
                            for part in &mut key.0 {
                                if let sqlparser::ast::ObjectNamePart::Identifier(id) = part {
                                    self.rewrite_ident(id);
                                }
                            }
                        }
                    }
                }
            }
        }
        ControlFlow::Continue(())
    }
}

struct Simplify;

fn unwrap_atom(expr: &mut Expr) {
    while let Expr::Nested(inner) = expr {
        let atom = matches!(
            inner.as_ref(),
            Expr::Nested(_)
                | Expr::Identifier(_)
                | Expr::CompoundIdentifier(_)
                | Expr::Value(_)
                | Expr::Function(_)
                | Expr::Cast { .. }
                | Expr::Case { .. }
        );
        if !atom {
            break;
        }
        let inner = std::mem::replace(inner.as_mut(), Expr::Value(Value::Null.into()));
        *expr = inner;
    }
}

fn unwrap_top(expr: &mut Expr) {
    while let Expr::Nested(inner) = expr {
        let inner = std::mem::replace(inner.as_mut(), Expr::Value(Value::Null.into()));
        *expr = inner;
    }
}

fn unwrap_nested_for_bool(expr: Expr) -> Expr {
    match expr {
        Expr::Nested(inner)
            if matches!(
                inner.as_ref(),
                Expr::BinaryOp {
                    op: BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                        | BinaryOperator::Spaceship,
                    ..
                } | Expr::IsNull(_)
                    | Expr::IsNotNull(_)
                    | Expr::Like { .. }
                    | Expr::ILike { .. }
                    | Expr::Between { .. }
                    | Expr::InList { .. }
                    | Expr::Nested(_)
            ) =>
        {
            unwrap_nested_for_bool(*inner)
        }
        other => other,
    }
}

fn flatten_op(expr: Expr, op: BinaryOperator, out: &mut Vec<Expr>) {
    match expr {
        Expr::BinaryOp { left, op: inner_op, right } if inner_op == op => {
            flatten_op(*left, op.clone(), out);
            flatten_op(*right, op, out);
        }
        Expr::Nested(inner) if matches!(inner.as_ref(), Expr::BinaryOp { op: inner_op, .. } if *inner_op == op) =>
        {
            flatten_op(*inner, op, out);
        }
        other => out.push(unwrap_nested_for_bool(other)),
    }
}

impl VisitorMut for Simplify {
    type Break = Error;
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Error> {
        unwrap_atom(expr);
        if let Expr::BinaryOp { op, .. } = expr
            && matches!(op, BinaryOperator::And | BinaryOperator::Or)
        {
            let op = op.clone();
            let taken = std::mem::replace(expr, Expr::Value(Value::Null.into()));
            let mut terms = Vec::new();
            flatten_op(taken, op.clone(), &mut terms);
            terms.sort_by_cached_key(ToString::to_string);
            let mut iter = terms.into_iter();
            let mut acc = iter.next().unwrap();
            for term in iter {
                acc = Expr::BinaryOp { left: Box::new(acc), op: op.clone(), right: Box::new(term) };
            }
            *expr = acc;
        }
        ControlFlow::Continue(())
    }
    fn post_visit_query(&mut self, q: &mut Query) -> ControlFlow<Error> {
        if let SetExpr::Select(select) = q.body.as_mut() {
            for item in &mut select.projection {
                if let SelectItem::UnnamedExpr(e) = item {
                    unwrap_top(e);
                }
            }
            if let Some(sel) = &mut select.selection {
                unwrap_top(sel);
            }
            if let Some(hav) = &mut select.having {
                unwrap_top(hav);
            }
        }
        ControlFlow::Continue(())
    }
}
