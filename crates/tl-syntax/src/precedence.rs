//! sqlparser reads everything after `IS DISTINCT FROM` as its right operand:
//! `a IS DISTINCT FROM b AND c` became `a IS DISTINCT FROM (b AND c)`. Give
//! `AND`, `OR` and `IS` tests that follow it back to the whole comparison.
//! It also reads a column called `user` as a call without arguments.
use sqlparser::{
    ast::{BinaryOperator, Expr, Function, FunctionArguments, UnaryOperator, VisitMut, VisitorMut},
    dialect::GenericDialect,
    parser::{Parser, ParserOptions},
};
use std::ops::ControlFlow;
use tl_core::Result;

/// Correct a parsed statement or expression. Returns whether it changed.
pub fn regroup(node: &mut impl VisitMut) -> bool {
    let mut regroup = Regroup(false);
    let _ = node.visit(&mut regroup);
    regroup.0
}

/// The source of one condition, for a parser that does not call [`regroup`].
pub fn regrouped(condition: &str) -> Result<String> {
    // Strings print exactly only when they keep the spelling of the source.
    let mut parser = Parser::new(&GenericDialect)
        .with_options(ParserOptions::new().with_unescape(false))
        .try_with_sql(condition)
        .map_err(super::sql_error)?;
    let Ok(mut expr) = parser.parse_expr() else { return Ok(condition.to_owned()) };
    Ok(if regroup(&mut expr) { expr.to_string() } else { condition.to_owned() })
}

struct Regroup(bool);

impl VisitorMut for Regroup {
    type Break = ();
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Expr::Function(call) = expr
            && let Some(column) = named(call)
        {
            *expr = column;
            self.0 = true;
        }
        while rotate(expr) {
            self.0 = true;
        }
        ControlFlow::Continue(())
    }
}

/// The column behind `user` or `orders.user`. No such function exists here,
/// while `current_date` and the like are functions.
fn named(call: &Function) -> Option<Expr> {
    if call.args != FunctionArguments::None || call.over.is_some() {
        return None;
    }
    let mut parts = call.name.0.iter().map(|part| part.as_ident().cloned()).collect::<Option<Vec<_>>>()?;
    let words = ["user", "current_user", "session_user", "current_catalog"];
    match parts.len() {
        1 if words.iter().any(|word| parts[0].value.eq_ignore_ascii_case(word)) => {
            Some(Expr::Identifier(parts.remove(0)))
        }
        2 => Some(Expr::CompoundIdentifier(parts)),
        _ => None,
    }
}

/// How tightly an operator holds its operands. Parentheses are nodes of their
/// own, so a looser operator directly on the right is always a misreading.
fn strength(expr: &Expr) -> u8 {
    match expr {
        Expr::BinaryOp { op: BinaryOperator::Or, .. } => 1,
        Expr::BinaryOp { op: BinaryOperator::And, .. } => 2,
        Expr::UnaryOp { op: UnaryOperator::Not, .. } => 3,
        Expr::IsDistinctFrom(..) | Expr::IsNotDistinctFrom(..) => 4,
        expr if tested(expr) => 4,
        _ => 5,
    }
}

fn tested(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsTrue(_)
            | Expr::IsNotTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsNotFalse(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotUnknown(_)
    )
}

fn right(expr: &mut Expr) -> Option<&mut Expr> {
    match expr {
        Expr::BinaryOp { op: BinaryOperator::Or | BinaryOperator::And, right, .. }
        | Expr::UnaryOp { op: UnaryOperator::Not, expr: right }
        | Expr::IsDistinctFrom(_, right)
        | Expr::IsNotDistinctFrom(_, right) => Some(right),
        _ => None,
    }
}

fn left(expr: &mut Expr) -> Option<&mut Expr> {
    match expr {
        Expr::BinaryOp { op: BinaryOperator::Or | BinaryOperator::And, left, .. }
        | Expr::IsDistinctFrom(left, _)
        | Expr::IsNotDistinctFrom(left, _)
        | Expr::IsNull(left)
        | Expr::IsNotNull(left)
        | Expr::IsTrue(left)
        | Expr::IsNotTrue(left)
        | Expr::IsFalse(left)
        | Expr::IsNotFalse(left)
        | Expr::IsUnknown(left)
        | Expr::IsNotUnknown(left) => Some(left),
        _ => None,
    }
}

/// Turn `x op (y looser z)` into `(x op y) looser z`.
fn rotate(expr: &mut Expr) -> bool {
    let held = strength(expr);
    let distinct = matches!(expr, Expr::IsDistinctFrom(..) | Expr::IsNotDistinctFrom(..));
    let looser = |e: &Expr| strength(e) < held || distinct && strength(e) == held;
    let Some(operand) = right(expr).filter(|e| looser(e) && !is_not(e)) else { return false };
    let mut root = std::mem::replace(operand, Expr::value(sqlparser::ast::Value::Null));
    // The first operand of the misread part is the real right operand.
    let mut place = &mut root;
    while left(place).is_some_and(|e| looser(e) && !is_not(e)) {
        place = left(place).expect("checked above");
    }
    let place = left(place).expect("every looser operator but NOT has a left operand");
    let first = std::mem::replace(place, Expr::value(sqlparser::ast::Value::Null));
    *right(expr).expect("checked above") = first;
    let whole = std::mem::replace(expr, Expr::value(sqlparser::ast::Value::Null));
    // Its printed form is parsed again, by the same parser.
    *place = if distinct { Expr::Nested(Box::new(whole)) } else { whole };
    *expr = root;
    true
}

fn is_not(expr: &Expr) -> bool {
    matches!(expr, Expr::UnaryOp { op: UnaryOperator::Not, .. })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_distinct_test_ends_before_looser_operators() {
        for (source, expected) in [
            ("a IS DISTINCT FROM b AND c", "(a IS DISTINCT FROM b) AND c"),
            ("a IS NOT DISTINCT FROM b OR c AND d", "(a IS NOT DISTINCT FROM b) OR c AND d"),
            ("NOT a IS DISTINCT FROM b AND c", "NOT (a IS DISTINCT FROM b) AND c"),
            ("p AND a IS DISTINCT FROM b OR c", "p AND (a IS DISTINCT FROM b) OR c"),
            ("a IS DISTINCT FROM b IS NULL", "(a IS DISTINCT FROM b) IS NULL"),
            (
                "a IS DISTINCT FROM b AND c IS DISTINCT FROM d AND e",
                "(a IS DISTINCT FROM b) AND (c IS DISTINCT FROM d) AND e",
            ),
        ] {
            let printed = regrouped(source).unwrap();
            assert_eq!(printed, expected);
            assert_eq!(regrouped(&printed).unwrap(), expected, "{source}");
        }
        // The tree has to agree with the text, which hides a wrong grouping.
        let parse = |text: &str| {
            let mut expr = Parser::new(&GenericDialect).try_with_sql(text).unwrap().parse_expr().unwrap();
            regroup(&mut expr);
            expr
        };
        let Expr::BinaryOp { left, op: BinaryOperator::And, .. } = parse("NOT a IS DISTINCT FROM b AND c")
        else {
            panic!("AND must be the outer operator")
        };
        assert!(is_not(&left));
        let Expr::BinaryOp { op: BinaryOperator::Or, .. } = parse("p AND a IS DISTINCT FROM b OR c") else {
            panic!("OR must be the outer operator")
        };
        for unchanged in [
            "a IS DISTINCT FROM b",
            "a IS DISTINCT FROM (b AND c)",
            "a AND b OR NOT c IS NULL AND d",
            "a IS DISTINCT FROM NOT b",
            "a IS DISTINCT FROM b + 1 = c",
        ] {
            assert_eq!(regrouped(unchanged).unwrap(), unchanged);
        }
    }

    #[test]
    fn a_column_may_have_the_name_of_a_session_value() {
        for (source, column) in [
            ("user", true),
            ("USER", true),
            ("shop.user", true),
            ("current_user", true),
            ("current_date", false),
        ] {
            let mut expr = Parser::new(&GenericDialect).try_with_sql(source).unwrap().parse_expr().unwrap();
            regroup(&mut expr);
            let read = matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_));
            assert_eq!((read, expr.to_string().as_str()), (column, source));
        }
    }
}
