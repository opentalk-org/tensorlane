//! Row filters over single columns: comparisons with literals, `IN`, `BETWEEN` and `IS NULL`, joined by
//! `AND`, `OR` and `NOT`. Anything else is an error, for the SQL engine to evaluate.
pub(crate) mod stats;

use std::cmp::Ordering;
use std::sync::Arc;

use arrow_arith::boolean::{and_kleene, is_null, not, or_kleene};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, Scalar, StringArray,
};
use arrow_cast::cast;
use arrow_ord::cmp;
use arrow_schema::{ArrowError, DataType, TimeUnit};
use sqlparser::ast::{BinaryOperator as Op, Expr, UnaryOperator, Value};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;
use tl_core::{Error, Result, Set, invalid};
use tl_graph::{Field, TypeSpec};

use self::stats::{Stat, Stats};

#[derive(Clone, Debug)]
pub(crate) enum Predicate {
    /// `column <test> value`.
    Compare(usize, Test, Stat),
    IsNull(usize),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    Not(Box<Self>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Test {
    Equal,
    Less,
    Greater,
}

fn unsupported(what: impl std::fmt::Display) -> Error {
    invalid(format!("filter is not supported here: {what}"))
}

fn arrow(e: ArrowError) -> Error {
    Error::Schema(e.to_string())
}

fn negate(inner: Predicate, negated: bool) -> Predicate {
    if negated { Predicate::Not(Box::new(inner)) } else { inner }
}

impl Predicate {
    pub fn parse(sql: &str, schema: &[Field]) -> Result<Self> {
        let mut parser = Parser::new(&GenericDialect {}).try_with_sql(sql).map_err(unsupported)?;
        let expr = parser.parse_expr().map_err(unsupported)?;
        parser.expect_token(&Token::EOF).map_err(unsupported)?;
        Self::bind(&expr, schema)
    }

    fn bind(expr: &Expr, schema: &[Field]) -> Result<Self> {
        let both =
            |a: &Expr, b: &Expr| Ok((Box::new(Self::bind(a, schema)?), Box::new(Self::bind(b, schema)?)));
        Ok(match expr {
            Expr::Nested(inner) => Self::bind(inner, schema)?,
            Expr::UnaryOp { op: UnaryOperator::Not, expr } => negate(Self::bind(expr, schema)?, true),
            Expr::BinaryOp { left, op: Op::And, right } => {
                let (a, b) = both(left, right)?;
                Self::And(a, b)
            }
            Expr::BinaryOp { left, op: Op::Or, right } => {
                let (a, b) = both(left, right)?;
                Self::Or(a, b)
            }
            Expr::BinaryOp { left, op, right } => {
                if let Ok(column) = column(left, schema) {
                    Self::compare(column, op, right, schema)?
                } else {
                    let op = match op {
                        Op::Lt => &Op::Gt,
                        Op::LtEq => &Op::GtEq,
                        Op::Gt => &Op::Lt,
                        Op::GtEq => &Op::LtEq,
                        same => same,
                    };
                    Self::compare(column(right, schema)?, op, left, schema)?
                }
            }
            Expr::IsNull(inner) => Self::IsNull(column(inner, schema)?),
            Expr::IsNotNull(inner) => negate(Self::IsNull(column(inner, schema)?), true),
            Expr::Between { expr, negated, low, high } => {
                let column = column(expr, schema)?;
                let low = Self::compare(column, &Op::GtEq, low, schema)?;
                let high = Self::compare(column, &Op::LtEq, high, schema)?;
                negate(Self::And(Box::new(low), Box::new(high)), *negated)
            }
            Expr::InList { expr, list, negated } => {
                let column = column(expr, schema)?;
                let mut any = list.iter().map(|value| Self::compare(column, &Op::Eq, value, schema));
                let first = any.next().ok_or_else(|| unsupported("empty IN list"))??;
                let any = any.try_fold(first, |a, b| Ok::<_, Error>(Self::Or(Box::new(a), Box::new(b?))))?;
                negate(any, *negated)
            }
            Expr::Identifier(_) => {
                let column = column(expr, schema)?;
                if *plain(&schema[column].ty) != TypeSpec::Bool {
                    return Err(unsupported(format!("{expr} is not a condition")));
                }
                Self::Compare(column, Test::Equal, Stat::Int(1))
            }
            _ => return Err(unsupported(expr)),
        })
    }

    fn compare(column: usize, op: &Op, value: &Expr, schema: &[Field]) -> Result<Self> {
        let value = literal(value, plain(&schema[column].ty))?;
        let (test, negated) = match op {
            Op::Eq => (Test::Equal, false),
            Op::NotEq => (Test::Equal, true),
            Op::Lt => (Test::Less, false),
            Op::GtEq => (Test::Less, true),
            Op::Gt => (Test::Greater, false),
            Op::LtEq => (Test::Greater, true),
            _ => return Err(unsupported(op)),
        };
        Ok(negate(Self::Compare(column, test, value), negated))
    }

    pub fn columns(&self) -> Set<usize> {
        match self {
            Self::Compare(column, ..) | Self::IsNull(column) => [*column].into(),
            Self::And(a, b) | Self::Or(a, b) => a.columns().into_iter().chain(b.columns()).collect(),
            Self::Not(inner) => inner.columns(),
        }
    }

    /// Whether a block can hold a matching row, given what is known about its columns.
    pub fn may_match<'a>(&self, stats: &impl Fn(usize) -> Option<&'a Stats>) -> bool {
        self.possible(true, stats)
    }

    /// Whether some row can evaluate to `outcome`.
    fn possible<'a>(&self, outcome: bool, stats: &impl Fn(usize) -> Option<&'a Stats>) -> bool {
        match self {
            Self::Not(inner) => inner.possible(!outcome, stats),
            Self::And(a, b) | Self::Or(a, b) => {
                let (a, b) = (a.possible(outcome, stats), b.possible(outcome, stats));
                if matches!(self, Self::And(..)) == outcome { a && b } else { a || b }
            }
            Self::IsNull(column) => !outcome || stats(*column).is_none_or(|chunk| chunk.nulls > 0),
            Self::Compare(column, test, value) => {
                let Some(chunk) = stats(*column) else { return true };
                let side = |bound: &Option<Stat>| bound.as_ref().and_then(|bound| bound.compare(value));
                let (min, max) = (side(&chunk.min), side(&chunk.max));
                // A bound that is missing excludes nothing.
                let least = |allowed: &[Ordering]| min.is_none_or(|min| allowed.contains(&min));
                let most = |allowed: &[Ordering]| max.is_none_or(|max| allowed.contains(&max));
                use Ordering::{Equal, Greater, Less};
                match (test, outcome) {
                    (Test::Equal, true) => least(&[Less, Equal]) && most(&[Equal, Greater]),
                    (Test::Equal, false) => least(&[Less, Greater]) || most(&[Less, Greater]),
                    (Test::Less, true) => least(&[Less]),
                    (Test::Less, false) => most(&[Equal, Greater]),
                    (Test::Greater, true) => most(&[Greater]),
                    (Test::Greater, false) => least(&[Less, Equal]),
                }
            }
        }
    }

    /// SQL three-valued result for every row. `array` finds a column by number.
    pub fn evaluate(&self, array: &impl Fn(usize) -> Result<ArrayRef>) -> Result<BooleanArray> {
        match self {
            Self::Not(inner) => not(&inner.evaluate(array)?),
            Self::And(a, b) => and_kleene(&a.evaluate(array)?, &b.evaluate(array)?),
            Self::Or(a, b) => or_kleene(&a.evaluate(array)?, &b.evaluate(array)?),
            Self::IsNull(column) => is_null(&array(*column)?),
            Self::Compare(column, test, value) => {
                let array = array(*column)?;
                let value = Scalar::new(value.array(array.data_type())?);
                match test {
                    Test::Equal => cmp::eq(&array, &value),
                    Test::Less => cmp::lt(&array, &value),
                    Test::Greater => cmp::gt(&array, &value),
                }
            }
        }
        .map_err(arrow)
    }
}

impl Stat {
    fn array(&self, ty: &DataType) -> Result<ArrayRef> {
        let array: ArrayRef = match self {
            Self::Int(value) => Arc::new(Int64Array::from(vec![*value])),
            Self::Float(value) => Arc::new(Float64Array::from(vec![*value])),
            Self::Bytes(value) => Arc::new(BinaryArray::from(vec![value.as_slice()])),
        };
        cast(&array, ty).map_err(arrow)
    }
}

fn plain(ty: &TypeSpec) -> &TypeSpec {
    if let TypeSpec::Nullable(inner) = ty { inner } else { ty }
}

fn column(expr: &Expr, schema: &[Field]) -> Result<usize> {
    let Expr::Identifier(name) = expr else { return Err(unsupported(expr)) };
    let found = schema.iter().position(|field| field.name == name.value);
    found.ok_or_else(|| invalid(format!("filter column {name} is not in the table")))
}

fn literal(expr: &Expr, ty: &TypeSpec) -> Result<Stat> {
    let mismatch = || unsupported(format!("{expr} compared with {ty:?}"));
    let text = match expr {
        Expr::Value(value) => match (&value.value, ty) {
            (Value::Number(number, _), TypeSpec::Int | TypeSpec::Float) => number.to_string(),
            (Value::Boolean(flag), TypeSpec::Bool) => return Ok(Stat::Int((*flag).into())),
            (Value::SingleQuotedString(text), TypeSpec::Str | TypeSpec::Timestamp) => text.clone(),
            _ => return Err(mismatch()),
        },
        Expr::UnaryOp { op: UnaryOperator::Minus, expr: inner } => match &**inner {
            Expr::Value(value) if let Value::Number(number, _) = &value.value => format!("-{number}"),
            _ => return Err(mismatch()),
        },
        _ => return Err(mismatch()),
    };
    parse_text(&text, ty)
}

/// Read a value of an orderable type from its text.
pub(crate) fn parse_text(text: &str, ty: &TypeSpec) -> Result<Stat> {
    let mismatch = || invalid(format!("{text:?} is not a value of type {ty:?}"));
    Ok(match ty {
        TypeSpec::Str => Stat::Bytes(text.as_bytes().to_vec()),
        TypeSpec::Int => Stat::Int(text.parse().map_err(|_| mismatch())?),
        TypeSpec::Float => Stat::Float(text.parse().map_err(|_| mismatch())?),
        TypeSpec::Bool => Stat::Int(text.parse::<bool>().map_err(|_| mismatch())?.into()),
        TypeSpec::Timestamp => {
            let text: ArrayRef = Arc::new(StringArray::from(vec![text]));
            let time =
                cast(&text, &DataType::Timestamp(TimeUnit::Microsecond, None)).map_err(|_| mismatch())?;
            let micros = cast(&time, &DataType::Int64).map_err(arrow)?;
            self::stats::column_stats(&micros).min.ok_or_else(mismatch)?
        }
        _ => return Err(unsupported(format!("type {ty:?}"))),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> Vec<Field> {
        let optional = TypeSpec::Nullable(Box::new(TypeSpec::Int));
        let fields =
            [("a", optional), ("s", TypeSpec::Str), ("ok", TypeSpec::Bool), ("t", TypeSpec::Timestamp)];
        fields.map(|(name, ty)| Field::new(name, ty)).to_vec()
    }

    fn matches(sql: &str) -> Vec<Option<bool>> {
        let columns: [ArrayRef; 4] = [
            Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])),
            Arc::new(StringArray::from(vec!["x", "y", "z"])),
            Arc::new(BooleanArray::from(vec![true, false, true])),
            Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![0, 1, 86_400_000_000])),
        ];
        let predicate = Predicate::parse(sql, &schema()).unwrap();
        predicate.evaluate(&|i| Ok(columns[i].clone())).unwrap().iter().collect()
    }

    #[test]
    fn filters_follow_sql_null_rules() {
        let (yes, no) = (Some(true), Some(false));
        assert_eq!(matches("a >= 1 AND NOT s = 'z'"), [yes, None, no]);
        assert_eq!(matches("2 < a OR s IN ('x', 'y')"), [yes, yes, yes]);
        assert_eq!(matches("a IS NULL"), [no, yes, no]);
        assert_eq!(matches("a NOT BETWEEN -1 AND 2"), [no, None, yes]);
        assert_eq!(matches("ok AND t >= '1970-01-02'"), [no, no, yes]);
        assert_eq!(matches("s <> 'x'"), [no, yes, yes]);
        for sql in ["a", "b = 1", "a = s", "a + 1 = 2", "a = 1; a = 2", "a = 'x'", "lower(s) = 'x'"] {
            assert!(Predicate::parse(sql, &schema()).is_err(), "{sql}");
        }
    }

    #[test]
    fn blocks_are_skipped_only_when_no_row_can_match() {
        let chunk =
            |min, max| Stats { min: Some(Stat::Int(min)), max: Some(Stat::Int(max)), nulls: 0, exact: true };
        let (range, one) = (chunk(5, 9), chunk(5, 5));
        let may = |sql: &str, chunk: &Stats| {
            Predicate::parse(sql, &schema()).unwrap().may_match(&|i| (i == 0).then_some(chunk))
        };
        for sql in
            ["a = 9", "a < 6", "a > 8", "a <= 5", "a <> 5", "a = 1 OR s = 'q'", "NOT a = 7", "a IS NOT NULL"]
        {
            assert!(may(sql, &range), "{sql}");
        }
        for sql in ["a = 4", "a < 5", "a > 9", "a >= 10", "a IS NULL", "a IN (1, 20)", "NOT (a > 4)"] {
            assert!(!may(sql, &range), "{sql}");
        }
        assert!(!may("a <> 5", &one));
    }

    #[test]
    fn signed_zeros_are_skipped_only_if_the_filter_drops_them() {
        let schema = [Field::new("x", TypeSpec::Float)];
        for value in [-0.0, 0.0] {
            let array: ArrayRef = Arc::new(Float64Array::from(vec![value]));
            let known = stats::column_stats(&array);
            for op in ["=", "<>", "<", "<=", ">", ">="] {
                for zero in ["0.0", "-0.0"] {
                    let filter = Predicate::parse(&format!("x {op} {zero}"), &schema).unwrap();
                    let passes = filter.evaluate(&|_| Ok(array.clone())).unwrap().value(0);
                    assert!(!passes || filter.may_match(&|_| Some(&known)), "{value} {op} {zero}");
                }
            }
        }
        let negative: ArrayRef = Arc::new(Float64Array::from(vec![-0.0; 3]));
        let known = stats::column_stats(&negative);
        assert!(Predicate::parse("x <> 0.0", &schema).unwrap().may_match(&|_| Some(&known)));
    }
}
