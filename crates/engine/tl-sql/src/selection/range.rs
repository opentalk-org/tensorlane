//! Conservative scan bounds from top-level WHERE conjuncts. WHERE filters
//! rows before grouping, ordering, DISTINCT, windows and LIMIT, so skipping
//! blocks that cannot satisfy one conjunct never changes the result. The
//! complete predicate still runs over the remaining rows.
use super::{PreparedQuery, table_name};
use crate::{CatalogView, InputSchema, incremental::position};
use datafusion::{
    arrow::{
        array::{Array, StringArray},
        compute::cast,
        datatypes::{DataType, TimeUnit, TimestampMicrosecondType},
    },
    sql::sqlparser::ast::{
        self, BinaryOperator as Op, Expr, Query, Statement, TableFactor, UnaryOperator, Value, Visit, Visitor,
    },
};
use std::ops::{ControlFlow, RangeInclusive};
use tl_core::Hash;
use tl_graph::TypeSpec;

/// One table as the statement names it. Several tables of a snapshot can read
/// one root, so a root alone never says which binding a scan belongs to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanTable {
    /// The SQL qualifier of the view, or None for an unqualified name.
    pub alias: Option<String>,
    pub name: String,
}

impl ScanTable {
    pub(super) fn named(name: &ast::ObjectName) -> Option<Self> {
        let key = table_name(name)?;
        Some(Self { alias: key.schema().map(str::to_owned), name: key.table().to_owned() })
    }

    pub(super) fn bound<'a>(&self, views: &'a [CatalogView]) -> Option<&'a (Hash, InputSchema)> {
        views.iter().filter(|v| v.alias == self.alias).find_map(|v| v.tables.get(&self.name))
    }
}

/// Inclusive bounds on one physical column. Rows outside them, including
/// NULLs, cannot satisfy the statement's WHERE clause.
#[derive(Debug, PartialEq, Eq)]
pub struct ScanRange {
    /// The queried table, whose sources all skip the same blocks.
    pub table: ScanTable,
    /// The physical table whose block bounds decide the selection.
    pub root: Hash,
    /// A physical user column of `root`, or None for row positions.
    pub column: Option<usize>,
    pub values: RangeInclusive<i64>,
}

#[derive(Clone, Copy)]
enum Kind {
    Integer,
    Timestamp,
}

/// A logical column and the inclusive values it may hold.
type Bound = (usize, i64, i64);

impl PreparedQuery {
    /// The store applies a range to every scan of the selected roots, so
    /// the statement must read its single input exactly once.
    pub fn predicate_range(&self, views: &[CatalogView]) -> Option<ScanRange> {
        let Statement::Query(q) = &self.statement else { return None };
        let ast::SetExpr::Select(s) = &*q.body else { return None };
        let [from] = s.from.as_slice() else { return None };
        let TableFactor::Table { name, alias, args: None, .. } = &from.relation else { return None };
        if self.inputs.len() != 1
            || !from.joins.is_empty()
            || alias.as_ref().is_some_and(|a| !a.columns.is_empty())
            || !single_scan(&self.statement)
        {
            return None;
        }
        let table = ScanTable::named(name)?;
        let (root, schema) = table.bound(views)?;
        let fields = &schema.fields;
        // `rec.x` can be a field of the record `rec`. Only the qualifier of
        // the table itself makes it the column `x`.
        let column = |mut e: &Expr| {
            while let Expr::Nested(inner) = e {
                e = inner;
            }
            let i = position(&from.relation, e, fields.iter().map(|f| f.name.as_str()).chain(["_pos"]))?;
            let Some(field) = fields.get(i).filter(|f| f.name != "_pos") else {
                return Some((i, Kind::Integer));
            };
            let ty = if let TypeSpec::Nullable(inner) = &field.ty { inner } else { &field.ty };
            match ty {
                TypeSpec::Int => Some((i, Kind::Integer)),
                TypeSpec::Timestamp => Some((i, Kind::Timestamp)),
                _ => None,
            }
        };
        let (logical, lo, hi) = bounds(s.selection.as_ref()?, &column)?;
        let values = lo..=hi;
        let (root, column) = match &schema.aligned {
            // Row positions always come from the row root, also when extended.
            _ if fields.get(logical).is_none_or(|f| f.name == "_pos") => (root.clone(), None),
            Some(layout) => layout.physical(logical).map(|(root, i)| (root.clone(), Some(i)))?,
            None => (root.clone(), Some(logical)),
        };
        Some(ScanRange { table, root, column, values })
    }
}

/// Every physical root that must skip the same blocks when scans of `table`
/// are narrowed, and whether its binding is aligned. Extended tables have
/// several sources. A projected view or writer binding is aligned over one
/// source and still counts its rows.
pub fn scan_sources(views: &[CatalogView], table: &ScanTable) -> Option<(Vec<Hash>, bool)> {
    let (root, schema) = table.bound(views)?;
    Some(match &schema.aligned {
        Some(layout) => (layout.sources().cloned().collect(), true),
        None => (vec![root.clone()], false),
    })
}

/// Once the store skips whole blocks of an extended table, its aligned
/// reader must accept fewer rows than the full binding holds.
pub fn allow_block_subset(views: &mut [CatalogView], table: &ScanTable) -> tl_core::Result<()> {
    let stale = || tl_core::Error::PlanStale;
    let (_, schema) = views
        .iter_mut()
        .filter(|v| v.alias == table.alias)
        .find_map(|v| v.tables.get_mut(&table.name))
        .ok_or_else(stale)?;
    if let Some(layout) = &mut schema.aligned {
        std::sync::Arc::get_mut(layout).ok_or_else(stale)?.allow_subset();
    }
    Ok(())
}

fn single_scan(statement: &Statement) -> bool {
    #[derive(Default)]
    struct Count {
        queries: usize,
        tables: usize,
    }
    impl Visitor for Count {
        type Break = ();
        fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.queries += 1;
            ControlFlow::Continue(())
        }
        fn pre_visit_table_factor(&mut self, _: &TableFactor) -> ControlFlow<()> {
            self.tables += 1;
            ControlFlow::Continue(())
        }
    }
    // Subqueries, CTEs and derived tables are separate queries.
    let mut count = Count::default();
    let _ = statement.visit(&mut count);
    count.queries == 1 && count.tables == 1
}

fn bounds(e: &Expr, column: &impl Fn(&Expr) -> Option<(usize, Kind)>) -> Option<Bound> {
    match e {
        Expr::Nested(inner) => bounds(inner, column),
        Expr::Between { expr, negated: false, low, high } => {
            let (key, kind) = column(expr)?;
            Some((key, literal(low, kind)?.0, literal(high, kind)?.1))
        }
        Expr::BinaryOp { left, op: Op::And, right } => match (bounds(left, column), bounds(right, column)) {
            (Some(a), Some(b)) if a.0 == b.0 => Some((a.0, a.1.max(b.1), a.2.min(b.2))),
            // One range per query: prefer a closed interval, then the first.
            (Some(a), Some(b)) => Some(if closed(&b) && !closed(&a) { b } else { a }),
            (a, b) => a.or(b),
        },
        Expr::BinaryOp { left, op, right } => {
            let ((key, kind), value, op) = match column(left) {
                Some(found) => (found, right, op.clone()),
                None => (column(right)?, left, mirror(op)?),
            };
            let (a, b) = literal(value, kind)?;
            let (lo, hi) = match op {
                Op::Eq => (a, b),
                Op::Gt => (a.checked_add(1)?, i64::MAX),
                Op::GtEq => (a, i64::MAX),
                Op::Lt => (i64::MIN, b.checked_sub(1)?),
                Op::LtEq => (i64::MIN, b),
                _ => return None,
            };
            Some((key, lo, hi))
        }
        _ => None,
    }
}

fn closed(b: &Bound) -> bool {
    b.1 != i64::MIN && b.2 != i64::MAX
}

fn mirror(op: &Op) -> Option<Op> {
    Some(match op {
        Op::Eq => Op::Eq,
        Op::Gt => Op::Lt,
        Op::GtEq => Op::LtEq,
        Op::Lt => Op::Gt,
        Op::LtEq => Op::GtEq,
        _ => return None,
    })
}

/// The inclusive stored values a literal may compare equal to.
fn literal(e: &Expr, kind: Kind) -> Option<(i64, i64)> {
    match (e, kind) {
        (Expr::Nested(inner), _) => literal(inner, kind),
        (Expr::Value(v), Kind::Integer) => match &v.value {
            Value::Number(n, false) => n.parse().ok().map(|n| (n, n)),
            _ => None,
        },
        (Expr::UnaryOp { op: UnaryOperator::Minus, expr }, Kind::Integer) => {
            let (n, _) = literal(expr, kind)?;
            let n = n.checked_neg()?;
            Some((n, n))
        }
        (Expr::Value(v), Kind::Timestamp) => match &v.value {
            Value::SingleQuotedString(text) => micros(text),
            _ => None,
        },
        (Expr::TypedString(typed), Kind::Timestamp) => match (&typed.data_type, &typed.value.value) {
            (ast::DataType::Timestamp(_, ast::TimezoneInfo::None), Value::SingleQuotedString(text)) => {
                micros(text)
            }
            _ => None,
        },
        _ => None,
    }
}

/// Parse with the cast DataFusion applies to a timestamp literal. Widen by
/// one microsecond each way so any unit truncation stays inside the range.
fn micros(text: &str) -> Option<(i64, i64)> {
    let parsed =
        cast(&StringArray::from(vec![text]), &DataType::Timestamp(TimeUnit::Microsecond, None)).ok()?;
    let parsed = parsed
        .as_any()
        .downcast_ref::<datafusion::arrow::array::PrimitiveArray<TimestampMicrosecondType>>()?;
    if parsed.is_null(0) {
        return None;
    }
    let value = parsed.value(0);
    Some((value.checked_sub(1)?, value.checked_add(1)?))
}
