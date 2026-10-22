//! Which stored views can be position references (design §8): a filter over one table that
//! passes `_id` through and selects plain columns, so each view row is one input row.

use datafusion::sql::sqlparser::ast::{
    Expr, GroupByExpr, Ident, ObjectNamePart, SelectItem, SetExpr, Statement, TableFactor,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;

/// A view `SELECT <columns> FROM <table> [WHERE <filter>]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefShape {
    pub table: String,
    /// `(input column, view column)` of user columns; `None` for `*`.
    pub columns: Option<Vec<(String, String)>>,
    pub filter: Option<String>,
}

/// The name DataFusion resolves an identifier to (unquoted names are lowercased).
fn name(i: &Ident) -> String {
    match i.quote_style {
        Some(_) => i.value.clone(),
        None => i.value.to_lowercase(),
    }
}

/// `Some` when every view row is one row of a single input, its `_id` unchanged.
pub fn ref_shape(sql: &str) -> Option<RefShape> {
    let stmts = Parser::parse_sql(&GenericDialect {}, sql).ok()?;
    let [Statement::Query(q)] = stmts.as_slice() else {
        return None;
    };
    if q.with.is_some() || q.order_by.is_some() || q.limit_clause.is_some() || q.fetch.is_some() {
        return None;
    }
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return None;
    };
    let grouped = match &sel.group_by {
        GroupByExpr::All(_) => true,
        GroupByExpr::Expressions(e, m) => !e.is_empty() || !m.is_empty(),
    };
    if sel.distinct.is_some()
        || sel.top.is_some()
        || grouped
        || sel.having.is_some()
        || sel.qualify.is_some()
        || sel.prewhere.is_some()
        || !sel.lateral_views.is_empty()
        || !sel.named_window.is_empty()
    {
        return None;
    }
    let [from] = sel.from.as_slice() else {
        return None;
    };
    if !from.joins.is_empty() {
        return None;
    }
    let TableFactor::Table {
        name: table,
        alias,
        args: None,
        version: None,
        ..
    } = &from.relation
    else {
        return None;
    };
    let [ObjectNamePart::Identifier(t)] = table.0.as_slice() else {
        return None;
    };
    let qualifier = alias
        .as_ref()
        .map(|a| name(&a.name))
        .unwrap_or_else(|| name(t));
    let column = |e: &Expr| -> Option<String> {
        match e {
            Expr::Identifier(i) => Some(name(i)),
            Expr::CompoundIdentifier(parts) => match parts.as_slice() {
                [q, c] if name(q) == qualifier => Some(name(c)),
                _ => None,
            },
            _ => None,
        }
    };
    let mut columns = Vec::new();
    let mut star = false;
    let mut has_id = false;
    for item in &sel.projection {
        let (from, to) = match item {
            SelectItem::Wildcard(opts) if *opts == Default::default() => {
                star = true;
                continue;
            }
            SelectItem::UnnamedExpr(e) => {
                let c = column(e)?;
                (c.clone(), c)
            }
            SelectItem::ExprWithAlias { expr, alias } => (column(expr)?, name(alias)),
            _ => return None,
        };
        match (from.as_str(), to.as_str()) {
            ("_id", "_id") => has_id = true,
            (f, t) if f.starts_with('_') || t.starts_with('_') => return None,
            _ => columns.push((from, to)),
        }
    }
    let columns = match (star, has_id, columns.is_empty()) {
        (true, false, true) => None,
        (false, true, _) => Some(columns),
        _ => return None,
    };
    Some(RefShape {
        table: name(t),
        columns,
        filter: sel.selection.as_ref().map(|e| e.to_string()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_of_one_table_with_plain_columns_qualify() {
        let s = ref_shape("SELECT _id, x, y AS z FROM t WHERE x > 3").unwrap();
        assert_eq!(s.table, "t");
        assert_eq!(
            s.columns,
            Some(vec![("x".into(), "x".into()), ("y".into(), "z".into())])
        );
        assert_eq!(s.filter.as_deref(), Some("x > 3"));
        assert_eq!(ref_shape("SELECT * FROM t").unwrap().columns, None);
        assert!(ref_shape("SELECT a._id, a.x FROM t AS a").is_some());
    }

    #[test]
    fn anything_else_does_not() {
        for sql in [
            "SELECT x FROM t",
            "SELECT 'k' || _id AS _id, x FROM t",
            "SELECT _id, x * 2 AS y FROM t",
            "SELECT _id, _pos FROM t",
            "SELECT * , x FROM t",
            "SELECT _id, x FROM t JOIN u ON t._id = u._id",
            "SELECT _id, x FROM t ORDER BY x",
            "SELECT DISTINCT _id, x FROM t",
            "SELECT _id, x FROM t UNION ALL SELECT _id, x FROM u",
            "SELECT _id FROM t GROUP BY _id",
        ] {
            assert_eq!(ref_shape(sql), None, "{sql}");
        }
    }
}
