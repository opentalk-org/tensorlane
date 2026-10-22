//! What kind of SQL node a view is (design §3.7): row-local SQL streams per input batch;
//! set-based SQL waits for complete inputs. Decided from the query text, before any input
//! exists, given which inputs are live in the job.

use std::collections::BTreeSet;

use datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr, GroupByExpr, JoinConstraint, JoinOperator, ObjectNamePart, Query, Select,
    SetExpr, SetOperator, SetQuantifier, Statement, TableFactor, Visit, Visitor,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use fg_core::{Error, Result};

/// One `SELECT` of a `UNION ALL` chain (the whole query when there is no union).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Arm {
    pub sql: String,
    /// The live input this arm reads row by row; `None` when it reads only fixed inputs.
    pub stream: Option<String>,
    /// Live inputs this arm joins as the parent side of `<stream>._parent = <t>._id`: read as
    /// committed when a batch arrives (children are committed after their parents).
    pub parents: Vec<String>,
    /// The first relation of the arm's `FROM`: its positions are inherited.
    pub driving: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ViewShape {
    /// Filters, projections, `UNION ALL`, joins on `_id`/`_parent` and lookups.
    RowLocal {
        arms: Vec<Arm>,
        union: bool,
        /// No negation or outer join: restricting one input to some rows gives exactly the
        /// output rows derived from them (used to maintain the view from version diffs).
        monotone: bool,
    },
    /// Waits for complete inputs; the reason names the construct.
    SetBased { reason: String },
}

impl ViewShape {
    pub fn is_set_based(&self) -> bool {
        matches!(self, ViewShape::SetBased { .. })
    }
}

const AGGREGATES: &[&str] = &[
    "count",
    "sum",
    "avg",
    "mean",
    "min",
    "max",
    "array_agg",
    "string_agg",
    "median",
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "var",
    "var_pop",
    "var_samp",
    "variance",
    "corr",
    "covar",
    "covar_pop",
    "covar_samp",
    "approx_distinct",
    "approx_median",
    "approx_percentile_cont",
    "bool_and",
    "bool_or",
    "bit_and",
    "bit_or",
    "bit_xor",
    "first_value",
    "last_value",
    "nth_value",
    "grouping",
];

fn object_name(parts: &[ObjectNamePart]) -> String {
    parts
        .iter()
        .map(|p| match p {
            ObjectNamePart::Identifier(i) => i.value.clone(),
            other => other.to_string(),
        })
        .collect::<Vec<_>>()
        .join(".")
}

/// Aggregates, window functions and subqueries inside expressions.
#[derive(Default)]
struct ExprScan {
    aggregate: Option<String>,
    window: bool,
    subquery_relations: Vec<String>,
    negated_subquery: bool,
}

impl Visitor for ExprScan {
    type Break = ();
    fn pre_visit_expr(&mut self, e: &Expr) -> std::ops::ControlFlow<()> {
        match e {
            Expr::Function(f) => {
                if f.over.is_some() {
                    self.window = true;
                } else {
                    let name = object_name(&f.name.0).to_ascii_lowercase();
                    if AGGREGATES.contains(&name.as_str()) || name.starts_with("regr_") {
                        self.aggregate.get_or_insert(name);
                    }
                }
            }
            Expr::InSubquery {
                subquery, negated, ..
            } => {
                self.negated_subquery |= *negated;
                self.subquery_relations.extend(relations_of_query(subquery));
            }
            Expr::Exists { subquery, negated } => {
                self.negated_subquery |= *negated;
                self.subquery_relations.extend(relations_of_query(subquery));
            }
            Expr::Subquery(q) => self.subquery_relations.extend(relations_of_query(q)),
            _ => {}
        }
        std::ops::ControlFlow::Continue(())
    }
}

struct Relations(Vec<String>);

impl Visitor for Relations {
    type Break = ();
    fn pre_visit_relation(
        &mut self,
        r: &datafusion::sql::sqlparser::ast::ObjectName,
    ) -> std::ops::ControlFlow<()> {
        self.0.push(object_name(&r.0));
        std::ops::ControlFlow::Continue(())
    }
}

fn relations_of_query(q: &Query) -> Vec<String> {
    let mut r = Relations(Vec::new());
    let _ = q.visit(&mut r);
    r.0
}

fn set_based(reason: impl Into<String>) -> Result<ViewShape> {
    Ok(ViewShape::SetBased {
        reason: reason.into(),
    })
}

/// `a._parent = b._id` (either order): returns (child alias, parent alias).
fn parent_join(on: &Expr) -> Option<(String, String)> {
    let Expr::BinaryOp {
        left,
        op: BinaryOperator::Eq,
        right,
    } = on
    else {
        return None;
    };
    let side = |e: &Expr| match e {
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            Some((parts[0].value.clone(), parts[1].value.clone()))
        }
        _ => None,
    };
    let (l, r) = (side(left)?, side(right)?);
    match (l.1.as_str(), r.1.as_str()) {
        ("_parent", "_id") => Some((l.0, r.0)),
        ("_id", "_parent") => Some((r.0, l.0)),
        _ => None,
    }
}

fn arm_of(select: &Select, live: &BTreeSet<String>, monotone: &mut bool) -> Result<ArmOrWait> {
    if select.distinct.is_some() {
        return Ok(ArmOrWait::Wait("DISTINCT".into()));
    }
    let grouped = match &select.group_by {
        GroupByExpr::All(_) => true,
        GroupByExpr::Expressions(e, _) => !e.is_empty(),
    };
    if grouped {
        return Ok(ArmOrWait::Wait("GROUP BY".into()));
    }
    if select.having.is_some() {
        return Ok(ArmOrWait::Wait("HAVING".into()));
    }
    if !select.named_window.is_empty() || select.qualify.is_some() {
        return Ok(ArmOrWait::Wait("a window function".into()));
    }
    let mut scan = ExprScan::default();
    let _ = select.projection.visit(&mut scan);
    let _ = select.selection.visit(&mut scan);
    for twj in &select.from {
        for j in &twj.joins {
            let _ = j.join_operator.visit(&mut scan);
        }
    }
    if scan.window {
        return Ok(ArmOrWait::Wait("a window function".into()));
    }
    if let Some(a) = scan.aggregate {
        return Ok(ArmOrWait::Wait(format!("the aggregate {a}()")));
    }
    if let Some(t) = scan.subquery_relations.iter().find(|t| live.contains(*t)) {
        return Ok(ArmOrWait::Wait(format!(
            "a subquery over the live input {t}"
        )));
    }
    *monotone &= !scan.negated_subquery;

    // (name, alias) of every relation in FROM / JOIN, and the join constraints.
    let mut factors: Vec<(String, String)> = Vec::new();
    let mut ons: Vec<&Expr> = Vec::new();
    for twj in &select.from {
        let mut all = vec![&twj.relation];
        for j in &twj.joins {
            all.push(&j.relation);
            let (outer, constraint) = match &j.join_operator {
                JoinOperator::Join(c) | JoinOperator::Inner(c) | JoinOperator::StraightJoin(c) => {
                    (false, Some(c))
                }
                JoinOperator::Semi(c) | JoinOperator::LeftSemi(c) | JoinOperator::RightSemi(c) => {
                    (false, Some(c))
                }
                JoinOperator::CrossJoin(c) => (false, Some(c)),
                JoinOperator::Left(c)
                | JoinOperator::LeftOuter(c)
                | JoinOperator::Right(c)
                | JoinOperator::RightOuter(c)
                | JoinOperator::FullOuter(c)
                | JoinOperator::Anti(c)
                | JoinOperator::LeftAnti(c)
                | JoinOperator::RightAnti(c) => (true, Some(c)),
                _ => (true, None),
            };
            *monotone &= !outer;
            if let Some(JoinConstraint::On(e)) = constraint {
                ons.push(e);
            }
        }
        for f in all {
            match f {
                TableFactor::Table { name, alias, .. } => {
                    let n = object_name(&name.0);
                    let a = alias
                        .as_ref()
                        .map(|a| a.name.value.clone())
                        .unwrap_or(n.clone());
                    factors.push((n, a));
                }
                TableFactor::Derived { subquery, .. } => {
                    if let Some(t) = relations_of_query(subquery)
                        .into_iter()
                        .find(|t| live.contains(t))
                    {
                        return Ok(ArmOrWait::Wait(format!(
                            "a subquery over the live input {t}"
                        )));
                    }
                }
                _ => {}
            }
        }
    }
    let live_factors: Vec<&(String, String)> =
        factors.iter().filter(|(n, _)| live.contains(n)).collect();
    let driving = factors.first().map(|(n, _)| n.clone());
    let (stream, parents) = match live_factors.as_slice() {
        [] => (None, vec![]),
        [one] => (Some(one.0.clone()), vec![]),
        [a, b] if a.0 != b.0 => {
            let found = ons.iter().find_map(|e| parent_join(e)).and_then(|(c, p)| {
                let by_alias =
                    |x: &str| live_factors.iter().find(|f| f.1 == x).map(|f| f.0.clone());
                Some((by_alias(&c)?, by_alias(&p)?))
            });
            match found {
                Some((child, parent)) => (Some(child), vec![parent]),
                None => {
                    return Ok(ArmOrWait::Wait(format!(
                        "a join of two live inputs ({} and {}) not on _parent = _id",
                        a.0, b.0
                    )));
                }
            }
        }
        _ => {
            return Ok(ArmOrWait::Wait(
                "a join of more than two live inputs".into(),
            ));
        }
    };
    Ok(ArmOrWait::Arm(Arm {
        sql: select.to_string(),
        stream,
        parents,
        driving,
    }))
}

enum ArmOrWait {
    Arm(Arm),
    Wait(String),
}

fn union_arms<'a>(s: &'a SetExpr, out: &mut Vec<&'a SetExpr>) -> std::result::Result<(), String> {
    match s {
        SetExpr::SetOperation {
            left,
            op: SetOperator::Union,
            set_quantifier: SetQuantifier::All,
            right,
        } => {
            union_arms(left, out)?;
            union_arms(right, out)
        }
        SetExpr::SetOperation { op, .. } => Err(format!("{op} (without ALL)")),
        SetExpr::Query(q)
            if q.order_by.is_none() && q.limit_clause.is_none() && q.with.is_none() =>
        {
            union_arms(&q.body, out)
        }
        other => {
            out.push(other);
            Ok(())
        }
    }
}

/// Classify a view's SQL (parameters bound, versions rewritten) given its live inputs.
pub fn classify(sql: &str, live: &BTreeSet<String>) -> Result<ViewShape> {
    let stmts = Parser::parse_sql(&GenericDialect {}, sql).map_err(Error::sql)?;
    let [Statement::Query(q)] = stmts.as_slice() else {
        return Err(Error::Sql("a view is one SELECT query".into()));
    };
    if q.order_by.is_some() {
        return set_based("ORDER BY");
    }
    if q.limit_clause.is_some() || q.fetch.is_some() {
        return set_based("LIMIT");
    }
    if let Some(with) = &q.with {
        let mut rels = Vec::new();
        for cte in &with.cte_tables {
            rels.extend(relations_of_query(&cte.query));
        }
        if let Some(t) = rels.iter().find(|t| live.contains(*t)) {
            return set_based(format!("a WITH query over the live input {t}"));
        }
    }
    let mut parts = Vec::new();
    if let Err(op) = union_arms(&q.body, &mut parts) {
        return set_based(op);
    }
    let union = parts.len() > 1;
    let mut monotone = true;
    let mut arms = Vec::new();
    for part in parts {
        let SetExpr::Select(sel) = part else {
            if relations_of_query(q).iter().any(|t| live.contains(t)) {
                return set_based(format!("{part}"));
            }
            continue;
        };
        match arm_of(sel, live, &mut monotone)? {
            ArmOrWait::Arm(a) => arms.push(a),
            ArmOrWait::Wait(reason) => return set_based(reason),
        }
    }
    if q.with.is_some() {
        // CTEs must stay with the query that uses them: one arm, over fixed inputs only.
        let driving = arms.first().and_then(|a| a.driving.clone());
        arms = vec![Arm {
            sql: sql.to_string(),
            stream: None,
            parents: vec![],
            driving,
        }];
        monotone = false;
    }
    Ok(ViewShape::RowLocal {
        arms,
        union,
        monotone,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn live(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn row_local_and_set_based() {
        let l = live(&["t", "u"]);
        for sql in [
            "SELECT _id, x FROM t WHERE x > 1",
            "SELECT 'a:' || _id AS _id FROM t UNION ALL SELECT 'b:' || _id AS _id FROM u",
            "SELECT c._id, r.y FROM t c JOIN u r ON c._parent = r._id",
            "SELECT t._id, f.y FROM t JOIN fixed f ON t._id = f._id",
            "SELECT * FROM t WHERE _id NOT IN (SELECT _id FROM \"t@@call-1\")",
        ] {
            let s = classify(sql, &l).unwrap();
            assert!(!s.is_set_based(), "{sql}: {s:?}");
        }
        for (sql, reason) in [
            ("SELECT DISTINCT x AS _id FROM t", "DISTINCT"),
            (
                "SELECT x AS _id, count(*) AS n FROM t GROUP BY x",
                "GROUP BY",
            ),
            ("SELECT _id FROM t ORDER BY x", "ORDER BY"),
            ("SELECT _id FROM t LIMIT 3", "LIMIT"),
            ("SELECT _id, row_number() OVER () AS n FROM t", "window"),
            ("SELECT min(_id) AS _id FROM t", "min"),
            ("SELECT t._id FROM t JOIN u ON t._id = u._id", "two live"),
            (
                "SELECT _id FROM t WHERE _id IN (SELECT _id FROM u)",
                "subquery",
            ),
        ] {
            match classify(sql, &l).unwrap() {
                ViewShape::SetBased { reason: r } => assert!(r.contains(reason), "{sql}: {r}"),
                other => panic!("{sql}: {other:?}"),
            }
        }
    }

    #[test]
    fn arms_streams_and_monotonicity() {
        let ViewShape::RowLocal {
            arms,
            union,
            monotone,
        } = classify(
            "SELECT c._id FROM t c JOIN u r ON c._parent = r._id UNION ALL SELECT _id FROM f",
            &live(&["t", "u"]),
        )
        .unwrap()
        else {
            panic!()
        };
        assert!(union && monotone);
        assert_eq!(arms[0].stream.as_deref(), Some("t"));
        assert_eq!(arms[0].parents, vec!["u".to_string()]);
        assert_eq!(arms[1].stream, None);
        assert_eq!(arms[1].driving.as_deref(), Some("f"));
        let ViewShape::RowLocal { monotone, .. } = classify(
            "SELECT _id FROM t WHERE _id NOT IN (SELECT _id FROM f)",
            &live(&["t"]),
        )
        .unwrap() else {
            panic!()
        };
        assert!(!monotone);
    }
}

/// Whether every arm of a view's query selects an `_id` column (`*` includes it). `None`
/// when the text does not parse here: the view's first run reports it.
pub fn selects_id(sql: &str) -> Option<bool> {
    use datafusion::sql::sqlparser::ast::SelectItem;
    fn arms(body: &SetExpr) -> Option<bool> {
        match body {
            SetExpr::Select(sel) => Some(sel.projection.iter().any(|item| match item {
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => true,
                SelectItem::ExprWithAlias { alias, .. } => alias.value == "_id",
                SelectItem::UnnamedExpr(Expr::Identifier(i)) => i.value == "_id",
                SelectItem::UnnamedExpr(Expr::CompoundIdentifier(p)) => {
                    p.last().is_some_and(|i| i.value == "_id")
                }
                _ => false,
            })),
            SetExpr::SetOperation { left, right, .. } => Some(arms(left)? && arms(right)?),
            SetExpr::Query(q) => arms(&q.body),
            _ => None,
        }
    }
    let (rewritten, _) = crate::rewrite_versions(sql).ok()?;
    let stmts = Parser::parse_sql(&GenericDialect {}, &rewritten).ok()?;
    let [Statement::Query(q)] = stmts.as_slice() else {
        return None;
    };
    arms(&q.body)
}
