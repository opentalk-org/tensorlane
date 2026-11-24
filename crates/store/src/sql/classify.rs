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
    /// Live inputs this arm reads as lookups, once they are complete: listed editable tables
    /// of a finite job on the inner side of an outer, anti or semi join, or in a subquery.
    pub lookups: Vec<String>,
    /// Every table the arm reads, subqueries included.
    pub inputs: Vec<String>,
    /// The driving relation and the tables joined to it by `r._id = d._id` (any join kind)
    /// or read as `d._id [NOT] IN (SELECT _id FROM r …)`, when the driving relation is read
    /// once (else empty): for changed `_id`s of one of these, the arm with the driving
    /// relation restricted to those `_id`s gives exactly the rows they make.
    pub keyed: Vec<String>,
    /// The arm's `_id` is its driving relation's `_id`: unique in it, so the arm alone never
    /// gives two rows the same `_id` unless a join fans a row out (seen within one query).
    pub keeps_id: bool,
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
    /// `(alias or None, r)` of each `[alias.]_id [NOT] IN (SELECT _id FROM r …)`.
    id_subqueries: Vec<(Option<String>, String)>,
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
                expr,
                subquery,
                negated,
            } => {
                self.negated_subquery |= *negated;
                self.subquery_relations.extend(relations_of_query(subquery));
                let alias = match expr.as_ref() {
                    Expr::Identifier(i) if i.value == "_id" => Some(None),
                    Expr::CompoundIdentifier(p) if p.len() == 2 && p[1].value == "_id" => {
                        Some(Some(p[0].value.clone()))
                    }
                    _ => None,
                };
                if let (Some(alias), Some(r)) = (alias, id_subquery(subquery)) {
                    self.id_subqueries.push((alias, r));
                }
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

/// `SELECT _id FROM r [WHERE …]`: returns `r`.
fn id_subquery(q: &Query) -> Option<String> {
    use datafusion::sql::sqlparser::ast::SelectItem;
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return None;
    };
    let [twj] = sel.from.as_slice() else {
        return None;
    };
    let TableFactor::Table { name, .. } = &twj.relation else {
        return None;
    };
    let is_id = matches!(sel.projection.as_slice(),
        [SelectItem::UnnamedExpr(Expr::Identifier(i))] if i.value == "_id");
    (is_id && twj.joins.is_empty() && q.with.is_none()).then(|| object_name(&name.0))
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

/// `a.<l> = b.<r>`: returns ((a, l), (b, r)).
fn column_eq(on: &Expr) -> Option<((String, String), (String, String))> {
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
    Some((side(left)?, side(right)?))
}

/// `a._parent = b._id` (either order): returns (child alias, parent alias).
fn parent_join(on: &Expr) -> Option<(String, String)> {
    let (l, r) = column_eq(on)?;
    match (l.1.as_str(), r.1.as_str()) {
        ("_parent", "_id") => Some((l.0, r.0)),
        ("_id", "_parent") => Some((r.0, l.0)),
        _ => None,
    }
}

/// `a._id = b._id`: returns the two aliases.
fn id_join(on: &Expr) -> Option<(String, String)> {
    let (l, r) = column_eq(on)?;
    (l.1 == "_id" && r.1 == "_id").then_some((l.0, r.0))
}

fn arm_of(
    select: &Select,
    live: &BTreeSet<String>,
    upstream: &dyn Fn(&str, &str) -> bool,
    lookup_ok: &dyn Fn(&str) -> bool,
    monotone: &mut bool,
) -> Result<ArmOrWait> {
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
    // A subquery in the SELECT list gives each row a value from all of its rows.
    *monotone &= scan.subquery_relations.is_empty();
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
    let mut lookups: Vec<String> = Vec::new();
    for t in scan.subquery_relations.iter().filter(|t| live.contains(*t)) {
        if !lookup_ok(t) {
            return Ok(ArmOrWait::Wait(format!(
                "a subquery over the live input {t}"
            )));
        }
        lookups.push(t.clone());
    }
    *monotone &= !scan.negated_subquery;

    // (name, alias, inner) of every relation in FROM / JOIN, `inner` when it is on the side
    // an outer, anti or semi join does not keep whole; and the join constraints.
    let mut factors: Vec<(String, String, bool)> = Vec::new();
    // Tables read inside derived tables; `opaque`: a relation whose reads are unknown.
    let (mut nested, mut opaque): (Vec<String>, bool) = (Vec::new(), false);
    // Each join constraint, and whether its join is outer.
    let mut ons: Vec<(&Expr, bool)> = Vec::new();
    for twj in &select.from {
        let mut all = vec![&twj.relation];
        let mut inner = vec![false];
        for j in &twj.joins {
            all.push(&j.relation);
            match &j.join_operator {
                JoinOperator::Left(_)
                | JoinOperator::LeftOuter(_)
                | JoinOperator::Anti(_)
                | JoinOperator::LeftAnti(_)
                | JoinOperator::Semi(_)
                | JoinOperator::LeftSemi(_) => inner.push(true),
                JoinOperator::Right(_)
                | JoinOperator::RightOuter(_)
                | JoinOperator::RightAnti(_)
                | JoinOperator::RightSemi(_) => {
                    inner.iter_mut().for_each(|i| *i = true);
                    inner.push(false);
                }
                JoinOperator::FullOuter(_) => {
                    inner.iter_mut().for_each(|i| *i = true);
                    inner.push(true);
                }
                _ => inner.push(false),
            }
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
                ons.push((e, outer));
            }
        }
        for (f, inner) in all.into_iter().zip(inner) {
            match f {
                TableFactor::Table { name, alias, .. } => {
                    let n = object_name(&name.0);
                    let a = alias
                        .as_ref()
                        .map(|a| a.name.value.clone())
                        .unwrap_or(n.clone());
                    factors.push((n, a, inner));
                }
                TableFactor::Derived { subquery, .. } => {
                    nested.extend(relations_of_query(subquery));
                    for t in relations_of_query(subquery)
                        .into_iter()
                        .filter(|t| live.contains(t))
                    {
                        if !lookup_ok(&t) {
                            return Ok(ArmOrWait::Wait(format!(
                                "a subquery over the live input {t}"
                            )));
                        }
                        lookups.push(t);
                    }
                    // Its aggregates, unions and outer joins are not seen here.
                    *monotone = false;
                }
                _ => {
                    *monotone = false;
                    opaque = true;
                }
            }
        }
    }
    // Restricting a table read twice (a self-join) restricts both reads: not monotone.
    let mut read: BTreeSet<&str> = BTreeSet::new();
    *monotone &= factors
        .iter()
        .map(|(n, _, _)| n.as_str())
        .chain(scan.subquery_relations.iter().map(String::as_str))
        .all(|n| read.insert(n));
    // A live input on an inner side is never streamed: each of its rows would re-emit every
    // row of the kept side, and its deletes would delete them. A listed editable table of a
    // finite job is read as a lookup once complete; any other makes the view set-based.
    let mut live_factors: Vec<(String, String)> = Vec::new();
    for (n, a, inner) in factors.iter().filter(|(n, _, _)| live.contains(n)) {
        match (inner, lookup_ok(n)) {
            (false, _) => live_factors.push((n.clone(), a.clone())),
            (true, true) => lookups.push(n.clone()),
            (true, false) => {
                return Ok(ArmOrWait::Wait(format!(
                    "the live input {n} on the inner side of an outer, anti or semi join"
                )));
            }
        }
    }
    lookups.sort();
    lookups.dedup();
    let driving = factors.first().map(|(n, _, _)| n.clone());
    let mut inputs: Vec<String> = factors
        .iter()
        .map(|(n, _, _)| n.clone())
        .chain(scan.subquery_relations.iter().cloned())
        .chain(nested.iter().cloned())
        .collect();
    inputs.sort();
    inputs.dedup();
    let keyed = match opaque {
        true => vec![],
        false => keyed_relations(&factors, &ons, &scan, &nested),
    };
    let keeps_id = keeps_driving_id(
        select,
        factors.first().map(|(_, a, _)| a.as_str()),
        factors.len(),
    );
    let (stream, parents) = match live_factors.as_slice() {
        [] => (None, vec![]),
        [one] => (Some(one.0.clone()), vec![]),
        [a, b] if a.0 != b.0 => {
            let by_alias = |x: &str| live_factors.iter().find(|f| f.1 == x).map(|f| f.0.clone());
            // The streamed side's rows are always committed after the rows of the side
            // read as committed: a `_parent` join's parents, or an upstream input of the
            // same `_id`s (inner joins only: an outer join needs the rows that never match).
            let parent = ons.iter().filter(|(_, outer)| !outer).find_map(|(e, _)| {
                let (c, p) = parent_join(e)?;
                Some((by_alias(&c)?, by_alias(&p)?))
            });
            let same_id = ons.iter().filter(|(_, outer)| !outer).find_map(|(e, _)| {
                let (x, y) = id_join(e)?;
                let (x, y) = (by_alias(&x)?, by_alias(&y)?);
                match (upstream(&x, &y), upstream(&y, &x)) {
                    (true, _) => Some((x, y)),
                    (_, true) => Some((y, x)),
                    _ => None,
                }
            });
            match parent.or(same_id) {
                Some((child, parent)) => (Some(child), vec![parent]),
                None => {
                    return Ok(ArmOrWait::Wait(format!(
                        "a join of two live inputs ({} and {}) not on _parent = _id, nor on \
                         _id with an input upstream of the other",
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
        lookups,
        inputs,
        keyed,
        keeps_id,
    }))
}

/// [`Arm::keyed`] of an arm with relations `factors` (name, alias, inner) and join
/// constraints `ons`.
fn keyed_relations(
    factors: &[(String, String, bool)],
    ons: &[(&Expr, bool)],
    scan: &ExprScan,
    nested: &[String],
) -> Vec<String> {
    let Some((d, d_alias, _)) = factors.first() else {
        return vec![];
    };
    let reads = |t: &str| {
        factors.iter().filter(|(n, _, _)| n == t).count()
            + scan.subquery_relations.iter().filter(|n| *n == t).count()
            + nested.iter().filter(|n| *n == t).count()
    };
    if reads(d) != 1 {
        return vec![];
    }
    let table = |alias: &str| {
        factors
            .iter()
            .find(|(_, a, _)| a == alias)
            .map(|(n, _, _)| n)
    };
    let mut keyed: Vec<String> = ons
        .iter()
        .filter_map(|(e, _)| {
            let (x, y) = id_join(e)?;
            let other = match (x == *d_alias, y == *d_alias) {
                (true, false) => y,
                (false, true) => x,
                _ => return None,
            };
            table(&other).cloned()
        })
        .chain(scan.id_subqueries.iter().filter_map(|(alias, r)| {
            let on_d = match alias {
                Some(a) => a == d_alias,
                None => factors.len() == 1,
            };
            on_d.then(|| r.clone())
        }))
        .filter(|t| t != d && reads(t) == 1)
        .chain([d.clone()])
        .collect();
    keyed.sort();
    keyed.dedup();
    keyed
}

/// The `_id` the select list gives is the driving relation's (alias `d`, of `n` relations).
fn keeps_driving_id(select: &Select, d: Option<&str>, n: usize) -> bool {
    use datafusion::sql::sqlparser::ast::SelectItem;
    let Some(d) = d else { return false };
    let is_d_id = |e: &Expr| match e {
        Expr::Identifier(i) => n == 1 && i.value == "_id",
        Expr::CompoundIdentifier(p) => p.len() == 2 && p[0].value == d && p[1].value == "_id",
        _ => false,
    };
    // Whether each item that yields an `_id` column yields D's.
    let ids: Vec<bool> = select
        .projection
        .iter()
        .filter_map(|item| match item {
            SelectItem::Wildcard(_) => Some(n == 1),
            SelectItem::QualifiedWildcard(k, _) => Some(k.to_string().trim_end_matches(".*") == d),
            SelectItem::ExprWithAlias { expr, alias } => {
                (alias.value == "_id").then(|| is_d_id(expr))
            }
            SelectItem::UnnamedExpr(e @ Expr::Identifier(i)) if i.value == "_id" => {
                Some(is_d_id(e))
            }
            SelectItem::UnnamedExpr(e @ Expr::CompoundIdentifier(p))
                if p.last().is_some_and(|l| l.value == "_id") =>
            {
                Some(is_d_id(e))
            }
            _ => None,
        })
        .collect();
    ids == [true]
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
            set_quantifier: SetQuantifier::All | SetQuantifier::AllByName,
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
/// `upstream(a, b)`: input `a`'s rows are produced from input `b`'s.
/// `lookup_ok(t)`: live input `t` may be read as a lookup once complete (§ `Arm::lookups`).
pub fn classify(
    sql: &str,
    live: &BTreeSet<String>,
    upstream: &dyn Fn(&str, &str) -> bool,
    lookup_ok: &dyn Fn(&str) -> bool,
) -> Result<ViewShape> {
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
        match arm_of(sel, live, upstream, lookup_ok, &mut monotone)? {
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
            lookups: vec![],
            inputs: relations_of_query(q),
            keyed: vec![],
            keeps_id: false,
        }];
        monotone = false;
    }
    Ok(ViewShape::RowLocal {
        arms,
        union,
        monotone,
    })
}

/// Whether a query's result can change while every table it reads keeps its version: it
/// reads a system table, an external table without a snapshot, or the clock (`now()`).
/// Readers of such a view never reuse an earlier result.
pub fn reads_unversioned(sql: &str) -> bool {
    struct Clock(bool);
    impl Visitor for Clock {
        type Break = ();
        fn pre_visit_expr(&mut self, e: &Expr) -> std::ops::ControlFlow<()> {
            if let Expr::Function(f) = e {
                let name = object_name(&f.name.0).to_ascii_lowercase();
                self.0 |= CLOCK.contains(&name.as_str());
            }
            std::ops::ControlFlow::Continue(())
        }
    }
    const CLOCK: &[&str] = &[
        "now",
        "current_timestamp",
        "current_date",
        "current_time",
        "random",
        "uuid",
    ];
    let Ok((rewritten, _)) = crate::sql::rewrite_versions(sql) else {
        return false;
    };
    let Ok(stmts) = Parser::parse_sql(&GenericDialect {}, &rewritten) else {
        return false;
    };
    let mut clock = Clock(false);
    let _ = stmts.visit(&mut clock);
    let unversioned = |t: &String| {
        t.starts_with("fg.") || (!t.contains("@@") && crate::sql::parse_external(t).is_some())
    };
    clock.0
        || stmts.iter().any(|s| match s {
            Statement::Query(q) => relations_of_query(q).iter().any(unversioned),
            _ => false,
        })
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
    let (rewritten, _) = crate::sql::rewrite_versions(sql).ok()?;
    let stmts = Parser::parse_sql(&GenericDialect {}, &rewritten).ok()?;
    let [Statement::Query(q)] = stmts.as_slice() else {
        return None;
    };
    arms(&q.body)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn live(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    fn unrelated(_: &str, _: &str) -> bool {
        false
    }

    fn no_lookup(_: &str) -> bool {
        false
    }

    #[test]
    fn unversioned_reads() {
        assert!(reads_unversioned("SELECT _id FROM t WHERE ts < now()"));
        assert!(reads_unversioned(
            "SELECT j.id AS _id FROM t JOIN fg.jobs j ON t._job = j.id"
        ));
        assert!(!reads_unversioned("SELECT _id, x FROM t WHERE x > 1"));
    }

    #[test]
    fn id_join_streams_the_downstream_input() {
        let f_from_t = |a: &str, b: &str| a == "f" && b == "t";
        for sql in [
            "SELECT t._id, t.x FROM t JOIN f ON f._id = t._id",
            "SELECT t._id, t.x FROM f JOIN t ON t._id = f._id",
        ] {
            let ViewShape::RowLocal { arms, .. } =
                classify(sql, &live(&["t", "f"]), &f_from_t, &no_lookup).unwrap()
            else {
                panic!("{sql}")
            };
            assert_eq!(arms[0].stream.as_deref(), Some("f"), "{sql}");
            assert_eq!(arms[0].parents, vec!["t".to_string()], "{sql}");
        }
        let outer = "SELECT t._id FROM t LEFT JOIN f ON f._id = t._id";
        assert!(
            classify(outer, &live(&["t", "f"]), &f_from_t, &no_lookup)
                .unwrap()
                .is_set_based()
        );
    }

    #[test]
    fn a_live_input_on_an_inner_side_is_never_streamed() {
        let join =
            "SELECT s._id, coalesce(f.text, s.t) AS text FROM s LEFT JOIN f ON s._id = f._id";
        let editable = |t: &str| t == "f";
        // Only `f` live: read as a lookup in a finite job, set-based in a follow job.
        let ViewShape::RowLocal { arms, .. } =
            classify(join, &live(&["f"]), &unrelated, &editable).unwrap()
        else {
            panic!()
        };
        assert_eq!(
            (arms[0].stream.as_deref(), arms[0].lookups.clone()),
            (None, vec!["f".into()])
        );
        assert!(
            classify(join, &live(&["f"]), &unrelated, &no_lookup)
                .unwrap()
                .is_set_based()
        );
        // Both live: `s` streams, `f` is a lookup.
        let ViewShape::RowLocal { arms, .. } =
            classify(join, &live(&["s", "f"]), &unrelated, &editable).unwrap()
        else {
            panic!()
        };
        assert_eq!(arms[0].stream.as_deref(), Some("s"));
        assert_eq!(arms[0].lookups, vec!["f".to_string()]);
        // NOT IN over a listed editable table, and RIGHT JOIN keeping the right side.
        let queue = "SELECT _id FROM s WHERE _id NOT IN (SELECT _id FROM r)";
        let ViewShape::RowLocal { arms, .. } =
            classify(queue, &live(&["s", "r"]), &unrelated, &|t| t == "r").unwrap()
        else {
            panic!()
        };
        assert_eq!(
            (arms[0].stream.as_deref(), arms[0].lookups.clone()),
            (Some("s"), vec!["r".into()])
        );
        let right = "SELECT s._id FROM f RIGHT JOIN s ON s._id = f._id";
        let ViewShape::RowLocal { arms, .. } =
            classify(right, &live(&["s", "f"]), &unrelated, &editable).unwrap()
        else {
            panic!()
        };
        assert_eq!(arms[0].stream.as_deref(), Some("s"));
    }

    #[test]
    fn keyed_relations_of_an_arm() {
        for (sql, keyed) in [
            (
                "SELECT s._id, coalesce(f.text, s.t) AS t FROM s LEFT JOIN f ON s._id = f._id \
                 WHERE s._id NOT IN (SELECT _id FROM r)",
                vec!["f", "r", "s"],
            ),
            (
                "SELECT _id FROM s WHERE _id IN (SELECT _id FROM r WHERE ok)",
                vec!["r", "s"],
            ),
            ("SELECT s._id FROM s JOIN k ON s.spk = k.name", vec!["s"]),
            ("SELECT a._id FROM s a JOIN s b ON a._id = b._id", vec![]),
            (
                "SELECT s._id FROM s JOIN (SELECT g, max(x) AS m FROM s GROUP BY g) m ON m.g = s.g",
                vec![],
            ),
        ] {
            let ViewShape::RowLocal { arms, .. } =
                classify(sql, &live(&[]), &unrelated, &no_lookup).unwrap()
            else {
                panic!("{sql}")
            };
            assert_eq!(arms[0].keyed, keyed, "{sql}");
        }
    }

    #[test]
    fn arms_that_keep_the_driving_id() {
        for (sql, keeps) in [
            ("SELECT _id, x FROM t", true),
            ("SELECT * FROM t", true),
            (
                "SELECT s._id, f.y FROM t s LEFT JOIN u f ON s._id = f._id",
                true,
            ),
            ("SELECT s.*, f.y FROM t s JOIN u f ON s._id = f._id", true),
            ("SELECT x AS _id FROM t", false),
            ("SELECT 'a:' || _id AS _id FROM t", false),
            ("SELECT f._id, s.x FROM t s JOIN u f ON s.k = f.k", false),
        ] {
            let ViewShape::RowLocal { arms, .. } =
                classify(sql, &live(&[]), &unrelated, &no_lookup).unwrap()
            else {
                panic!("{sql}")
            };
            assert_eq!(arms[0].keeps_id, keeps, "{sql}");
        }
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
            let s = classify(sql, &l, &unrelated, &no_lookup).unwrap();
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
                "SELECT r._id, c.y FROM u r LEFT JOIN t c ON c._parent = r._id",
                "inner side",
            ),
            (
                "SELECT _id FROM t WHERE _id IN (SELECT _id FROM u)",
                "subquery",
            ),
        ] {
            match classify(sql, &l, &unrelated, &no_lookup).unwrap() {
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
            &unrelated,
            &no_lookup,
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
            &unrelated,
            &no_lookup,
        )
        .unwrap() else {
            panic!()
        };
        assert!(!monotone);
        for sql in [
            "SELECT s._id, n.x FROM t s JOIN t n ON s.nxt = n._id",
            "SELECT _id FROM t WHERE x IN (SELECT y FROM t)",
            "SELECT _id, CASE WHEN x IN (SELECT y FROM f) THEN 1 ELSE 0 END AS c FROM t",
            "SELECT s._id FROM t s JOIN (SELECT g, max(x) AS m FROM f GROUP BY g) a ON a.g = s.g",
            "SELECT c._id FROM (SELECT _id FROM t UNION ALL SELECT _id FROM f) c",
            "SELECT s._id FROM t s JOIN (f a LEFT JOIN u b ON a._id = b._id) ON a._id = s._id",
        ] {
            let ViewShape::RowLocal { monotone, .. } =
                classify(sql, &live(&[]), &unrelated, &no_lookup).unwrap()
            else {
                panic!("{sql}")
            };
            assert!(!monotone, "{sql}");
        }
    }
}
