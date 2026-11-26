//! What kind of SQL node a view is (design §3.7): row-local SQL streams per input batch;
//! set-based SQL waits for complete inputs. Decided from the parsed query (the AST of
//! `engine::parse`, spec 5.47), before any input exists, given which inputs are live.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;

use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    self, BinaryOperator, Expr, GroupByExpr, JoinConstraint, JoinOperator as J, Query, Select,
    SelectItem, SetExpr, SetOperator, SetQuantifier, TableFactor, Visit, Visitor,
    visit_expressions, visit_relations,
};
use fg_core::{Error, Result};

use crate::sql::rewrite::{inner, single_name};

/// One `SELECT` of a `UNION ALL` chain (the whole query when there is no union).
/// `stream`: the live input this arm reads row by row; `None` when it reads only fixed inputs.
/// `parents`: live inputs joined as the parent side of `<stream>._parent = <t>._id` (or
/// upstream of the stream on `_id`): read as committed when a batch arrives.
/// `driving`: the first relation of the arm's `FROM`: its positions are inherited.
/// `lookups`: live inputs read as lookups once complete. `inputs`: every table the arm reads,
/// subqueries included. `keyed`: the driving relation and the tables keyed to it
/// (`r._id = d._id`, `d._id|_parent [NOT] IN (SELECT _id FROM r)`) when the driving relation
/// is read once, else empty. `keeps_id`: the arm's `_id` is its driving relation's `_id`.
/// `parent_join`: a plain LEFT JOIN of children on `_parent` = `_id` (UA057); the planner
/// keeps it row-local only when the children are a 1→N op's output of the parent in the same
/// job. `key_columns`: per relation in `keyed`, the driving table's key column, `"_id"` or
/// `"_parent"` (5.61).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Arm {
    pub sql: String,
    pub stream: Option<String>,
    pub parents: Vec<String>,
    pub driving: Option<String>,
    pub lookups: Vec<String>,
    pub inputs: Vec<String>,
    pub keyed: Vec<String>,
    pub keeps_id: bool,
    pub parent_join: Option<ParentJoin>,
    pub key_columns: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParentJoin {
    pub children: String,
    pub parent: String,
}

/// `RowLocal`: filters, projections, `UNION ALL`, joins on `_id`/`_parent` and lookups;
/// `monotone`: no negation, outer join or table read twice. `SetBased`: waits for complete
/// inputs; the reason names the construct.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ViewShape {
    RowLocal {
        arms: Vec<Arm>,
        union: bool,
        monotone: bool,
    },
    SetBased {
        reason: String,
    },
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

/// Aggregates, window functions and subqueries inside expressions. `id_subqueries`:
/// `(alias or None, key column, r)` of each `[alias.]_id|_parent [NOT] IN (SELECT _id FROM r)`.
#[derive(Default)]
struct ExprScan {
    aggregate: Option<String>,
    window: bool,
    subquery_relations: Vec<String>,
    negated_subquery: bool,
    id_subqueries: Vec<(Option<String>, String, String)>,
}

impl Visitor for ExprScan {
    type Break = ();
    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        match e {
            Expr::Function(f) if f.over.is_some() => self.window = true,
            Expr::Function(f) => {
                let name = single_name(&f.name).to_ascii_lowercase();
                if AGGREGATES.contains(&name.as_str()) || name.starts_with("regr_") {
                    self.aggregate.get_or_insert(name);
                }
            }
            Expr::InSubquery {
                subquery, negated, ..
            }
            | Expr::Exists { subquery, negated } => {
                self.negated_subquery |= *negated;
                self.subquery_relations.extend(relations_of_query(subquery));
                let Expr::InSubquery { expr, .. } = e else {
                    return ControlFlow::Continue(());
                };
                let key = match expr.as_ref() {
                    Expr::Identifier(i) => Some((None, i)),
                    Expr::CompoundIdentifier(p) if p.len() == 2 => {
                        Some((Some(p[0].value.clone()), &p[1]))
                    }
                    _ => None,
                };
                let key = key.filter(|k| matches!(k.1.value.as_str(), "_id" | "_parent"));
                if let (Some((alias, column)), Some(r)) = (key, id_subquery(subquery)) {
                    self.id_subqueries.push((alias, column.value.clone(), r));
                }
            }
            Expr::Subquery(q) => self.subquery_relations.extend(relations_of_query(q)),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// `SELECT _id FROM r [WHERE …]`: returns `r`.
fn id_subquery(q: &Query) -> Option<String> {
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return None;
    };
    let [twj] = sel.from.as_slice() else {
        return None;
    };
    let TableFactor::Table { name, .. } = &twj.relation else {
        return None;
    };
    let is_id = matches!(sel.projection.as_slice(), [SelectItem::UnnamedExpr(Expr::Identifier(i))] if i.value == "_id");
    (is_id && twj.joins.is_empty() && q.with.is_none()).then(|| single_name(name))
}

fn relations_of_query(q: &Query) -> Vec<String> {
    let mut out = Vec::new();
    let _ = visit_relations(q, |r| {
        out.push(single_name(r));
        ControlFlow::<()>::Continue(())
    });
    out
}

/// A query that reads one table twice: restricting it restricts both reads (monotone false).
fn reads_twice(q: &Query) -> bool {
    let mut seen = BTreeSet::new();
    !relations_of_query(q).into_iter().all(|t| seen.insert(t))
}

fn stop(b: bool) -> ControlFlow<()> {
    if b {
        ControlFlow::Break(())
    } else {
        ControlFlow::Continue(())
    }
}

/// `_id` or `<x>._id`.
fn is_id(e: &Expr) -> bool {
    matches!(e, Expr::Identifier(i) if i.value == "_id")
        || matches!(e, Expr::CompoundIdentifier(p) if p.last().is_some_and(|l| l.value == "_id"))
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
        Expr::CompoundIdentifier(p) if p.len() == 2 => {
            Some((p[0].value.clone(), p[1].value.clone()))
        }
        _ => None,
    };
    Some((side(left)?, side(right)?))
}

/// `a._parent = b._id` (either order): returns (child alias, parent alias).
fn parent_on(on: &Expr) -> Option<(String, String)> {
    let (l, r) = column_eq(on)?;
    match (l.1.as_str(), r.1.as_str()) {
        ("_parent", "_id") => Some((l.0, r.0)),
        ("_id", "_parent") => Some((r.0, l.0)),
        _ => None,
    }
}

/// `a._id = b._id`: returns the two aliases.
fn id_on(on: &Expr) -> Option<(String, String)> {
    let (l, r) = column_eq(on)?;
    (l.1 == "_id" && r.1 == "_id").then_some((l.0, r.0))
}

/// A join's constraint, whether it is outer, and whether it does not keep whole the earlier
/// relations / its own relation (the inner side of an outer, anti or semi join).
fn join_kind(op: &J) -> (Option<&JoinConstraint>, bool, bool, bool) {
    match op {
        J::Join(c) | J::Inner(c) | J::StraightJoin(c) | J::CrossJoin(c) => {
            (Some(c), false, false, false)
        }
        J::Semi(c) | J::LeftSemi(c) => (Some(c), false, false, true),
        J::RightSemi(c) => (Some(c), false, true, false),
        J::Left(c) | J::LeftOuter(c) | J::Anti(c) | J::LeftAnti(c) => (Some(c), true, false, true),
        J::Right(c) | J::RightOuter(c) | J::RightAnti(c) => (Some(c), true, true, false),
        J::FullOuter(c) => (Some(c), true, true, true),
        _ => (None, true, false, false),
    }
}

/// The arm of one select, or the reason it waits for complete inputs.
fn arm(
    select: &Select,
    live: &BTreeSet<String>,
    upstream: &dyn Fn(&str, &str) -> bool,
    lookup_ok: &dyn Fn(&str) -> bool,
    monotone: &mut bool,
) -> std::result::Result<Arm, String> {
    let mut scan = ExprScan::default();
    let _ = select.projection.visit(&mut scan);
    // A subquery in the SELECT list gives each row a value from all of its rows.
    *monotone &= scan.subquery_relations.is_empty();
    let _ = select.selection.visit(&mut scan);
    let _ = select
        .from
        .iter()
        .flat_map(|t| &t.joins)
        .try_for_each(|j| j.join_operator.visit(&mut scan));
    let grouped = !matches!(&select.group_by, GroupByExpr::Expressions(e, _) if e.is_empty());
    let window = !select.named_window.is_empty() || select.qualify.is_some() || scan.window;
    let checks = [
        (select.distinct.is_some(), "DISTINCT"),
        (grouped, "GROUP BY"),
        (select.having.is_some(), "HAVING"),
        (window, "a window function"),
    ];
    let early = checks.into_iter().find(|c| c.0).map(|c| c.1.to_string());
    if let Some(r) = early.or(scan
        .aggregate
        .as_ref()
        .map(|a| format!("the aggregate {a}()")))
    {
        return Err(r);
    }
    *monotone &= !scan.negated_subquery;
    // (name, alias, inner) of every relation in FROM / JOIN; `inner` when on the side an
    // outer, anti or semi join does not keep whole. `ons`: (ON expression, outer, plain LEFT).
    let (mut factors, mut nested, mut ons, mut opaque) =
        (Vec::new(), Vec::new(), Vec::new(), false);
    for twj in &select.from {
        let mut rels = vec![(&twj.relation, false)];
        for j in &twj.joins {
            let (c, outer, earlier, this) = join_kind(&j.join_operator);
            *monotone &= !outer;
            if earlier {
                rels.iter_mut().for_each(|r| r.1 = true);
            }
            rels.push((&j.relation, this));
            if let Some(JoinConstraint::On(e)) = c {
                ons.push((
                    e,
                    outer,
                    matches!(j.join_operator, J::Left(_) | J::LeftOuter(_)),
                ));
            }
        }
        for (f, inner) in rels {
            match f {
                TableFactor::Table { name, alias, .. } => {
                    let n = single_name(name);
                    factors.push((
                        n.clone(),
                        alias.as_ref().map_or(n, |a| a.name.value.clone()),
                        inner,
                    ));
                }
                TableFactor::Derived { subquery, .. } => {
                    nested.extend(relations_of_query(subquery));
                    *monotone = false; // its aggregates, unions and outer joins are not seen here
                }
                _ => {
                    *monotone = false;
                    opaque = true;
                }
            }
        }
    }
    let mut lookups = BTreeSet::new();
    for t in scan
        .subquery_relations
        .iter()
        .chain(&nested)
        .filter(|t| live.contains(*t))
    {
        if !lookup_ok(t) {
            return Err(format!("a subquery over the live input {t}"));
        }
        lookups.insert(t.clone());
    }
    let alias_of = |x: &str| factors.iter().find(|f| f.1 == x).map(|f| f.0.clone());
    // A plain LEFT JOIN of children on `_parent` = `_id` whose parent is the driving relation.
    let parent_join = ons.iter().filter(|o| o.2).find_map(|o| {
        let (c, p) = parent_on(o.0)?;
        let d = factors.first().filter(|d| d.1 == p)?;
        Some(ParentJoin {
            children: alias_of(&c)?,
            parent: d.0.clone(),
        })
    });
    // A live input on an inner side is never streamed, except the children of `parent_join`.
    let mut live_factors: Vec<(String, String)> = Vec::new();
    for (n, a, inner) in factors.iter().filter(|f| live.contains(&f.0)) {
        if !inner || parent_join.as_ref().is_some_and(|pj| &pj.children == n) {
            live_factors.push((n.clone(), a.clone()));
        } else if lookup_ok(n) {
            lookups.insert(n.clone());
        } else {
            return Err(format!(
                "the live input {n} on the inner side of an outer, anti or semi join"
            ));
        }
    }
    let driving = factors.first().map(|f| f.0.clone());
    let inputs = factors
        .iter()
        .map(|f| &f.0)
        .chain(&scan.subquery_relations)
        .chain(&nested)
        .cloned()
        .collect::<BTreeSet<_>>();
    let key_columns = if opaque {
        BTreeMap::new()
    } else {
        keyed_relations(&factors, &ons, &scan, &nested)
    };
    let keeps_id = keeps_driving_id(select, factors.first().map(|f| f.1.as_str()), factors.len());
    let by_alias = |x: &str| live_factors.iter().find(|f| f.1 == x).map(|f| f.0.clone());
    let inner_ons = || ons.iter().filter(|o| !o.1).map(|o| o.0);
    let (stream, parents) = match live_factors.as_slice() {
        [] => (None, vec![]),
        [one] => (Some(one.0.clone()), vec![]),
        [a, b] if a.0 != b.0 => {
            // The streamed side's rows are always committed after the rows of the side read
            // as committed: a `_parent` join's parents, or an upstream input of the same `_id`s.
            let pj = parent_join
                .as_ref()
                .map(|pj| (pj.children.clone(), pj.parent.clone()));
            let parent = inner_ons()
                .find_map(|e| parent_on(e).and_then(|(c, p)| Some((by_alias(&c)?, by_alias(&p)?))));
            let same_id = inner_ons().find_map(|e| {
                let (x, y) = id_on(e)?;
                let (x, y) = (by_alias(&x)?, by_alias(&y)?);
                [(x.clone(), y.clone()), (y, x)]
                    .into_iter()
                    .find(|(c, p)| upstream(c, p))
            });
            let (child, parent) = pj.or(parent).or(same_id).ok_or_else(|| format!("a join of two live inputs ({} and {}) not on _parent = _id, nor on _id with an input upstream of the other", a.0, b.0))?;
            (Some(child), vec![parent])
        }
        _ => return Err("a join of more than two live inputs".into()),
    };
    Ok(Arm {
        sql: select.to_string(),
        stream,
        parents,
        driving,
        lookups: lookups.into_iter().collect(),
        inputs: inputs.into_iter().collect(),
        keyed: key_columns.keys().cloned().collect(),
        keeps_id,
        parent_join,
        key_columns,
    })
}

/// `Arm::key_columns` (its keys are `Arm::keyed`) of an arm with relations `factors` and
/// join constraints `ons`.
fn keyed_relations(
    factors: &[(String, String, bool)],
    ons: &[(&Expr, bool, bool)],
    scan: &ExprScan,
    nested: &[String],
) -> BTreeMap<String, String> {
    let mut keyed = BTreeMap::new();
    let Some((d, d_alias, _)) = factors.first() else {
        return keyed;
    };
    let reads = |t: &str| {
        factors
            .iter()
            .map(|f| &f.0)
            .chain(&scan.subquery_relations)
            .chain(nested)
            .filter(|n| *n == t)
            .count()
    };
    if reads(d) != 1 {
        return keyed;
    }
    for (x, y) in ons.iter().filter_map(|o| id_on(o.0)) {
        // When both sides are `d` the insert is undone by the `retain` below.
        let other = if x == *d_alias {
            y
        } else if y == *d_alias {
            x
        } else {
            continue;
        };
        if let Some(t) = factors.iter().find(|f| f.1 == other) {
            keyed.insert(t.0.clone(), "_id".to_string());
        }
    }
    for (alias, column, r) in &scan.id_subqueries {
        if alias.as_ref().map_or(factors.len() == 1, |a| a == d_alias) {
            keyed.entry(r.clone()).or_insert_with(|| column.clone());
        }
    }
    keyed.retain(|t, _| t != d && reads(t) == 1);
    keyed.insert(d.clone(), "_id".to_string());
    keyed
}

/// The `_id` the select list gives is the driving relation's (alias `d`, of `n` relations).
fn keeps_driving_id(select: &Select, d: Option<&str>, n: usize) -> bool {
    let Some(d) = d else { return false };
    let is_d_id = |e: &Expr| match e {
        Expr::Identifier(i) => n == 1 && i.value == "_id",
        Expr::CompoundIdentifier(p) => p.len() == 2 && p[0].value == d && p[1].value == "_id",
        _ => false,
    };
    let ids: Vec<bool> = select
        .projection
        .iter()
        .filter_map(|item| match item {
            SelectItem::Wildcard(_) => Some(n == 1),
            SelectItem::QualifiedWildcard(k, _) => Some(k.to_string().trim_end_matches(".*") == d),
            SelectItem::ExprWithAlias { expr, alias } => {
                (alias.value == "_id").then(|| is_d_id(expr))
            }
            SelectItem::UnnamedExpr(e) if is_id(e) => Some(is_d_id(e)),
            _ => None,
        })
        .collect();
    ids == [true]
}

/// The selects of a `UNION ALL` chain; Err names a set operation that is not `UNION ALL`.
fn arms(s: &SetExpr) -> std::result::Result<Vec<&SetExpr>, String> {
    match s {
        SetExpr::SetOperation {
            left,
            op: SetOperator::Union,
            set_quantifier: SetQuantifier::All | SetQuantifier::AllByName,
            right,
        } => Ok([arms(left)?, arms(right)?].concat()),
        SetExpr::SetOperation { op, .. } => Err(format!("{op} (without ALL)")),
        SetExpr::Query(q)
            if q.order_by.is_none() && q.limit_clause.is_none() && q.with.is_none() =>
        {
            arms(&q.body)
        }
        other => Ok(vec![other]),
    }
}

fn query(stmt: &Statement) -> Result<&Query> {
    let Some(ast::Statement::Query(q)) = inner(stmt) else {
        return Err(Error::Sql("a view is one SELECT query".into()));
    };
    Ok(q)
}

/// SQL only: every referenced table counts as live, no `upstream`, lookups allowed.
pub fn classify(stmt: &Statement) -> Result<ViewShape> {
    let live: BTreeSet<String> = relations_of_query(query(stmt)?).into_iter().collect();
    classify_with(stmt, &live, &|_, _| false, &|_| true)
}

/// Classify a view (parameters bound) given its live inputs. `upstream(a, b)`: input `a`'s
/// rows are produced from input `b`'s. `lookup_ok(t)`: live `t` may be read as a lookup.
pub fn classify_with(
    stmt: &Statement,
    live: &BTreeSet<String>,
    upstream: &dyn Fn(&str, &str) -> bool,
    lookup_ok: &dyn Fn(&str) -> bool,
) -> Result<ViewShape> {
    let q = query(stmt)?;
    Ok(shape(q, live, upstream, lookup_ok).unwrap_or_else(|reason| ViewShape::SetBased { reason }))
}

/// The row-local shape of `q`, or the reason it waits for complete inputs.
fn shape(
    q: &Query,
    live: &BTreeSet<String>,
    upstream: &dyn Fn(&str, &str) -> bool,
    lookup_ok: &dyn Fn(&str) -> bool,
) -> std::result::Result<ViewShape, String> {
    let live_rel = |q: &Query| relations_of_query(q).into_iter().find(|t| live.contains(t));
    if q.order_by.is_some() {
        return Err("ORDER BY".into());
    }
    if q.limit_clause.is_some() || q.fetch.is_some() {
        return Err("LIMIT".into());
    }
    if let Some(t) = q
        .with
        .iter()
        .flat_map(|w| &w.cte_tables)
        .find_map(|c| live_rel(&c.query))
    {
        return Err(format!("a WITH query over the live input {t}"));
    }
    let parts = arms(&q.body)?;
    let mut monotone = !reads_twice(q);
    let mut out = Vec::new();
    for part in &parts {
        match part {
            SetExpr::Select(sel) => out.push(arm(sel, live, upstream, lookup_ok, &mut monotone)?),
            _ if live_rel(q).is_some() => return Err(part.to_string()),
            _ => {}
        }
    }
    if q.with.is_some() {
        // CTEs stay with the query that uses them: one arm, over fixed inputs only.
        let driving = out.first().and_then(|a| a.driving.clone());
        let inputs = relations_of_query(q);
        out = vec![Arm {
            sql: q.to_string(),
            stream: None,
            parents: vec![],
            driving,
            lookups: vec![],
            inputs,
            keyed: vec![],
            keeps_id: false,
            parent_join: None,
            key_columns: BTreeMap::new(),
        }];
        monotone = false;
    }
    Ok(ViewShape::RowLocal {
        arms: out,
        union: parts.len() > 1,
        monotone,
    })
}

/// Whether a query's result can change while every table it reads keeps its version: it
/// reads a system table, an external table without a snapshot, or the clock.
pub fn reads_unversioned(stmt: &Statement) -> bool {
    const CLOCK: &[&str] = &[
        "now",
        "current_timestamp",
        "current_date",
        "current_time",
        "random",
        "uuid",
    ];
    let Some(s) = inner(stmt) else { return false };
    let clock = |e: &Expr| matches!(e, Expr::Function(f) if CLOCK.contains(&single_name(&f.name).to_ascii_lowercase().as_str()));
    let unversioned = |t: &str| {
        t.starts_with("fg.")
            || (!t.contains("@@") && crate::sql::external::parse_external(t).is_some())
    };
    visit_expressions(s, |e| stop(clock(e))).is_break()
        || visit_relations(s, |r| stop(unversioned(&single_name(r)))).is_break()
}

/// Whether every arm selects an `_id` column (`*` includes it); None for no query.
pub fn selects_id(stmt: &Statement) -> Option<bool> {
    fn arms(body: &SetExpr) -> Option<bool> {
        match body {
            SetExpr::Select(sel) => Some(sel.projection.iter().any(|item| match item {
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => true,
                SelectItem::ExprWithAlias { alias, .. } => alias.value == "_id",
                SelectItem::UnnamedExpr(e) => is_id(e),
                _ => false,
            })),
            SetExpr::SetOperation { left, right, .. } => Some(arms(left)? && arms(right)?),
            SetExpr::Query(q) => arms(&q.body),
            _ => None,
        }
    }
    arms(&query(stmt).ok()?.body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::engine::parse;

    fn live(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    fn shape(sql: &str, l: &[&str]) -> ViewShape {
        classify_with(&parse(sql).unwrap(), &live(l), &|_, _| false, &|_| false).unwrap()
    }

    #[test]
    fn row_local_and_set_based() {
        for sql in [
            "SELECT _id, x FROM t WHERE x > 1",
            "SELECT 'a:' || _id AS _id FROM t UNION ALL SELECT 'b:' || _id AS _id FROM u",
            "SELECT c._id, r.y FROM t c JOIN u r ON c._parent = r._id",
        ] {
            assert!(!shape(sql, &["t", "u"]).is_set_based(), "{sql}");
        }
        for (sql, reason) in [
            ("SELECT DISTINCT x AS _id FROM t", "DISTINCT"),
            (
                "SELECT x AS _id, count(*) AS n FROM t GROUP BY x",
                "GROUP BY",
            ),
            ("SELECT _id FROM t ORDER BY x", "ORDER BY"),
            ("SELECT _id FROM t LIMIT 3", "LIMIT"),
            ("SELECT t._id FROM t JOIN u ON t._id = u._id", "two live"),
        ] {
            match shape(sql, &["t", "u"]) {
                ViewShape::SetBased { reason: r } => assert!(r.contains(reason), "{sql}: {r}"),
                other => panic!("{sql}: {other:?}"),
            }
        }
    }

    #[test]
    fn a_left_join_of_children_on_parent_is_marked() {
        let ViewShape::RowLocal { arms, monotone, .. } = shape(
            "SELECT p._id, c.x FROM p LEFT JOIN c ON c._parent = p._id",
            &["p", "c"],
        ) else {
            panic!()
        };
        assert!(!monotone);
        assert_eq!(
            arms[0].parent_join,
            Some(ParentJoin {
                children: "c".into(),
                parent: "p".into()
            })
        );
        assert_eq!(arms[0].stream.as_deref(), Some("c"));
    }

    #[test]
    fn keyed_on_parent() {
        let ViewShape::RowLocal { arms, .. } = shape(
            "SELECT _id FROM d WHERE _parent NOT IN (SELECT _id FROM r)",
            &[],
        ) else {
            panic!()
        };
        assert_eq!(
            arms[0].key_columns.get("r").map(String::as_str),
            Some("_parent")
        );
        assert_eq!(arms[0].keyed, vec!["d".to_string(), "r".to_string()]);
    }
}
