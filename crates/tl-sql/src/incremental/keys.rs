//! Prove that ordered key ranges are independent before opening a stream.
use datafusion::sql::sqlparser::ast::*;
use std::ops::ControlFlow;
use tl_core::Result;
use tl_graph::SqlSpec;

pub(crate) struct Keys {
    pub columns: Vec<usize>,
    pub descending: bool,
    pub nulls_first: Option<bool>,
}

pub(super) fn index(factor: &TableFactor, expr: &Expr, spec: &SqlSpec, i: usize) -> Option<usize> {
    let TableFactor::Table { name, args: None, sample: None, with_ordinality: false, .. } = factor else {
        return None;
    };
    let [ObjectNamePart::Identifier(table)] = name.0.as_slice() else { return None };
    if table.value != format!("$in{i}") {
        return None;
    }
    position(factor, expr, spec.columns.get(i)?.iter().map(String::as_str))
}

pub(crate) fn position<'a>(
    factor: &TableFactor,
    expr: &Expr,
    mut names: impl Iterator<Item = &'a str>,
) -> Option<usize> {
    let TableFactor::Table { name, alias, .. } = factor else { return None };
    let qualifier = alias.as_ref().map_or(name.0.last()?.as_ident()?, |a| &a.name);
    let id = match expr {
        Expr::Identifier(id) => id,
        Expr::CompoundIdentifier(ids) => {
            let [q, id] = ids.as_slice() else { return None };
            if q.value != qualifier.value {
                return None;
            }
            id
        }
        _ => return None,
    };
    if let Some(alias) = alias
        && !alias.columns.is_empty()
    {
        return alias.columns.iter().position(|name| name.name.value == id.value);
    }
    names.position(|name| name == id.value)
}

// Only a guaranteed equality partitions the domain. Residual conjuncts
// still run in the full plan, including for previously unmatched rows.
pub(crate) fn equality(
    condition: &JoinConstraint,
    left: impl Fn(&Expr) -> Option<usize>,
    right: impl Fn(&Expr) -> Option<usize>,
) -> Option<(usize, usize)> {
    fn on(e: &Expr, pair: &impl Fn(&Expr, &Expr) -> Option<(usize, usize)>) -> Option<(usize, usize)> {
        match e {
            Expr::Nested(inner) => on(inner, pair),
            Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
                on(left, pair).or_else(|| on(right, pair))
            }
            Expr::BinaryOp { left, op: BinaryOperator::Eq, right } => {
                pair(left, right).or_else(|| pair(right, left))
            }
            _ => None,
        }
    }
    let pair = |a: &Expr, b: &Expr| Some((left(a)?, right(b)?));
    match condition {
        JoinConstraint::On(e) => on(e, &pair),
        JoinConstraint::Using(columns) => columns.iter().find_map(|name| {
            let [ObjectNamePart::Identifier(id)] = name.0.as_slice() else { return None };
            let e = Expr::Identifier(id.clone());
            pair(&e, &e)
        }),
        _ => None,
    }
}

/// Registered, immutable, row-local scalar functions. A unit test checks
/// every name against the engine's registry and volatility.
pub(crate) const PURE: &[&str] = &[
    "coalesce",
    "nullif",
    "nvl",
    "nvl2",
    "ifnull",
    "greatest",
    "least",
    "lower",
    "upper",
    "initcap",
    "length",
    "char_length",
    "character_length",
    "octet_length",
    "bit_length",
    "concat",
    "concat_ws",
    "substr",
    "substring",
    "left",
    "right",
    "lpad",
    "rpad",
    "ltrim",
    "rtrim",
    "btrim",
    "trim",
    "replace",
    "translate",
    "reverse",
    "repeat",
    "strpos",
    "instr",
    "starts_with",
    "ends_with",
    "split_part",
    "regexp_like",
    "regexp_replace",
    "regexp_match",
    "to_hex",
    "ascii",
    "chr",
    "abs",
    "round",
    "trunc",
    "ceil",
    "floor",
    "sqrt",
    "cbrt",
    "power",
    "pow",
    "exp",
    "ln",
    "log",
    "log2",
    "log10",
    "signum",
    "isnan",
    "iszero",
    "nanvl",
    "sin",
    "cos",
    "tan",
    "atan",
    "atan2",
    "pi",
    "date_trunc",
    "date_part",
    "datepart",
    "date_bin",
    "to_timestamp",
    "to_timestamp_micros",
    "to_timestamp_millis",
    "to_timestamp_seconds",
    "to_date",
    "make_date",
    "from_unixtime",
    "to_unixtime",
    "to_char",
    "array_length",
    "cardinality",
    "array_element",
    "array_has",
    "make_array",
    "get_field",
    "named_struct",
    "struct",
];

pub(crate) enum Local<'a> {
    Scalar,
    Aggregate,
    Window { key: &'a Expr, found: bool },
}

impl Visitor for Local<'_> {
    type Break = ();
    fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
        ControlFlow::Break(())
    }
    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        match e {
            Expr::Identifier(_)
            | Expr::CompoundIdentifier(_)
            | Expr::Value(_)
            | Expr::BinaryOp { .. }
            | Expr::UnaryOp { .. }
            | Expr::Nested(_)
            | Expr::Between { .. }
            | Expr::InList { .. }
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::Case { .. }
            | Expr::Cast { .. }
            | Expr::Like { .. }
            | Expr::ILike { .. }
            | Expr::SimilarTo { .. }
            | Expr::RLike { .. }
            | Expr::Substring { .. }
            | Expr::Trim { .. }
            | Expr::Overlay { .. }
            | Expr::Position { .. }
            | Expr::Extract { .. }
            | Expr::Ceil { .. }
            | Expr::Floor { .. }
            | Expr::IsTrue { .. }
            | Expr::IsFalse { .. }
            | Expr::IsNotTrue { .. }
            | Expr::IsNotFalse { .. }
            | Expr::IsDistinctFrom { .. }
            | Expr::IsNotDistinctFrom { .. }
            | Expr::TypedString { .. }
            | Expr::Interval { .. } => ControlFlow::Continue(()),
            // A pure scalar call reads only its own row. Anything outside the
            // list, including random() or now(), keeps the full query.
            Expr::Function(f)
                if f.over.is_none()
                    && f.filter.is_none()
                    && f.null_treatment.is_none()
                    && f.within_group.is_empty()
                    && matches!(f.parameters, FunctionArguments::None)
                    && matches!(f.name.0.as_slice(), [ObjectNamePart::Identifier(id)]
                        if PURE.contains(&id.value.to_ascii_lowercase().as_str())) =>
            {
                ControlFlow::Continue(())
            }
            Expr::Function(f)
                if matches!(self, Self::Aggregate)
                    && f.over.is_none()
                    && matches!(
                        f.name.to_string().to_ascii_lowercase().as_str(),
                        "count" | "min" | "max" | "sum" | "avg" | "array_agg" | "median"
                    ) =>
            {
                ControlFlow::Continue(())
            }
            Expr::Function(f) => {
                let Self::Window { key, found } = self else { return ControlFlow::Break(()) };
                let Some(WindowType::WindowSpec(window)) = &f.over else { return ControlFlow::Break(()) };
                if window.window_name.is_some()
                    || !matches!(window.partition_by.as_slice(), [partition] if partition == *key)
                    || !matches!(
                        f.name.to_string().to_ascii_lowercase().as_str(),
                        "min"
                            | "max"
                            | "sum"
                            | "avg"
                            | "count"
                            | "row_number"
                            | "lag"
                            | "lead"
                            | "rank"
                            | "dense_rank"
                            | "first_value"
                            | "last_value"
                            | "nth_value"
                            | "ntile"
                    )
                {
                    return ControlFlow::Break(());
                }
                *found = true;
                ControlFlow::Continue(())
            }
            _ => ControlFlow::Break(()),
        }
    }
}

fn keys(q: &Query, spec: &SqlSpec) -> Option<Keys> {
    let SetExpr::Select(s) = &*q.body else { return None };
    let [from] = s.from.as_slice() else { return None };
    let GroupByExpr::Expressions(by, options) = &s.group_by else { return None };
    if q.with.is_some()
        || q.fetch.is_some()
        || q.limit_clause.is_some()
        || s.top.is_some()
        || !s.lateral_views.is_empty()
        || s.qualify.is_some()
        || !s.named_window.is_empty()
        || !s.connect_by.is_empty()
        || !s.sort_by.is_empty()
        || !s.cluster_by.is_empty()
        || !s.distribute_by.is_empty()
        || !options.is_empty()
    {
        return None;
    }
    if let [join] = from.joins.as_slice()
        && super::outer::handles(join)
    {
        return super::outer::keys(q, s, from, join, spec);
    }
    if !spec.incremental {
        return None;
    }
    // An explicit key order lets independent runs produce exactly the same
    // order even when partition sizes, worker placement or key sets change.
    let order = q.order_by.as_ref()?;
    let OrderByKind::Expressions(items) = &order.kind else { return None };
    let leading = items.first()?;
    if order.interpolate.is_some()
        || order.visit(&mut Local::Scalar).is_break()
        || items.iter().any(|e| e.with_fill.is_some())
    {
        return None;
    }
    let first = index(&from.relation, &leading.expr, spec, 0)?;
    if !from.joins.is_empty() && matches!(leading.expr, Expr::Identifier(_)) {
        // An unqualified ORDER BY can bind a projected right-side name.
        // On a LEFT JOIN that expression can be null for any left key.
        // Without a join, subquery columns are not in the outer scope.
        return None;
    }
    if let Expr::Identifier(id) = &leading.expr
        && s.projection.iter().any(|item| super::outer::shadows(item, &id.value))
    {
        return None;
    }
    // DISTINCT can only remove repetitions within one range when the
    // partition key is itself retained, without a cast or expression.
    if let Some(distinct) = &s.distinct
        && (!matches!(distinct, Distinct::Distinct)
            || !s.projection.iter().any(|e| matches!(e,SelectItem::UnnamedExpr(id) if id == &leading.expr)))
    {
        return None;
    }
    // Two inputs without a join: the second can only be a semi/anti subquery.
    if from.joins.is_empty() && spec.columns.len() == 2 {
        return super::semi::keys(s, from, by, spec, first, leading);
    }
    let mut scope =
        if by.is_empty() { Local::Window { key: &leading.expr, found: false } } else { Local::Aggregate };
    if s.visit(&mut scope).is_break() {
        return None;
    }
    let columns = match (from.joins.as_slice(), by.as_slice(), spec.columns.len()) {
        ([], [], 1)
            if s.having.is_none()
                && (s.distinct.is_some() || matches!(scope, Local::Window { found: true, .. })) =>
        {
            vec![first]
        }
        ([], group, 1) if group.iter().any(|e| index(&from.relation, e, spec, 0) == Some(first)) => {
            vec![first]
        }
        ([join], [], 2) if s.having.is_none() => {
            use JoinOperator as J;
            let (J::Join(c) | J::Inner(c) | J::Left(c) | J::LeftOuter(c)) = &join.join_operator else {
                return None;
            };
            let (_, right) = equality(
                c,
                |e| index(&from.relation, e, spec, 0).filter(|i| *i == first),
                |e| index(&join.relation, e, spec, 1),
            )?;
            vec![first, right]
        }
        // N-way INNER/LEFT chains on one key, and grouped joins.
        _ => super::nway::columns(s, from, by, spec, first)?,
    };
    Some(Keys {
        columns,
        descending: leading.options.asc == Some(false),
        nulls_first: leading.options.nulls_first,
    })
}

pub(super) fn parse(spec: &SqlSpec) -> Result<Option<Keys>> {
    // RIGHT and FULL OUTER joins compile with `incremental = false`, matching
    // broadcast CROSS JOIN; `outer::keys` proves the exact ordered equijoin.
    if (!spec.incremental && spec.columns.len() != 2)
        || spec.volatile
        || spec.filtered()
        || spec.aligned
        || !spec.system_inputs.is_empty()
    {
        return Ok(None);
    }
    let request = tl_api::Query { statement: spec.query.clone(), parameters: Default::default() };
    let parsed = crate::bind::statement(&request, true)?;
    Ok(match &parsed.statement {
        Statement::Query(q) => keys(q, spec),
        _ => None,
    })
}
