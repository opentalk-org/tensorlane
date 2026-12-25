//! Collect physical inputs during parameter binding. The owner resolves only
//! these names, then the same parsed statement consumes its immutable views.
use super::{bind, schema::Tables};
use datafusion::{
    common::TableReference,
    sql::sqlparser::ast::{self, Ident, Query, Select, Statement, TableFactor, VisitMut, VisitorMut},
};
use std::ops::ControlFlow;
use tl_core::{Error, Hash, Map, Result, Set, invalid};

mod export;
mod range;
mod using;
pub use export::export;
pub use range::{ScanRange, allow_block_subset, scan_sources};

#[derive(Clone)]
pub struct PreparedQuery {
    pub(super) statement: Statement,
    pub(super) inputs: Set<TableReference>,
    pub(super) writers: bool,
    pub(super) parents: bool,
    pub(super) identities: bool,
    pub(super) computed: Option<Set<String>>,
}

impl PreparedQuery {
    pub fn parse(request: &tl_api::Query) -> Result<Self> {
        bind::statement(request, false)
    }

    /// Only an explicit system field can require the archived writer labels.
    pub fn needs_writers(&self) -> bool {
        self.writers || self.parents
    }

    /// The columns it computes, by name. None means that any may be. All
    /// others are plain copies of a table's columns.
    pub fn computed(&self) -> Option<&Set<String>> {
        self.computed.as_ref()
    }

    pub fn needs_parents(&self) -> bool {
        self.parents
    }

    /// Only an explicit `_id`, `_parent` or `_cursor` reads row identities:
    /// system columns are hidden from `SELECT *`. Grants for any other query
    /// omit stored sparse identities.
    pub fn needs_identities(&self) -> bool {
        self.identities
    }

    /// Disjoint input ranges can run independently only when concatenating
    /// their outputs is equivalent to evaluating the complete statement.
    pub fn partition_root(&self, views: &[super::CatalogView]) -> Option<(Hash, Map<Hash, usize>)> {
        use super::incremental::Local;
        use ast::{Expr, GroupByExpr, JoinConstraint as Constraint, JoinOperator as Join, SetExpr, Visit};
        let Statement::Query(q) = &self.statement else { return None };
        let SetExpr::Select(s) = &*q.body else { return None };
        let [from] = s.from.as_slice() else { return None };
        // Groups stay complete when each worker holds every row of its keys.
        let grouped = match &s.group_by {
            GroupByExpr::Expressions(by, _) if by.is_empty() => None,
            GroupByExpr::Expressions(by, options) if options.is_empty() && from.joins.is_empty() => Some(by),
            _ => return None,
        };
        let safe = q.with.is_none()
            && q.order_by.is_none()
            && q.limit_clause.is_none()
            && q.fetch.is_none()
            && s.top.is_none()
            && s.distinct.is_none()
            && (grouped.is_some() || s.having.is_none())
            && s.qualify.is_none()
            && s.named_window.is_empty()
            && s.connect_by.is_empty()
            && s.sort_by.is_empty()
            && s.cluster_by.is_empty()
            && s.distribute_by.is_empty()
            && s.lateral_views.is_empty()
            && s.visit(&mut if grouped.is_some() { Local::Aggregate } else { Local::Scalar }).is_continue();
        if !safe || self.inputs.len() != 1 + from.joins.len() {
            return None;
        }
        let bound = |factor: &TableFactor| {
            let TableFactor::Table { name, args: None, sample: None, with_ordinality: false, .. } = factor
            else {
                return None;
            };
            let key = table_name(name)?;
            views
                .iter()
                .filter(|v| v.alias.as_deref() == key.schema())
                .find_map(|v| v.tables.get(key.table()))
        };
        let direct = |factor: &TableFactor| bound(factor).filter(|(_, schema)| schema.aligned.is_none());
        // An extended table splits its sources in lockstep (see
        // QueryGrants::allow_aligned_ranges); joins keep a single root per side.
        let (root, left_schema) =
            if from.joins.is_empty() { bound(&from.relation)? } else { direct(&from.relation)? };
        let mut keys = Map::new();
        if let Some(by) = grouped {
            // Only a non-null Int key has the block bounds used to cut ranges.
            let names = || left_schema.fields.iter().map(|f| f.name.as_str());
            let key = by.iter().find_map(|e| {
                let i = super::incremental::position(&from.relation, e, names())?;
                (left_schema.fields.get(i)?.ty == tl_graph::TypeSpec::Int).then_some(i)
            })?;
            let (key_root, key) = match &left_schema.aligned {
                Some(layout) => layout.physical(key).map(|(r, i)| (r.clone(), i))?,
                None => (root.clone(), key),
            };
            return Some((root.clone(), Map::from([(key_root, key)])));
        }
        if !from.joins.is_empty() {
            let [join] = from.joins.as_slice() else { return None };
            let (Join::Inner(on) | Join::Join(on) | Join::Left(on) | Join::LeftOuter(on)) =
                &join.join_operator
            else {
                return None;
            };
            // Any decoded column crosses the shuffle as Arrow IPC. Blob
            // descriptors stay on their authorized reader. The grant issuer
            // broadcasts only inputs with a provable decoded footprint, and
            // workers enforce the exchange budget for variable-width data.
            let (right, schema) = direct(&join.relation)?;
            use tl_graph::TypeSpec::*;
            let transferable = |schema: &super::InputSchema| {
                schema.fields.iter().all(|f| !f.ty.contains_blob() && !matches!(f.ty, Named(_)))
            };
            if root == right || !transferable(schema) {
                return None;
            }
            // A mandatory unmodified equality lets workers hash both
            // sides even when the join has additional residual predicates.
            let key = |factor: &TableFactor, fields: &super::InputSchema, expr: &Expr| {
                let names = fields.fields.iter().map(|f| f.name.as_str());
                let index = super::incremental::position(factor, expr, names)?;
                (fields.fields.get(index)?.ty == Int).then_some(index)
            };
            if transferable(left_schema)
                && let Some((l, r)) = super::incremental::equality(
                    on,
                    |e| key(&from.relation, left_schema, e),
                    |e| key(&join.relation, schema, e),
                )
            {
                keys.insert(root.clone(), l);
                keys.insert(right.clone(), r);
            } else if !matches!(
                on,
                Constraint::On(Expr::BinaryOp { op: ast::BinaryOperator::Eq, .. }) | Constraint::Using(_)
            ) {
                return None;
            }
        }
        Some((root.clone(), keys))
    }

    /// The optional qualifier is the exact snapshot name from SQL.
    pub fn tables(&self) -> impl Iterator<Item = (Option<&str>, &str)> {
        self.inputs.iter().map(|name| (name.schema(), name.table()))
    }

    pub(super) fn project(mut self, tables: &Tables<'_>) -> Result<Statement> {
        using::merge(&mut self.statement, tables)?;
        if let ControlFlow::Break(e) = self.statement.visit(&mut Stars { tables, scope: Scope::default() }) {
            return Err(e);
        }
        Ok(self.statement)
    }
}

#[derive(Default)]
pub(super) struct Names {
    pub scope: Scope,
    pub tables: Set<TableReference>,
}

impl Names {
    pub fn record(&mut self, name: &ast::ObjectName) -> Result<()> {
        let key = table_name(name).ok_or_else(|| invalid("expected table or qualified table"))?;
        if !self.scope.contains(&key) {
            self.tables.insert(key);
        }
        Ok(())
    }
}

// sqlparser visits a query's WITH definitions first, in declaration order.
// Nonrecursive aliases come into scope only after their own query. Walking
// each subtree once also bounds the cost of nested WITH clauses.
#[derive(Default)]
pub(super) struct Scope(Vec<(Vec<String>, usize)>);

impl Scope {
    pub fn enter(&mut self, q: &Query) {
        let names = q.with.iter().flat_map(|w| &w.cte_tables).map(|t| t.alias.name.value.clone()).collect();
        self.0.push((names, 0));
    }
    pub fn exit(&mut self) {
        self.0.pop();
        if let Some((names, ready)) = self.0.last_mut()
            && *ready < names.len()
        {
            *ready += 1;
        }
    }
    fn contains(&self, key: &TableReference) -> bool {
        key.schema().is_none()
            && self.0.iter().rev().any(|(names, n)| names[..*n].iter().any(|x| x == key.table()))
    }
}

struct Stars<'a> {
    tables: &'a Tables<'a>,
    scope: Scope,
}

impl VisitorMut for Stars<'_> {
    type Break = Error;
    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<Error> {
        self.scope.enter(q);
        ControlFlow::Continue(())
    }
    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<Error> {
        self.scope.exit();
        ControlFlow::Continue(())
    }
    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Error> {
        match hide_system(select, self.tables, &self.scope) {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }
}

fn table_name(name: &ast::ObjectName) -> Option<TableReference> {
    let part = |i: usize| name.0[i].as_ident().map(|n| n.value.as_str());
    match name.0.len() {
        1 => Some(TableReference::bare(part(0)?)),
        2 => Some(TableReference::partial(part(0)?, part(1)?)),
        _ => None,
    }
}

/// Every input of a FROM item. Parentheses around a join hide nothing.
fn inputs<'a>(from: &'a mut ast::TableWithJoins, out: &mut Vec<&'a mut TableFactor>) {
    for factor in std::iter::once(&mut from.relation).chain(from.joins.iter_mut().map(|j| &mut j.relation)) {
        match factor {
            TableFactor::NestedJoin { table_with_joins, alias: None } => inputs(table_with_joins, out),
            factor => out.push(factor),
        }
    }
}

// System fields supplied by the owner remain addressable by explicit name.
// Add exclusions to the current SELECT only, respecting qualified stars.
fn hide_system(select: &mut Select, tables: &Tables<'_>, scope: &Scope) -> Result<()> {
    use ast::{SelectItem, SelectItemQualifiedWildcardKind};
    let mut stars = select
        .projection
        .iter_mut()
        .filter_map(|item| match item {
            SelectItem::Wildcard(o) => Some((None, o)),
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o) => {
                Some((n.0.last()?.as_ident().map(|i| i.value.as_str()), o))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    let mut factors = Vec::new();
    select.from.iter_mut().for_each(|from| inputs(from, &mut factors));
    for factor in factors {
        let TableFactor::Table { name, alias, args: None, .. } = factor else { continue };
        if stars.is_empty() && alias.as_ref().is_none_or(|a| a.columns.is_empty()) {
            continue;
        }
        let Some(key) = table_name(name) else { continue };
        if scope.contains(&key) {
            continue;
        }
        let Some(table) = tables.resolve(&key)? else { continue };
        let schema = table.schema();
        let hidden =
            schema.fields().iter().filter(|f| tl_graph::system_type(f.name()).is_some()).map(|f| f.name());
        if let Some(a) = alias
            && !a.columns.is_empty()
        {
            // A positional alias names only visible columns. The private
            // filter ordinal, when present, stays after row metadata.
            if a.columns.len() + hidden.clone().count() != schema.fields().len() {
                return Err(invalid("wrong column count for SQL alias"));
            }
            for (i, field) in schema.fields().iter().enumerate() {
                if tl_graph::system_type(field.name()).is_some() {
                    a.columns.insert(i, ast::TableAliasColumnDef::from_name(field.name()));
                }
            }
        }
        let name = alias.as_ref().map_or(key.table(), |a| &a.name.value);
        for (qualifier, options) in &mut stars {
            if qualifier.is_none_or(|q| q == name) {
                exclude(options, hidden.clone().cloned());
            }
        }
    }
    Ok(())
}

pub(super) fn exclude(
    options: &mut ast::WildcardAdditionalOptions,
    hidden: impl IntoIterator<Item = String>,
) {
    use ast::ExcludeSelectItem;
    let mut names = match options.opt_exclude.take() {
        None => Vec::new(),
        Some(ExcludeSelectItem::Single(n)) => vec![n],
        Some(ExcludeSelectItem::Multiple(ns)) => ns,
    };
    for name in hidden {
        let id = Ident::new(name);
        if let Some(except) = &mut options.opt_except {
            if except.first_element != id && !except.additional_elements.contains(&id) {
                except.additional_elements.push(id)
            }
        } else {
            let id = id.into();
            if !names.contains(&id) {
                names.push(id)
            }
        }
    }
    if !names.is_empty() {
        options.opt_exclude = Some(ExcludeSelectItem::Multiple(names))
    }
}
