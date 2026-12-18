//! Collect physical inputs during parameter binding. The owner resolves only
//! these names, then the same parsed statement consumes its immutable views.
use super::{bind, schema::Tables};
use datafusion::{
    common::TableReference,
    sql::sqlparser::ast::{self, Ident, Query, Select, Statement, TableFactor, VisitMut, VisitorMut},
};
use std::ops::ControlFlow;
use tl_core::{Error, Result, Set, invalid};

pub struct PreparedQuery {
    pub(super) statement: Statement,
    pub(super) inputs: Set<TableReference>,
}

impl PreparedQuery {
    pub fn parse(request: &tl_api::Query) -> Result<Self> {
        bind::statement(request, false)
    }

    /// The optional qualifier is the exact snapshot name from SQL.
    pub fn tables(&self) -> impl Iterator<Item = (Option<&str>, &str)> {
        self.inputs.iter().map(|name| (name.schema(), name.table()))
    }

    pub(super) fn project(mut self, tables: &Tables<'_>, pipeline: bool) -> Result<Statement> {
        if !pipeline
            && let ControlFlow::Break(e) =
                self.statement.visit(&mut Stars { tables, scope: Scope::default() })
        {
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

// System fields supplied by the owner remain addressable by explicit name.
// Add exclusions to the current SELECT only, respecting qualified stars.
fn hide_system(select: &mut Select, tables: &Tables<'_>, scope: &Scope) -> Result<()> {
    use ast::{SelectItem, SelectItemQualifiedWildcardKind};
    for item in &mut select.projection {
        let (qualifier, options) = match item {
            SelectItem::Wildcard(o) => (None, o),
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o) => {
                (n.0.last().and_then(|p| p.as_ident()).map(|i| i.value.as_str()), o)
            }
            _ => continue,
        };
        let mut hidden = Set::new();
        for from in &select.from {
            for factor in std::iter::once(&from.relation).chain(from.joins.iter().map(|j| &j.relation)) {
                let TableFactor::Table { name, alias, .. } = factor else { continue };
                let Some(key) = table_name(name) else { continue };
                if scope.contains(&key)
                    || qualifier.is_some_and(|q| q != alias.as_ref().map_or(key.table(), |a| &a.name.value))
                {
                    continue;
                }
                let Some(table) = tables.resolve(&key)? else { continue };
                for field in table.schema().fields() {
                    if tl_graph::system_type(field.name()).is_some() {
                        hidden.insert(field.name().clone());
                    }
                }
            }
        }
        if hidden.is_empty() {
            continue;
        }
        exclude(options, hidden);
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
