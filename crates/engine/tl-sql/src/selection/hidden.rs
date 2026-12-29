//! System fields supplied by the owner remain addressable by explicit name.
//! Every `*` leaves them out.
use super::{Scope, table_name};
use crate::schema::Tables;
use datafusion::sql::sqlparser::ast::{
    self, ExcludeSelectItem, Ident, JoinOperator, ObjectName, Query, Select, SelectItem,
    SelectItemQualifiedWildcardKind as Qualifier, TableAlias, TableAliasColumnDef, TableFactor,
    TableWithJoins, VisitorMut, WildcardAdditionalOptions,
};
use std::ops::ControlFlow;
use tl_core::{Error, Result, Set, invalid};

pub(super) struct Stars<'a> {
    tables: &'a Tables<'a>,
    scope: Scope,
}

impl<'a> Stars<'a> {
    pub fn new(tables: &'a Tables<'a>) -> Self {
        Self { tables, scope: Scope::default() }
    }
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
        match self.hide(select) {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }
}

/// One name of a FROM clause. A subquery hides its own system fields, so its
/// columns are not listed.
#[derive(Default)]
struct Relation {
    name: Vec<String>,
    columns: Vec<String>,
    listed: bool,
}

impl Stars<'_> {
    /// Add exclusions to this SELECT only, respecting qualified stars.
    fn hide(&self, select: &mut Select) -> Result<()> {
        let mut stars = select
            .projection
            .iter_mut()
            .filter_map(|item| match item {
                SelectItem::Wildcard(options) => Some((vec![], options)),
                SelectItem::QualifiedWildcard(Qualifier::ObjectName(name), options) => {
                    Some((parts(name), options))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        for from in &mut select.from {
            for relation in self.inputs(from, !stars.is_empty())? {
                // A bare name also means a table of a bound version. No name
                // at all means every relation.
                for (_, options) in stars.iter_mut().filter(|(name, _)| relation.name.ends_with(name)) {
                    exclude(options, relation.columns.iter().filter(|name| system(name)).cloned());
                }
            }
        }
        Ok(())
    }

    /// The relations that a FROM item shows. Semi and anti joins show one side.
    fn inputs(&self, from: &mut TableWithJoins, starred: bool) -> Result<Vec<Relation>> {
        use JoinOperator as J;
        let mut out = self.factor(&mut from.relation, starred)?;
        for join in &mut from.joins {
            let right = self.factor(&mut join.relation, starred)?;
            match join.join_operator {
                J::Semi(_) | J::LeftSemi(_) | J::Anti(_) | J::LeftAnti(_) => {}
                J::RightSemi(_) | J::RightAnti(_) => out = right,
                _ => out.extend(right),
            }
        }
        Ok(out)
    }

    fn factor(&self, factor: &mut TableFactor, starred: bool) -> Result<Vec<Relation>> {
        Ok(match factor {
            // Parentheses around a join hide nothing.
            TableFactor::NestedJoin { table_with_joins, alias: None } => {
                self.inputs(table_with_joins, starred)?
            }
            TableFactor::NestedJoin { table_with_joins, alias: Some(alias) } => {
                let inputs = self.inputs(table_with_joins, starred || !alias.columns.is_empty())?;
                let listed = inputs.iter().all(|input| input.listed);
                let columns = unique(inputs.into_iter().flat_map(|input| input.columns));
                // Only the planner can count the columns of a subquery.
                if listed {
                    rename(alias, &columns)?;
                }
                vec![Relation { name: vec![alias.name.value.clone()], columns, listed }]
            }
            TableFactor::Table { name, alias, args: None, .. } => {
                let renamed = alias.as_ref().is_some_and(|a| !a.columns.is_empty());
                let Some(key) = table_name(name).filter(|key| !self.scope.contains(key)) else {
                    return Ok(vec![Relation::default()]);
                };
                if !starred && !renamed {
                    return Ok(vec![]);
                }
                let Some(table) = self.tables.resolve(&key)? else { return Ok(vec![Relation::default()]) };
                let columns: Vec<_> = table.schema().fields().iter().map(|f| f.name().clone()).collect();
                if let Some(alias) = alias {
                    rename(alias, &columns)?;
                }
                let name = alias.as_ref().map_or_else(|| parts(name), |a| vec![a.name.value.clone()]);
                vec![Relation { name, columns, listed: true }]
            }
            _ => vec![Relation::default()],
        })
    }
}

fn system(name: &str) -> bool {
    // An aliased join numbers a repeated name: `_id`, then `_id:1`.
    let repeated = name.rsplit_once(':').filter(|(_, n)| n.bytes().all(|b| b.is_ascii_digit()));
    tl_graph::system_type(repeated.map_or(name, |(name, _)| name)).is_some()
}

fn parts(name: &ObjectName) -> Vec<String> {
    name.0.iter().filter_map(|part| part.as_ident()).map(|id| id.value.clone()).collect()
}

/// A positional alias names only visible columns. Hidden ones keep theirs.
fn rename(alias: &mut TableAlias, columns: &[String]) -> Result<()> {
    if alias.columns.is_empty() {
        return Ok(());
    }
    if alias.columns.len() + columns.iter().filter(|name| system(name)).count() != columns.len() {
        return Err(invalid("wrong column count for SQL alias"));
    }
    for (i, name) in columns.iter().enumerate().filter(|(_, name)| system(name)) {
        alias.columns.insert(i, TableAliasColumnDef::from_name(name));
    }
    Ok(())
}

/// The names that DataFusion gives the columns of an aliased join.
fn unique(columns: impl Iterator<Item = String>) -> Vec<String> {
    let mut seen = Set::new();
    columns
        .map(|column| {
            let numbered = (1..).map(|n| format!("{column}:{n}"));
            let name = std::iter::once(column.clone()).chain(numbered).find(|name| !seen.contains(name));
            let name = name.expect("an endless count has a free name");
            seen.insert(name.clone());
            name
        })
        .collect()
}

/// The columns that the options of a star leave out.
pub(super) fn dropped(options: &WildcardAdditionalOptions) -> impl Iterator<Item = &Ident> {
    let excluded = match &options.opt_exclude {
        Some(ExcludeSelectItem::Single(name)) => std::slice::from_ref(name),
        Some(ExcludeSelectItem::Multiple(names)) => names.as_slice(),
        None => &[],
    };
    let except = options.opt_except.iter();
    let except = except.flat_map(|e| std::iter::once(&e.first_element).chain(&e.additional_elements));
    excluded.iter().filter_map(|name| name.0.last()?.as_ident()).chain(except)
}

/// Leave out `hidden` too. A name counts once, however the statement quotes it.
pub(crate) fn exclude(options: &mut WildcardAdditionalOptions, hidden: impl IntoIterator<Item = String>) {
    let mut known: Set<String> = dropped(options).map(|id| id.value.clone()).collect();
    let added = hidden.into_iter().filter(|name| known.insert(name.clone())).map(Ident::new);
    if let Some(except) = &mut options.opt_except {
        except.additional_elements.extend(added);
        return;
    }
    let mut names: Vec<ObjectName> = match options.opt_exclude.take() {
        None => vec![],
        Some(ExcludeSelectItem::Single(name)) => vec![name],
        Some(ExcludeSelectItem::Multiple(names)) => names,
    };
    names.extend(added.map(ast::ObjectName::from));
    options.opt_exclude = (!names.is_empty()).then_some(ExcludeSelectItem::Multiple(names));
}
