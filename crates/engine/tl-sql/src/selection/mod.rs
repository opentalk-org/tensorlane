//! Collect physical inputs during parameter binding. The owner resolves only
//! these names, then the same parsed statement consumes its immutable views.
use crate::{bind, schema::Tables};
use datafusion::{
    common::TableReference,
    sql::sqlparser::ast::{self, Query, Statement, VisitMut},
};
use std::ops::ControlFlow;
use tl_core::{Result, Set, invalid};

mod export;
mod hidden;
mod partition;
mod range;
mod using;
pub use export::export;
pub(crate) use hidden::exclude;
pub use partition::ScanPartition;
pub use range::{ScanRange, ScanTable, allow_block_subset, scan_sources};
pub(crate) use using::constraint;

#[derive(Clone)]
pub struct PreparedQuery {
    pub(crate) statement: Statement,
    pub(crate) inputs: Set<TableReference>,
    pub(crate) writers: bool,
    pub(crate) parents: bool,
    pub(crate) identities: bool,
    pub(crate) computed: Option<Set<String>>,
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
    /// system columns are hidden from `SELECT *`. Any other query can omit
    /// stored sparse identities.
    pub fn needs_identities(&self) -> bool {
        self.identities
    }

    /// The optional qualifier is the exact snapshot name from SQL.
    pub fn tables(&self) -> impl Iterator<Item = (Option<&str>, &str)> {
        self.inputs.iter().map(|name| (name.schema(), name.table()))
    }

    pub(crate) fn project(mut self, tables: &Tables<'_>) -> Result<Statement> {
        using::merge(&mut self.statement, tables)?;
        if let ControlFlow::Break(e) = self.statement.visit(&mut hidden::Stars::new(tables)) {
            return Err(e);
        }
        Ok(self.statement)
    }
}

#[derive(Default)]
pub(crate) struct Names {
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
pub(crate) struct Scope(Vec<(Vec<String>, usize)>);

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

fn table_name(name: &ast::ObjectName) -> Option<TableReference> {
    let part = |i: usize| name.0[i].as_ident().map(|n| n.value.as_str());
    match name.0.len() {
        1 => Some(TableReference::bare(part(0)?)),
        2 => Some(TableReference::partial(part(0)?, part(1)?)),
        _ => None,
    }
}
