//! Tables with equal columns share one copy, whatever the columns are called.
//! A pull therefore keeps the names of each table that its copy does not have.
use super::{Authority, Error, Map, Materialized, Result, Table, Transaction, full};
use tl_core::Hash;
use tl_graph::Schema;

/// The tables whose names differ from those of their copies.
pub(super) fn differing(
    tx: &dyn Transaction,
    tables: &Map<String, Hash>,
    mut schemas: Map<String, Schema>,
) -> Result<Map<String, Schema>> {
    let mut found = Map::new();
    for (path, copy) in tables {
        let Some(schema) = schemas.remove(path) else { continue };
        // The indexed table has no position or ID columns.
        let indexed = match tx.get::<String>(Authority, &format!("dependency/table/{copy}"))? {
            Some(root) => Table::open(tx, &root)?.schema,
            None => Vec::new(),
        };
        if Table::open(tx, copy)?.schema != schema || !schema.starts_with(&indexed) {
            found.insert(path.clone(), schema);
        }
    }
    Ok(found)
}

impl Materialized {
    /// Names the columns of the copy of `path`, or of its first ones.
    pub(super) fn rename(&self, path: &str, schema: &mut Schema) -> Result<()> {
        let Some(own) = self.names.get(path) else { return Ok(()) };
        if schema.len() > own.len() || schema.iter().zip(own).any(|(a, b)| (&a.ty, a.key) != (&b.ty, b.key)) {
            return Err(Error::PlanStale);
        }
        for (field, own) in schema.iter_mut().zip(own) {
            field.name.clone_from(&own.name);
        }
        Ok(())
    }

    /// Whether `old`, an earlier pull of this commit, lacks only the names.
    pub(super) fn completes(&self, tx: &dyn Transaction, old: &str) -> Result<bool> {
        let old: Self = tx.get(Authority, &format!("offline/commit/{old}"))?.ok_or(Error::PlanStale)?;
        Ok(old.names.is_empty()
            && old.native == self.native
            && old.tables == self.tables
            && full(&old.origin) == full(&self.origin))
    }
}
