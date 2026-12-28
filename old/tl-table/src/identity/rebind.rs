//! Reuse an aligned result's stored values under a new parent identity.
//!
//! An aligned 1→1 result stores no row IDs of its own: it inherits the
//! parent's namespace, identities and allocation counter. When a new parent
//! has the same membership and the consumed values are equal (the caller
//! proved this with a value key), the old column trees are exactly the
//! result. Only the identity metadata changes; no payload is read or written.
use crate::table::Table;
use tl_catalog::TableRoot;
use tl_core::{Error, Result};
use tl_db::Transaction;

impl Table {
    /// `None` when the stored result is not aligned to an equal membership.
    /// The caller then computes the node normally.
    pub fn rebind_aligned(
        tx: &dyn Transaction,
        old: &TableRoot,
        driver: &TableRoot,
    ) -> Result<Option<TableRoot>> {
        let mut result = Table::open(tx, &old.content)?;
        let parent = Table::open(tx, &driver.content)?;
        if result.root != *old || parent.root != *driver {
            return Err(Error::PlanStale);
        }
        if result.membership.0 != parent.membership.0
            || result.root.rows != parent.root.rows
            || result.root.blocks != parent.root.blocks
            || result.root.row_ids.is_some()
        {
            return Ok(None);
        }
        result.namespace = parent.namespace.clone();
        result.identities = parent.identities.clone();
        result.next_id = parent.next_id;
        Ok(Some(result.save(tx, Some(driver))?))
    }
}
