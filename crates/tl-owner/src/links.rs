//! Reverse edges go from payload to block to radix ancestors to table.
//! Only a zero/nonzero transition propagates beyond a shared ancestor.
use crate::{Owner, owner::Fence};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Result};
use tl_db::{Relation, Transaction};
use tl_pack::Location;
use tl_run::ArtifactId;
use tl_storage::ObjectStore;

pub fn is_lost(tx: &dyn Transaction, id: &str) -> Result<bool> {
    Ok(tx.lookup(Relation::Lost, id)?.is_some())
}

pub fn link_parent(tx: &dyn Transaction, child: &str, parent: &str) -> Result<()> {
    if child.is_empty() {
        return Ok(());
    }
    tx.attach(parent, &[child])
}

/// History retains previous results even when some ports are unavailable.
/// Their absence must follow new path copies until the last loss is repaired.
pub fn link_history(tx: &dyn Transaction, parent: &str, children: &[&str]) -> Result<()> {
    match tx.attach(parent, children) {
        Err(Error::VersionGone(_)) => {
            let mut lost = tl_core::Set::new();
            for child in children {
                if is_lost(tx, child)? && lost.insert(*child) {
                    tx.save(Relation::Link, &format!("{child}:{parent}"), &[])?;
                }
            }
            if lost.is_empty() {
                return Err(Error::PlanStale);
            }
            tx.put(Relation::Lost, parent, &lost.len())
        }
        result => result,
    }
}

pub fn reinstate_port(tx: &dyn Transaction, port: &str) -> Result<()> {
    if tx.erase(Relation::Evicted, port)? {
        propagate_loss(tx, port, false)?;
        forget(tx, port)?;
    }
    Ok(())
}

pub fn propagate_loss(tx: &dyn Transaction, id: &str, lost: bool) -> Result<()> {
    let before = tx.get::<u64>(Relation::Lost, id)?.unwrap_or_default();
    let after = if lost { before.checked_add(1) } else { before.checked_sub(1) }.ok_or(Error::PlanStale)?;
    if after > 0 {
        tx.put(Relation::Lost, id, &after)?;
    } else {
        tx.remove(Relation::Lost, id)?;
    }
    if (before > 0) == (after > 0) {
        return Ok(());
    }
    let prefix = format!("{id}:");
    let mut after = String::new();
    loop {
        let keys = tx.page(Relation::Link, &prefix, &after)?;
        if keys.is_empty() {
            return Ok(());
        }
        for key in keys {
            propagate_loss(tx, &key[prefix.len()..], lost)?;
            after = key;
        }
    }
}

pub(crate) fn restore(tx: &dyn Transaction, id: &ArtifactId) -> Result<()> {
    if is_lost(tx, &id.0)? {
        propagate_loss(tx, &id.0, false)?;
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
pub struct PackRecord {
    pub etag: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
    pub bytes: u64,
    pub ids: Vec<ArtifactId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eligible_at: Option<u64>,
}

pub fn retire_pack(tx: &dyn Transaction, key: &str) -> Result<()> {
    let pack: PackRecord = tx.get(Relation::Pack, key)?.ok_or(Error::PlanStale)?;
    for id in &pack.ids {
        if tx.get::<Location>(Relation::Location, &id.0)?.is_some_and(|l| l.key == key) {
            return Ok(());
        }
    }
    tx.put(Relation::Retired, key, &pack)?;
    tx.remove(Relation::Pack, key)
}

pub fn advance_epoch(tx: &dyn Transaction, f: &Fence) -> Result<()> {
    let mut next = f.clone();
    next.advance_epoch()?;
    next.save(tx)
}

pub fn port_id(execution: &str, port: &str) -> String {
    tl_core::digest("evicted-port", [execution, port])
}

impl<S: ObjectStore> Owner<S> {
    pub fn lost(&self, l: &Location) -> Result<()> {
        self.write(|tx, f| {
            let Some(pack) = tx.get::<PackRecord>(Relation::Pack, &l.key)? else { return Ok(()) };
            if pack.etag != l.etag {
                return Err(Error::PlanStale);
            }
            for id in &pack.ids {
                if tx
                    .get::<Location>(Relation::Location, &id.0)?
                    .is_some_and(|p| p.key == l.key && p.etag == l.etag)
                {
                    tx.remove(Relation::Location, &id.0)?;
                    propagate_loss(tx, &id.0, true)?;
                }
            }
            tx.remove(Relation::Pack, &l.key)?;
            advance_epoch(tx, f)
        })
    }
}

// A pull grants the immutable table itself. Its namespace has no
// execution or port identity, even when it reuses a computed layout.
pub fn serves_offline(tx: &dyn Transaction, table: Option<&str>) -> Result<bool> {
    let Some(key) = table else { return Ok(false) };
    Ok(tx.lookup(Relation::Authority, &format!("offline/root/{key}"))?.is_some())
}

pub fn port_key(execution: &str, port: &str) -> String {
    format!("evicted/{}", crate::links::port_id(execution, port))
}

/// A fresh completion reinstates an output; its old note no longer applies.
pub(crate) fn forget(tx: &dyn tl_db::Transaction, port_id: &str) -> Result<()> {
    if port_id.is_empty() {
        return Err(Error::PlanStale);
    }
    tx.remove(Relation::Authority, &format!("evicted/{port_id}"))
}
