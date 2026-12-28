//! When and why collection withdrew an output. The `Evicted` tombstone is
//! the authority; a note adds the time, reason and principal. A note can be
//! absent (a crash between the withdrawal and the note); readers then report
//! the eviction without a time.
use crate::history::History;
use serde::{Deserialize, Serialize};
use tl_core::Result;
use tl_db::Relation;
use tl_owner::port_key;

/// Notes written per catalog transaction.
pub(crate) const NOTE_PAGE: usize = 256;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EvictionNote {
    pub at: u64,
    /// `ttl`, `break_even`, `budget` (the planner's selecting rules) or
    /// `drop` (an explicit `tl gc --drop`).
    pub reason: String,
    /// `tl gc --drop` path, when the reason is `drop`.
    pub target: Option<String>,
    pub principal: String,
    /// Key of the collection log record that wrote this note.
    pub gc_run: String,
}

impl<S> History<'_, S> {
    /// Whether collection withdrew `port` of `execution`, wholly or in part.
    pub fn is_evicted(self, execution: &str, port: &str) -> Result<bool> {
        self.owner.read(|tx, _| {
            let Some(cached) = crate::evicted::cached_root(tx, execution, port)? else { return Ok(false) };
            Ok(tx.lookup(Relation::Evicted, &cached.root)?.is_some())
        })
    }

    /// Record why `outputs` (execution, port) were withdrawn, after the fact.
    pub fn note_evictions(self, outputs: &[(String, String)], note: &EvictionNote) -> Result<()> {
        for page in outputs.chunks(NOTE_PAGE) {
            self.owner.write(|tx, _| {
                for (execution, port) in page {
                    tx.put(Relation::Authority, &port_key(execution, port), note)?;
                }
                Ok(())
            })?;
        }
        Ok(())
    }
}

/// Whether collection withdrew `port` of `execution`, with its note.
pub(crate) fn eviction(
    tx: &dyn tl_db::Transaction,
    execution: Option<&str>,
    port: &str,
) -> Result<Option<Option<EvictionNote>>> {
    let Some(execution) = execution else { return Ok(None) };
    if tx.lookup(Relation::Evicted, &tl_owner::port_id(execution, port))?.is_none() {
        return Ok(None);
    }
    Ok(Some(tx.get(Relation::Authority, &port_key(execution, port))?))
}
