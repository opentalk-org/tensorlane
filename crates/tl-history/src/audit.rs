//! Verify every record of an isolated catalog snapshot.
use crate::{
    commits::{Commit, Entry},
    history::History,
    proofs::{self, Certificate},
};
use tl_core::{Error, Result, invalid};
use tl_db::{Relation, Transaction};
use tl_owner::{Fence, PackRecord, check_extent};
use tl_run::ArtifactId;
use tl_table::Table;

impl<S> History<'_, S> {
    /// Run only against the authenticated, isolated snapshot. Traversing the
    /// live deployment would compete with admission and double database I/O.
    pub fn verify_snapshot(self) -> Result<()> {
        use Relation::{Commit, Location as Extent, Page, Proof, Table};
        self.owner.read(|tx, f| {
            for relation in [Page, Table, Extent, Proof, Commit] {
                let mut after = String::new();
                loop {
                    let keys = tx.page(relation, "", &after)?;
                    if keys.is_empty() {
                        break;
                    }
                    for key in keys {
                        match relation {
                            Page => {
                                tl_owner::load_page_bytes(tx, &key)?;
                            }
                            Table => {
                                tl_table::Table::open(tx, &key)?;
                            }
                            Extent => {
                                let id = ArtifactId(key.clone());
                                let loc = tl_owner::payload_location(tx, &id)?;
                                let pack: PackRecord =
                                    tx.get(Relation::Pack, &loc.key)?.ok_or(Error::PlanStale)?;
                                if !pack.ids.contains(&id)
                                    || tx.lookup(Relation::Retired, &loc.key)?.is_some()
                                {
                                    return Err(invalid("unprotected backup payload extent"));
                                }
                                check_extent(f.id(), &id, &pack, &loc)?;
                            }
                            Proof => crate::audit::audit_proof(tx, f, &key)?,
                            Commit => crate::audit::audit_commit(tx, &key)?,
                            _ => unreachable!(),
                        }
                        after = key;
                    }
                }
            }
            Ok(())
        })
    }
}

/// An offline export owns the whole catalog. Check the stored graph without
/// resolving an origin, starting a reader or widening any user's access.
pub(crate) fn audit_commit(tx: &dyn Transaction, id: &str) -> Result<()> {
    let c: Commit = tx.get(Relation::Commit, id)?.ok_or(Error::PlanStale)?;
    if c.header.id != id {
        return Err(Error::PlanStale);
    }
    if let Some(parent) = c.header.parent
        && (parent == id || tx.lookup(Relation::Commit, &parent)?.is_none())
    {
        return Err(invalid("missing backup history"));
    }
    if let Some(stats) = c.header.stats {
        let mut previous = stats.call_history.previous;
        while let Some(hash) = previous {
            previous = tl_owner::CallHistory::read(tx, &c.header.git.run_id, &hash)?.previous;
        }
    }
    if let Some(logs) = c.logs {
        tl_owner::load_record::<serde_json::Value>(tx, &logs)?;
    }
    c.nodes.visit(tx, &mut |_, h| {
        let entry = Entry::load(tx, h)?;
        if entry.node.origin.is_none()
            && let Some(key) = &entry.node.execution
            && tx.lookup(Relation::Proof, key)?.is_none()
        {
            return Err(invalid("missing backup completion"));
        }
        Ok(())
    })
}

pub(crate) fn audit_proof(tx: &dyn Transaction, f: &Fence, key: &str) -> Result<()> {
    let record: proofs::Certificate = tx.get(Relation::Proof, key)?.ok_or(Error::PlanStale)?;
    let proof = Certificate::by_execution(tx, f, &record.node, key)?.proof;
    for port in &proof.available {
        let root = proof.ports.get(port).ok_or(Error::PlanStale)?;
        let saved = Table::open(tx, &root.content)?;
        if saved.root != *root {
            return Err(Error::PlanStale);
        }
        let mut next = Some(tl_table::Extents::Block(0));
        while let Some(start) = next {
            let (ids, after) = saved.direct_artifacts(tx, start)?;
            let names = ids.iter().map(|id| id.0.as_str()).collect::<Vec<_>>();
            let mut found = 0;
            tx.locations(&names, &mut |_, _| {
                found += 1;
                Ok(())
            })?;
            if found != names.len() {
                return Err(invalid("missing backup column"));
            }
            next = after;
        }
    }
    Ok(())
}
