//! The value-keyed scope index (docs/storage.md, "Cache checks": equal
//! consumed values). One catalog record per sealed scope, never per row.
//!
//! Entries are scoped by the run head's authorization, so a hit can only
//! reuse a result that was recorded under the same grants. A stale entry
//! (evicted, missing or not rebindable) is a miss: the node computes.
//!
//! The lookup and rebind share one owner transaction under the run's
//! eviction epoch. Every reclamation (withdrawal, payload loss, eviction)
//! advances that epoch, so publication's epoch check is the fence that
//! rejects a reuse whose artifacts were reclaimed after the lookup.
use crate::Store;
use serde::{Deserialize, Serialize};
use tl_catalog::{Completion, TableRoot};
use tl_core::{Error, Hash, Map, Result};
use tl_db::{Relation, Transaction};
use tl_graph::{NodeId, OpNode};
use tl_history::{Certificate, entry_key};
use tl_owner::Fence;
use tl_table::{Table, table_coverage};

#[derive(Serialize, Deserialize)]
struct Entry {
    pub(crate) node: NodeId,
    execution: Hash,
}

fn path(authorization: &str, key: &str) -> String {
    tl_core::digest("value-scope", [authorization, key])
}

pub(super) fn record(
    tx: &dyn Transaction,
    authorization: &str,
    key: &str,
    node: &NodeId,
    execution: &str,
) -> Result<()> {
    let entry = Entry { node: node.clone(), execution: execution.into() };
    tx.put(Relation::ValueScope, &path(authorization, key), &entry)
}

impl<S> Store<S> {
    /// Seal `node` from an earlier result with the same value key, without
    /// running it. Only aligned results are rebound; anything else is `None`.
    pub fn rebind_value(
        &self,
        run: &str,
        node: &OpNode,
        dependencies: &str,
        key: &str,
        driver: &TableRoot,
    ) -> Result<Option<Completion>> {
        self.owner.write(|tx, f| {
            let mut active = tl_owner::active_run(tx, f, run)?;
            let scope = path(&active.head.authorization, key);
            let Some(entry) = tx.get::<Entry>(Relation::ValueScope, &scope)? else { return Ok(None) };
            // `available` already excludes a withdrawn port and any payload
            // lost or reclaimed since sealing. Such an execution is no longer
            // retained: drop its disposable index entry and compute.
            let prior = match Certificate::by_execution(tx, f, &entry.node, &entry.execution) {
                Ok(saved) if saved.proof.available.contains("") => saved.proof,
                Ok(_) | Err(Error::VersionGone(_)) => {
                    tx.remove(Relation::ValueScope, &scope)?;
                    return Ok(None);
                }
                Err(Error::PlanStale) => return Ok(None),
                Err(e) => return Err(e),
            };
            let Some(old) = prior.ports.get("") else { return Ok(None) };
            // Only a plain dense coverage can be recomputed from the new roots.
            if prior.ports.len() != 1
                || prior.overrides
                || prior.coverage.routes.is_some()
                || prior.coverage.ready.is_some()
                || prior.coverage.root != table_coverage(prior.coverage.scopes, &prior.ports)?.root
            {
                return Ok(None);
            }
            // Linking the new root fails if a referenced generation became
            // unavailable. Nothing was written yet, so that is a plain miss.
            let root = match Table::rebind_aligned(tx, old, driver) {
                Ok(Some(root)) => root,
                Ok(None) | Err(Error::VersionGone(_)) => return Ok(None),
                Err(e) => return Err(e),
            };
            let ports = Map::from([(String::new(), root)]);
            let cover = table_coverage(prior.coverage.scopes, &ports)?;
            let proof = super::seal::register(
                tx,
                f,
                dependencies,
                ports,
                cover,
                tl_history::Computed::plain(node, !node.persist.durable()),
            )?;
            if active.selection.is_some() {
                let receipts =
                    if !node.persist.durable() { &mut active.temporary } else { &mut active.accepted };
                receipts.update(tx, Map::from([(entry_key(&node.id), proof.execution.clone())]))?;
            }
            active.reused(tx)?;
            Ok(Some(proof))
        })
    }
}

/// One sealed writer of a spread: its node, execution, port and root, and
/// for each output column the writer column that supplies it.
pub struct SpreadWriter<'a> {
    pub node: &'a NodeId,
    pub execution: &'a str,
    pub port: &'a str,
    pub root: &'a TableRoot,
    pub columns: Vec<usize>,
}

impl<S> Store<S> {
    /// Seal the spread `node` as its sealed writers' blocks in spread order:
    /// no lease, no payload read or write. `None` when a writer's payload is
    /// not stored durably or its blocks cannot be referenced as they are;
    /// the spread then copies its rows as usual.
    pub fn seal_spread(
        &self,
        run: &str,
        node: &OpNode,
        dependencies: &str,
        writers: &[SpreadWriter],
    ) -> Result<Option<Completion>> {
        // A temporary writer has a root but no stored payload to reference.
        let stored = |tx: &dyn Transaction, f: &Fence| {
            for writer in writers {
                match Certificate::by_execution(tx, f, writer.node, writer.execution) {
                    Ok(saved)
                        if saved.proof.available.contains(writer.port)
                            && saved.proof.ports.get(writer.port) == Some(writer.root) => {}
                    Ok(_) | Err(Error::VersionGone(_) | Error::PlanStale) => return Ok(false),
                    Err(e) => return Err(e),
                }
            }
            Ok(true)
        };
        let Some(schema) = node.outputs.get("") else { return Ok(None) };
        if !self.owner.read(|tx, f| stored(tx, f))? {
            return Ok(None);
        }
        let parts: Vec<_> = writers.iter().map(|w| (w.root.clone(), w.columns.clone())).collect();
        let Some(mut table) = self.tables().concat_spread(schema, &parts)? else { return Ok(None) };
        self.owner.write(|tx, f| {
            let mut active = tl_owner::active_run(tx, f, run)?;
            // Recheck under the sealing transaction: a writer reclaimed since
            // the lookup must not be referenced.
            if !stored(tx, f)? {
                return Ok(None);
            }
            let root = match table.seal_spread(tx) {
                Ok(root) => root,
                Err(Error::VersionGone(_)) => return Ok(None),
                Err(e) => return Err(e),
            };
            let rows = root.rows;
            let ports = Map::from([(String::new(), root)]);
            let cover = table_coverage(rows, &ports)?;
            let proof = super::seal::register(
                tx,
                f,
                dependencies,
                ports,
                cover,
                tl_history::Computed::plain(node, false),
            )?;
            if active.selection.is_some() {
                active.accepted.update(tx, Map::from([(entry_key(&node.id), proof.execution.clone())]))?;
            }
            active.reused(tx)?;
            Ok(Some(proof))
        })
    }
}

impl<S: tl_storage::ObjectStore> Store<S> {
    /// Seal a loop's own stage from its last iteration without a lease or a
    /// payload write (docs/runtime.md, "Actors and loops"). The ports are
    /// the last iteration's export roots. Coverage counts the iterations and,
    /// with body actors, commits to each actor's last sealed position, so
    /// readers after the loop continue from there.
    pub(crate) async fn seal_loop(
        &self,
        run: &str,
        node: &OpNode,
        dependencies: &str,
        ports: Map<tl_graph::PortId, TableRoot>,
        iterations: u32,
        actors: &Map<tl_graph::ActorId, (NodeId, Hash)>,
    ) -> Result<Completion> {
        let tl_graph::OpKind::Loop { body, .. } = &node.kind else { return Err(Error::PlanStale) };
        let barrier = if body.actors.is_empty() {
            None
        } else {
            Some(tl_history::Barrier::last(&self.owner, body, actors, iterations, &node.id).await?)
        };
        self.owner.write(|tx, f| {
            let mut active = tl_owner::active_run(tx, f, run)?;
            let mut cover = table_coverage(u64::from(iterations), &ports)?;
            if let Some(barrier) = &barrier {
                cover = tl_history::barrier_coverage(cover, barrier.save(tx)?);
            }
            let transient = !node.persist.durable();
            let proof = super::seal::register(
                tx,
                f,
                dependencies,
                ports,
                cover,
                tl_history::Computed::plain(node, transient),
            )?;
            if active.selection.is_some() {
                let receipts = if transient { &mut active.temporary } else { &mut active.accepted };
                receipts.update(tx, Map::from([(entry_key(&node.id), proof.execution.clone())]))?;
            }
            active.reused(tx)?;
            Ok(proof)
        })
    }
}

#[cfg(test)]
#[path = "tests/value.rs"]
mod tests;
