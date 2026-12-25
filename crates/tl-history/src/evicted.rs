//! The stored outputs of a commit, the state of one of them, and those that
//! collection withdrew. The `Evicted` tombstone is the authority; its note
//! can be absent, and readers then report the eviction without a time.
use crate::{
    commits::{Commit, entry_key},
    history::History,
};
pub(crate) use crate::{evictions::EvictionNote, proofs::Certificate};
use serde::Serialize;
use tl_core::{Error, Result};
use tl_db::{Relation, Transaction};
use tl_owner::port_key;
pub(crate) use tl_table::{bundle_coverage, delivered_coverage, table_coverage};

/// One stored output of a commit that is no longer available.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Evicted {
    pub node: String,
    pub port: String,
    pub execution: String,
    pub note: Option<EvictionNote>,
}

impl<S> History<'_, S> {
    /// The stored outputs of `commit` that collection withdrew, among its
    /// first `limit` outputs; the flag reports outputs beyond the limit.
    pub fn evicted(self, commit: &str, limit: usize) -> Result<(Vec<Evicted>, bool)> {
        let (outputs, truncated) = self.commit_outputs(commit, limit)?;
        let evicted = self.owner.read(|tx, _| {
            let mut out = Vec::new();
            for o in outputs {
                let Some(execution) = o.execution else { continue };
                let Some(cached) = crate::evicted::cached_root(tx, &execution, &o.port)? else {
                    continue;
                };
                if tx.lookup(Relation::Evicted, &cached.root)?.is_none() {
                    continue;
                }
                let note = tx.get(Relation::Authority, &port_key(&execution, &o.port))?;
                out.push(Evicted { node: o.node, port: o.port, execution, note });
            }
            Ok(out)
        })?;
        Ok((evicted, truncated))
    }
}

pub struct CachedRoot {
    pub root: String,
    pub table: Option<String>,
    pub recovery: bool,
}

pub fn cached_root(tx: &dyn Transaction, execution: &str, port: &str) -> Result<Option<CachedRoot>> {
    let cert: Certificate = tx.get(Relation::Proof, execution)?.ok_or(Error::PlanStale)?;
    if cert.inputs.is_none() && cert.producer.is_none() {
        return Ok(None);
    }
    let proof = &cert.proof;
    if proof.execution != execution || !proof.sealed() {
        return Err(Error::PlanStale);
    }
    let root = proof.ports.get(port).ok_or(Error::PlanStale)?;
    let cover = &proof.coverage;
    let dense = table_coverage(cover.scopes, &proof.ports)?;
    // Delivery and parent ranges are metadata. Actor checkpoints and
    // replacement bases require a separate retention proof.
    let plain = *cover == delivered_coverage(dense.clone(), cover.ready.clone())
        || *cover == bundle_coverage(dense, cover.order.clone(), cover.routes.clone())?;
    let table = (plain
        && proof.ports.iter().all(|(p, t)| p == port || t.content != root.content)
        && !proof.overrides
        && cert.producer.is_none()
        && proof.available.contains(port))
    .then(|| root.content.clone());
    let recovery = crate::evicted::retry_holds(tx, &cert.node, execution, &root.content)?;
    Ok(Some(CachedRoot { root: tl_owner::port_id(execution, port), table, recovery }))
}

/// Failed refs also own inputs and acknowledged progress absent from their
/// visible graph, e.g. after a crash between a receipt and publication.
pub(crate) fn retry_holds(
    tx: &dyn tl_db::Transaction,
    node: &tl_graph::NodeId,
    execution: &str,
    table: &str,
) -> Result<bool> {
    let mut after = String::new();
    loop {
        let keys = tx.page(Relation::Branch, "failed/", &after)?;
        let Some(last) = keys.last() else { return Ok(false) };
        after.clone_from(last);
        for key in keys {
            let reference: tl_owner::Branch = tx.get(Relation::Branch, &key)?.ok_or(Error::PlanStale)?;
            let Some(revision) = reference.commit else { continue };
            let failed = Commit::load(tx, &revision)?;
            let saved = tl_owner::load_run(tx, &key["failed/".len()..])?;
            // Work masks are pinned to one epoch. Preserve them until expiry.
            if !saved.progress.0.is_empty()
                || saved.accepted.get(tx, &entry_key(node))?.as_deref() == Some(execution)
                || failed
                    .header
                    .stats
                    .as_ref()
                    .is_some_and(|s| s.failures.values().flat_map(|a| a.tables()).any(|kept| kept == table))
            {
                return Ok(true);
            }
            let owns = |snapshot: crate::commits::Commit| -> Result<bool> {
                Ok(snapshot.entry(tx, node)?.and_then(|e| e.node.execution).as_deref() == Some(execution))
            };
            if owns(failed)? {
                return Ok(true);
            }
            for id in saved.seed.iter().chain(saved.head.expected.iter()) {
                if owns(Commit::load(tx, id)?)? {
                    return Ok(true);
                }
            }
            if let Some(key) = saved.selection {
                let selection: tl_owner::RunSelection = tl_owner::load_record(tx, &key)?;
                for (target, id) in selection.versions.values() {
                    if &target.node == node && owns(Commit::load(tx, id)?)? {
                        return Ok(true);
                    }
                }
            }
        }
    }
}

impl<S> History<'_, S> {
    /// The stored outputs of one commit: each node port with a table root,
    /// including editable sources, which collection never withdraws. At most
    /// `limit` outputs; the flag reports a larger graph so callers show the cut.
    pub fn commit_outputs(self, id: &str, limit: usize) -> Result<(Vec<crate::evicted::StoredOutput>, bool)> {
        let mut out = Vec::new();
        let mut truncated = false;
        self.each_node(
            id,
            &mut crate::Entries::default(),
            |_| Ok(()),
            |_, entry| {
                let node = &entry.node;
                let imported = node.origin.is_some() || node.version.is_some();
                for (port, table) in &node.tables {
                    let Some(root) = &table.root else { continue };
                    if out.len() == limit {
                        truncated = true;
                        continue;
                    }
                    out.push(crate::evicted::StoredOutput {
                        node: node.lineage_hash.clone(),
                        execution: node.execution.clone(),
                        port: port.clone(),
                        root: root.content.to_string(),
                        rows: root.rows,
                        blocks: root.blocks,
                        source: entry.source,
                        imported,
                    });
                }
                Ok(())
            },
        )?;
        Ok((out, truncated))
    }
}

/// A stored output of one commit (see `Store::commit_outputs`).
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct StoredOutput {
    pub node: String,
    /// The execution key; absent for nodes without one.
    pub execution: Option<String>,
    pub port: String,
    /// The table's logical root; equal roots share every payload object.
    pub root: String,
    pub rows: u64,
    pub blocks: u64,
    /// An editable source: collection never withdraws it.
    pub source: bool,
    /// Read from another store or an earlier version, not produced here.
    pub imported: bool,
}
