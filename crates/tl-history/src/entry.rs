use crate::{
    commits::{Commit, Entry},
    history::History,
    reads::verified_nodes,
};
use tl_catalog::Pinned;
use tl_core::{Error, Hash, Map, Result, Set, invalid};
use tl_db::{Relation, Transaction, encode};
use tl_graph::TargetPort;
use tl_owner::{Fence, Frontier};
use tl_run::GcPolicy;

/// Stored bytes of the entries that a walk over many commits keeps. A commit
/// repeats every entry of the one before it that its run did not change.
const ENTRY_BYTES: usize = 32 << 20;

/// Immutable entries by content, for repeated `History::each_node`.
#[derive(Default)]
pub struct Entries {
    found: Map<Hash, Entry>,
    bytes: usize,
}

impl Entries {
    fn get<S>(&mut self, owner: &tl_owner::Owner<S>, key: &str) -> Result<&Entry> {
        if !self.found.contains_key(key) {
            let entry = owner.read(|tx, _| Entry::load(tx, key))?;
            let size = encode(&entry)?.len();
            if self.bytes + size > ENTRY_BYTES {
                *self = Self::default();
            }
            self.bytes += size;
            self.found.insert(key.into(), entry);
        }
        Ok(&self.found[key])
    }
}

impl Entry {
    /// Preserve the producer of a reused execution. A fresh completion
    /// takes the new run even when the value hashes are unchanged.
    pub fn producer(
        tx: &dyn Transaction,
        node: &tl_catalog::ResolvedNode,
        run: &str,
        metrics: Option<&tl_work::TelemetrySnapshot>,
        destination: Option<&Self>,
        seed: Option<&Self>,
    ) -> Result<(Option<String>, Option<Hash>)> {
        if let Some(version) = &node.version {
            return Ok(Commit::load(tx, &version.commit)?
                .entry(tx, &version.source.node)?
                .map(|e| (e.job, e.call))
                .unwrap_or_default());
        }
        if node.state == tl_catalog::NodePlanState::Completed {
            let id = metrics
                .and_then(|m| m.call.as_ref())
                .filter(|c| c.whole && !node.overrides)
                .map(|c| c.id.clone());
            return Ok((Some(run.into()), id));
        }
        Ok(seed
            .into_iter()
            .chain(destination)
            .find(|e| e.node.execution.is_some() && e.node.execution == node.execution)
            .map(|e| (e.job.clone(), e.call.clone()))
            .unwrap_or_default())
    }

    /// Revalidate the locally retained copy or historical projection before
    /// serving its proof as an input to a consumer's receipt.
    pub fn bind_inputs(
        &mut self,
        tx: &dyn Transaction,
        f: &tl_owner::Fence,
        id: &tl_graph::NodeId,
        versions: &mut Map<u64, (tl_graph::TargetPort, tl_run::CommitId)>,
        limits: &Map<u64, Set<usize>>,
    ) -> Result<()> {
        let node = &mut self.node;
        if let Some(version) = &node.version {
            if self.source || self.op.as_ref().is_some_and(|op| *op != node.canonical_op_hash) {
                return Err(Error::PlanStale);
            }
            node.execution = Some(crate::proofs::project(tx, f, id, node, version)?);
            for site in &version.sites {
                if let Some(fields) = limits.get(site) {
                    let width = node.tables.get("").ok_or(Error::PlanStale)?.schema.len();
                    if fields.last().is_some_and(|i| *i >= width) {
                        return Err(Error::PlanStale);
                    }
                }
                let pin = (version.source.clone(), version.commit.clone());
                if versions.insert(*site, pin).is_some() {
                    return Err(Error::PlanStale);
                }
            }
        }
        crate::reads::offline::dependencies::seal(tx, f, id, node)?;
        Ok(())
    }

    pub fn save(mut self, tx: &dyn Transaction) -> Result<Hash> {
        let mut bytes = encode(&self)?;
        // Shed disposable indexes progressively instead of wiping all observers at once.
        if bytes.len() > tl_owner::MAX_RECORD {
            if let Some(delta) = &mut self.delta {
                delta.projected_groups.clear();
                bytes = encode(&self)?;
            }
            if bytes.len() > tl_owner::MAX_RECORD
                && let Some(delta) = &mut self.delta
            {
                delta.columns.clear();
                bytes = encode(&self)?;
            }
            while bytes.len() > tl_owner::MAX_RECORD && !self.observers.is_empty() {
                let mut excess = bytes.len() - tl_owner::MAX_RECORD;
                let mut victims: Vec<_> =
                    self.observers.iter().map(|(id, obs)| (obs.estimated_size(), id.clone())).collect();
                victims.sort_unstable_by_key(|a| std::cmp::Reverse(a.0));
                let mut dropped = false;
                for (size, id) in victims {
                    self.observers.remove(&id);
                    dropped = true;
                    if size >= excess {
                        break;
                    }
                    excess -= size;
                }
                if !dropped {
                    break;
                }
                bytes = encode(&self)?;
            }
        }
        let (key, inserted) = tl_owner::insert_record(tx, &bytes)?;
        if inserted {
            let mut refs = Vec::new();
            for (port, table) in &self.node.tables {
                if let Some(root) = &table.root {
                    refs.push(root.content.clone());
                    if let Some(execution) = &self.node.execution {
                        refs.push(tl_owner::port_id(execution, port));
                    }
                }
            }
            let children = refs.iter().map(String::as_str).collect::<Vec<_>>();
            tl_owner::link_history(tx, &key, &children)?;
        }
        Ok(key)
    }

    pub fn load(tx: &dyn Transaction, key: &str) -> Result<Self> {
        tl_owner::load_record(tx, key)
    }
}

/// Read the producer bundle at one immutable commit. Publication and the
/// planning probe must check the same authority and completion evidence.
pub fn pinned_version(
    tx: &dyn Transaction,
    f: &Fence,
    target: &TargetPort,
    revision: &str,
) -> Result<Pinned> {
    let c = Commit::load(tx, revision)?;
    if c.header.id != revision || !matches!(c.header.status.as_str(), "complete" | "edit") {
        return Err(invalid("expected a successful historical snapshot"));
    }
    let (node, certificate) = verified_nodes(tx, f, &c, std::iter::once(&target.node))?
        .remove(&target.node)
        .ok_or_else(|| Error::VersionGone(revision.into()))?;
    let proof = certificate.proof;
    let schemas = node.tables.into_iter().map(|(p, t)| (p, t.schema)).collect();
    Ok(Pinned { commit: c.header.id, proof, schemas })
}

pub fn table_live(tx: &dyn Transaction, content: &str) -> Result<bool> {
    Ok(!tl_owner::is_lost(tx, content)? && tx.lookup(tl_db::Relation::Table, content)?.is_some())
}

pub fn gc_policy(tx: &dyn tl_db::Transaction) -> Result<GcPolicy> {
    Ok(tx.get(Relation::Authority, "gc-policy")?.unwrap_or_default())
}

impl<S> History<'_, S> {
    /// The published header of one commit, without its nodes.
    pub fn header(self, id: &str) -> Result<tl_owner::CommitManifest> {
        self.owner.read(|tx, _| Ok(Commit::load(tx, id)?.header))
    }

    /// Visit every node entry of one commit, paged, rechecking `check`
    /// before each page. Collection and storage accounting share this walk.
    pub fn each_node(
        self,
        id: &str,
        read: &mut Entries,
        check: impl Fn(&dyn tl_db::Transaction) -> Result<()>,
        mut visit: impl FnMut(&tl_owner::CommitManifest, &Entry) -> Result<()>,
    ) -> Result<()> {
        let current = self.owner.read(|tx, _| Commit::load(tx, id))?;
        let mut frontier = Frontier::new(current.nodes);
        loop {
            let rows = self.owner.read(|tx, _| {
                check(tx)?;
                frontier.values(tx, 32)
            })?;
            if rows.is_empty() {
                return Ok(());
            }
            for row in rows {
                visit(&current.header, read.get(self.owner, &row)?)?;
            }
        }
    }
}
