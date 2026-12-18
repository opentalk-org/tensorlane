//! A branch is resolved once. Keep its immutable index and the reader
//! protection across source binding, lazy execution and result delivery.
use super::{commit, probe};
use crate::{PlanningBase, Store};
use std::sync::Arc;
use tl_catalog::{NodePlanState, ResolvedTable};
use tl_core::{Error, Map, Result, Set};
use tl_graph::NodeId;
use tl_run::StoreId;
use tokio::sync::OwnedRwLockReadGuard;

pub struct ReadSnapshot {
    base: PlanningBase,
    store: StoreId,
    _protection: OwnedRwLockReadGuard<()>,
}

impl ReadSnapshot {
    pub fn base(&self) -> &PlanningBase {
        &self.base
    }
}

impl<S> Store<S> {
    pub fn read_branch(&self, branch: &str) -> Result<ReadSnapshot> {
        let hold = self.readers.clone().try_read_owned().map_err(|_| Error::PlanStale)?;
        self.read(|tx, f| {
            let head = f.head(tx, branch)?;
            let manifest = match head.expected.as_deref() {
                Some(id) => commit(tx, id)?.header,
                None => Default::default(),
            };
            Ok(ReadSnapshot {
                store: f.id.clone(),
                _protection: hold,
                base: PlanningBase {
                    manifest: Arc::new(manifest),
                    authorization: head.authorization,
                    destination: head.expected,
                    generation: head.generation,
                    owner_term: f.term,
                    eviction_epoch: f.epoch,
                    imports: Map::new(),
                    pricing: Default::default(),
                },
            })
        })
    }

    /// Check the same fence as the branch capture. A missing or retired
    /// output must never be readable by guessing its former content root.
    pub fn read_tables(
        &self,
        snapshot: &ReadSnapshot,
        selected: &Set<NodeId>,
    ) -> Result<Map<(NodeId, String), ResolvedTable>> {
        self.read(|tx, f| {
            let base = &snapshot.base;
            if snapshot.store != f.id
                || base.authorization != f.authorization()
                || base.owner_term != f.term
                || base.eviction_epoch != f.epoch
            {
                return Err(Error::PlanStale);
            }
            let mut out = Map::new();
            let Some(id) = &base.destination else { return Ok(out) };
            let current = commit(tx, id)?;
            for node in selected {
                let Some(entry) = current.entry(tx, node)? else { continue };
                if entry.node.origin.is_some() {
                    return Err(Error::PermissionDenied("missing origin read grant".into()));
                }
                if !matches!(entry.node.state, NodePlanState::Cached | NodePlanState::Completed) {
                    continue;
                }
                let proof = probe::proof(tx, f, node, &entry, None)?;
                for (port, table) in entry.node.tables {
                    if proof.available.contains(&port) {
                        out.insert((node.clone(), port), table);
                    }
                }
            }
            Ok(out)
        })
    }
}
