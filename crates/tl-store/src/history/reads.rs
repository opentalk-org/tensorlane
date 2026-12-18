//! A branch is resolved once. Keep its immutable index and the reader
//! protection across source binding, lazy execution and result delivery.
use super::{Commit, commit, proofs};
use crate::{PlanningBase, Store};
use crate::{db::Transaction, owner::Fence};
use std::sync::Arc;
use tl_catalog::{NodePlanState, ResolvedNode, TableRoot};
use tl_core::{Error, Map, Result, Set};
use tl_graph::NodeId;
use tl_run::StoreId;
use tokio::sync::OwnedRwLockReadGuard;

#[path = "trace.rs"]
mod trace;
pub use trace::RowLink;

/// One available port with its authenticated physical layout at read time.
pub struct ReadTable {
    pub schema: tl_graph::Schema,
    pub root: TableRoot,
    pub operation: tl_core::Hash,
    /// Number of rows in inline blocks, keyed by logical column ordinal.
    pub inline_rows: Map<usize, u64>,
}

pub struct ReadSnapshot {
    base: PlanningBase,
    store: StoreId,
    _protection: OwnedRwLockReadGuard<()>,
}

impl ReadSnapshot {
    pub fn base(&self) -> &PlanningBase {
        &self.base
    }

    fn check(&self, f: &Fence) -> Result<()> {
        let base = &self.base;
        if self.store != f.id
            || base.authorization != f.authorization()
            || base.owner_term != f.term
            || base.eviction_epoch != f.epoch
        {
            return Err(Error::PlanStale);
        }
        Ok(())
    }
}

impl<S> Store<S> {
    pub fn read_branch(&self, branch: &str) -> Result<ReadSnapshot> {
        self.read_at(branch, None, true)
    }

    pub fn read_at(&self, branch: &str, revision: Option<&str>, live: bool) -> Result<ReadSnapshot> {
        let hold = self.readers.clone().try_read_owned().map_err(|_| Error::PlanStale)?;
        self.read(|tx, f| {
            let head = f.head(tx, branch)?;
            if live && revision.is_some() && revision != head.expected.as_deref() {
                return Err(Error::PlanStale);
            }
            let destination = revision.map(String::from).or(head.expected);
            let manifest = match destination.as_deref() {
                Some(id) => {
                    let header = commit(tx, id)?.header;
                    if id != header.id
                        || (revision.is_some() && !matches!(header.status.as_str(), "complete" | "edit"))
                    {
                        return Err(Error::PlanStale);
                    }
                    header
                }
                None => Default::default(),
            };
            Ok(ReadSnapshot {
                store: f.id.clone(),
                _protection: hold,
                base: PlanningBase {
                    manifest: Arc::new(manifest),
                    authorization: head.authorization,
                    destination,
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
    ) -> Result<Map<(NodeId, String), ReadTable>> {
        self.read(|tx, f| {
            snapshot.check(f)?;
            let mut out = Map::new();
            let Some(id) = &snapshot.base.destination else { return Ok(out) };
            let current = commit(tx, id)?;
            let mut verified = verified(tx, f, &current, selected.iter())?;
            for node in selected {
                let Some((entry, cert)) = verified.remove(node) else { continue };
                for (port, table) in entry.tables {
                    if cert.proof.available.contains(&port) {
                        let root = table.root.ok_or(Error::PlanStale)?;
                        let schema = table.schema;
                        let inline_rows = if tl_work::PortReceipt::needs_blob_root(&schema, root.rows) {
                            let layout = crate::data::table(tx, &root.content)?;
                            if layout.root != root {
                                return Err(Error::PlanStale);
                            }
                            layout.inline_rows
                        } else {
                            Map::new()
                        };
                        out.insert(
                            (node.clone(), port),
                            ReadTable {
                                root,
                                schema,
                                inline_rows,
                                operation: entry.canonical_op_hash.clone(),
                            },
                        );
                    }
                }
            }
            Ok(out)
        })
    }
}

/// An edit or selective publication may leave old entries in the immutable
/// index. Prove only the requested closure, once per node. A missing physical
/// intermediate does not invalidate a stored descendant's logical proof.
pub(super) fn verified<'a>(
    tx: &dyn Transaction,
    f: &Fence,
    current: &Commit,
    selected: impl Iterator<Item = &'a NodeId>,
) -> Result<Map<NodeId, (ResolvedNode, proofs::Certificate)>> {
    let mut pending = selected.cloned().collect::<Set<_>>();
    let mut nodes = Map::new();
    while let Some(id) = pending.pop_first() {
        let Some(entry) = current.entry(tx, &id)? else { continue };
        let node = entry.node;
        if node.origin.is_some() {
            return Err(Error::PermissionDenied("missing origin read grant".into()));
        }
        if node.lineage_hash != id.0
            || !matches!(node.state, NodePlanState::Cached | NodePlanState::Completed)
        {
            return Err(Error::PlanStale);
        }
        let cert = proofs::read(tx, f, &id, &node)?;
        for parent in cert.dependencies() {
            if !nodes.contains_key(parent) {
                pending.insert(parent.clone());
            }
        }
        nodes.insert(id, (node, cert));
    }
    for (_, cert) in nodes.values() {
        cert.verify(|id| nodes.get(id).map(|(n, _)| n))?;
    }
    Ok(nodes)
}

/// Read-only access for one SQL assignment. Matching a content address outside
/// the selected ports is insufficient authority to read a table.
pub struct QueryAccess<S> {
    store: Store<S>,
    _snapshot: Arc<ReadSnapshot>,
    tables: Map<(NodeId, String), ReadTable>,
    roots: Set<tl_core::Hash>,
    inspection: Option<crate::data::InspectionBudget>,
}

impl<S> QueryAccess<S> {
    /// Only the SQL assignment is affected. Runtime readers are unchanged.
    pub fn bound_reads(&mut self, blocks: Option<std::ops::Range<u64>>) {
        self.inspection = Some(crate::data::InspectionBudget::new(blocks));
    }
    pub fn tables(&self) -> &Map<(NodeId, String), ReadTable> {
        &self.tables
    }
}

impl<S> crate::Scoped for QueryAccess<S> {
    fn store(&self) -> &StoreId {
        self.store.store()
    }
}

impl<S: tl_storage::ObjectStore + Clone + 'static> crate::ArtifactReader for QueryAccess<S> {
    type Stream = futures::stream::BoxStream<'static, Result<arrow_array::RecordBatch>>;
    fn scan(&self, request: tl_work::Scan<'_>) -> Self::Stream {
        if !self.roots.contains(request.root) {
            return Box::pin(futures::stream::once(async {
                Err(Error::PermissionDenied("input outside query assignment".into()))
            }));
        }
        // The store checks the typed projection and revocation fence on read.
        if let Some(budget) = &self.inspection {
            return self.store.inspect_scan(request, budget.clone());
        }
        self.store.scan(request)
    }
}

impl<S> Store<S> {
    pub fn query_access(
        self,
        snapshot: Arc<ReadSnapshot>,
        selected: &Set<(NodeId, String)>,
    ) -> Result<QueryAccess<S>> {
        let nodes = selected.iter().map(|(node, _)| node.clone()).collect();
        if !Arc::ptr_eq(&self.readers, OwnedRwLockReadGuard::rwlock(&snapshot._protection)) {
            return Err(Error::PlanStale);
        }
        let mut tables = if selected.is_empty() {
            self.check_grants()?;
            Map::new()
        } else {
            self.read_tables(&snapshot, &nodes)?
        };
        tables.retain(|key, _| selected.contains(key));
        let roots = tables.values().map(|table| table.root.content.clone()).collect();
        Ok(QueryAccess { store: self, _snapshot: snapshot, tables, roots, inspection: None })
    }
}
