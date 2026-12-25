//! A branch is resolved once. Keep its immutable index and the reader
//! protection across source binding, lazy execution and result delivery.
pub(crate) use crate::{commits::Commit, proofs};
use crate::{history::History, proofs::Certificate, reads::offline::dependencies::authorize_origin};
use std::sync::Arc;
use tl_catalog::{NodePlanState, ResolvedNode, TableRoot};
use tl_core::{Error, Map, Result, Set};
pub(crate) use tl_db::Transaction;
use tl_graph::NodeId;
pub(crate) use tl_owner::{Fence, PlanningBase};
use tl_run::StoreId;
use tokio::sync::OwnedRwLockReadGuard;

pub(crate) mod media;
pub(super) mod offline;
pub(crate) mod query;
mod system_cursor;
pub(crate) mod window;

/// One available port with its authenticated physical layout at read time.
pub struct ReadTable {
    pub schema: tl_graph::Schema,
    pub root: TableRoot,
    pub operation: tl_core::Hash,
    /// Number of rows in inline blocks, keyed by logical column ordinal.
    pub inline_rows: Map<usize, u64>,
}

type ReadTables = (Map<(NodeId, String), ReadTable>, Map<(NodeId, String), window::Unavailable>);

impl ReadTable {
    /// Resolve visible aliases on a protected read, including extensions.
    pub fn binding(
        &self,
        table: tl_graph::PortRef,
        available: &Map<(NodeId, String), Self>,
    ) -> Result<tl_work::ReadBinding> {
        let base = self;
        let root = &base.root;
        let row = (table.row.node, table.row.port.unwrap_or_default());
        let width = base.schema.len();
        if table.row.column.is_some() || table.columns.len() != table.schema.len() {
            return Err(Error::PlanStale);
        }
        let direct = table.schema == base.schema
            && table.schema.iter().enumerate().all(|(i, f)| {
                table.columns.get(&f.name).is_some_and(|c| {
                    c.node == row.0 && c.port.as_deref().unwrap_or("") == row.1 && c.column == Some(i)
                })
            });
        let system = || tl_graph::ROW_COLUMNS.map(|(name, ty)| tl_graph::Field::new(name, ty));
        let mut fields = table.schema;
        let mut view = tl_work::ReadBinding {
            root: root.content.clone(),
            rows: root.rows,
            fields: Vec::new(),
            inline: Map::new(),
            sources: Vec::new(),
            columns: Vec::new(),
        };
        if direct {
            fields.extend(system());
            view.inline.clone_from(&base.inline_rows);
        } else {
            // The row producer supplies identity and cardinality. A view can
            // omit, reorder or rename its fields, including across aligned ports.
            let mut inline = Map::new();
            let mut schema = base.schema.clone();
            schema.extend(system());
            let mut sources = vec![(root.content.clone(), schema)];
            let mut slots = Map::from([(row, 0usize)]);
            let mut columns = Vec::with_capacity(fields.len() + tl_graph::ROW_COLUMNS.len());
            for (i, field) in fields.iter().enumerate() {
                let input = table.columns.get(&field.name).ok_or(Error::PlanStale)?;
                let ordinal = input.column.ok_or(Error::PlanStale)?;
                let key = (input.node.clone(), input.port.clone().unwrap_or_default());
                let Some(producer) = available.get(&key) else {
                    // Preserve the name for type checking. Reading it must
                    // fail, while unrelated projections can remain usable.
                    columns.push(None);
                    continue;
                };
                // The rows changed since this column was computed last, for
                // example when only a reader of a sibling column ran.
                if producer.root.domain != root.domain {
                    columns.push(None);
                    continue;
                }
                let stored = producer.schema.get(ordinal).ok_or(Error::PlanStale)?;
                if producer.root.rows != root.rows
                    || producer.root.blocks != root.blocks
                    || stored.ty != field.ty
                    || stored.key != field.key
                {
                    return Err(Error::PlanStale);
                }
                if let Some(count) = producer.inline_rows.get(&ordinal) {
                    inline.insert(i, *count);
                }
                let index = *slots.entry(key).or_insert_with(|| {
                    sources.push((producer.root.content.clone(), producer.schema.clone()));
                    sources.len() - 1
                });
                columns.push(Some((index, ordinal)));
            }
            columns.extend((0..tl_graph::ROW_COLUMNS.len()).map(|i| Some((0, width + i))));
            fields.extend(system());
            view.inline = inline;
            view.sources = sources;
            view.columns = columns;
        }
        view.fields = fields;
        Ok(view)
    }
}

pub struct ReadSnapshot {
    pub(crate) base: PlanningBase,
    pub(crate) revision: u64,
    store: StoreId,
    _protection: OwnedRwLockReadGuard<()>,
}

impl ReadSnapshot {
    pub fn base(&self) -> &PlanningBase {
        &self.base
    }

    pub fn check(&self, f: &Fence) -> Result<()> {
        let base = &self.base;
        if self.store != *f.id()
            || base.authorization != f.authorization()
            || base.owner_term != f.term()
            || base.eviction_epoch != f.epoch()
        {
            return Err(Error::PlanStale);
        }
        Ok(())
    }
}

impl<S> History<'_, S> {
    pub fn read_branch(self, branch: &str) -> Result<ReadSnapshot> {
        self.read_at(branch, None, true)
    }

    /// Resolve a local branch or immutable commit inside the protected read.
    pub fn read_version(self, name: &str) -> Result<ReadSnapshot> {
        self.read_snapshot(|tx, f| Ok((f.head(tx, name)?, Some(Commit::resolve(tx, name)?))))
    }

    pub fn read_at(self, branch: &str, revision: Option<&str>, live: bool) -> Result<ReadSnapshot> {
        self.read_snapshot(|tx, f| {
            let head = f.head(tx, branch)?;
            if live && revision.is_some() && revision != head.expected.as_deref() {
                return Err(Error::PlanStale);
            }
            Ok((head, revision.map(String::from)))
        })
    }

    /// The admitted run fixes the immutable starting commit. A later branch
    /// head or a worker-supplied snapshot cannot redirect this read.
    pub fn read_seed(self, run: &str) -> Result<ReadSnapshot> {
        self.read_snapshot(|tx, f| {
            let active = tl_owner::active_run(tx, f, run)?;
            Ok((active.head, Some(active.seed.ok_or(Error::PlanStale)?)))
        })
    }

    fn read_snapshot(
        self,
        resolve: impl FnOnce(&dyn Transaction, &Fence) -> Result<(tl_owner::Head, Option<String>)>,
    ) -> Result<ReadSnapshot> {
        let hold = self.owner.reading()?;
        self.owner.read(|tx, f| {
            let (head, revision) = resolve(tx, f)?;
            let historical = revision.is_some();
            let destination = revision.or(head.expected);
            let manifest = match destination.as_deref() {
                Some(id) => {
                    let header = Commit::load(tx, id)?.header;
                    if id != header.id
                        || (historical && !matches!(header.status.as_str(), "complete" | "edit"))
                    {
                        return Err(Error::PlanStale);
                    }
                    header
                }
                None => Default::default(),
            };
            Ok(ReadSnapshot {
                revision: tx.revision(),
                store: f.id().clone(),
                _protection: hold,
                base: PlanningBase {
                    local_origins: manifest.origin_stores.clone(),
                    manifest: Arc::new(manifest),
                    authorization: head.authorization,
                    destination,
                    generation: head.generation,
                    owner_term: f.term(),
                    eviction_epoch: f.epoch(),
                    downloads: Default::default(),
                    imports: Map::new(),
                    pricing: Default::default(),
                },
            })
        })
    }

    /// Check the same fence as the branch capture. A missing or retired
    /// output must never be readable by guessing its former content root.
    pub fn read_tables(
        self,
        snapshot: &ReadSnapshot,
        selected: &Set<NodeId>,
    ) -> Result<Map<(NodeId, String), ReadTable>> {
        let (tables, missing) = self.read_tables_inner(snapshot, selected)?;
        if missing.values().any(|why| matches!(why, window::Unavailable::Stale)) {
            return Err(Error::PlanStale);
        }
        Ok(tables)
    }

    /// The selected tables that have a current result.
    pub fn current_tables(
        self,
        snapshot: &ReadSnapshot,
        selected: &Set<NodeId>,
    ) -> Result<Map<(NodeId, String), ReadTable>> {
        Ok(self.read_tables_inner(snapshot, selected)?.0)
    }

    fn read_tables_inner(self, snapshot: &ReadSnapshot, selected: &Set<NodeId>) -> Result<ReadTables> {
        self.owner.read(|tx, f| {
            snapshot.check(f)?;
            let (mut out, mut unmaterialized) = (Map::new(), Map::new());
            let Some(id) = &snapshot.base.destination else { return Ok((out, unmaterialized)) };
            let current = Commit::load(tx, id)?;
            let mut verified = match verified_nodes(tx, f, &current, selected.iter()) {
                // A run of some tables leaves the others with results of
                // older inputs. Those are missing, their siblings are not.
                Err(Error::PlanStale) => {
                    let mut each = Map::new();
                    for id in selected {
                        match verified_nodes(tx, f, &current, std::iter::once(id)) {
                            Ok(mut found) => each.extend(found.remove_entry(id)),
                            Err(Error::PlanStale) => {
                                let Some(entry) = current.entry(tx, id)? else { continue };
                                for port in entry.node.tables.into_keys() {
                                    unmaterialized.insert((id.clone(), port), window::Unavailable::Stale);
                                }
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    each
                }
                found => found?,
            };
            for node in selected {
                let Some((entry, cert)) = verified.remove(node) else { continue };
                for (port, table) in entry.tables {
                    if cert.proof.available.contains(&port) {
                        let root = table.root.ok_or(Error::PlanStale)?;
                        let schema = table.schema;
                        let inline_rows = if tl_work::PortReceipt::needs_blob_root(&schema, root.rows) {
                            let layout = tl_table::Table::open(tx, &root.content)?;
                            if layout.root != root {
                                return Err(Error::PlanStale);
                            }
                            layout.inline_rows
                        } else {
                            Map::new()
                        };
                        let operation = entry.canonical_op_hash.clone();
                        out.insert((node.clone(), port), ReadTable { root, schema, inline_rows, operation });
                    } else if cert.transient {
                        unmaterialized.insert((node.clone(), port), window::Unavailable::Transient);
                    } else if let Some(note) =
                        crate::evictions::eviction(tx, entry.execution.as_deref(), &port)?
                    {
                        unmaterialized.insert((node.clone(), port), window::Unavailable::Evicted(note));
                    }
                }
            }
            Ok((out, unmaterialized))
        })
    }
}

/// An edit or selective publication may leave old entries in the immutable
/// index. Prove only the requested closure, once per node. A missing physical
/// intermediate does not invalidate a stored descendant's logical proof.
pub fn verified_nodes<'a>(
    tx: &dyn Transaction,
    f: &Fence,
    current: &Commit,
    selected: impl Iterator<Item = &'a NodeId>,
) -> Result<Map<NodeId, (ResolvedNode, proofs::Certificate)>> {
    let mut pending = selected.cloned().collect::<Set<_>>();
    let mut nodes = Map::new();
    while let Some(id) = pending.pop_first() {
        let Some(entry) = current.entry(tx, &id)? else { continue };
        if entry.imported
            && tx.lookup(tl_db::Relation::Authority, &format!("import/{}", current.header.id))?.is_none()
        {
            return Err(Error::PlanStale);
        }
        let node = entry.node;
        authorize_origin(tx, &node)?;
        if node.lineage_hash != id.0
            || !matches!(node.state, NodePlanState::Cached | NodePlanState::Completed)
        {
            return Err(Error::PlanStale);
        }
        let cert = Certificate::load(tx, f, &id, &node)?;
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
