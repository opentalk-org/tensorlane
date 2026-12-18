//! Commit headers reference a shared path-copying map. A selected base only
//! touches its own entries, even if a branch has many unrelated outputs.
mod probe;
mod proofs;
use crate::{
    CommitManifest, Head, Store,
    data::table,
    db::{Relation, Transaction, encode},
    owner::{Branch, Fence},
    pages::{self, Tree},
};
use serde::{Deserialize, Serialize};
use tl_catalog::{NodePlanState, ResolvedNode, ResolvedTable, TableRoot};
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid};
use tl_graph::{LineageId, NodeId};
use tl_run::CommitId;
use tl_storage::ObjectStore;
use tl_work::WorkIndex;

#[derive(Default, Serialize, Deserialize)]
struct Commit {
    header: CommitManifest,
    nodes: Tree,
}
#[derive(Default, Serialize, Deserialize)]
struct Entry {
    node: ResolvedNode,
    op: Option<Hash>,
    source: bool,
    delta: Option<Delta>,
}
#[derive(Serialize, Deserialize)]
pub(crate) struct Delta {
    pub before: TableRoot,
    pub selection: WorkIndex,
    pub append: bool,
    pub groups: Vec<(Vec<usize>, WorkIndex)>,
}
fn index(id: &NodeId) -> Hash {
    digest("manifest-slot", [&id.0])
}
fn commit(tx: &dyn Transaction, id: &str) -> Result<Commit> {
    tx.get(Relation::Commit, id)?.ok_or_else(|| Error::VersionGone("missing commit".into()))
}
fn resolve_id(tx: &dyn Transaction, name: &str) -> Result<CommitId> {
    if let Some(b) = tx.get::<Branch>(Relation::Branch, name)?
        && let Some(id) = b.commit
    {
        if id != name && name.len() == 64 && tx.lookup(Relation::Commit, name)?.is_some() {
            return Err(invalid("ambiguous data branch and commit"));
        }
        return Ok(id);
    }
    Ok(commit(tx, name)?.header.id)
}
impl Commit {
    fn entry(&self, tx: &dyn Transaction, id: &NodeId) -> Result<Option<Entry>> {
        self.nodes.get(tx, &index(id))?.map(|h| pages::load(tx, &h)).transpose()
    }
    fn manifest(self, tx: &dyn Transaction, selected: Option<&Set<NodeId>>) -> Result<CommitManifest> {
        let mut manifest = self.header;
        let mut add = |entry: Entry| {
            let id = LineageId(entry.node.lineage_hash.clone());
            if let Some(op) = entry.op {
                manifest.ops.insert(id.clone(), op);
            }
            manifest.nodes.insert(id, entry.node);
        };
        if let Some(nodes) = selected {
            for id in nodes {
                if let Some(h) = self.nodes.get(tx, &index(id))? {
                    add(pages::load(tx, &h)?)
                }
            }
        } else {
            self.nodes.visit(tx, &mut |_, h| {
                add(pages::load(tx, h)?);
                Ok(())
            })?
        }
        Ok(manifest)
    }
    fn persist(&mut self, tx: &dyn Transaction, branch: &str, generation: u64) -> Result<Hash> {
        self.header.branch = branch.into();
        self.header.id.clear();
        let id = digest("commit-v1", [encode(&(&self, generation))?]);
        self.header.id = id.clone();
        tx.put(Relation::Commit, &id, self)?;
        Ok(id)
    }
}

fn advance(tx: &dyn Transaction, head: &Head, commit: Option<CommitId>, time: u64) -> Result<()> {
    let generation = head.generation.checked_add(1).ok_or(Error::PlanStale)?;
    tx.put(Relation::Branch, &head.branch, &Branch { commit, generation, updated_at: time })
}
fn check(tx: &dyn Transaction, f: &Fence, head: &Head) -> Result<()> {
    if head.branch.starts_with("failed/") {
        return Err(invalid("reserved ref"));
    }
    if f.head(tx, &head.branch)? != *head {
        return Err(Error::PlanStale);
    }
    Ok(())
}
fn now() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs()
}
impl<S: ObjectStore> Store<S> {
    /// Materialize an editable input under a checked branch head.
    pub fn put_source(&self, head: &Head, id: &NodeId, root: &TableRoot) -> Result<CommitId> {
        self.commit_source(head, id, root, None)
    }
    pub(crate) fn commit_source(
        &self,
        head: &Head,
        id: &NodeId,
        root: &TableRoot,
        delta: Option<Delta>,
    ) -> Result<CommitId> {
        self.write(|tx, f| {
            check(tx, f, head)?;
            let t = table(tx, &root.content)?;
            if t.root != *root || id.0.is_empty() {
                return Err(invalid("invalid source table"));
            }
            let mut current =
                head.expected.as_deref().map(|id| commit(tx, id)).transpose()?.unwrap_or_default();
            if current.entry(tx, id)?.is_some_and(|e| !e.source) {
                return Err(invalid("cannot edit computed output"));
            }
            let proof = proofs::source(tx, f, id, root)?;
            let node = ResolvedNode {
                lineage_hash: id.0.clone(),
                snapshot_hash: root.content.clone(),
                execution: Some(proof.execution),
                state: NodePlanState::Completed,
                tables: Map::from([(
                    String::new(),
                    ResolvedTable { root: Some(root.clone()), schema: t.schema },
                )]),
                ..Default::default()
            };
            let hash = pages::save(tx, &Entry { source: true, node, delta, op: None })?;
            current.nodes.update(tx, Map::from([(index(id), hash)]))?;
            current.header = CommitManifest {
                parent: head.expected.clone(),
                created_at: now(),
                status: "edit".into(),
                eviction_epoch: f.epoch,
                keep_map: current.header.keep_map,
                // Edits retain the source binding without impersonating its run.
                git: tl_run::GitRun {
                    run_id: String::new(),
                    run_message: String::new(),
                    ..current.header.git
                },
                metrics: current.header.metrics,
                origin_stores: current.header.origin_stores,
                ..Default::default()
            };
            let id = current.persist(tx, &head.branch, head.generation)?;
            advance(tx, head, Some(id.clone()), current.header.created_at)?;
            Ok(id)
        })
    }
    pub(crate) fn source(&self, head: &Head, id: &NodeId) -> Result<TableRoot> {
        self.read(|tx, f| {
            check(tx, f, head)?;
            let c = commit(tx, head.expected.as_ref().ok_or(Error::PlanStale)?)?;
            c.entry(tx, id)?
                .filter(|e| e.source)
                .and_then(|e| e.node.tables.get("")?.root.clone())
                .ok_or_else(|| invalid("missing editable source"))
        })
    }
    pub fn snapshot(&self, reference: &str) -> Result<CommitManifest> {
        self.read(|tx, _| commit(tx, &resolve_id(tx, reference)?)?.manifest(tx, None))
    }
}
mod publication;
mod reads;
mod refs;
pub use reads::ReadSnapshot;

pub(crate) use proofs::cached_root;
pub(crate) use publication::{active, outstanding};
