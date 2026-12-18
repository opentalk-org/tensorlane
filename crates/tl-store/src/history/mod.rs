//! Commit headers reference a shared path-copying map. A selected base only
//! touches its own entries, even if a branch has many unrelated outputs.
mod entry;
pub(crate) mod groups;
mod pending;
mod probe;
mod proofs;
use crate::{
    CommitManifest, Head, Store,
    data::table,
    db::{Relation, Transaction, encode},
    owner::{Branch, Fence},
    pages::Tree,
};
use serde::{Deserialize, Serialize};
use tl_catalog::{GroupProjection, NodePlanState, ResolvedNode, ResolvedTable, TableRoot};
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid};
use tl_graph::{LineageId, NodeId};
use tl_run::CommitId;
use tl_storage::ObjectStore;
use tl_work::WorkIndex;

pub(crate) fn actor_checkpoint(
    tx: &dyn Transaction,
    fence: &Fence,
    id: &NodeId,
    execution: &str,
) -> Result<crate::actor::Checkpoint> {
    let proof = proofs::by_execution(tx, fence, id, execution)?.proof;
    if !proof.available.contains("") {
        return Err(Error::PlanStale);
    }
    crate::pages::load(tx, &proof.coverage.order)
}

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
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    retained: bool,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    observers: Map<NodeId, pending::Observer>,
}
#[derive(Serialize, Deserialize)]
pub(crate) struct Delta {
    pub before: TableRoot,
    pub selection: WorkIndex,
    pub append: bool,
    /// A growing upsert changes old cells and appends complete new blocks.
    /// Combine these positions per observer before persisting the entry.
    #[serde(skip)]
    pub tail: Option<(Set<usize>, WorkIndex)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<(Vec<usize>, WorkIndex)>,
    pub groups: Vec<(Vec<usize>, WorkIndex)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub projected_groups: Vec<(GroupProjection, WorkIndex)>,
    /// Short-lived inputs to pending observers during this edit only.
    #[serde(skip)]
    pub patch: Option<groups::Patch>,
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
        self.nodes.get(tx, &index(id))?.map(|h| Entry::load(tx, &h)).transpose()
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
                    add(Entry::load(tx, &h)?)
                }
            }
        } else {
            self.nodes.visit(tx, &mut |_, h| {
                add(Entry::load(tx, h)?);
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
pub(crate) fn check(tx: &dyn Transaction, f: &Fence, head: &Head) -> Result<()> {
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
        self.commit_source(head, id, root, None, None)
    }
    pub(crate) fn commit_source(
        &self,
        head: &Head,
        id: &NodeId,
        root: &TableRoot,
        delta: Option<Delta>,
        source: Option<tl_run::GitRun>,
    ) -> Result<CommitId> {
        self.write(|tx, f| {
            check(tx, f, head)?;
            let t = table(tx, &root.content)?;
            if t.root != *root || id.0.is_empty() {
                return Err(invalid("invalid source table"));
            }
            let mut current =
                head.expected.as_deref().map(|id| commit(tx, id)).transpose()?.unwrap_or_default();
            let previous = current.entry(tx, id)?;
            if previous.as_ref().is_some_and(|e| !e.source) {
                return Err(invalid("cannot edit computed output"));
            }
            let mut observers = Map::new();
            let mut delta = delta;
            let mut retained = false;
            if let Some(old) = previous {
                observers = old.observers;
                if old.node.snapshot_hash == root.content {
                    // A no-op is not a new edit. The earlier mask can
                    // still be needed by a consumer that has not run yet.
                    delta = old.delta;
                    retained = delta.is_some();
                } else {
                    pending::advance(tx, &mut observers, delta.as_ref(), root)?;
                }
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
            let hash = Entry { source: true, node, delta, retained, op: None, observers }.save(tx)?;
            current.nodes.update_history(tx, Map::from([(index(id), hash)]))?;
            // Historical slots are indexed by occurrence in one archived
            // program. Never relabel another program's historical bindings.
            if let Some(source) = source {
                if source.git_sha != current.header.git.git_sha {
                    current.header.versions.clear();
                    current.header.version_limits.clear();
                }
                current.header.git = source;
            }
            current.header = CommitManifest {
                parent: head.expected.clone(),
                created_at: now(),
                status: "edit".into(),
                eviction_epoch: f.epoch,
                keep_map: current.header.keep_map,
                versions: current.header.versions,
                version_limits: current.header.version_limits,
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
    pub(crate) fn source(&self, head: &Head, id: &NodeId) -> Result<Option<TableRoot>> {
        self.read(|tx, f| {
            check(tx, f, head)?;
            let Some(parent) = &head.expected else { return Ok(None) };
            let Some(entry) = commit(tx, parent)?.entry(tx, id)? else { return Ok(None) };
            if !entry.source {
                return Err(invalid("cannot edit computed output"));
            }
            entry.node.tables.get("").and_then(|t| t.root.clone()).map(Some).ok_or(Error::PlanStale)
        })
    }
    pub fn snapshot(&self, reference: &str) -> Result<CommitManifest> {
        self.read(|tx, _| commit(tx, &resolve_id(tx, reference)?)?.manifest(tx, None))
    }
}
mod observation;
pub use observation::BuildGrant;
mod publication;
mod reads;
mod recovery;
mod refs;
mod retry;
pub use refs::RefCursor;
mod seal;
pub use reads::{QueryAccess, ReadSnapshot, ReadTable, RowLink};
pub use seal::JobResult;

pub(crate) use proofs::{bundle_coverage, cached_root, coverage, refresh_base};
pub(crate) use publication::{Run, active};

#[cfg(test)]
#[path = "../tests/entries.rs"]
mod entries;
