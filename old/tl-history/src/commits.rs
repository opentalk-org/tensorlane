//! Commit headers reference a shared path-copying map. A selected base only
//! touches its own entries, even if a branch has many unrelated outputs.
use crate::{history::History, pending, proofs::seal_source};
use serde::{Deserialize, Serialize};
use tl_catalog::{NodePlanState, ResolvedNode, ResolvedTable, TableRoot};
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid};
use tl_db::{Relation, Transaction, encode};
use tl_graph::{LineageId, NodeId, Schema};
use tl_owner::{Branch, CommitManifest, Fence, Head, Tree, check_head, unix_now};
use tl_run::{Answer, CommitId, Once};
use tl_storage::ObjectStore;
use tl_table::{GroupDelta, Table};

#[derive(Default, Serialize, Deserialize)]
pub struct Commit {
    pub header: CommitManifest,
    pub nodes: Tree,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) logs: Option<Hash>,
}
#[derive(Default, Serialize, Deserialize)]
pub struct Entry {
    // A verified copy is readable at its exact import commit. A later source
    // edit cannot inherit it as a valid projection of the new inputs.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub imported: bool,
    pub node: ResolvedNode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<tl_run::RunId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call: Option<Hash>,
    pub op: Option<Hash>,
    pub source: bool,
    pub delta: Option<GroupDelta>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retained: bool,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub observers: Map<NodeId, pending::ChangeObserver>,
}
pub fn entry_key(id: &NodeId) -> Hash {
    digest("manifest-slot", [&id.0])
}

impl Commit {
    pub(crate) fn published(tx: &dyn Transaction, id: &str) -> Result<Option<Commit>> {
        let Some(c) = tx.get::<Commit>(Relation::Commit, id)? else { return Ok(None) };
        // Authenticate before exposing history, archived Git or selected entries.
        // Individual imported roots also require their immutable port grant.
        for (store, snapshot) in &c.header.origin_stores {
            let key = format!("offline/full/{store}/{snapshot}");
            if tx.lookup(Relation::Authority, &key)?.is_none() {
                return Err(Error::PermissionDenied("origin grants required for this snapshot".into()));
            }
        }
        Ok(Some(c))
    }

    pub fn resolve(tx: &dyn Transaction, name: &str) -> Result<CommitId> {
        if let Some(b) = tx.get::<Branch>(Relation::Branch, name)?
            && let Some(id) = b.commit
        {
            if id != name && name.len() == 64 && tx.lookup(Relation::Commit, name)?.is_some() {
                return Err(invalid("ambiguous data branch and commit"));
            }
            return Ok(id);
        }
        // Name the requested reference: a historical read such as `t@"v1"`
        // against a store without that branch must say which ref is missing.
        let missing = || Error::VersionGone(format!("no published branch or commit {name}"));
        Ok(Commit::published(tx, name)?.ok_or_else(missing)?.header.id)
    }

    pub fn load(tx: &dyn Transaction, id: &str) -> Result<Commit> {
        Commit::published(tx, id)?.ok_or_else(|| Error::VersionGone("missing commit".into()))
    }

    pub fn entry(&self, tx: &dyn Transaction, id: &NodeId) -> Result<Option<Entry>> {
        self.nodes.get(tx, &entry_key(id))?.map(|h| Entry::load(tx, &h)).transpose()
    }
    pub fn manifest(self, tx: &dyn Transaction, selected: Option<&Set<NodeId>>) -> Result<CommitManifest> {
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
                if let Some(h) = self.nodes.get(tx, &entry_key(id))? {
                    add(Entry::load(tx, &h)?)
                }
            }
            for id in manifest.metrics.keys() {
                if !manifest.ops.contains_key(id)
                    && !manifest.nodes.contains_key(id)
                    && let Some(h) = self.nodes.get(tx, &entry_key(id))?
                {
                    let entry = Entry::load(tx, &h)?;
                    let op = entry.op.unwrap_or(entry.node.canonical_op_hash);
                    if !op.is_empty() {
                        manifest.ops.insert(id.clone(), op);
                    }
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
    pub fn persist(&mut self, tx: &dyn Transaction, branch: &str, generation: u64) -> Result<Hash> {
        // Keep logs out of the public manifest, planning and pricing inputs.
        let logs = self
            .header
            .metrics
            .iter_mut()
            .filter(|(_, m)| !m.logs.is_empty())
            .map(|(op, m)| (op, std::mem::take(&mut m.logs)))
            .collect::<Map<_, _>>();
        self.logs = if logs.is_empty() { None } else { Some(tl_owner::save_record(tx, &encode(&logs)?)?) };
        // An unsuccessful placement can supply logs without contributing
        // a completed call to the operation totals.
        if let Some(stats) = &mut self.header.stats {
            stats.call_history.flush(tx)?;
            self.header.metrics.retain(|id, m| !stats.failures.contains_key(id) || !m.placements.is_empty());
        }
        let id = self.identify(branch, generation)?;
        tx.put(Relation::Commit, &id, self)?;
        Ok(id)
    }

    pub(crate) fn identify(&mut self, branch: &str, generation: u64) -> Result<Hash> {
        self.header.branch = branch.into();
        self.header.id.clear();
        let id = digest("commit-v1", [encode(&(&self, generation))?]);
        self.header.id = id.clone();
        Ok(id)
    }
}

pub fn advance_branch(tx: &dyn Transaction, head: &Head, commit: Option<CommitId>, time: u64) -> Result<()> {
    let generation = head.generation.checked_add(1).ok_or(Error::PlanStale)?;
    tx.put(Relation::Branch, &head.branch, &Branch { commit, generation, updated_at: time })
}
pub(crate) fn source_node(
    tx: &dyn Transaction,
    f: &Fence,
    id: &NodeId,
    root: &TableRoot,
    schema: tl_graph::Schema,
) -> Result<ResolvedNode> {
    let proof = seal_source(tx, f, id, root)?;
    Ok(source_summary(id, root, schema, proof.execution))
}

pub(crate) fn source_summary(
    id: &NodeId,
    root: &TableRoot,
    schema: tl_graph::Schema,
    execution: Hash,
) -> ResolvedNode {
    ResolvedNode {
        lineage_hash: id.0.clone(),
        snapshot_hash: root.content.clone(),
        execution: Some(execution),
        state: NodePlanState::Completed,
        tables: Map::from([(String::new(), ResolvedTable { ready: None, root: Some(root.clone()), schema })]),
        ..Default::default()
    }
}
pub(crate) fn commit_sources(
    tx: &dyn Transaction,
    f: &Fence,
    head: &Head,
    changes: impl IntoIterator<Item = (NodeId, TableRoot, Option<GroupDelta>)>,
    source: Option<tl_run::GitRun>,
) -> Result<CommitId> {
    check_head(tx, f, head)?;
    let mut current =
        head.expected.as_deref().map(|id| Commit::load(tx, id)).transpose()?.unwrap_or_default();
    let mut entries = Map::new();
    for (id, root, delta) in changes {
        let (id, root) = (&id, &root);
        let t = Table::open(tx, &root.content)?;
        if t.root != *root || id.0.is_empty() {
            return Err(invalid("invalid source table"));
        }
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
        let node = source_node(tx, f, id, root, t.schema)?;
        let hash = Entry { source: true, node, delta, retained, observers, ..Default::default() }.save(tx)?;
        if entries.insert(entry_key(id), hash).is_some() {
            return Err(invalid("duplicate editable input"));
        }
    }
    if entries.is_empty() {
        return Err(invalid("missing sources to publish"));
    }
    current.nodes.update_history(tx, entries)?;
    // Historical slots are indexed by occurrence in one archived
    // program. Never relabel another program's historical bindings.
    if let Some(source) = source {
        current.header.overrides.clear();
        if source.git_sha != current.header.git.git_sha {
            current.header.versions.clear();
            current.header.version_limits.clear();
        }
        current.header.git = source;
    }
    current.header = CommitManifest {
        overrides: current.header.overrides,
        parent: head.expected.clone(),
        created_at: unix_now(),
        status: "edit".into(),
        eviction_epoch: f.epoch(),
        keep_map: current.header.keep_map,
        answers: current.header.answers,
        versions: current.header.versions,
        version_limits: current.header.version_limits,
        // Edits retain the source binding without impersonating its run.
        git: tl_run::GitRun { run_id: String::new(), run_message: String::new(), ..current.header.git },
        metrics: current.header.metrics,
        origin_stores: current.header.origin_stores,
        ..Default::default()
    };
    let id = current.persist(tx, &head.branch, head.generation)?;
    advance_branch(tx, head, Some(id.clone()), current.header.created_at)?;
    Ok(id)
}

impl<S: ObjectStore> History<'_, S> {
    /// Materialize an editable input under a checked branch head.
    pub fn put_source(self, head: &Head, id: &NodeId, root: &TableRoot) -> Result<CommitId> {
        self.commit_source(head, id, root, None, None, &[])
    }
    pub fn commit_source(
        self,
        head: &Head,
        id: &NodeId,
        root: &TableRoot,
        delta: Option<GroupDelta>,
        source: Option<tl_run::GitRun>,
        answers: &[(Once, u64)],
    ) -> Result<CommitId> {
        self.owner.write(|tx, f| {
            let commit = commit_sources(tx, f, head, [(id.clone(), root.clone(), delta)], source)?;
            for (once, rows) in answers {
                let answer = Answer::Edited { commit: commit.clone(), rows: *rows };
                tl_owner::record_answer(tx, once, answer)?;
            }
            Ok(commit)
        })
    }
    /// An editable table and its columns as the head commit names them. Rows
    /// keep the names they were written with until the next edit.
    pub fn source(self, head: &Head, id: &NodeId) -> Result<Option<(TableRoot, Schema)>> {
        self.owner.read(|tx, f| {
            check_head(tx, f, head)?;
            let Some(parent) = &head.expected else { return Ok(None) };
            let Some(entry) = Commit::load(tx, parent)?.entry(tx, id)? else { return Ok(None) };
            if !entry.source {
                return Err(invalid("cannot edit computed output"));
            }
            let table = entry.node.tables.get("").ok_or(Error::PlanStale)?;
            let root = table.root.clone().ok_or(Error::PlanStale)?;
            Ok(Some((root, table.schema.clone())))
        })
    }
    pub fn snapshot(self, reference: &str) -> Result<CommitManifest> {
        self.owner.read(|tx, _| Commit::load(tx, &Commit::resolve(tx, reference)?)?.manifest(tx, None))
    }
}

#[cfg(test)]
#[path = "tests/entries.rs"]
mod entries;
