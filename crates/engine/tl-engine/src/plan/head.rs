//! What a branch holds: its commit and what earlier runs proved about it.
use tl_core::{Error, Hash, Map, Result, invalid, raw_hash};
use tl_graph::{NodeId, PortId};
use tl_plan::{BaseSnapshot, NodePlanState, ResolvedNode, ResolvedTable};
use tl_refs::{RefKeys, RefState};
use tl_run::{CommitId, GitRun, StoreId};
use tl_tables::{CommitRef, HeadRef, TableStore, Tables, decode_cbor};
use tl_types::{Commit, CommitMeta, NodeState, OriginId, TargetKey};

use crate::access::Access;
use crate::engine::LocalEngine;

/// Qualifier of branches that `fetch` brought here.
pub(crate) const REMOTE: &str = "remote:";
/// Commits that are searched for the source of a run.
const HISTORY: usize = 256;

#[derive(Default)]
pub(crate) struct Head {
    pub id: Option<CommitId>,
    pub commit: Commit,
    /// The ref of the branch that gets the next commit.
    pub state: RefState,
    /// What the commit says about its tables, with the proofs that still hold.
    pub meta: CommitMeta,
    /// What that branch has, if this is another version, from which a run starts.
    pub tip: Option<Box<Head>>,
    /// The code behind that other version has uncommitted changes, or nobody can tell, and the history of the branch
    /// will not show it.
    pub dirty: bool,
    /// The same for replaced dependencies.
    pub overridden: bool,
    /// That other version has commits with no Git source, which a protected branch would refuse.
    pub untracked: bool,
}

/// What a reference names.
pub(crate) struct Resolved {
    pub id: CommitId,
    pub commit: Commit,
    /// The branch, if the reference is one.
    pub branch: Option<String>,
}

/// The parts of a head in the form that the planner reads.
#[derive(Default)]
pub(crate) struct Base {
    id: CommitId,
    nodes: Map<NodeId, ResolvedNode>,
    ops: Map<NodeId, Hash>,
}

pub(crate) fn key(node: &NodeId, port: &str) -> TargetKey {
    TargetKey { node: node.clone(), port: (!port.is_empty()).then(|| port.to_owned()) }
}

/// The ID of a store is the hash of its address and of what it says it is, and never that of the local one. So it never
/// stands for a store that takes the address later. Older versions only gave the address.
pub(crate) fn origin_of(url: &str, store: Option<&StoreId>) -> OriginId {
    let hash =
        raw_hash(store.map_or_else(|| url.to_owned(), |store| format!("{url}\0{}", store.0)).as_bytes());
    OriginId::from_le_bytes(hash.first_chunk().copied().unwrap_or_default()).max(1)
}

/// Refuse a commit of the store `name` that reads further ones. Nobody here chose those addresses, which could be
/// of anything that this process may open.
pub(crate) fn self_contained(name: &str, commit: &Commit) -> Result<()> {
    let stores = commit.origins.iter().flat_map(|(id, store)| [*id, store.id]);
    if stores.chain(commit.origin_table.iter().copied()).any(|origin| origin != 0) {
        return Err(Error::PermissionDenied(format!(
            "this version of {name} reads data of further stores: pull it there first"
        )));
    }
    Ok(())
}

/// Whether a reference names one version for good, instead of a branch or a tag.
pub(crate) fn is_commit_id(reference: &str) -> bool {
    reference.len() == 64 && reference.bytes().all(|c| c.is_ascii_hexdigit())
}

pub(crate) fn port(key: &TargetKey) -> PortId {
    key.port.clone().unwrap_or_default()
}

/// Keep the proofs of exactly those tables that the commit lists. Any other version of a table is not what
/// was proven.
pub(crate) fn attach(commit: &Commit, nodes: &mut Map<NodeId, NodeState>) {
    nodes.retain(|id, node| {
        let listed = |port: &PortId| {
            let proven = node.result.tables.get(port);
            proven.is_some() && commit.tables.get(&key(id, port)) == proven
        };
        node.gaps.is_none() && node.result.proof.available.iter().all(listed)
    });
}

impl Head {
    /// The ref of the branch, with what the store demands of its commits.
    pub fn rules(&self) -> Result<HeadRef> {
        let known = self.state.body.as_ref().map(|body| decode_cbor(body)).transpose()?;
        Ok(known.unwrap_or_default())
    }

    pub fn base(&self) -> Base {
        let nodes = self.meta.nodes.iter().map(|(id, node)| {
            let proof = &node.result.proof;
            let tables = proof.ports.iter().map(|(port, root)| {
                let schema = self.commit.schemas.get(&key(id, port)).cloned().unwrap_or_default();
                let ready = proof.coverage.ready.clone();
                (port.clone(), ResolvedTable { ready, root: Some(root.clone()), schema })
            });
            let resolved = ResolvedNode {
                canonical_op_hash: node.canonical.clone(),
                snapshot_hash: proof.dependencies.clone(),
                execution: Some(proof.execution.clone()),
                overrides: proof.overrides,
                answers: self.commit.answers.get(id).cloned().unwrap_or_default(),
                state: NodePlanState::Cached,
                tables: tables.collect(),
                ..ResolvedNode::default()
            };
            (id.clone(), resolved)
        });
        Base {
            id: self.id.clone().unwrap_or_default(),
            nodes: nodes.collect(),
            ops: self.meta.nodes.iter().map(|(id, node)| (id.clone(), node.op_hash.clone())).collect(),
        }
    }

    pub fn snapshot<'a>(&'a self, base: &'a Base) -> BaseSnapshot<'a> {
        BaseSnapshot {
            id: &base.id,
            destination: self.latest().id.as_ref(),
            generation: self.state.generation,
            nodes: &base.nodes,
            ops: &base.ops,
            keep_map: &self.commit.keep_map,
            answers: &self.commit.op_answers,
            imports: None,
        }
    }
}

impl LocalEngine {
    pub(crate) async fn head(&self, branch: &str) -> Result<Head> {
        let (id, state) = self.stores().tables().resolve_head(branch).await?;
        let Some(id) = id else { return Ok(Head { state, ..Head::default() }) };
        let commit = self.commit(&id).await?;
        let meta = self.meta(&commit).await?;
        Ok(Head { id: Some(id), commit, state, meta, ..Head::default() })
    }

    /// A commit of this store, with the stores that it refers to mounted.
    pub(crate) async fn commit(&self, id: &str) -> Result<Commit> {
        self.find_commit(id).await?.ok_or_else(|| Error::VersionGone(format!("commit {id}")))
    }

    /// Whether a run of the branch made `commit`, or without one used this source, as far back as its recent
    /// history goes.
    pub(crate) async fn has_run(&self, head: &Head, git: &GitRun, commit: Option<&str>) -> Result<bool> {
        if commit.is_none() && (git.git_sha.is_empty() || git.dirty_worktree || git.deps_overridden) {
            return Ok(false);
        }
        let wanted = commit;
        let mut next = head.id.clone();
        for _ in 0..HISTORY {
            let Some(id) = next else { return Ok(false) };
            if wanted == Some(id.as_str()) {
                return Ok(true);
            }
            let Some(commit) = self.stores().tables().read_commit(0, &id).await? else { return Ok(false) };
            if wanted.is_none() && commit.git.git_sha == git.git_sha && !commit.git.dirty_worktree {
                return Ok(true);
            }
            next = commit.parent;
        }
        Ok(false)
    }

    /// A commit that may be gone.
    pub(crate) async fn find_commit(&self, id: &str) -> Result<Option<Commit>> {
        let commit = self.stores().tables().read_commit(0, id).await?;
        if let Some(commit) = &commit {
            self.mount(commit).await?;
        }
        Ok(commit)
    }

    async fn mount(&self, commit: &Commit) -> Result<()> {
        for store in commit.origins.values().filter(|store| store.id != 0) {
            if self.stores().knows(store.id) {
                continue;
            }
            let opener = self.services().remotes.as_ref();
            let opener = opener
                .ok_or_else(|| invalid("this commit reads another store, which this engine cannot open"))?;
            let found = opener.open(&store.url).await?;
            let known = [None, found.store_id.as_ref()].map(|id| origin_of(&store.url, id));
            if !known.contains(&store.id) {
                return Err(invalid(format!(
                    "this commit has the ID of another store than the one that is there now: fetch that one by an \
                     address or a bucket profile of its own, not by {}",
                    store.url
                )));
            }
            self.stores().register(store.id, found.objects)?;
        }
        Ok(())
    }

    /// What a commit says about its tables. Without this nobody could tell which of them may be edited.
    pub(crate) async fn meta(&self, commit: &Commit) -> Result<CommitMeta> {
        let mut meta = match self.stores().tables().commit_meta(commit).await? {
            Some(meta) => (*meta).clone(),
            None if commit.tables.is_empty() => CommitMeta::default(),
            None => return Err(invalid("a commit does not tell how its tables came to be")),
        };
        attach(commit, &mut meta.nodes);
        Ok(meta)
    }

    /// Tables as the commit refers to them.
    pub(crate) fn tables_of(&self, commit: &Commit) -> TableStore {
        self.stores().tables().with_origins(&commit.origin_table)
    }

    /// What the caller means by a reference: a branch, or without branch limits also a tag or a commit ID.
    pub(crate) async fn resolve_for(&self, access: &Access<'_>, reference: &str) -> Result<Resolved> {
        access.branch(reference)?;
        if !access.heads_only() {
            return self.resolve(reference).await;
        }
        self.resolve_head(reference).await
    }

    /// The commit behind a branch, and nothing else of this name.
    pub(crate) async fn resolve_head(&self, branch: &str) -> Result<Resolved> {
        let id = self.stores().tables().resolve_head(branch).await?.0;
        let id = id.ok_or_else(|| Error::NotFound(format!("no branch {branch}")))?;
        Ok(Resolved { commit: self.commit(&id).await?, id, branch: Some(branch.to_owned()) })
    }

    /// The commit behind a branch, a tag or a commit ID.
    pub(crate) async fn resolve(&self, reference: &str) -> Result<Resolved> {
        let (id, branch) = self.identify(reference).await?;
        Ok(Resolved { commit: self.commit(&id).await?, id, branch })
    }

    /// Its ID, and the branch if it is one. This reads nothing of the commit.
    pub(crate) async fn identify(&self, reference: &str) -> Result<(CommitId, Option<String>)> {
        // A branch cannot shadow a commit, whose ID never changes its meaning.
        if is_commit_id(reference) {
            return Ok((reference.to_owned(), None));
        }
        if let Some(id) = self.stores().tables().resolve_head(reference).await?.0 {
            return Ok((id, Some(reference.to_owned())));
        }
        let tag = self.stores().refs().get(&RefKeys::tag(reference)).await?;
        let tag = tag.body.map(|body| decode_cbor::<CommitRef>(&body)).transpose()?;
        let tag = tag.ok_or_else(|| Error::NotFound(format!("no branch, tag or commit {reference}")))?;
        Ok((tag.commit, None))
    }
}

/// Runs and edits would mix the origin tables of two stores.
pub(crate) fn writable(branch: &str, commit: &Commit) -> Result<()> {
    if commit.origin_table.first().is_some_and(|origin| *origin != 0) {
        return Err(invalid(format!("{branch} tracks another store and is read-only, pull it first")));
    }
    Ok(())
}
