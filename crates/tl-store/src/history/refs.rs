use crate::{
    References, Store,
    history::pins::{release, unpin},
};
use tl_core::{Error, Map, Result, invalid};
use tl_db::Relation;
use tl_history::{Commit, advance_branch, gc_policy, verified_nodes};
use tl_owner::{Branch, CommitManifest, PinEntry, Publication, RefEdit, RefEntry, check_head};
use tl_run::{CommitId, StoreId};
use tl_storage::ObjectStore;

/// A continuation never holds a catalog transaction across a client send.
#[derive(Default)]
pub struct RefCursor {
    after: String,
    snapshot: Option<(StoreId, u64, u64)>,
}

fn ancestor(tx: &dyn tl_db::Transaction, head: &tl_owner::Head, to: &str) -> Result<CommitId> {
    let dest = Commit::resolve(tx, to)?;
    let mut next = head.expected.clone().ok_or_else(|| invalid("branch does not exist"))?;
    if next == dest {
        return Err(invalid("reset requires an earlier ancestor"));
    }
    loop {
        let current = Commit::load(tx, &next)?;
        if next == dest {
            if !matches!(current.header.status.as_str(), "complete" | "edit")
                || tl_owner::is_lost(tx, &current.nodes.0)?
            {
                return Err(Error::VersionGone(dest));
            }
            return Ok(dest);
        }
        next = current.header.parent.ok_or_else(|| invalid("reset requires an earlier ancestor"))?;
    }
}

impl<S: ObjectStore> References for Store<S> {
    async fn resolve(&self, name: &str) -> Result<CommitManifest> {
        self.history().snapshot(name)
    }
    fn refs(&self, cursor: &mut RefCursor) -> Result<Option<Map<String, RefEntry>>> {
        self.owner.read(|tx, f| {
            let identity = (f.id().clone(), f.term(), tx.branch_version());
            if cursor.snapshot.as_ref().is_some_and(|prior| *prior != identity) {
                return Err(Error::PlanStale);
            }
            let keys = tx.data_branches(&cursor.after)?;
            let Some(last) = keys.last() else { return Ok(None) };
            let mut refs = Map::new();
            for id in &keys {
                let entry: Branch = tx.get(Relation::Branch, id)?.ok_or(Error::PlanStale)?;
                if let Some(commit) = entry.commit {
                    refs.insert(id.clone(), RefEntry { commit, updated_at: entry.updated_at });
                }
            }
            cursor.after.clone_from(last);
            cursor.snapshot = Some(identity);
            Ok(Some(refs))
        })
    }
    async fn edit_ref(&self, edit: RefEdit) -> Result<Option<CommitId>> {
        self.owner.write(|tx, f| {
            if let RefEdit::Delete { head } | RefEdit::Reset { head, .. } = &edit
                && gc_policy(tx)?.protect_branches.contains(&head.branch)
            {
                return Err(Error::PermissionDenied("protected data branch".into()));
            }
            match edit {
                RefEdit::Branch { head, from } => {
                    check_head(tx, f, &head)?;
                    if head.expected.is_some() {
                        return Err(invalid("branch already exists"));
                    }
                    let source = Commit::load(tx, &from)?;
                    if !matches!(source.header.status.as_str(), "complete" | "edit")
                        || tl_owner::is_lost(tx, &source.nodes.0)?
                    {
                        return Err(Error::VersionGone(from));
                    }
                    advance_branch(tx, &head, Some(from.clone()), tl_owner::unix_now())?;
                    Ok(Some(from))
                }
                RefEdit::Reset { head, to } => {
                    check_head(tx, f, &head)?;
                    let id = ancestor(tx, &head, &to)?;
                    advance_branch(tx, &head, Some(id.clone()), tl_owner::unix_now())?;
                    Ok(Some(id))
                }
                RefEdit::Delete { head } => {
                    check_head(tx, f, &head)?;
                    if head.expected.is_none() {
                        return Err(Error::PlanStale);
                    }
                    advance_branch(tx, &head, None, tl_owner::unix_now())?;
                    Ok(None)
                }
                RefEdit::Unpin(id) => unpin(tx, &id).map(|_| None),
            }
        })
    }
}

const TAG_VERSION: &str = "tag-version";

fn version(tx: &dyn tl_db::Transaction, fence: &tl_owner::Fence) -> Result<String> {
    let nonce = tx.get::<String>(Relation::Authority, TAG_VERSION)?.unwrap_or_default();
    Ok(tl_core::digest("tag-list", [nonce, fence.authorization(), fence.term().to_string()]))
}

pub(crate) fn changed(tx: &dyn tl_db::Transaction) -> Result<()> {
    tx.put(Relation::Authority, TAG_VERSION, &uuid::Uuid::new_v4().to_string())
}

impl<S> Store<S> {
    /// Resolve a successful publication by immutable run and commit, never by
    /// the moving branch head. The existing history root covers every retained
    /// port. One reverse link protects shared ancestors without scanning rows.
    pub fn tag_run(&self, name: &str, run: &str, revision: &str) -> Result<()> {
        let id = format!("tag/{name}");
        self.owner.write(|tx, _| {
            if name.is_empty() || name.len() > 128 || name.contains(':') || name.chars().any(char::is_control)
            {
                return Err(invalid("invalid tag name"));
            }
            if tx.lookup(Relation::Pin, &id)?.is_some() {
                return Err(invalid("tag already exists"));
            }
            let record = tl_owner::load_run(tx, run)?;
            let Some((_, Publication::Advanced(published))) = record.outcome else {
                return Err(invalid("only a successful run can be tagged"));
            };
            if published != revision {
                return Err(Error::PlanStale);
            }
            let saved = Commit::load(tx, revision)?;
            let header = &saved.header;
            if header.id != revision || header.git.run_id != run || header.status != "complete" {
                return Err(Error::PlanStale);
            }
            retain(tx, id, run.into(), &saved, None, saved.nodes.0.clone()).map(|_| ())
        })
    }

    pub fn remove_tag(&self, name: &str, revision: &str, expected: &str) -> Result<()> {
        self.owner.write(|tx, f| {
            if expected != version(tx, f)? {
                return Err(Error::PlanStale);
            }
            if gc_policy(tx)?.protect_tags.contains(name) {
                return Err(Error::PermissionDenied("protected tag".into()));
            }
            let id = format!("tag/{name}");
            release(tx, &id, Some(revision)).map(|_| ())
        })
    }

    /// The commit of a tag. A branch of the same name comes first.
    pub fn tagged(&self, name: &str) -> Result<Option<CommitId>> {
        if self.owner.head(name)?.expected.is_some() {
            return Ok(None);
        }
        let entry = self.owner.read(|tx, _| tx.get::<PinEntry>(Relation::Pin, &format!("tag/{name}")))?;
        Ok(entry.map(|entry| entry.commit))
    }

    /// One catalog page. Continuations fail on mutation or owner replacement.
    pub fn tags(&self, after: Option<(&str, &str)>) -> Result<(String, Vec<PinEntry>)> {
        self.pin_page(true, after)
    }

    pub fn pin_page(&self, tags: bool, after: Option<(&str, &str)>) -> Result<(String, Vec<PinEntry>)> {
        let prefix = if tags { "tag/" } else { "pin/" };
        self.owner.read(|tx, f| {
            let stamp = version(tx, f)?;
            let key = match after {
                Some((name, v)) if v == stamp => format!("{prefix}{name}"),
                Some(_) => return Err(Error::PlanStale),
                None => String::new(),
            };
            let page = tx.page(Relation::Pin, prefix, &key)?;
            let rows = page.iter().map(|id| tx.get(Relation::Pin, id)?.ok_or(Error::PlanStale));
            Ok((stamp, rows.collect::<Result<_>>()?))
        })
    }
    pub fn compare(
        &self,
        names: [&str; 2],
        source: impl FnOnce([CommitManifest; 2]) -> Result<()>,
        mut emit: impl FnMut(&str, Option<&str>, Option<u64>, [Option<String>; 2]) -> Result<()>,
    ) -> Result<()> {
        let _hold = self.owner.reading()?;
        let [(old, a), (new, b)] = self.owner.read(|tx, _| {
            let resolve = |name| {
                let c = Commit::load(tx, &Commit::resolve(tx, name)?)?;
                if !matches!(c.header.status.as_str(), "complete" | "edit") {
                    return Err(Error::VersionGone(name.into()));
                }
                if c.header.git.deps_overridden == c.header.overrides.is_empty() {
                    return Err(Error::PermissionDenied("comparison requires local archived sources".into()));
                }
                Ok((c.header, c.nodes))
            };
            Ok([resolve(names[0])?, resolve(names[1])?])
        })?;
        source([old, new])?;
        self.owner.differences([a, b], |_, ids| {
            let mut ports = Map::new();
            let mut operation = [None, None];
            let mut lineage = None;
            for (i, key) in ids.into_iter().enumerate() {
                let Some(key) = key else { continue };
                let entry = self.owner.read(|tx, _| tl_history::Entry::load(tx, &key))?;
                let node = entry.node;
                if lineage.as_ref().is_some_and(|id| id != &node.lineage_hash) {
                    return Err(Error::PlanStale);
                }
                lineage = Some(node.lineage_hash);
                operation[i] = entry.op.or(Some(node.canonical_op_hash)).filter(|op| !op.is_empty());
                for (port, t) in node.tables {
                    if let Some(root) = t.root {
                        ports.entry(port).or_insert([None, None])[i] = Some(root.content);
                    }
                }
            }
            let node = lineage.ok_or(Error::PlanStale)?;
            if operation[0] != operation[1] {
                emit(&node, None, None, operation)?;
            }
            for (port, roots) in ports {
                if roots[0] == roots[1] {
                    continue;
                }
                emit(&node, Some(&port), None, roots.clone())?;
                self.tables()
                    .changed_chunks(&roots, |block, values| emit(&node, Some(&port), Some(block), values))?;
            }
            Ok(())
        })
    }
}

impl<S> Store<S> {
    pub fn drop_execution(
        &self,
        snapshot: &tl_history::ReadSnapshot,
        output: &tl_graph::InputRef,
        width: usize,
    ) -> Result<Option<String>> {
        self.owner.read(|tx, f| {
            snapshot.check(f)?;
            let current = Commit::load(tx, &snapshot.base().manifest.id)?;
            let mut nodes = verified_nodes(tx, f, &current, std::iter::once(&output.node))?;
            let (node, _) = nodes.remove(&output.node).ok_or(Error::PlanStale)?;
            let table =
                node.tables.get(output.port.as_deref().unwrap_or_default()).ok_or(Error::PlanStale)?;
            if table.schema.len() != width {
                return Err(invalid("drop requires a separately stored output"));
            }
            // An editable source has no cached root and is never reclaimable.
            let execution = node.execution.ok_or(Error::PlanStale)?;
            let port = output.port.as_deref().unwrap_or_default();
            Ok(tl_history::cached_root(tx, &execution, port)?.is_some().then_some(execution))
        })
    }
}

pub(crate) fn retain(
    tx: &dyn tl_db::Transaction,
    id: String,
    path: String,
    saved: &tl_history::Commit,
    selected: Option<(&StoreId, &tl_graph::InputRef, String)>,
    root: String,
) -> Result<PinEntry> {
    if root.is_empty() {
        return Err(invalid("expected a local stored snapshot"));
    }
    tx.attach(&id, &[&root])?;
    let target = selected.as_ref().map(|(_, r, _)| *r);
    let pin = PinEntry {
        id,
        canonical_path: selected.as_ref().map(|(owner, _, _)| format!("{owner}:{path}")),
        column: target.and_then(|r| r.column),
        port: target.map(|r| r.port.clone().unwrap_or_default()),
        path,
        commit: saved.header.id.clone(),
        lineage: target.map(|r| r.node.clone()),
        snapshot_hash: Some(selected.map_or_else(|| root.clone(), |(_, _, snapshot)| snapshot)),
        objects_root: root,
        created_at: tl_owner::unix_now(),
    };
    tx.put(Relation::Pin, &pin.id, &pin)?;
    changed(tx)?;
    Ok(pin)
}

impl<S> Store<S> {
    /// A fast-forward inside one store needs no payload grant. Revalidate
    /// availability, retention and both versions under the publication fence.
    pub fn promote(
        &self,
        head: &tl_owner::Head,
        commit_id: &str,
        clean: bool,
        protected: bool,
    ) -> Result<()> {
        self.owner.write(|tx, f| {
            check_head(tx, f, head)?;
            if tx.lookup(Relation::Authority, &format!("import/{commit_id}"))?.is_some() {
                if protected {
                    return Err(Error::PermissionDenied(
                        "uploaded snapshots require an unprotected destination".into(),
                    ));
                }
                tl_history::authorize_transfer(tx, &head.branch)?;
            }
            if !clean && gc_policy(tx)?.protect_branches.contains(&head.branch) {
                return Err(Error::PermissionDenied("protected branch requires clean Git".into()));
            }
            let source = Commit::load(tx, commit_id)?;
            if source.header.id != commit_id
                || source.header.status != "complete"
                || !source.header.origin_stores.is_empty()
                || tl_owner::is_lost(tx, &source.nodes.0)?
            {
                return Err(Error::VersionGone(commit_id.into()));
            }
            if let Some(old) = &head.expected {
                if old == commit_id {
                    return Ok(());
                }
                let mut next = source.header.parent;
                while next.as_ref() != Some(old) {
                    let ahead = || format!("{} head {old} is not an ancestor of {commit_id}", head.branch);
                    let id = next.ok_or_else(|| invalid(ahead()))?;
                    next = Commit::load(tx, &id)?.header.parent;
                }
            }
            advance_branch(tx, head, Some(commit_id.into()), tl_owner::unix_now())
        })
    }
}
