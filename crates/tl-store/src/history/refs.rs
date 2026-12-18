use super::{advance, check, commit};
use crate::{CommitManifest, PinEntry, RefEdit, RefEntry, References, Store, db::Relation, owner::Branch};
use tl_core::{Error, Map, Result, invalid};
use tl_run::{CommitId, StoreId};
use tl_storage::ObjectStore;

/// A continuation never holds a catalog transaction across a client send.
#[derive(Default)]
pub struct RefCursor {
    after: String,
    snapshot: Option<(StoreId, u64, u64)>,
}

fn ancestor(tx: &dyn crate::db::Transaction, head: &crate::Head, to: &str) -> Result<CommitId> {
    let dest = super::resolve_id(tx, to)?;
    let mut next = head.expected.clone().ok_or_else(|| invalid("branch does not exist"))?;
    if next == dest {
        return Err(invalid("reset requires an earlier ancestor"));
    }
    loop {
        let current = commit(tx, &next)?;
        if next == dest {
            if !matches!(current.header.status.as_str(), "complete" | "edit")
                || crate::availability::missing(tx, &current.nodes.0)?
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
        self.snapshot(name)
    }
    async fn pins(&self) -> Result<Vec<PinEntry>> {
        self.read(|tx, _| {
            let mut pins = Vec::new();
            let mut after = String::new();
            loop {
                let page = tx.page(Relation::Pin, "", &after)?;
                if page.is_empty() {
                    return Ok(pins);
                }
                for id in page {
                    pins.push(tx.get(Relation::Pin, &id)?.ok_or(Error::PlanStale)?);
                    after = id;
                }
            }
        })
    }
    fn refs(&self, cursor: &mut RefCursor) -> Result<Option<Map<String, RefEntry>>> {
        self.read(|tx, f| {
            let identity = (f.id.clone(), f.term, tx.branch_version());
            if cursor.snapshot.as_ref().is_some_and(|prior| *prior != identity) {
                return Err(Error::PlanStale);
            }
            let keys = tx.page(Relation::Branch, "", &cursor.after)?;
            let Some(last) = keys.last() else { return Ok(None) };
            let mut refs = Map::new();
            for id in &keys {
                if id.starts_with("failed/") {
                    continue;
                }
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
        self.write(|tx, f| match edit {
            RefEdit::Branch { head, from } => {
                check(tx, f, &head)?;
                if head.expected.is_some() {
                    return Err(invalid("branch already exists"));
                }
                commit(tx, &from)?;
                advance(tx, &head, Some(from.clone()), super::now())?;
                Ok(Some(from))
            }
            RefEdit::Reset { head, to } => {
                check(tx, f, &head)?;
                let id = ancestor(tx, &head, &to)?;
                advance(tx, &head, Some(id.clone()), super::now())?;
                Ok(Some(id))
            }
            RefEdit::Delete { head } => {
                check(tx, f, &head)?;
                if head.expected.is_none() {
                    return Err(Error::PlanStale);
                }
                advance(tx, &head, None, super::now())?;
                Ok(None)
            }
            RefEdit::Pin(pin) => {
                commit(tx, &pin.commit)?;
                if pin.id.is_empty() || tx.lookup(Relation::Pin, &pin.id)?.is_some() {
                    return Err(invalid("invalid or duplicate pin"));
                }
                tx.put(Relation::Pin, &pin.id, &pin)?;
                Ok(None)
            }
            RefEdit::Unpin(id) => tx.remove(Relation::Pin, &id).map(|_| None),
        })
    }
}
