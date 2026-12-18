use super::{advance, check, commit};
use crate::{CommitManifest, PinEntry, RefEdit, RefEntry, References, Store, db::Relation, owner::Branch};
use tl_core::{Error, Map, Result, invalid};
use tl_storage::ObjectStore;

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
    async fn refs(&self) -> Result<Map<String, RefEntry>> {
        self.read(|tx, _| {
            let mut refs = Map::new();
            let mut after = String::new();
            loop {
                let page = tx.page(Relation::Branch, "", &after)?;
                if page.is_empty() {
                    return Ok(refs);
                }
                for id in page {
                    let entry: Branch = tx.get(Relation::Branch, &id)?.ok_or(Error::PlanStale)?;
                    if let Some(commit) = entry.commit {
                        refs.insert(id.clone(), RefEntry { commit, updated_at: entry.updated_at });
                    }
                    after = id;
                }
            }
        })
    }
    async fn edit_ref(&self, edit: RefEdit) -> Result<()> {
        self.write(|tx, f| match edit {
            RefEdit::Branch { head, from } => {
                check(tx, f, &head)?;
                if head.expected.is_some() {
                    return Err(invalid("branch already exists"));
                }
                commit(tx, &from)?;
                advance(tx, &head, Some(from), super::now())
            }
            RefEdit::Reset { head, to } => {
                check(tx, f, &head)?;
                commit(tx, &to)?;
                advance(tx, &head, Some(to), super::now())
            }
            RefEdit::Delete { head } => {
                check(tx, f, &head)?;
                if head.expected.is_none() {
                    return Err(Error::PlanStale);
                }
                advance(tx, &head, None, super::now())
            }
            RefEdit::Pin(pin) => {
                commit(tx, &pin.commit)?;
                if pin.id.is_empty() || tx.lookup(Relation::Pin, &pin.id)?.is_some() {
                    return Err(invalid("invalid or duplicate pin"));
                }
                tx.put(Relation::Pin, &pin.id, &pin)
            }
            RefEdit::Unpin(id) => tx.remove(Relation::Pin, &id),
        })
    }
}
