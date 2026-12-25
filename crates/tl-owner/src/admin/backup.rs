//! A quiescent owner exports the same typed relations for either database.
//! Protection belongs to the source catalog and survives logical eviction.
use crate::{admin::Admin, links::PackRecord, owner::Branch};
use std::path::Path;
use tl_core::{Error, Result, invalid};
use tl_db::{Database, Relation, Sqlite, Transaction};
use tl_pack::Location;
use tl_run::{ArtifactId, StoreId};
use tl_storage::ObjectStore;

const PREPARING: &str = "control/export-preparing";
type Staged = (String, String, Option<String>);

pub fn check_extent(store: &StoreId, id: &ArtifactId, pack: &PackRecord, loc: &Location) -> Result<()> {
    if loc.etag != pack.etag
        || loc.generation == 0
        || loc.offset.checked_add(loc.len).is_none_or(|end| end > pack.bytes)
        || blake3::Hash::from_hex(&loc.checksum).is_err()
        || loc.blob_binding.as_ref().is_some_and(|binding| binding != &loc.binding(store, id))
    {
        return Err(invalid("invalid backup payload extent"));
    }
    Ok(())
}

pub fn pinned_by_backup(tx: &dyn Transaction, key: &str) -> Result<bool> {
    Ok(!tx.page(Relation::Authority, &format!("backup/{key}/"), "")?.is_empty())
}

impl<S: ObjectStore> Admin<'_, S> {
    /// Hold both the host lock and the catalog connection throughout this operation.
    pub async fn backup_inventory(self, watermark: &str, register: bool) -> Result<()> {
        let _readers = self.owner.readers.read().await;
        if register {
            self.owner.write(|tx, _| {
                if tx.lookup(Relation::Authority, PREPARING)?.is_some()
                    || tx.lookup(Relation::Authority, &format!("export/{watermark}"))?.is_some()
                {
                    return Err(invalid("export already in progress"));
                }
                tx.put(Relation::Authority, PREPARING, &watermark)
            })?;
        }
        let mut after = String::new();
        loop {
            let keys = self.owner.read(|tx, _| tx.page(Relation::Pack, "", &after))?;
            if keys.is_empty() {
                break;
            }
            for key in &keys {
                let object = self.owner.payloads.objects.head(key).await?;
                self.owner.read(|tx, _| {
                    let pack: PackRecord = tx.get(Relation::Pack, key)?.ok_or(Error::PlanStale)?;
                    if pack.etag != object.etag
                        || pack.generation != object.generation
                        || pack.bytes != object.size
                        || object.key != *key
                    {
                        return Err(invalid("backup payload generation mismatch"));
                    }
                    Ok(())
                })?;
            }
            self.owner.write(|tx, _| {
                for key in &keys {
                    let pin = format!("backup/{key}/{watermark}");
                    if register {
                        tx.save(Relation::Authority, &pin, &[])?;
                    } else if tx.lookup(Relation::Authority, &pin)?.is_none() {
                        return Err(invalid("missing backup inventory record"));
                    }
                }
                Ok(())
            })?;
            after = keys.into_iter().last().unwrap();
        }
        let mut after = String::new();
        loop {
            let branches = self.owner.read(|tx, _| tx.page(Relation::Branch, "", &after))?;
            if branches.is_empty() {
                return Ok(());
            }
            for branch in branches {
                self.owner.read(|tx, _| {
                    let head: Branch = tx.get(Relation::Branch, &branch)?.ok_or(Error::PlanStale)?;
                    if let Some(id) = head.commit
                        && tx.lookup(Relation::Commit, &id)?.is_none()
                    {
                        return Err(invalid("missing backup commit"));
                    }
                    Ok(())
                })?;
                after = branch;
            }
        }
    }

    pub fn backup_snapshot(self, dir: &Path) -> Result<()> {
        let target = Sqlite::connect(dir, true)?;
        self.owner.read(|tx, _| {
            target.transaction(true, |out| {
                for relation in Relation::all() {
                    let mut after = String::new();
                    loop {
                        let keys = tx.page(relation, "", &after)?;
                        if keys.is_empty() {
                            break;
                        }
                        for key in keys {
                            // Control records are exported separately. Never revive
                            // the original owner's grants on a later migration.
                            if relation == Relation::Authority && key.starts_with("control/") {
                                after = key;
                                continue;
                            }
                            let value = tx.lookup(relation, &key)?.ok_or(Error::PlanStale)?;
                            if !out.save(relation, &key, &value)?
                                || out.lookup(relation, &key)?.as_ref() != Some(&value)
                            {
                                return Err(invalid("backup record verification failed"));
                            }
                            after = key;
                        }
                    }
                }
                Ok(())
            })
        })
    }
}

impl<S> Admin<'_, S> {
    /// The archive contains the full Git index, including previously
    /// SQLite-only revisions. Persist protection in both copies before publication.
    pub fn backup_revisions(self, snapshot: Self, watermark: &str) -> Result<()> {
        let mut after = String::new();
        loop {
            let keys = snapshot.owner.read(|tx, _| tx.page(Relation::Authority, "git/index/", &after))?;
            let Some(last) = keys.last() else { return Ok(()) };
            for db in [self, snapshot] {
                db.owner.write(|tx, _| {
                    for key in &keys {
                        let sha = &key["git/index/".len()..];
                        tx.save(Relation::Authority, &format!("protected/{watermark}/{sha}"), &[])?;
                    }
                    Ok(())
                })?;
            }
            after.clone_from(last);
        }
    }

    /// The public watermark and count are safe to report. Proofs and
    /// repository paths stay inside the authenticated deployment.
    pub fn visit_protections(
        self,
        mut visit: impl FnMut(&str, &str) -> Result<()>,
    ) -> Result<(Option<String>, u64)> {
        let current = self.owner.read(|tx, _| tx.get(Relation::Authority, "last-export"))?;
        let mut after = String::new();
        let mut count = 0;
        loop {
            let keys = self.owner.read(|tx, _| tx.page(Relation::Authority, "protected/", &after))?;
            if keys.is_empty() {
                return Ok((current, count));
            }
            for key in keys {
                let (mark, sha) = key["protected/".len()..].split_once('/').ok_or(Error::PlanStale)?;
                visit(mark, sha)?;
                count += 1;
                after = key;
            }
        }
    }

    /// Before exposing any archive bytes, promote its provisional roots to
    /// permanent pins. Only a matching verified archive may release them.
    pub fn protect_backup(self, watermark: &str, proof: &str, slot: &str, temp: &str) -> Result<()> {
        self.owner.write(|tx, _| {
            preparing(tx, watermark)?;
            let key = format!("control/staged/{slot}");
            if tx.lookup(Relation::Authority, &key)?.is_some() {
                return Err(invalid("another export is pending at this destination"));
            }
            let prior: Option<String> = tx.get(Relation::Authority, "last-export")?;
            tx.put(Relation::Authority, &key, &(watermark, temp, prior))?;
            tx.put(Relation::Authority, &format!("control/staged-slot/{watermark}"), &slot)?;
            tx.put(Relation::Authority, &format!("export/{watermark}"), &proof)?;
            tx.remove(Relation::Authority, PREPARING)
        })
    }

    pub fn pending_backup(self, slot: &str) -> Result<Option<(String, String, String)>> {
        self.owner.read(|tx, _| {
            let Some((mark, temp, _)) =
                tx.get::<Staged>(Relation::Authority, &format!("control/staged/{slot}"))?
            else {
                return Ok(None);
            };
            let proof = tx.get(Relation::Authority, &format!("export/{mark}"))?.ok_or(Error::PlanStale)?;
            Ok(Some((mark, temp, proof)))
        })
    }

    /// Retrying an older export cannot roll back a newer recovery point.
    pub fn register_backup(self, watermark: &str, proof: &str) -> Result<()> {
        self.owner.write(|tx, _| {
            let index = format!("export/{watermark}");
            if tx.get::<String>(Relation::Authority, &index)?.is_some_and(|expected| expected != proof) {
                return Err(invalid("backup proof mismatch"));
            }
            tx.put(Relation::Authority, &index, &proof)?;
            if !unstage(tx, watermark)? {
                return Ok(());
            }
            tx.put(Relation::Authority, "last-export", &watermark)?;
            if self.owner.replicated() {
                tx.put(Relation::Authority, "control/recovery", &proof)?;
            }
            Ok(())
        })
    }

    /// A preparing marker cannot coexist with a published archive. Its
    /// partial protections are safe to remove under the offline owner fence.
    pub fn recover_backup(self, release_git: impl FnOnce(&str) -> Result<()>) -> Result<()> {
        let Some(mark) = self.owner.read(|tx, _| tx.get::<String>(Relation::Authority, PREPARING))? else {
            return Ok(());
        };
        self.release_backup(&mark, PREPARING, |tx| preparing(tx, &mark), || release_git(&mark))
    }

    pub fn expire_backup(
        self,
        watermark: &str,
        proof: &str,
        release_git: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let index = format!("export/{watermark}");
        let verify = |tx: &dyn Transaction| {
            if tx.get::<String>(Relation::Authority, &index)?.as_deref() != Some(proof) {
                return Err(invalid("unregistered or changed archive"));
            }
            if tx.get::<String>(Relation::Authority, "control/recovery")?.as_deref() == Some(proof) {
                return Err(invalid("export a replacement recovery archive before expiry"));
            }
            Ok(())
        };
        self.release_backup(watermark, &index, verify, release_git)
    }

    fn release_backup(
        self,
        watermark: &str,
        index: &str,
        verify: impl Fn(&dyn Transaction) -> Result<()>,
        release_git: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let _lock = self.owner.readers.try_write().map_err(|_| invalid("active backup reader"))?;
        self.owner.read(|tx, _| verify(tx))?;
        release_git()?;
        let suffix = format!("/{watermark}");
        let mut after = String::new();
        loop {
            let more = self.owner.write(|tx, _| {
                verify(tx)?;
                let keys = tx.page(Relation::Authority, "backup/", &after)?;
                if keys.is_empty() {
                    let protected = tx.page(Relation::Authority, &format!("protected/{watermark}/"), "")?;
                    if !protected.is_empty() {
                        for key in protected {
                            tx.remove(Relation::Authority, &key)?
                        }
                        return Ok(true);
                    }
                    if tx.get::<String>(Relation::Authority, "last-export")?.as_deref() == Some(watermark) {
                        tx.remove(Relation::Authority, "last-export")?;
                    }
                    unstage(tx, watermark)?;
                    tx.remove(Relation::Authority, index)?;
                    return Ok(false);
                }
                for key in keys {
                    if key.ends_with(&suffix) {
                        tx.remove(Relation::Authority, &key)?
                    }
                    after = key;
                }
                Ok(true)
            })?;
            if !more {
                return Ok(());
            }
        }
    }
}

fn preparing(tx: &dyn Transaction, watermark: &str) -> Result<()> {
    if tx.get::<String>(Relation::Authority, PREPARING)?.as_deref() != Some(watermark)
        || tx.lookup(Relation::Authority, &format!("export/{watermark}"))?.is_some()
    {
        return Err(Error::PlanStale);
    }
    Ok(())
}

fn unstage(tx: &dyn Transaction, watermark: &str) -> Result<bool> {
    let reverse = format!("control/staged-slot/{watermark}");
    let Some(slot) = tx.get::<String>(Relation::Authority, &reverse)? else { return Ok(true) };
    let key = format!("control/staged/{slot}");
    let (mark, _, prior) = tx.get::<Staged>(Relation::Authority, &key)?.ok_or(Error::PlanStale)?;
    if mark != watermark {
        return Err(Error::PlanStale);
    }
    tx.remove(Relation::Authority, &key)?;
    tx.remove(Relation::Authority, &reverse)?;
    Ok(prior == tx.get::<String>(Relation::Authority, "last-export")?)
}
