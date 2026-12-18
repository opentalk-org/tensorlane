//! Reverse edges go from payload to block to radix ancestors to table.
//! Only a zero/nonzero transition propagates beyond a shared ancestor.
use crate::{
    Store,
    db::{Relation, Transaction},
    owner::Fence,
    payload::Location,
};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Result, invalid};
use tl_run::ArtifactId;
use tl_storage::{ObjectDeleter, ObjectMeta, ObjectStore};

pub(crate) fn missing(tx: &dyn Transaction, id: &str) -> Result<bool> {
    Ok(tx.lookup(Relation::Lost, id)?.is_some())
}
pub(crate) fn link(tx: &dyn Transaction, child: &str, parent: &str) -> Result<()> {
    if child.is_empty() {
        return Ok(());
    }
    tx.attach(parent, &[child])
}
/// History retains previous results even when some ports are unavailable.
/// Their absence must follow new path copies until the last loss is repaired.
pub(crate) fn history(tx: &dyn Transaction, parent: &str, children: &[&str]) -> Result<()> {
    match tx.attach(parent, children) {
        Err(Error::VersionGone(_)) => {
            let mut lost = tl_core::Set::new();
            for child in children {
                if missing(tx, child)? && lost.insert(*child) {
                    tx.save(Relation::Link, &format!("{child}:{parent}"), &[])?;
                }
            }
            if lost.is_empty() {
                return Err(Error::PlanStale);
            }
            tx.put(Relation::Lost, parent, &lost.len())
        }
        result => result,
    }
}

pub(crate) fn reinstate(tx: &dyn Transaction, port: &str) -> Result<()> {
    if tx.erase(Relation::Evicted, port)? {
        propagate(tx, port, false)?;
    }
    Ok(())
}

fn propagate(tx: &dyn Transaction, id: &str, lost: bool) -> Result<()> {
    let before = tx.get::<u64>(Relation::Lost, id)?.unwrap_or_default();
    let after = if lost { before.checked_add(1) } else { before.checked_sub(1) }.ok_or(Error::PlanStale)?;
    if after > 0 {
        tx.put(Relation::Lost, id, &after)?;
    } else {
        tx.remove(Relation::Lost, id)?;
    }
    if (before > 0) == (after > 0) {
        return Ok(());
    }
    let prefix = format!("{id}:");
    let mut after = String::new();
    loop {
        let keys = tx.page(Relation::Link, &prefix, &after)?;
        if keys.is_empty() {
            return Ok(());
        }
        for key in keys {
            propagate(tx, &key[prefix.len()..], lost)?;
            after = key;
        }
    }
}
pub(crate) fn restore(tx: &dyn Transaction, id: &ArtifactId) -> Result<()> {
    if missing(tx, &id.0)? {
        propagate(tx, &id.0, false)?;
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Pack {
    pub etag: String,
    pub bytes: u64,
    pub ids: Vec<ArtifactId>,
}
pub(crate) fn retire(tx: &dyn Transaction, key: &str) -> Result<()> {
    let pack: Pack = tx.get(Relation::Pack, key)?.ok_or(Error::PlanStale)?;
    for id in &pack.ids {
        if tx.get::<Location>(Relation::Location, &id.0)?.is_some_and(|l| l.key == key) {
            return Ok(());
        }
    }
    tx.put(Relation::Retired, key, &pack)?;
    tx.remove(Relation::Pack, key)
}
fn bump(tx: &dyn Transaction, f: &Fence) -> Result<()> {
    let mut next = f.clone();
    next.epoch += 1;
    tx.put(Relation::Authority, "owner", &next)
}
pub(crate) fn port_id(execution: &str, port: &str) -> String {
    tl_core::digest("evicted-port", [execution, port])
}
impl<S: ObjectStore> Store<S> {
    pub(crate) fn lost(&self, l: &Location) -> Result<()> {
        self.write(|tx, f| {
            let Some(pack) = tx.get::<Pack>(Relation::Pack, &l.key)? else { return Ok(()) };
            if pack.etag != l.etag {
                return Err(Error::PlanStale);
            }
            for id in &pack.ids {
                if tx
                    .get::<Location>(Relation::Location, &id.0)?
                    .is_some_and(|p| p.key == l.key && p.etag == l.etag)
                {
                    tx.remove(Relation::Location, &id.0)?;
                    propagate(tx, &id.0, true)?;
                }
            }
            tx.remove(Relation::Pack, &l.key)?;
            bump(tx, f)
        })
    }
    /// Withdraw an eligible cached output while retaining historical bytes.
    pub fn evict(&self, execution: &str, port: &str, epoch: u64) -> Result<()> {
        let _exclusive = self.readers.try_write().map_err(|_| invalid("reader holds a generation"))?;
        self.write(|tx, f| {
            if f.epoch != epoch {
                return Err(Error::PlanStale);
            }
            let root = crate::history::cached_root(tx, execution, port)?;
            if !missing(tx, &root)? {
                tx.save(Relation::Evicted, &root, &[])?;
                propagate(tx, &root, true)?;
            }
            bump(tx, f)
        })
    }
    /// Physically remove retired packs only after every location has moved.
    /// Each page remains durable until conditional deletion completes.
    pub async fn sweep(&self, owner: &mut (impl ObjectDeleter + Send)) -> Result<u64> {
        let _exclusive = self.readers.try_write().map_err(|_| invalid("reader holds a generation"))?;
        let objects = self.read(|tx, _| {
            let mut objects = Vec::new();
            for key in tx.page(Relation::Retired, "", "")? {
                let p: Pack = tx.get(Relation::Retired, &key)?.ok_or(Error::PlanStale)?;
                objects.push(ObjectMeta { key, etag: p.etag, size: p.bytes, modified_s: 0 });
            }
            Ok(objects)
        })?;
        if objects.is_empty() {
            return Ok(0);
        }
        owner.delete(&objects).await?;
        self.write(|tx, _| {
            for object in &objects {
                tx.remove(Relation::Retired, &object.key)?;
            }
            Ok(objects.iter().map(|o| o.size).sum())
        })
    }
}

impl<S: ObjectStore> Store<S> {
    /// Reconcile unacknowledged writes of a fenced owner, one bounded page
    /// at a time. Never attach an object without a committed location map.
    pub async fn recover_uploads(&self, after: &str) -> Result<Option<String>> {
        let pending = self.read(|tx, f| {
            let mut list = Vec::new();
            for key in tx.page(Relation::Upload, "", after)? {
                let (term, _) = tx.get::<(u64, u64)>(Relation::Upload, &key)?.ok_or(Error::PlanStale)?;
                list.push((key, term < f.term));
            }
            Ok(list)
        })?;
        let cursor = pending.last().map(|(key, _)| key.clone());
        for (key, fenced) in pending {
            if !fenced {
                continue;
            }
            let meta = match self.objects.head(&key).await {
                Ok(m) => Some(m),
                Err(Error::NotFound(_)) => None,
                Err(e) => return Err(e),
            };
            self.write(|tx, f| {
                let Some((term, _)) = tx.get::<(u64, u64)>(Relation::Upload, &key)? else { return Ok(()) };
                if term >= f.term || tx.lookup(Relation::Pack, &key)?.is_some() {
                    return Err(Error::PlanStale);
                }
                if let Some(m) = meta {
                    tx.put(Relation::Retired, &key, &Pack { etag: m.etag, bytes: m.size, ids: vec![] })?;
                }
                tx.remove(Relation::Upload, &key)
            })?;
        }
        Ok(cursor)
    }
}
