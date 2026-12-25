//! Reverse edges go from payload to block to radix ancestors to table.
//! Only a zero/nonzero transition propagates beyond a shared ancestor.
use crate::{collector::Collector, relocation};
use tl_core::{Error, Result};
use tl_db::Relation;
use tl_owner::{PackRecord, PendingUpload};
use tl_pack::Scoped;
use tl_storage::{ObjectDeleter, ObjectMeta, ObjectStore};

impl<S: ObjectStore> Collector<'_, S> {
    fn retired(self, after: &str, recovering: bool) -> Result<Vec<ObjectMeta>> {
        let now = tl_owner::unix_now();
        let mut cursor = after.to_string();
        let extra = self.gc_policy(None)?.grace_s() - tl_run::MIN_ORPHAN_GRACE_S;
        loop {
            let (page, more) = self.owner.read(|tx, _| {
                let mut objects = Vec::new();
                let keys = tx.page(Relation::Retired, "", &cursor)?;
                for key in &keys {
                    let p: PackRecord = tx.get(Relation::Retired, key)?.ok_or(Error::PlanStale)?;
                    if recovering
                        && self.owner.payloads().objects().namespace().is_some()
                        && p.generation.is_none()
                    {
                        continue;
                    }
                    if !key.starts_with(&format!("{}/", self.owner.store()))
                        || tx.lookup(Relation::Pack, key)?.is_some()
                        || tx.lookup(Relation::Upload, key)?.is_some()
                    {
                        return Err(Error::PlanStale);
                    }
                    if p.eligible_at.is_none_or(|t| t.saturating_add(extra) <= now)
                        && !tl_owner::pinned_by_backup(tx, key)?
                    {
                        objects.push(ObjectMeta {
                            key: key.clone(),
                            etag: p.etag,
                            generation: p.generation,
                            size: p.bytes,
                            modified_s: 0,
                        });
                    }
                }
                Ok((objects, keys.into_iter().last()))
            })?;
            let Some(last) = more.filter(|_| page.is_empty()) else { return Ok(page) };
            cursor = last;
        }
    }
}

impl<S: ObjectStore> Collector<'_, S> {
    pub fn retired_bytes(self) -> Result<u64> {
        let mut after = String::new();
        let mut total = 0u64;
        loop {
            let page = self.retired(&after, false)?;
            let Some(last) = page.last() else { return Ok(total) };
            after.clone_from(&last.key);
            for object in page {
                total = total.checked_add(object.size).ok_or(Error::PlanStale)?;
            }
        }
    }

    pub async fn drain(self, owner: &Cleanup) -> Result<u64> {
        self.cleanup(owner, false).await
    }
}

impl<S: ObjectStore> Collector<'_, S> {
    /// Startup retries queued deletions. Legacy unversioned receipts can
    /// never authorize deletes, and late uploads wait for explicit GC.
    pub async fn recover_cleanup(self, owner: &Cleanup) -> Result<u64> {
        self.cleanup(owner, true).await
    }

    async fn cleanup(self, owner: &Cleanup, recovering: bool) -> Result<u64> {
        let mut guard = owner.delete.lock().await;
        if guard.namespace() != self.owner.payloads().objects().namespace() {
            return Err(Error::PlanStale);
        }
        let local = self.owner.payloads().objects().namespace().is_none();
        if local || !recovering {
            self.compact_pending(owner.worker.as_deref()).await?;
        }
        if !local && !recovering {
            let mut cursor = String::new();
            while let Some(next) = self.recover_page(&cursor, true).await? {
                cursor = next;
            }
        }
        let mut total = 0u64;
        while let Some(bytes) = self.sweep_page(&mut *guard, recovering).await? {
            total = total.checked_add(bytes).ok_or(Error::PlanStale)?;
        }
        Ok(total)
    }

    pub async fn sweep(self, owner: &mut (impl ObjectDeleter + Send)) -> Result<u64> {
        Ok(self.sweep_page(owner, false).await?.unwrap_or_default())
    }

    /// Retired keys are never reused. Release the reader fence before I/O.
    async fn sweep_page(
        self,
        owner: &mut (impl ObjectDeleter + Send),
        recovering: bool,
    ) -> Result<Option<u64>> {
        if owner.namespace() != self.owner.payloads().objects().namespace() {
            return Err(Error::PlanStale);
        }
        let objects = {
            let _exclusive = self.owner.exclusive()?;
            self.retired("", recovering)?
        };
        if objects.is_empty() {
            return Ok(None);
        }
        let bytes = owner.delete(&objects).await?;
        self.owner.write(|tx, _| {
            for object in &objects {
                tx.remove(Relation::Retired, &object.key)?;
            }
            Ok(Some(bytes))
        })
    }
}

/// A sole deletion capability retained by the owning project.
pub struct Cleanup {
    delete: tokio::sync::Mutex<tl_storage::Delete>,
    worker: Option<Box<relocation::Relocate>>,
}

impl Cleanup {
    pub fn new(delete: tl_storage::Delete) -> Self {
        Self { delete: tokio::sync::Mutex::new(delete), worker: None }
    }

    pub fn with_worker(mut self, worker: Box<relocation::Relocate>) -> Self {
        self.worker = Some(worker);
        self
    }
}

impl<S: ObjectStore> Collector<'_, S> {
    /// Reconcile unacknowledged writes of a fenced owner, one bounded page
    /// at a time. Never attach an object without a committed location map.
    pub async fn recover_uploads(self, after: &str) -> Result<Option<String>> {
        self.recover_page(after, false).await
    }

    async fn recover_page(self, after: &str, uncertain: bool) -> Result<Option<String>> {
        use futures::{StreamExt, TryStreamExt, stream};
        let prefix = if uncertain { "uncertain/" } else { "" };
        let (keys, cursor) = self.owner.read(|tx, f| {
            let page = tx.page(Relation::Upload, &format!("{prefix}{}/", self.owner.store()), after)?;
            let cursor = page.last().cloned();
            let mut keys = Vec::new();
            for key in page {
                let PendingUpload(term, _, id) = tx.get(Relation::Upload, &key)?.ok_or(Error::PlanStale)?;
                if term < f.term() || (uncertain && term == f.term()) {
                    keys.push((key[prefix.len()..].to_string(), id));
                }
            }
            Ok((keys, cursor))
        })?;
        if keys.is_empty() {
            return Ok(cursor);
        }
        // Probes cannot publish. Run independent requests within the
        // provider's transfer budget, then reconcile this page atomically.
        let checked = stream::iter(keys)
            .map(|(key, id)| async move {
                let meta = match self.owner.payloads().objects().head(&key).await {
                    Ok(m) => Some(m),
                    Err(Error::NotFound(_)) => {
                        if let Some(id) = id {
                            self.owner.payloads().objects().r2()?.abort_upload(&key, &id).await?;
                        }
                        None
                    }
                    Err(e) => return Err(e),
                };
                Ok((key, meta))
            })
            .buffered(4)
            .try_collect::<Vec<_>>()
            .await?;
        self.owner.write(|tx, f| {
            for (key, meta) in checked {
                let record = format!("{prefix}{key}");
                let Some(PendingUpload(term, epoch, _)) = tx.get(Relation::Upload, &record)? else {
                    continue;
                };
                if term > f.term()
                    || (!uncertain && term == f.term())
                    || (uncertain && tx.lookup(Relation::Upload, &key)?.is_some())
                    || tx.lookup(Relation::Pack, &key)?.is_some()
                    || tx.lookup(Relation::Retired, &key)?.is_some()
                {
                    return Err(Error::PlanStale);
                }
                if let Some(m) = meta {
                    tx.put(
                        Relation::Retired,
                        &key,
                        &PackRecord {
                            etag: m.etag,
                            generation: m.generation,
                            bytes: m.size,
                            ids: vec![],
                            eligible_at: Some(
                                tl_owner::unix_now().saturating_add(tl_run::MIN_ORPHAN_GRACE_S),
                            ),
                        },
                    )?;
                } else if uncertain {
                    // A missing object does not establish that an in-flight
                    // upload or resumable session can never finish.
                    continue;
                } else if self.owner.payloads().objects().namespace().is_some() {
                    // A remote PUT can become visible after this HEAD, even
                    // though its owner is dead. Preserve the reservation for
                    // GC outside the active prefix. Never re-probe it on hits.
                    tx.put(Relation::Upload, &format!("uncertain/{key}"), &(term, epoch))?;
                }
                tx.remove(Relation::Upload, &record)?;
            }
            Ok(())
        })?;
        Ok(cursor)
    }
}
