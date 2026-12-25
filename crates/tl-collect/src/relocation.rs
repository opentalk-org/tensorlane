//! Only a trusted assignment can read surviving ranges. Verify the destination
//! through fresh read-only grants before swapping any live locations.
use crate::collector::Collector;
use futures::future::BoxFuture;
use tl_core::{Error, Result};
use tl_pack::{Location, PackCopy, PackGrant, ReadGrant, WriteGrant};
use tl_run::ArtifactId;
use tl_storage::ObjectStore;

pub(super) type Relocate = dyn Fn(PackCopy) -> BoxFuture<'static, Result<Option<String>>> + Send + Sync;

impl<S: ObjectStore> Collector<'_, S> {
    pub(super) async fn relocate(
        self,
        worker: &Relocate,
        kind: &str,
        live: &[(ArtifactId, Location)],
    ) -> Result<()> {
        let mut start = 0;
        while start < live.len() {
            let mut size = 0u64;
            let mut entries = Vec::new();
            let mut reads = Vec::new();
            for (id, loc) in live[start..].iter().take(256) {
                let total = size.checked_add(loc.len).ok_or(Error::PlanStale)?;
                if total > 32 << 20 && !entries.is_empty() {
                    break;
                }
                size = total;
                let digest = blake3::Hash::from_hex(&loc.checksum).map_err(|_| Error::PlanStale)?;
                entries.push((id, loc.len, digest));
                if loc.len == 0 {
                    if digest != blake3::hash(&[]) {
                        return Err(Error::PlanStale);
                    }
                    continue;
                }
                let end = loc.offset.checked_add(loc.len).ok_or(Error::PlanStale)?;
                reads.push(ReadGrant::extent(self.owner.payloads().objects(), loc, loc.offset..end)?);
            }
            let pending = self.owner.reserve_payload(kind)?;
            let end = start + entries.len();
            let key = pending.key().to_owned();
            let result = async {
                let grant = WriteGrant::issue(self.owner.payloads().objects(), pending.key(), size)?;
                let write = Some(PackGrant::contiguous(grant, reads.len()));
                let tag = worker(PackCopy { reads, write }).await?.ok_or(Error::PlanStale)?;
                let meta = self.owner.payloads().objects().head(pending.key()).await?;
                if tag != meta.etag || size != meta.size || meta.generation.is_none() {
                    return Err(Error::PlanStale);
                }
                let mut reads = Vec::new();
                let mut offset = 0;
                for (_, len, digest) in &entries {
                    if *len != 0 {
                        reads.push(ReadGrant::issue(
                            self.owner.payloads().objects(),
                            pending.key(),
                            &tag,
                            offset..offset + len,
                            digest.to_hex().to_string(),
                        )?);
                        offset += len;
                    }
                }
                if let Err(error) = worker(PackCopy { reads, write: None })
                    .await
                    .and_then(|tag| if tag.is_none() { Ok(()) } else { Err(Error::PlanStale) })
                {
                    self.owner.write(|tx, f| pending.retire(tx, f, meta))?;
                    return Err(error);
                }
                self.owner.write(|tx, f| {
                    for (id, loc) in &live[start..end] {
                        if &tl_owner::payload_location(tx, id)? != loc {
                            return Err(Error::PlanStale);
                        }
                    }
                    pending.attach(tx, f, meta, &entries, true)
                })
            }
            .await;
            if let Err(error) = result {
                // Invalidate this pending receipt before permitting GC to
                // classify it. A disconnected worker can still finish its PUT.
                self.owner.write(|tx, f| {
                    use tl_db::Relation::Upload;
                    let Some(record) = tx.get::<tl_owner::PendingUpload>(Upload, &key)? else {
                        return Ok(());
                    };
                    if record.0 != f.term() || record.2.is_some() {
                        return Err(Error::PlanStale);
                    }
                    tx.put(Upload, &format!("uncertain/{key}"), &record)?;
                    tx.remove(Upload, &key)
                })?;
                return Err(error);
            }
            start = end;
        }
        Ok(())
    }
}
