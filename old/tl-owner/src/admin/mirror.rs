//! Create a separate failure domain by rebinding only an offline copy.
//! Never reuse a destination object based on its name or size alone.
use crate::{admin::Admin, links::PackRecord, owner::Fence};
use std::path::Path;
use tl_core::{Error, Result, invalid};
use tl_db::{Database, Relation, Sqlite};
use tl_pack::Location;
use tl_storage::{Condition, Multipart, ObjectMeta, ObjectStore, Read};

async fn transfer(
    source: &impl ObjectStore,
    target: &impl ObjectStore,
    key: &str,
    pack: &PackRecord,
) -> Result<(String, Option<String>)> {
    let mut existing = match target.head(key).await {
        Ok(meta) if meta.key == key && meta.size == pack.bytes => Some(meta),
        Ok(_) => return Err(invalid("conflicting destination generation")),
        Err(Error::NotFound(_)) => None,
        Err(e) => return Err(e),
    };
    let chunk = tl_pack::blob_part_size(pack.bytes)?;
    let mut parts = Vec::new();
    let upload = if existing.is_none() && pack.bytes > chunk {
        Some(target.begin(key, Condition::Absent).await?)
    } else {
        None
    };
    let mut expected = blake3::Hasher::new();
    let mut offset = 0;
    while offset < pack.bytes {
        let end = pack.bytes.min(offset + chunk);
        let read = Read { key, range: Some(offset..end), if_match: Some(&pack.etag) };
        let bytes = source.get(read).await?;
        if bytes.len() as u64 != end - offset {
            return Err(Error::PlanStale);
        }
        expected.update(&bytes);
        if let Some(upload) = &upload {
            parts.push(upload.upload(parts.len() as u32 + 1, &bytes).await?);
        } else if existing.is_none() {
            existing = Some(target.put(key, &bytes, Condition::Absent).await?);
        }
        offset = end;
    }
    let ObjectMeta { key: returned, etag, size, generation, .. } = match upload {
        Some(upload) => upload.complete(parts).await?,
        None => existing.ok_or_else(|| invalid("empty mirror object"))?,
    };
    if returned != key || size != pack.bytes || etag.is_empty() {
        return Err(Error::PlanStale);
    }
    let mut observed = blake3::Hasher::new();
    offset = 0;
    while offset < size {
        let end = size.min(offset + chunk);
        let read = Read { key, range: Some(offset..end), if_match: Some(&etag) };
        let bytes = target.get(read).await?;
        if bytes.len() as u64 != end - offset {
            return Err(Error::PlanStale);
        }
        observed.update(&bytes);
        offset = end;
    }
    if expected.finalize() != observed.finalize() {
        return Err(invalid("mirrored payload mismatch"));
    }
    Ok((etag, generation))
}

/// Source ETag and generation, then the verified destination ETag and generation.
type Mirrored = (String, Option<String>, String, Option<String>);

impl<S: ObjectStore> Admin<'_, S> {
    /// Repeated copies to one independent bucket cost a HEAD per unchanged
    /// pack. Reuse a byte-verified copy only while both generations still match.
    async fn mirrored(
        self,
        target: &S,
        namespace: &str,
        key: &str,
        pack: &PackRecord,
    ) -> Result<(String, Option<String>)> {
        let proof = format!("copied/{namespace}/{key}");
        if let Some((etag, source, tag, generation)) =
            self.owner.read(|tx, _| tx.get::<Mirrored>(Relation::Authority, &proof))?
            && (&etag, &source) == (&pack.etag, &pack.generation)
            && let Ok(meta) = target.head(key).await
            && (meta.key.as_str(), meta.size, &meta.etag, &meta.generation)
                == (key, pack.bytes, &tag, &generation)
        {
            return Ok((tag, generation));
        }
        let (tag, generation) = transfer(&self.owner.payloads.objects, target, key, pack).await?;
        let record: Mirrored = (pack.etag.clone(), pack.generation.clone(), tag.clone(), generation.clone());
        self.owner.write(|tx, _| tx.put(Relation::Authority, &proof, &record))?;
        Ok((tag, generation))
    }

    pub async fn mirror_snapshot(self, dir: &Path, target: &S, watermark: &str) -> Result<()> {
        let namespace = target.namespace().ok_or_else(|| invalid("mirror requires a named bucket"))?;
        if Some(namespace) == self.owner.payloads.objects.namespace() {
            return Err(invalid("mirror requires a different bucket"));
        }
        let _readers = self.owner.readers.read().await;
        self.backup_snapshot(dir)?;
        let db = Sqlite::connect(dir, false)?;
        let owner: Fence = db.transaction(false, |tx| {
            if !tx.page(Relation::Upload, "", "")?.is_empty() {
                return Err(invalid("finish upload recovery before mirroring"));
            }
            Fence::load(tx)?.ok_or(Error::PlanStale)
        })?;
        let mut after = String::new();
        loop {
            let keys = db.transaction(false, |tx| tx.page(Relation::Pack, "", &after))?;
            if keys.is_empty() {
                break;
            }
            for key in keys {
                let mut pack: PackRecord = db.transaction(false, |tx| {
                    if tx.lookup(Relation::Authority, &format!("backup/{key}/{watermark}"))?.is_none() {
                        return Err(Error::PlanStale);
                    }
                    tx.get(Relation::Pack, &key)?.ok_or(Error::PlanStale)
                })?;
                let (tag, generation) = self.mirrored(target, namespace, &key, &pack).await?;
                db.transaction(true, |tx| {
                    for id in &pack.ids {
                        let Some(mut loc) = tx.get::<Location>(Relation::Location, &id.0)? else { continue };
                        if loc.key != key {
                            continue;
                        }
                        super::backup::check_extent(owner.id(), id, &pack, &loc)?;
                        loc.etag.clone_from(&tag);
                        if loc.blob_binding.is_some() {
                            loc.blob_binding = Some(loc.binding(owner.id(), id));
                        }
                        tx.put(Relation::Location, &id.0, &loc)?;
                    }
                    let marker = format!("compact/{key}");
                    if let Some(expected) = tx.get::<String>(Relation::Authority, &marker)? {
                        if expected != pack.etag {
                            return Err(Error::PlanStale);
                        }
                        tx.put(Relation::Authority, &marker, &tag)?;
                    }
                    pack.etag = tag;
                    pack.generation = generation;
                    tx.put(Relation::Pack, &key, &pack)
                })?;
                after = key;
            }
        }
        // A deletion authorized against the source provider must never be
        // replayed in the destination bucket, even if ETags coincide.
        db.transaction(true, |tx| {
            let previous =
                tx.get::<String>(Relation::Authority, "payload-location")?.ok_or(Error::PlanStale)?;
            tx.put(Relation::Authority, &format!("mirrored/{watermark}"), &previous)?;
            let mut cursor = String::new();
            loop {
                let retired = tx.page(Relation::Retired, "", &cursor)?;
                if retired.is_empty() {
                    break;
                }
                for key in retired {
                    let bytes = tx.lookup(Relation::Retired, &key)?.ok_or(Error::PlanStale)?;
                    tx.save(Relation::Authority, &format!("mirrored/{watermark}/{key}"), &bytes)?;
                    tx.remove(Relation::Retired, &key)?;
                    cursor = key;
                }
            }
            tx.put(Relation::Authority, "payload-zone", &target.zone())?;
            tx.put(Relation::Authority, "payload-location", &namespace)
        })
    }
}
