//! Immutable physical locations. Upload registration and attachment use
//! separate transactions. No transaction lives across a provider call.
use crate::{
    Scoped, Store,
    db::{LOCATION_BATCH, LOCATION_BYTES, Relation, Transaction, decode, encode},
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Result, digest, invalid};
use tl_run::{ArtifactId, StoreId};
use tl_storage::{Condition, Multipart, ObjectMeta, ObjectStore, Read};
use uuid::Uuid;

#[cfg(test)]
#[path = "tests/locations.rs"]
mod tests;

pub(crate) const MIB: usize = 1024 * 1024;
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Location {
    pub key: String,
    pub etag: String,
    pub offset: u64,
    pub len: u64,
    pub checksum: Hash,
    pub generation: u64,
    pub hint: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blob_binding: Option<Hash>,
}
impl Location {
    // A subrange cannot be checked against the whole blob checksum. Protect
    // the authoritative extent independently of the descriptor's pack hint.
    pub(crate) fn binding(&self, store: &StoreId, id: &ArtifactId) -> Hash {
        digest(
            "blob-location-v1",
            [
                store.0.as_bytes(),
                id.0.as_bytes(),
                self.key.as_bytes(),
                self.etag.as_bytes(),
                &self.offset.to_le_bytes(),
                &self.len.to_le_bytes(),
                self.checksum.as_bytes(),
                &self.generation.to_le_bytes(),
            ],
        )
    }
}
pub(crate) fn location(tx: &dyn Transaction, id: &ArtifactId) -> Result<Location> {
    tx.get(Relation::Location, &id.0)?.ok_or_else(|| Error::VersionGone("missing artifact".into()))
}

fn insert(tx: &dyn Transaction, rows: &mut Vec<(&str, Vec<u8>)>) -> Result<()> {
    if !rows.is_empty() {
        tx.insert_locations(rows)?;
        rows.clear();
    }
    Ok(())
}

async fn send(store: &impl ObjectStore, key: &str, data: &[u8]) -> Result<ObjectMeta> {
    if data.len() <= 32 * MIB {
        return store.put(key, data, Condition::Absent).await;
    }
    let upload = store.begin(key, Condition::Absent).await?;
    let mut parts = Vec::new();
    for (i, chunk) in data.chunks(16 * MIB).enumerate() {
        match upload.upload(i as u32 + 1, chunk).await {
            Ok(part) => parts.push(part),
            Err(e) => {
                upload.abort().await?;
                return Err(e);
            }
        }
    }
    upload.complete(parts).await
}
impl<S: ObjectStore> Store<S> {
    pub(crate) async fn upload(
        &self,
        kind: &str,
        items: &[(ArtifactId, Bytes)],
        replace: bool,
    ) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let len = items
            .iter()
            .try_fold(0usize, |n, (_, data)| n.checked_add(data.len()))
            .ok_or_else(|| invalid("payload length overflow"))?;
        let uuid = Uuid::new_v4();
        let key = format!("{}/{kind}/{uuid}", self.store());
        let hint = if kind == "blobs/packs" { uuid.as_u128() as u64 | 1 } else { 0 };
        let epoch = self.write(|tx, f| {
            tx.put(Relation::Upload, &key, &(f.term, f.epoch))?;
            Ok(f.epoch)
        })?;
        let mut buffer = Vec::new();
        let data = if items.len() == 1 {
            items[0].1.as_ref()
        } else {
            if len > 128 * MIB {
                return Err(invalid("payload exceeds pack budget"));
            }
            buffer.reserve(len);
            for (_, bytes) in items {
                buffer.extend_from_slice(bytes)
            }
            &buffer
        };
        let meta = send(&self.objects, &key, data).await?;
        if meta.key != key || meta.size != len as u64 || meta.etag.is_empty() {
            return Err(Error::PlanStale);
        }
        let hashes =
            items.iter().map(|(_, data)| blake3::hash(data).to_hex().to_string()).collect::<Vec<_>>();
        self.write(|tx, f| {
            if f.epoch != epoch || tx.get::<(u64, u64)>(Relation::Upload, &key)? != Some((f.term, epoch)) {
                return Err(Error::PlanStale);
            }
            let mut replaced = tl_core::Set::new();
            let mut live = Vec::new();
            let mut offset = 0u64;
            let mut hashes = hashes.into_iter();
            // Compaction can move one ID several times. Each replacement must
            // see the generation written by its predecessor.
            let batch = !replace && items.len() > 1;
            for group in items.chunks(LOCATION_BATCH) {
                let mut known = tl_core::Set::new();
                let mut lost = [false; LOCATION_BATCH];
                if batch {
                    let ids = group.iter().map(|(id, _)| id.0.as_str()).collect::<Vec<_>>();
                    tx.resolve_locations(&ids, Some(&mut lost[..group.len()]), &mut |i, body| {
                        decode::<Location>(body)?;
                        known.insert(ids[i]);
                        Ok(())
                    })?;
                }
                let mut rows = Vec::new();
                let mut size = 0;
                for (i, ((id, bytes), checksum)) in group.iter().zip(&mut hashes).enumerate() {
                    let start = offset;
                    let len = bytes.len() as u64;
                    offset = offset.checked_add(len).ok_or(Error::PlanStale)?;
                    let generation = if batch {
                        if !known.insert(id.0.as_str()) {
                            continue;
                        }
                        if lost[i] {
                            crate::availability::restore(tx, id)?;
                        }
                        1
                    } else if let Some(p) = tx.get::<Location>(Relation::Location, &id.0)? {
                        if !replace {
                            continue;
                        }
                        // Moving an intact column cannot restore a missing dependency.
                        replaced.insert(p.key);
                        p.generation.checked_add(1).ok_or(Error::PlanStale)?
                    } else {
                        crate::availability::restore(tx, id)?;
                        1
                    };
                    live.push(id.clone());
                    let mut loc = Location {
                        key: key.clone(),
                        etag: meta.etag.clone(),
                        offset: start,
                        len,
                        checksum,
                        generation,
                        hint,
                        blob_binding: None,
                    };
                    if matches!(kind, "blobs/packs" | "blobs/standalone") {
                        loc.blob_binding = Some(loc.binding(&f.id, id));
                    }
                    if batch {
                        let body = encode(&loc)?;
                        if size + body.len() > LOCATION_BYTES {
                            insert(tx, &mut rows)?;
                            size = 0;
                        }
                        size += body.len();
                        rows.push((id.0.as_str(), body));
                    } else {
                        tx.put(Relation::Location, &id.0, &loc)?;
                    }
                }
                insert(tx, &mut rows)?;
            }
            let pack = crate::availability::Pack { etag: meta.etag, bytes: meta.size, ids: live };
            let relation = if pack.ids.is_empty() { Relation::Retired } else { Relation::Pack };
            tx.put(relation, &key, &pack)?;
            for old in replaced {
                crate::availability::retire(tx, &old)?
            }
            tx.remove(Relation::Upload, &key)
        })
    }
    pub(crate) async fn ranges(&self, locations: &[Location]) -> Result<Vec<Bytes>> {
        let mut order: Vec<_> = (0..locations.len()).collect();
        order.sort_by_key(|i| (&locations[*i].key, locations[*i].offset));
        let mut result = vec![Bytes::new(); order.len()];
        let mut cursor = 0;
        while cursor < order.len() {
            let start = cursor;
            let first = &locations[order[cursor]];
            let mut end = first.offset;
            while cursor < order.len() {
                let next = &locations[order[cursor]];
                if next.key != first.key || next.etag != first.etag || next.offset > end {
                    break;
                }
                end = end.max(next.offset.checked_add(next.len).ok_or(Error::PlanStale)?);
                cursor += 1;
            }
            let bytes = self.read_extent(first, first.offset, end).await?;
            if bytes.len() as u64 != end - first.offset {
                return Err(Error::PlanStale);
            }
            for &i in &order[start..cursor] {
                let l = &locations[i];
                let pos = (l.offset - first.offset) as usize;
                let slice = bytes.slice(pos..pos + l.len as usize);
                if blake3::hash(&slice).to_hex().as_str() != l.checksum {
                    self.lost(l)?;
                    return Err(invalid("payload checksum mismatch"));
                }
                result[i] = slice;
            }
        }
        Ok(result)
    }
    pub(crate) async fn read_extent(&self, l: &Location, start: u64, end: u64) -> Result<Bytes> {
        let mut pos = start;
        let mut bytes = Vec::new();
        while pos < end {
            let until = pos + (end - pos).min(16 * MIB as u64);
            let read = Read { key: &l.key, if_match: Some(&l.etag), range: Some(pos..until) };
            self.check_grants()?;
            let response = self.objects.get(read).await;
            self.check_grants()?;
            let chunk = match response {
                Ok(b) if b.len() as u64 == until - pos => b,
                Ok(_) | Err(Error::NotFound(_) | Error::PlanStale | Error::VersionGone(_)) => {
                    self.lost(l)?;
                    return Err(Error::VersionGone("missing physical generation".into()));
                }
                Err(e) => return Err(e),
            };
            if pos == start && until == end {
                return Ok(Bytes::from(chunk));
            }
            bytes.extend_from_slice(&chunk);
            pos = until;
        }
        Ok(Bytes::from(bytes))
    }
}
