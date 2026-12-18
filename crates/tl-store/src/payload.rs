//! Immutable physical locations. Upload registration and attachment use
//! separate transactions. No transaction lives across a provider call.
use crate::{
    Scoped, Store,
    db::{Relation, Transaction},
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Result, invalid};
use tl_run::ArtifactId;
use tl_storage::{Condition, Multipart, ObjectMeta, ObjectStore, Read};
use uuid::Uuid;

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
}
pub(crate) fn location(tx: &dyn Transaction, id: &ArtifactId) -> Result<Location> {
    tx.get(Relation::Location, &id.0)?.ok_or_else(|| Error::VersionGone("missing artifact".into()))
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
        let uuid = Uuid::new_v4();
        let key = format!("{}/{kind}/{uuid}", self.store());
        let hint = if kind == "blobs/packs" { uuid.as_u128() as u64 | 1 } else { 0 };
        let epoch = self.write(|tx, f| {
            tx.put(Relation::Upload, &key, &(f.term, f.epoch))?;
            Ok(f.epoch)
        })?;
        let len = items.iter().map(|(_, data)| data.len()).sum::<usize>();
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
            let mut offset = 0;
            for ((id, bytes), checksum) in items.iter().zip(hashes) {
                let prior: Option<Location> = tx.get(Relation::Location, &id.0)?;
                let len = bytes.len() as u64;
                if replace || prior.is_none() {
                    if let Some(p) = &prior {
                        replaced.insert(p.key.clone());
                    }
                    // Moving an intact column does not restore a missing blob it references.
                    if prior.is_none() {
                        crate::availability::restore(tx, id)?;
                    }
                    live.push(id.clone());
                    let loc = Location {
                        key: key.clone(),
                        etag: meta.etag.clone(),
                        offset,
                        len,
                        checksum,
                        generation: prior.map_or(1, |p| p.generation + 1),
                        hint,
                    };
                    tx.put(Relation::Location, &id.0, &loc)?;
                }
                offset += len;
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
            let until = (pos + 16 * MIB as u64).min(end);
            let read = Read { key: &l.key, if_match: Some(&l.etag), range: Some(pos..until) };
            let chunk = match self.objects.get(read).await {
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
