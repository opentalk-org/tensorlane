//! Immutable physical locations. Upload registration and attachment use
//! separate transactions. No transaction lives across a provider call.
use crate::Owner;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Result, invalid};
use tl_db::{LOCATION_BATCH, LOCATION_BYTES, Relation, Transaction, decode, encode};
use tl_pack::{Location, MIB, PAYLOAD_KINDS, Scoped};
use tl_run::ArtifactId;
use tl_storage::{Condition, Multipart, ObjectMeta, ObjectStore};
use uuid::Uuid;

mod download;
pub(crate) mod handle;
mod read;
pub(crate) use handle::Payloads;

pub fn payload_location(tx: &dyn Transaction, id: &ArtifactId) -> Result<Location> {
    tx.get(Relation::Location, &id.0)?.ok_or_else(|| Error::VersionGone("missing artifact".into()))
}

fn insert(tx: &dyn Transaction, rows: &mut Vec<(&str, Vec<u8>)>) -> Result<()> {
    if !rows.is_empty() {
        tx.insert_locations(rows)?;
        rows.clear();
    }
    Ok(())
}

async fn send(store: &Owner<impl ObjectStore>, pending: &mut Reservation, data: &[u8]) -> Result<ObjectMeta> {
    if data.len() <= 32 * MIB {
        return store.payloads.objects.put(&pending.key, data, Condition::Absent).await;
    }
    let upload = pending.begin(store).await?;
    // Keep completion in part order. Each provider also gates its transfer
    // buffers, so multiple uploads share the same physical concurrency cap.
    let size = tl_pack::blob_part_size(data.len() as u64)? as usize;
    let parts = stream::iter(0..data.len().div_ceil(size))
        .map(|i| upload.upload(i as u32 + 1, &data[i * size..data.len().min((i + 1) * size)]))
        .buffered(if upload.ordered() { 1 } else { 8 })
        .try_collect()
        .await;
    match parts {
        Ok(parts) => upload.complete(parts).await,
        Err(e) => {
            upload.abort().await?;
            Err(e)
        }
    }
}

impl Reservation {
    pub(crate) async fn begin<S: ObjectStore>(&mut self, store: &Owner<S>) -> Result<S::Upload> {
        let upload = store.payloads.objects.begin(&self.key, Condition::Absent).await?;
        self.track(store, &upload)?;
        Ok(upload)
    }

    pub fn track<S>(&mut self, store: &Owner<S>, upload: &impl Multipart) -> Result<()> {
        if let Some(id) = upload.recovery_id() {
            // Persist the provider's id before sending the first part.
            store.write(|tx, f| {
                self.check(tx, f)?;
                self.upload.2 = Some(id.to_owned());
                tx.put(Relation::Upload, &self.key, &self.upload)
            })?;
        }
        Ok(())
    }
}

impl<S: ObjectStore> Owner<S> {
    pub async fn upload(&self, kind: &str, items: &[(ArtifactId, Bytes)], replace: bool) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let len = items
            .iter()
            .try_fold(0usize, |n, (_, data)| n.checked_add(data.len()))
            .ok_or_else(|| invalid("payload length overflow"))?;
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
        let queued = tl_pack::queue_upload();
        let mut pending = self.reserve_payload(kind)?;
        drop(queued);
        let meta = tl_pack::count_upload(len as u64, send(self, &mut pending, data)).await?;
        let entries =
            items.iter().map(|(id, data)| (id, data.len() as u64, blake3::hash(data))).collect::<Vec<_>>();
        let (key, etag) = (meta.key.clone(), meta.etag.clone());
        self.write(|tx, f| pending.attach(tx, f, meta, &entries, replace))?;
        let object = if items.len() == 1 { items[0].1.clone() } else { Bytes::from(buffer) };
        self.payloads.recent.insert(&key, &etag, object);
        Ok(())
    }
    pub fn reserve_payload(&self, kind: &str) -> Result<Reservation> {
        if !PAYLOAD_KINDS.contains(&kind) {
            return Err(invalid(format!("unknown payload kind {kind}")));
        }
        let uuid = Uuid::new_v4();
        let key = format!("{}/{kind}/{uuid}", self.store());
        let hint = if kind == "blobs/packs" { uuid.as_u128() as u64 | 1 } else { 0 };
        let upload = self.write(|tx, f| {
            let upload = PendingUpload(f.term(), f.epoch(), None);
            tx.put(Relation::Upload, &key, &upload)?;
            Ok(upload)
        })?;
        Ok(Reservation { key, upload, hint, blobs: matches!(kind, "blobs/packs" | "blobs/standalone") })
    }
}

#[derive(Serialize, Deserialize)]
pub struct PendingUpload(
    pub u64,
    pub u64,
    #[serde(default, skip_serializing_if = "Option::is_none")] pub Option<String>,
);

pub struct Reservation {
    pub key: String,
    upload: PendingUpload,
    hint: u64,
    blobs: bool,
}
impl Reservation {
    pub fn key(&self) -> &str {
        &self.key
    }

    fn check(&self, tx: &dyn Transaction, f: &crate::owner::Fence) -> Result<()> {
        if self.upload.0 != f.term()
            || self.upload.1 != f.epoch()
            || tx.lookup(Relation::Upload, &self.key)? != Some(encode(&self.upload)?)
        {
            return Err(Error::PlanStale);
        }
        Ok(())
    }
    pub fn retire(self, tx: &dyn Transaction, f: &crate::owner::Fence, meta: ObjectMeta) -> Result<()> {
        self.check(tx, f)?;
        if meta.key != self.key || meta.etag.is_empty() {
            return Err(Error::PlanStale);
        }
        tx.put(
            Relation::Retired,
            &self.key,
            &crate::links::PackRecord {
                etag: meta.etag,
                generation: meta.generation,
                bytes: meta.size,
                ids: Vec::new(),
                eligible_at: Some(crate::run::unix_now().saturating_add(tl_run::MIN_ORPHAN_GRACE_S)),
            },
        )?;
        tx.remove(Relation::Upload, &self.key)
    }

    pub fn attach(
        self,
        tx: &dyn Transaction,
        f: &crate::owner::Fence,
        meta: ObjectMeta,
        items: &[(&ArtifactId, u64, blake3::Hash)],
        replace: bool,
    ) -> Result<()> {
        self.check(tx, f)?;
        let Self { key, hint, blobs, .. } = self;
        if meta.key != key || meta.etag.is_empty() {
            return Err(Error::PlanStale);
        }
        let mut replaced = tl_core::Set::new();
        let mut live = Vec::new();
        let mut offset = 0u64;

        // Compaction can move one ID several times. Each replacement must
        // see the generation written by its predecessor.
        let batch = !replace && items.len() > 1;
        for group in items.chunks(LOCATION_BATCH) {
            let mut known = tl_core::Set::new();
            let mut lost = [false; LOCATION_BATCH];
            if batch {
                let ids = group.iter().map(|(id, ..)| id.0.as_str()).collect::<Vec<_>>();
                tx.resolve_locations(&ids, Some(&mut lost[..group.len()]), &mut |i, body| {
                    decode::<Location>(body)?;
                    known.insert(ids[i]);
                    Ok(())
                })?;
            }
            let mut rows = Vec::new();
            let mut size = 0;
            for (i, &(id, len, checksum)) in group.iter().enumerate() {
                let start = offset;
                offset = offset.checked_add(len).ok_or(Error::PlanStale)?;
                let generation = if batch {
                    if !known.insert(id.0.as_str()) {
                        continue;
                    }
                    if lost[i] {
                        crate::links::restore(tx, id)?;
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
                    crate::links::restore(tx, id)?;
                    1
                };
                live.push(id.clone());
                let mut loc = Location {
                    key: key.clone(),
                    etag: meta.etag.clone(),
                    offset: start,
                    len,
                    checksum: checksum.to_hex().to_string(),
                    generation,
                    hint,
                    blob_binding: None,
                };
                if blobs {
                    loc.blob_binding = Some(loc.binding(f.id(), id));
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
        if offset != meta.size {
            return Err(Error::PlanStale);
        }
        let pack = crate::links::PackRecord {
            etag: meta.etag,
            generation: meta.generation,
            bytes: meta.size,
            ids: live,
            eligible_at: None,
        };
        let relation = if pack.ids.is_empty() { Relation::Retired } else { Relation::Pack };
        tx.put(relation, &key, &pack)?;
        for old in replaced {
            crate::links::retire_pack(tx, &old)?
        }
        tx.remove(Relation::Upload, &key)
    }
}
