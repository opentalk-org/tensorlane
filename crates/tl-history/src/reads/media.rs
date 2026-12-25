//! Grant ranges only for handles observed by a trusted projected scan.
//! SQL output alone, even from a signed-in client, cannot authorize a blob.
use crate::{
    history::history,
    reads::{Arc, Error, Map, Result, query::QueryAccess},
};
use bytes::Bytes;
use futures::future::BoxFuture;
use std::{ops::Range, sync::Mutex};
use tl_core::{invalid, runtime};
use tl_pack::MediaRange;

type Sign = dyn Fn([u8; 52], Range<u64>) -> Result<(crate::reads::ReadSnapshot, MediaRange)> + Send + Sync;
type Join = dyn Fn(Range<u64>) -> Result<(crate::reads::ReadSnapshot, MediaRange)> + Send + Sync;

#[derive(Clone)]
pub enum MediaReader {
    Local(Arc<dyn Fn(Range<u64>) -> BoxFuture<'static, Result<Bytes>> + Send + Sync>),
    Joined(Arc<Join>),
}

#[derive(Clone, Default)]
pub struct MediaGrant {
    local: Arc<Mutex<Map<[u8; 52], MediaReader>>>,
    signed: Arc<std::sync::OnceLock<Arc<Sign>>>,
}

impl MediaGrant {
    pub fn claim(&self, data: &[u8]) -> Result<(u64, MediaReader)> {
        let id: [u8; 52] = data.try_into().map_err(|_| Error::PlanStale)?;
        let read = if let Some(sign) = self.signed.get().cloned() {
            MediaReader::Joined(Arc::new(move |range| sign(id, range)))
        } else {
            self.local
                .lock()
                .map_err(runtime)?
                .get(&id)
                .cloned()
                .ok_or_else(|| Error::PermissionDenied("media outside projection".into()))?
        };
        Ok((u64::from_le_bytes(id[44..].try_into().unwrap()), read))
    }

    pub(super) fn authorize<S: tl_storage::ObjectStore + Clone + 'static>(
        &self,
        access: &QueryAccess<S>,
        approved: tl_core::Set<String>,
    ) -> Result<()> {
        let store = access.store.clone();
        let base = &access._snapshot.base.manifest;
        let (branch, commit) = (base.branch.clone(), base.id.clone());
        self.signed
            .set(Arc::new(move |id, range| {
                let reader = history(&store).read_at(&branch, Some(&commit), false)?;
                let digest = blake3::Hash::from_bytes(id[..32].try_into().unwrap()).to_hex().to_string();
                let artifact = tl_run::ArtifactId(digest);
                let len = u64::from_le_bytes(id[44..].try_into().unwrap());
                if range.start >= range.end || range.end > len || range.end - range.start > 1 << 20 {
                    return Err(invalid("invalid preview range"));
                }
                let loc = store.read(|tx, f| {
                    tl_owner::authorize_blob(tx, &approved, &Default::default(), &artifact.0)?;
                    let loc = tl_owner::payload_location(tx, &artifact)?;
                    tl_owner::check_blob(&loc, f.id(), &artifact, len)?;
                    Ok(loc)
                })?;
                let range = loc.offset.checked_add(range.start).ok_or(Error::PlanStale)?
                    ..loc.offset.checked_add(range.end).ok_or(Error::PlanStale)?;
                let grant = tl_pack::ReadGrant::issue(
                    store.payloads().objects(),
                    &loc.key,
                    &loc.etag,
                    range,
                    loc.checksum,
                )?;
                Ok((reader, MediaRange(grant)))
            }))
            .map_err(|_| Error::PlanStale)
    }

    pub(super) fn observe<S: tl_storage::ObjectStore + Clone + 'static>(
        &self,
        store: &tl_owner::Owner<S>,
        version: &(String, String),
        batch: &arrow_array::RecordBatch,
    ) -> Result<()> {
        let mut files = self.local.lock().map_err(runtime)?;
        for data in batch.columns().iter().flat_map(tl_columns::visible_blobs) {
            let id: [u8; 52] = data.try_into().map_err(|_| Error::PlanStale)?;
            if files.contains_key(&id) {
                continue;
            }
            if files.len() >= 65536 {
                return Err(invalid("media grant limit exceeded"));
            }
            let (store, version) = (store.clone(), version.clone());
            files.insert(
                id,
                MediaReader::Local(Arc::new(move |range| {
                    let (store, (branch, commit)) = (store.clone(), version.clone());
                    Box::pin(async move {
                        // Do not keep a catalog reader lock across browser think time.
                        let _reader = history(&store).read_at(&branch, Some(&commit), false)?;
                        store.blob_range(&tl_pack::Blob::Descriptor(id), range).await
                    })
                })),
            );
        }
        Ok(())
    }
}

impl<S> QueryAccess<S> {
    pub fn media_grant(&mut self) -> MediaGrant {
        self.media.get_or_insert_default().clone()
    }
}
