use crate::{Owner, payload::payload_location};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use std::ops::Range;
use tl_core::{Error, Result, invalid, runtime};
use tl_db::{Transaction, decode};
use tl_pack::{
    Blob, INLINE_BYTES, Location, PACK_BYTES, PACKED_BYTES, Pack, Parts, References, Scoped, blob_address,
};
use tl_run::ArtifactId;
use tl_storage::{Multipart, ObjectStore};

/// Each distinct reference's physical location hint, where one exists.
pub fn blob_hints(
    refs: &References,
    tx: &dyn Transaction,
    store: &tl_run::StoreId,
) -> Result<Vec<Option<[u8; 12]>>> {
    let mut hints = vec![None; refs.entries.len()];
    for (page, keys) in refs.keys().chunks(4096).enumerate() {
        tx.locations(keys, &mut |index, bytes| {
            let index = page * 4096 + index;
            let (id, len) = &refs.entries[index];
            let loc: Location = decode(bytes)?;
            check_blob(&loc, store, id, *len)?;
            let offset = u32::try_from(loc.offset).map_err(|_| Error::PlanStale)?;
            let mut hint = [0; 12];
            hint[..8].copy_from_slice(&loc.hint.to_le_bytes());
            hint[8..].copy_from_slice(&offset.to_le_bytes());
            hints[index] = Some(hint);
            Ok(())
        })?;
    }
    Ok(hints)
}

pub fn check_blob(loc: &Location, store: &tl_run::StoreId, id: &ArtifactId, len: u64) -> Result<()> {
    let Some(binding) = &loc.blob_binding else {
        return Err(Error::VersionGone("missing blob location binding, verified restore required".into()));
    };
    if loc.checksum != id.0
        || loc.len != len
        || loc.generation == 0
        || loc.offset.checked_add(loc.len).is_none()
        || binding != &loc.binding(store, id)
    {
        return Err(Error::PlanStale);
    }
    Ok(())
}

impl<S: ObjectStore> Owner<S> {
    pub async fn upload_file(&self, file: std::fs::File, len: u64, ram: usize) -> Result<Bytes> {
        let Parts { slots, chunks, digest: reader } = Parts::open(file, len, ram)?;
        let mut pending = self.reserve_payload("blobs/standalone")?;
        let upload = pending.begin(self).await?;
        let handle = &upload;
        let parts = stream::unfold(chunks, |mut rx| async move { rx.recv().await.map(|b| (b, rx)) })
            .enumerate()
            .map(|(i, bytes): (_, Vec<u8>)| async move { handle.upload(i as u32 + 1, &bytes).await })
            .buffered(if upload.ordered() { 1 } else { slots })
            .try_collect()
            .await;
        let (parts, hash) = match (parts, reader.await.map_err(runtime).and_then(|v| v)) {
            (Ok(parts), Ok(hash)) => (parts, hash),
            (Err(error), _) | (_, Err(error)) => {
                upload.abort().await?;
                return Err(error);
            }
        };
        let meta = upload.complete(parts).await?;
        let id = blob_address(*hash.as_bytes());
        self.write(|tx, f| pending.attach(tx, f, meta, &[(&id, len, hash)], false))?;
        Ok(Bytes::copy_from_slice(hash.as_bytes()))
    }

    pub async fn blobs(&self, values: &[Bytes]) -> Result<Vec<Blob>> {
        self.pack_blobs(values, true).await
    }

    pub async fn pack_blobs(&self, values: &[Bytes], inline: bool) -> Result<Vec<Blob>> {
        if values.len() > 4096 {
            return Err(invalid("blob batch too large"));
        }
        let mut refs = References::default();
        let mut unique = Vec::new();
        let mut descriptors = Vec::new();
        let mut result = Vec::with_capacity(values.len());
        for bytes in values {
            if inline && bytes.len() <= INLINE_BYTES {
                result.push(Blob::Inline(bytes.clone()));
                continue;
            }
            let hash = blake3::hash(bytes);
            let len = bytes.len() as u64;
            let index = refs.insert(*hash.as_bytes(), len)?;
            if index == unique.len() {
                unique.push(bytes);
            }
            let mut data = [0; 52];
            data[..32].copy_from_slice(hash.as_bytes());
            data[44..].copy_from_slice(&len.to_le_bytes());
            descriptors.push((result.len(), index));
            result.push(Blob::Descriptor(data));
        }
        let mut hints = self.read(|tx, f| self::blob_hints(&refs, tx, f.id()))?;
        if hints.iter().any(Option::is_none) {
            let mut pack = Vec::new();
            let mut size = 0;
            for (i, bytes) in unique.into_iter().enumerate() {
                if hints[i].is_some() {
                    continue;
                }
                let artifact = refs.entries[i].0.clone();
                if bytes.len() > PACKED_BYTES {
                    self.upload("blobs/standalone", &[(artifact, bytes.clone())], false).await?;
                    continue;
                }
                if size + bytes.len() > PACK_BYTES {
                    self.upload("blobs/packs", &pack, false).await?;
                    pack.clear();
                    size = 0;
                }
                size += bytes.len();
                pack.push((artifact, bytes.clone()));
            }
            self.upload("blobs/packs", &pack, false).await?;
            hints = self.read(|tx, f| self::blob_hints(&refs, tx, f.id()))?;
        }
        for (row, index) in descriptors {
            let Some(hint) = hints[index] else { return Err(Error::VersionGone("missing artifact".into())) };
            if let Blob::Descriptor(data) = &mut result[row] {
                data[32..44].copy_from_slice(&hint);
            }
        }
        Ok(result)
    }

    pub fn attach_blobs<'a>(
        &self,
        column: &ArtifactId,
        descriptors: impl Iterator<Item = &'a [u8]>,
    ) -> Result<()> {
        self.write(|tx, f| {
            let attach = |refs: &References| {
                if blob_hints(refs, tx, f.id())?.iter().any(Option::is_none) {
                    return Err(Error::VersionGone("missing artifact".into()));
                }
                tx.attach(&column.0, &refs.keys())
            };
            let mut refs = References::default();
            for data in descriptors {
                refs.insert_descriptor(data)?;
                if refs.entries.len() == 4096 {
                    attach(&refs)?;
                    refs = References::default();
                }
            }
            if refs.entries.is_empty() { Ok(()) } else { attach(&refs) }
        })
    }

    async fn read_descriptor(&self, data: &[u8; 52], requested: Option<Range<u64>>) -> Result<Bytes> {
        let _guard = self.readers.read().await;
        let id = blob_address(data[..32].try_into().unwrap());
        let loc = self.read(|tx, f| {
            let loc = payload_location(tx, &id)?;
            check_blob(&loc, f.id(), &id, u64::from_le_bytes(data[44..].try_into().unwrap()))?;
            Ok(loc)
        })?;
        let range = requested.unwrap_or(0..loc.len);
        if range.end > loc.len {
            return Err(Error::PlanStale);
        }
        if range == (0..loc.len) {
            let bytes = self.ranges(&[loc]).await?.remove(0);
            self.check_grants()?;
            return Ok(bytes);
        }
        // A partial digest cannot verify the whole value. Bind the cached
        // copy separately to the protected physical generation and offset.
        let length = range.end - range.start;
        if length > 256 << 10 || self.payloads.residency.mode.is_none() {
            return self.read_extent(&loc, loc.offset + range.start, loc.offset + range.end).await;
        }
        let block = 256 << 10;
        let mut start = range.start / block * block;
        if range.end - start > block {
            start = range.start;
        }
        let end = loc.len.min(start.saturating_add(block));
        let size = end - start;
        let Some(key) = self.payloads.residency.key(self.store(), size, std::iter::once(&loc)) else {
            return Err(Error::PlanStale);
        };
        let key = format!("blob:{key}:{start}:{size}");
        let fetch = self.read_extent(&loc, loc.offset + start, loc.offset + end);
        let chunk = self.payloads.residency.partial(&key, size, fetch).await?;
        self.check_grants()?;
        Ok(chunk.slice((range.start - start) as usize..(range.end - start) as usize))
    }

    /// Whole values of several packed descriptors: one metadata query per
    /// 4,096 values, then one coalesced read per dense span of each pack.
    pub async fn read_blobs(&self, descriptors: &[[u8; 52]]) -> Result<Vec<Bytes>> {
        let _guard = self.readers.read().await;
        self.check_grants()?;
        let mut refs = References::default();
        let slots = descriptors.iter().map(|d| refs.insert_descriptor(d)).collect::<Result<Vec<_>>>()?;
        let values: Vec<Location> = self.read(|tx, f| {
            let mut found = vec![None; refs.entries.len()];
            for (page, keys) in refs.keys().chunks(4096).enumerate() {
                tx.locations(keys, &mut |index, bytes| {
                    let (id, len) = &refs.entries[page * 4096 + index];
                    let loc: Location = decode(bytes)?;
                    check_blob(&loc, f.id(), id, *len)?;
                    found[page * 4096 + index] = Some(loc);
                    Ok(())
                })?;
            }
            found
                .into_iter()
                .map(|l| l.ok_or_else(|| Error::VersionGone("missing artifact".into())))
                .collect()
        })?;
        let bytes = self.ranges(&values).await?;
        self.check_grants()?;
        Ok(slots.into_iter().map(|i| bytes[i].clone()).collect())
    }

    pub async fn read_blob(&self, blob: &Blob) -> Result<Bytes> {
        self.check_grants()?;
        match blob {
            Blob::Inline(bytes) => Ok(bytes.clone()),
            Blob::Descriptor(data) => self.read_descriptor(data, None).await,
        }
    }
    pub async fn blob_range(&self, blob: &Blob, range: std::ops::Range<u64>) -> Result<Bytes> {
        self.check_grants()?;
        if range.start >= range.end {
            return Err(invalid("empty blob range"));
        }
        match blob {
            Blob::Inline(data) if range.end <= data.len() as u64 => {
                Ok(data.slice(range.start as usize..range.end as usize))
            }
            Blob::Inline(_) => Err(invalid("invalid inline range")),
            Blob::Descriptor(data) => self.read_descriptor(data, Some(range)).await,
        }
    }
}

// Both offline copies and joined workers receive grants through immutable
// column links. A caller cannot read a different blob by guessing the digest.
pub fn authorize_blob(
    tx: &dyn Transaction,
    approved: &tl_core::Set<String>,
    uploaded: &tl_core::Set<String>,
    hash: &str,
) -> Result<()> {
    blake3::Hash::from_hex(hash).map_err(|_| invalid("invalid blob ID"))?;
    if uploaded.contains(hash) {
        return Ok(());
    }
    let prefix = format!("{hash}:");
    let mut cursor = String::new();
    loop {
        let links = tx.page(tl_db::Relation::Link, &prefix, &cursor)?;
        if links.iter().any(|key| approved.contains(&key[prefix.len()..])) {
            return Ok(());
        }
        cursor = links.into_iter().last().ok_or_else(|| Error::PermissionDenied("unassigned blob".into()))?;
    }
}

pub fn blob_read_grants(
    store: &Owner<impl ObjectStore>,
    approved: &tl_core::Set<String>,
    uploaded: &tl_core::Set<String>,
    hashes: &[String],
) -> Result<Vec<Option<tl_pack::ReadGrant>>> {
    if hashes.len() > 128 || (approved.is_empty() && uploaded.is_empty()) {
        return Err(invalid("invalid blob grant request"));
    }
    store.read(|tx, f| {
        let mut remaining = 512;
        hashes
            .iter()
            .map(|hash| {
                authorize_blob(tx, approved, uploaded, hash)?;
                let id = ArtifactId(hash.clone());
                let p = payload_location(tx, &id)?;
                check_blob(&p, f.id(), &id, p.len)?;
                if p.len == 0 {
                    return Ok(None);
                }
                tl_pack::ReadGrant::blob(&store.payloads.objects, p, &mut remaining).map(Some)
            })
            .collect()
    })
}

impl<S: ObjectStore> Pack for &Owner<S> {
    async fn pack(&mut self, values: &[Bytes]) -> Result<Vec<Blob>> {
        self.pack_blobs(values, false).await
    }
}
