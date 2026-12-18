use crate::{
    Store,
    db::{Transaction, decode},
    payload::{Location, MIB, location},
};
use bytes::Bytes;
use std::ops::Range;
use tl_core::{Error, Result, invalid};
use tl_run::ArtifactId;
use tl_storage::ObjectStore;

#[cfg(test)]
#[path = "tests/blobs.rs"]
mod tests;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Blob {
    Inline(Bytes),
    Descriptor([u8; 52]),
}
fn address(hash: [u8; 32]) -> ArtifactId {
    ArtifactId(blake3::Hash::from_bytes(hash).to_hex().to_string())
}

#[derive(Default)]
pub(crate) struct References {
    slots: tl_core::Map<[u8; 32], usize>,
    entries: Vec<(ArtifactId, u64)>,
}

impl References {
    pub(crate) fn insert_descriptor(&mut self, data: &[u8]) -> Result<usize> {
        let data: &[u8; 52] = data.try_into().map_err(|_| Error::PlanStale)?;
        self.insert(data[..32].try_into().unwrap(), u64::from_le_bytes(data[44..].try_into().unwrap()))
    }

    fn insert(&mut self, hash: [u8; 32], len: u64) -> Result<usize> {
        let index = *self.slots.entry(hash).or_insert_with(|| {
            self.entries.push((address(hash), len));
            self.entries.len() - 1
        });
        if self.entries[index].1 != len {
            return Err(Error::PlanStale);
        }
        Ok(index)
    }
    fn keys(&self) -> Vec<&str> {
        self.entries.iter().map(|(id, _)| id.0.as_str()).collect()
    }
    pub(crate) fn hints(
        &self,
        tx: &dyn Transaction,
        store: &tl_run::StoreId,
    ) -> Result<Vec<Option<[u8; 12]>>> {
        let mut hints = vec![None; self.entries.len()];
        tx.locations(&self.keys(), &mut |index, bytes| {
            let (id, len) = &self.entries[index];
            let loc: Location = decode(bytes)?;
            check(&loc, store, id, *len)?;
            let offset = u32::try_from(loc.offset).map_err(|_| Error::PlanStale)?;
            let mut hint = [0; 12];
            hint[..8].copy_from_slice(&loc.hint.to_le_bytes());
            hint[8..].copy_from_slice(&offset.to_le_bytes());
            hints[index] = Some(hint);
            Ok(())
        })?;
        Ok(hints)
    }
}

fn check(loc: &Location, store: &tl_run::StoreId, id: &ArtifactId, len: u64) -> Result<()> {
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

impl<S: ObjectStore> Store<S> {
    pub async fn blobs(&self, values: &[Bytes]) -> Result<Vec<Blob>> {
        if values.len() > 4096 {
            return Err(invalid("blob batch too large"));
        }
        let mut refs = References::default();
        let mut unique = Vec::new();
        let mut descriptors = Vec::new();
        let mut result = Vec::with_capacity(values.len());
        for bytes in values {
            if bytes.len() <= 64 * 1024 {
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
        let mut hints = self.read(|tx, f| refs.hints(tx, &f.id))?;
        if hints.iter().any(Option::is_none) {
            let mut pack = Vec::new();
            let mut size = 0;
            for (i, bytes) in unique.into_iter().enumerate() {
                if hints[i].is_some() {
                    continue;
                }
                let artifact = refs.entries[i].0.clone();
                if bytes.len() > 4 * MIB {
                    self.upload("blobs/standalone", &[(artifact, bytes.clone())], false).await?;
                    continue;
                }
                if size + bytes.len() > 32 * MIB {
                    self.upload("blobs/packs", &pack, false).await?;
                    pack.clear();
                    size = 0;
                }
                size += bytes.len();
                pack.push((artifact, bytes.clone()));
            }
            self.upload("blobs/packs", &pack, false).await?;
            hints = self.read(|tx, f| refs.hints(tx, &f.id))?;
        }
        for (row, index) in descriptors {
            let Some(hint) = hints[index] else { return Err(Error::VersionGone("missing artifact".into())) };
            if let Blob::Descriptor(data) = &mut result[row] {
                data[32..44].copy_from_slice(&hint);
            }
        }
        Ok(result)
    }

    pub(crate) fn attach_blobs<'a>(
        &self,
        column: &ArtifactId,
        descriptors: impl Iterator<Item = &'a [u8]>,
    ) -> Result<()> {
        self.write(|tx, f| {
            let attach = |refs: &References| {
                if refs.hints(tx, &f.id)?.iter().any(Option::is_none) {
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
        let id = address(data[..32].try_into().unwrap());
        let loc = self.read(|tx, f| {
            let loc = location(tx, &id)?;
            check(&loc, &f.id, &id, u64::from_le_bytes(data[44..].try_into().unwrap()))?;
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
        // The entire extent and both range bounds were checked above.
        self.read_extent(&loc, loc.offset + range.start, loc.offset + range.end).await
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
