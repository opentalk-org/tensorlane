use crate::{
    Store,
    db::Relation,
    payload::{MIB, location},
};
use bytes::Bytes;
use tl_core::{Error, Result, invalid};
use tl_run::ArtifactId;
use tl_storage::ObjectStore;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Blob {
    Inline(Bytes),
    Descriptor([u8; 52]),
}
fn id(bytes: &[u8]) -> ArtifactId {
    ArtifactId(blake3::hash(bytes).to_hex().to_string())
}
fn address(data: &[u8; 52]) -> ArtifactId {
    let hash = blake3::Hash::from_bytes(data[..32].try_into().unwrap());
    ArtifactId(hash.to_hex().to_string())
}

impl<S: ObjectStore> Store<S> {
    pub async fn blobs(&self, values: &[Bytes]) -> Result<Vec<Blob>> {
        if values.len() > 4096 {
            return Err(invalid("blob batch too large"));
        }
        let mut pack = Vec::new();
        let mut size = 0;
        let mut result = Vec::with_capacity(values.len());
        let mut missing = tl_core::Set::new();
        for bytes in values {
            if bytes.len() <= 64 * 1024 {
                result.push(Blob::Inline(bytes.clone()));
                continue;
            }
            let artifact = id(bytes);
            let mut data = [0; 52];
            data[..32].copy_from_slice(blake3::Hash::from_hex(&artifact.0).unwrap().as_bytes());
            data[44..].copy_from_slice(&(bytes.len() as u64).to_le_bytes());
            result.push(Blob::Descriptor(data));
        }
        let pending = self.read(|tx, _| {
            let mut pending = Vec::new();
            for (blob, bytes) in result.iter().zip(values) {
                let Blob::Descriptor(data) = blob else { continue };
                let artifact = address(data);
                if missing.insert(artifact.clone()) && tx.lookup(Relation::Location, &artifact.0)?.is_none() {
                    pending.push((artifact, bytes));
                }
            }
            Ok(pending)
        })?;
        for (artifact, bytes) in pending {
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
        self.read(|tx, _| {
            for blob in &mut result {
                if let Blob::Descriptor(data) = blob {
                    let loc = location(tx, &address(data))?;
                    data[32..40].copy_from_slice(&loc.hint.to_le_bytes());
                    data[40..44].copy_from_slice(&(loc.offset as u32).to_le_bytes());
                }
            }
            Ok(result)
        })
    }
    pub async fn read_blob(&self, blob: &Blob) -> Result<Bytes> {
        let _guard = self.readers.read().await;
        match blob {
            Blob::Inline(bytes) => Ok(bytes.clone()),
            Blob::Descriptor(data) => {
                let id = address(data);
                let loc = self.read(|tx, _| location(tx, &id))?;
                if loc.len.to_le_bytes() != data[44..] || loc.checksum != id.0 {
                    return Err(Error::PlanStale);
                }
                Ok(self.ranges(&[loc]).await?.remove(0))
            }
        }
    }
    pub async fn blob_range(&self, blob: &Blob, range: std::ops::Range<u64>) -> Result<Bytes> {
        let _guard = self.readers.read().await;
        if range.start >= range.end {
            return Err(invalid("empty blob range"));
        }
        match blob {
            Blob::Inline(data) if range.end <= data.len() as u64 => {
                Ok(data.slice(range.start as usize..range.end as usize))
            }
            Blob::Inline(_) => Err(invalid("invalid inline range")),
            Blob::Descriptor(data) => {
                let id = address(data);
                let loc = self.read(|tx, _| location(tx, &id))?;
                if loc.checksum != id.0 || loc.len.to_le_bytes() != data[44..] || range.end > loc.len {
                    return Err(Error::PlanStale);
                }
                self.read_extent(&loc, loc.offset + range.start, loc.offset + range.end).await
            }
        }
    }
}
