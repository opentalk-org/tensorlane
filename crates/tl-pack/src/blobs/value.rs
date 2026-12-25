//! Blob cells, the value layout limits and multipart file uploads.
use crate::MIB;
use bytes::Bytes;
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_run::ArtifactId;

/// Value layout: inline through 64 KiB, packed through 4 MiB into packs of
/// at most 32 MiB, standalone above. One PUT through 32 MiB.
pub const INLINE_BYTES: usize = 64 << 10;
pub const PACKED_BYTES: usize = 4 << 20;
pub const PACK_BYTES: usize = 32 << 20;

/// A blob cell: inline bytes or a 52-byte descriptor of a stored value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Blob {
    Inline(Bytes),
    Descriptor([u8; 52]),
}

pub fn blob_part_size(len: u64) -> Result<u64> {
    let bytes = (16 * MIB as u64).max(len.div_ceil(10_000));
    if bytes > 64 * MIB as u64 {
        return Err(invalid("blob exceeds multipart transfer budget"));
    }
    Ok(bytes.next_multiple_of(256 << 10))
}

// The open file pins its inode through cleanup or a concurrent rename.
// Both local and joined workers hash exactly the chunks sent to storage.
pub struct Parts {
    pub slots: usize,
    pub chunks: tokio::sync::mpsc::Receiver<Vec<u8>>,
    pub digest: tokio::task::JoinHandle<Result<blake3::Hash>>,
}
impl Parts {
    pub fn open(mut file: std::fs::File, len: u64, ram: usize) -> Result<Self> {
        use std::io::Read;
        let size = blob_part_size(len)? as usize;
        let slots = (ram / size).saturating_sub(2) / 2;
        if slots == 0 {
            return Err(invalid("blob exceeds multipart transfer budget"));
        }
        // At most one queued and one filling chunk in addition to the two
        // buffers per in-flight part (producer and provider).
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        let reader = tokio::task::spawn_blocking(move || -> Result<_> {
            let mut left = len;
            let mut hash = blake3::Hasher::new();
            while left != 0 {
                let mut bytes = vec![0; left.min(size as u64) as usize];
                file.read_exact(&mut bytes).map_err(runtime)?;
                hash.update(&bytes);
                left -= bytes.len() as u64;
                sender.blocking_send(bytes).map_err(|_| invalid("upload cancelled"))?;
            }
            if file.metadata().map_err(runtime)?.len() != len {
                return Err(invalid("blob changed during upload"));
            }
            Ok(hash.finalize())
        });
        Ok(Self { slots: slots.min(8), chunks: receiver, digest: reader })
    }
}

/// The content address of a blob digest.
pub fn blob_address(hash: [u8; 32]) -> ArtifactId {
    ArtifactId(blake3::Hash::from_bytes(hash).to_hex().to_string())
}

/// The distinct values a set of descriptors names, in first-seen order.
#[derive(Default)]
pub struct References {
    slots: Map<[u8; 32], usize>,
    pub entries: Vec<(ArtifactId, u64)>,
}

impl References {
    pub fn insert_descriptor(&mut self, data: &[u8]) -> Result<usize> {
        let data: &[u8; 52] = data.try_into().map_err(|_| Error::PlanStale)?;
        self.insert(data[..32].try_into().unwrap(), u64::from_le_bytes(data[44..].try_into().unwrap()))
    }

    /// Every value `column` stores outside its row, as indices into `entries`.
    pub fn insert_column(&mut self, column: &arrow_array::ArrayRef) -> Result<Vec<usize>> {
        tl_columns::visible_blobs(column).map(|data| self.insert_descriptor(data)).collect()
    }

    pub fn insert(&mut self, hash: [u8; 32], len: u64) -> Result<usize> {
        let index = *self.slots.entry(hash).or_insert_with(|| {
            self.entries.push((blob_address(hash), len));
            self.entries.len() - 1
        });
        if self.entries[index].1 != len {
            return Err(Error::PlanStale);
        }
        Ok(index)
    }

    pub fn keys(&self) -> Vec<&str> {
        self.entries.iter().map(|(id, _)| id.0.as_str()).collect()
    }
}
