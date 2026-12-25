//! A grant to copy granted extents into one object of another store.
use crate::{ReadGrant, WriteGrant};
use futures::{StreamExt, TryStreamExt, future::BoxFuture, stream};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Result, invalid};

#[derive(Serialize, Deserialize)]
pub struct PackGrant {
    write: WriteGrant,
    part: Option<usize>,
    indices: Vec<usize>,
}

impl PackGrant {
    /// Writes the reads at `indices`, or only part `part` of the one read
    /// there, to the object `write` names.
    pub fn new(write: WriteGrant, indices: Vec<usize>, part: Option<usize>) -> Self {
        Self { write, indices, part }
    }

    pub fn contiguous(write: WriteGrant, count: usize) -> Self {
        Self { write, indices: (0..count).collect(), part: None }
    }
    pub(crate) fn scope(mut self, reads: &[ReadGrant]) -> Result<(Self, Vec<ReadGrant>)> {
        let grants = self.select(reads)?.into_iter().cloned().collect::<Vec<_>>();
        self.indices = (0..grants.len()).collect();
        Ok((self, grants))
    }

    /// The transfer part of the single selected read, if only one part is copied.
    pub fn part(&self) -> Option<usize> {
        self.part
    }

    /// Writes the copied bytes; the owner copies from its own locations.
    pub async fn upload(&self, data: bytes::Bytes) -> Result<String> {
        self.write.upload(data).await
    }

    /// The members of `all` this grant copies, in order.
    pub fn select<'a, T>(&self, all: &'a [T]) -> Result<Vec<&'a T>> {
        if self.indices.windows(2).any(|p| p[0] >= p[1]) || (self.part.is_some() && self.indices.len() != 1) {
            return Err(invalid("invalid missing-column selection"));
        }
        self.indices.iter().map(|&i| all.get(i).ok_or(Error::PlanStale)).collect()
    }

    pub async fn copy(self, all: &[ReadGrant]) -> Result<String> {
        let reads = self.select(all)?;
        if let Some(i) = self.part {
            return self.write.upload(reads[0].part(i).await?).await;
        }
        let mut bytes = Vec::new();
        for read in reads {
            if read.bytes() > (64 << 20) - bytes.len() as u64 {
                return Err(Error::PlanStale);
            }
            bytes.extend_from_slice(&read.download().await?);
        }
        self.write.upload(bytes.into()).await
    }
}

/// Sends the pack grants of an export and returns each written object's tag.
pub type Outbound = Box<dyn FnOnce(Vec<PackGrant>) -> BoxFuture<'static, Result<Vec<String>>> + Send>;

/// One authorized byte range of a value a preview has already projected.
#[derive(Serialize, Deserialize)]
pub struct MediaRange(pub ReadGrant);

impl MediaRange {
    pub async fn read(self) -> Result<bytes::Bytes> {
        self.0.partial().await
    }
}

/// One physical copy, or without a write only a check of the reads.
#[derive(Serialize, Deserialize)]
pub struct PackCopy {
    pub reads: Vec<ReadGrant>,
    pub write: Option<PackGrant>,
}

impl PackCopy {
    pub fn scoped(write: PackGrant, grants: &[ReadGrant]) -> Result<Self> {
        let (write, reads) = write.scope(grants)?;
        Ok(Self { reads, write: Some(write) })
    }

    pub async fn perform(self) -> Result<Option<String>> {
        if let Some(write) = self.write {
            return write.copy(&self.reads).await.map(Some);
        }
        stream::iter(self.reads)
            .map(|grant| async move { grant.verify().await })
            .buffered(4)
            .try_collect::<()>()
            .await?;
        Ok(None)
    }
}
