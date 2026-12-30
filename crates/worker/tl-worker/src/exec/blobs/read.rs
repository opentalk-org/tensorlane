//! Read ranges of blobs and whole blobs, wherever they are.
use std::fs::File;
use std::io::Write;
use std::ops::Range;
use std::os::unix::fs::FileExt;

use bytes::Bytes;
use futures_util::StreamExt;
use tl_core::{Result, runtime};
use tl_storage::Storage;

use super::{Blobs, Descriptor, PACKED, Place, blocking, name};

/// Largest answer to one request.
const REQUEST: u64 = 16 << 20;

impl Blobs {
    /// `range` of a blob. Small ones are checked against their hash.
    pub async fn read(&self, descriptor: &Descriptor, range: Range<u64>) -> Result<Bytes> {
        let (hash, len) = name(descriptor);
        if range.start > range.end || range.end > len || range.end - range.start > REQUEST {
            return Err(runtime("the worker asked for an invalid range of a blob"));
        }
        let place = self.find(descriptor).await?;
        // Both ends fit, because the length of a request does.
        let part = |data: &Bytes| data.slice(range.start as usize..range.end as usize);
        if let Some((_, data)) = self.state.lock().await.recent.as_ref().filter(|(known, _)| *known == hash) {
            return Ok(part(data));
        }
        if len <= PACKED {
            let data = self.load(&place).await?;
            if data.len() as u64 != len {
                return Err(runtime("a stored blob has another length than its descriptor"));
            }
            self.state.lock().await.recent = Some((hash, data.clone()));
            return Ok(part(&data));
        }
        self.config.metrics.blob(self.read_part(place, range)).await
    }

    /// A range of a large blob.
    async fn read_part(&self, place: Place, range: Range<u64>) -> Result<Bytes> {
        match place {
            Place::Body(data) => Ok(data.slice(range.start as usize..range.end as usize)),
            Place::File { file, offset, .. } => {
                blocking(move || read_at(&file, offset + range.start, range.end - range.start)).await
            }
            Place::Stored(extent) => {
                let size = (range.end - range.start) as usize;
                let mut pieces = self.config.tables.storage().read_stream(&extent, Some(range)).await?;
                let mut data = Vec::with_capacity(size);
                while let Some(piece) = pieces.next().await {
                    data.extend_from_slice(&piece?);
                }
                if data.len() == size { Ok(data.into()) } else { Err(runtime("a blob ended early")) }
            }
        }
    }

    pub(super) async fn load(&self, place: &Place) -> Result<Bytes> {
        self.config.metrics.blob(self.load_whole(place)).await
    }

    async fn load_whole(&self, place: &Place) -> Result<Bytes> {
        match place {
            Place::Body(data) => Ok(data.clone()),
            Place::File { file, offset, len } => {
                let (file, offset, len) = (file.clone(), *offset, *len);
                blocking(move || read_at(&file, offset, len)).await
            }
            Place::Stored(extent) => {
                let mut read = self.config.tables.storage().read(std::slice::from_ref(extent)).await?;
                read.pop().ok_or_else(|| runtime("the store returned no blob"))
            }
        }
    }

    /// Write a whole blob to `out`. Fails after the last byte if the content is not what its hash says.
    pub async fn copy(&self, descriptor: &Descriptor, mut out: File) -> Result<()> {
        let len = name(descriptor).1;
        let place = self.find(descriptor).await?;
        let mut pieces = match &place {
            Place::Stored(extent) if len > PACKED => {
                self.config.tables.storage().read_stream(extent, None).await?
            }
            Place::File { .. } if len > PACKED => {
                for start in (0..len).step_by(REQUEST as usize) {
                    let data = self.read(descriptor, start..len.min(start + REQUEST)).await?;
                    out = append(out, data).await?;
                }
                return Ok(());
            }
            _ => {
                let data = self.load(&place).await?;
                return append(out, data).await.map(drop);
            }
        };
        while let Some(piece) = self.config.metrics.blob(pieces.next()).await {
            out = append(out, piece?).await?;
        }
        Ok(())
    }
}

fn read_at(file: &File, offset: u64, len: u64) -> Result<Bytes> {
    let mut data = vec![0; usize::try_from(len).map_err(runtime)?];
    file.read_exact_at(&mut data, offset).map_err(runtime)?;
    Ok(data.into())
}

async fn append(mut out: File, data: Bytes) -> Result<File> {
    blocking(move || out.write_all(&data).map(|()| out).map_err(runtime)).await
}
