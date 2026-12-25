//! The assignment contains only ranges. Both endpoints own anonymous
//! files. Scans may open the same table concurrently in a self join.
use super::*;
use arrow_ipc::reader::StreamReader;
use futures::TryStreamExt;
use std::{
    fs::File,
    io::{Read, Seek},
    os::unix::fs::FileExt,
    sync::Arc,
};
use tl_core::runtime;

struct Reader(Arc<File>, u64);

impl Read for Reader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.0.read_at(buf, self.1)?;
        self.1 += n as u64;
        Ok(n)
    }
}

impl QueryGrants {
    /// Bytes one assigned catalog file may hold.
    pub const CATALOG_BYTES: u64 = 256 << 20;

    pub fn catalog_len(&self) -> Result<u64> {
        let mut previous = 0;
        for (root, &(start, end)) in &self.metadata {
            if !root.starts_with("catalog/") || start != previous || end < start || end > Self::CATALOG_BYTES
            {
                return Err(invalid("invalid catalog assignment"));
            }
            previous = end;
        }
        Ok(previous)
    }

    pub fn attach_catalog(&mut self, mut file: File) -> Result<()> {
        if self.pack.is_some() || file.metadata().map_err(runtime)?.len() != self.catalog_len()? {
            return Err(invalid("catalog length mismatch"));
        }
        file.rewind().map_err(runtime)?;
        self.pack = Some(Arc::new(file));
        Ok(())
    }

    pub fn catalog_file(&self) -> Result<Option<(File, u64)>> {
        let length = self.catalog_len()?;
        if length == 0 {
            return Ok(None);
        }
        let file = self.pack.as_ref().ok_or(Error::PlanStale)?.try_clone().map_err(runtime)?;
        Ok(Some((file, length)))
    }

    pub(super) fn catalog_rows(
        &self,
        (start, end): (u64, u64),
        projection: &[usize],
    ) -> BoxStream<'static, Result<RecordBatch>> {
        if start == end {
            return stream::empty().boxed();
        }
        let pack = self.pack.clone();
        let projection = projection.to_vec();
        let open = tokio::task::spawn_blocking(move || {
            let file = pack.ok_or(Error::PlanStale)?;
            let data = Reader(file, start).take(end.checked_sub(start).ok_or(Error::PlanStale)?);
            StreamReader::try_new(data, Some(projection)).map_err(runtime)
        });
        stream::once(async move { open.await.map_err(runtime)? })
            .map(|result| {
                result.map(|reader| {
                    stream::try_unfold(reader, |mut reader| async move {
                        tokio::task::spawn_blocking(move || {
                            let batch = reader.next().transpose().map_err(runtime)?;
                            Ok(batch.map(|batch| (batch, reader)))
                        })
                        .await
                        .map_err(runtime)?
                    })
                })
            })
            .try_flatten()
            .boxed()
    }
}
