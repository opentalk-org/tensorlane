//! Disposable SQL partitions in the residency index.
use super::{Residency, Site};
use crate::MIB;
use std::{sync::Arc, time::Instant};

type Pages = Vec<arrow_array::RecordBatch>;

/// Disposable worker partitions. A lookup needs an exact input proof
/// computed after opening all live grants. Empty pages are never persisted.
pub type PartitionCache =
    Arc<dyn Fn(String, Option<Pages>) -> futures::future::BoxFuture<'static, Option<Pages>> + Send + Sync>;

impl Residency {
    pub fn partitions(&self) -> Option<PartitionCache> {
        let pin = self.mode?;
        let root = self.site.clone();
        Some(Arc::new(move |key, output| {
            let site = root.clone();
            Box::pin(async move {
                tokio::task::spawn_blocking(move || site.partition(&key, pin, output)).await.ok().flatten()
            })
        }))
    }
}

const MAX_PARTITION_BYTES: u64 = 8 * MIB as u64;

impl Site {
    pub(super) fn partition(&self, key: &str, pin: bool, output: Option<Pages>) -> Option<Pages> {
        use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
        use std::io::Cursor;
        let size = 65..=MAX_PARTITION_BYTES;
        let proof = |body: &[u8]| tl_core::digest("sql-partition-v1", [key.as_bytes(), body]);
        if let Some(pages) = output {
            let started = self.miss_started.lock().unwrap_or_else(|e| e.into_inner()).remove(key);
            let encode_start = Instant::now();
            let first = pages.first()?;
            let estimate = pages.iter().try_fold(4096usize, |n, batch| {
                n.checked_add(batch.get_array_memory_size())?.checked_add(2048)
            })?;
            let mut bytes = Vec::with_capacity(estimate.min(MAX_PARTITION_BYTES as usize));
            bytes.resize(64, 0);
            let mut cursor = Cursor::new(&mut bytes);
            cursor.set_position(64);
            let mut stream = StreamWriter::try_new(&mut cursor, first.schema_ref()).ok()?;
            for batch in pages {
                stream.write(&batch).ok()?;
            }
            stream.finish().ok()?;
            drop(stream);
            if bytes.len() as u64 > MAX_PARTITION_BYTES {
                return None;
            }
            let checksum = proof(&bytes[64..]);
            bytes[..64].copy_from_slice(checksum.as_bytes());
            let elapsed = started.map_or_else(|| encode_start.elapsed(), |t| t.elapsed());
            self.access(key, size, pin, Some((bytes.into(), elapsed))).ok()?;
            return None;
        }
        let Some(bytes) = self.access(key, size, pin, None).ok().flatten() else {
            let mut guard = self.miss_started.lock().unwrap_or_else(|e| e.into_inner());
            if guard.len() >= 1024 {
                guard.pop_first();
            }
            guard.insert(key.to_owned(), Instant::now());
            return None;
        };
        if &bytes[..64] != proof(&bytes[64..]).as_bytes() {
            return None;
        }
        StreamReader::try_new(&bytes[64..], None).ok()?.collect::<std::result::Result<_, _>>().ok()
    }
}
