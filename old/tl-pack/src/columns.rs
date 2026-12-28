//! Column bytes a worker retains outside object storage.
use bytes::Bytes;
use std::{fs::File, os::unix::fs::FileExt, sync::Arc};
use tl_core::{Result, runtime};

/// A deferred column has no durable read grant: its bytes stay with the
/// worker until the owner closes the admission. Readers hold the anonymous
/// file, never a path.
#[derive(Clone)]
pub enum RetainedColumn {
    Memory(Bytes),
    File(Arc<File>, u64, usize),
}

impl RetainedColumn {
    pub fn size(&self) -> usize {
        match self {
            Self::Memory(bytes) => bytes.len(),
            Self::File(_, _, len) => *len,
        }
    }

    pub async fn read(self) -> Result<Bytes> {
        match self {
            Self::Memory(bytes) => Ok(bytes),
            Self::File(file, offset, len) => tokio::task::spawn_blocking(move || {
                let mut bytes = vec![0; len];
                file.read_exact_at(&mut bytes, offset).map_err(runtime)?;
                Ok(bytes.into())
            })
            .await
            .map_err(runtime)?,
        }
    }
}
