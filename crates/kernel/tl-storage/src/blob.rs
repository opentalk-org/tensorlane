//! Standalone blobs. The key holds the content hash, so a payload is hashed completely before its upload.
use std::fs::{self, File};
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::{StreamExt, stream};
use tl_core::{Result, runtime};
use tl_objects::{ByteStream, Payload};
use tl_types::{Extent, RawHash};

use crate::storage::blocking;

/// Streams up to this size are hashed in memory, larger ones in an unlinked file.
const MEMORY_LIMIT: u64 = 32 << 20;
const CHUNK: u64 = 1 << 20;

/// Consume `data` and return its hash, its length and an equal payload.
pub(crate) async fn hashed(data: Payload, spool_dir: &Path) -> Result<(RawHash, u64, Payload)> {
    let (len, mut stream) = match data {
        Payload::Bytes(data) => {
            let hash = data.clone();
            let hash = blocking(move || Ok(tl_core::raw_hash(&hash))).await?;
            return Ok((hash, data.len() as u64, Payload::Bytes(data)));
        }
        Payload::Stream { len, stream } => (len, stream),
    };
    let mut sink = if len <= MEMORY_LIMIT {
        Sink::Memory(Vec::with_capacity(len as usize))
    } else {
        let dir = if spool_dir.as_os_str().is_empty() { std::env::temp_dir() } else { spool_dir.to_owned() };
        blocking(move || {
            fs::create_dir_all(&dir).map_err(runtime)?;
            tempfile::tempfile_in(dir).map(Sink::File).map_err(runtime)
        })
        .await?
    };
    let (mut hasher, mut received) = (blake3::Hasher::new(), 0_u64);
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        received = received.saturating_add(chunk.len() as u64);
        if received > len {
            break;
        }
        sink = match sink {
            Sink::Memory(mut data) => {
                hasher.update(&chunk);
                data.extend_from_slice(&chunk);
                Sink::Memory(data)
            }
            Sink::File(mut file) => {
                let write = move || {
                    hasher.update(&chunk);
                    file.write_all(&chunk).map_err(runtime)?;
                    Ok((hasher, file))
                };
                let (updated, file) = blocking(write).await?;
                hasher = updated;
                Sink::File(file)
            }
        };
    }
    if received != len {
        return Err(runtime(format!("blob stream length differs from the declared {len} bytes")));
    }
    let payload = match sink {
        Sink::Memory(data) => Payload::Bytes(data.into()),
        Sink::File(file) => Payload::Stream { len, stream: read_file(Arc::new(file), len) },
    };
    Ok((*hasher.finalize().as_bytes(), len, payload))
}

enum Sink {
    Memory(Vec<u8>),
    File(File),
}

fn read_file(file: Arc<File>, len: u64) -> ByteStream {
    Box::pin(stream::try_unfold(0, move |offset| {
        let file = file.clone();
        async move {
            if offset == len {
                return Ok(None);
            }
            let size = CHUNK.min(len - offset);
            let read = move || {
                let mut data = vec![0; size as usize];
                file.read_exact_at(&mut data, offset).map_err(runtime)?;
                Ok(Bytes::from(data))
            };
            Ok(Some((blocking(read).await?, offset + size)))
        }
    }))
}

/// Pass a stream of a whole extent through and fail at its end unless length and hash are right.
pub(crate) fn verified(source: ByteStream, extent: Extent) -> ByteStream {
    let state = (source, blake3::Hasher::new(), 0_u64, extent);
    Box::pin(stream::try_unfold(state, move |(mut source, mut hasher, received, extent)| async move {
        if let Some(chunk) = source.next().await {
            let chunk = chunk?;
            hasher.update(&chunk);
            let received = received.saturating_add(chunk.len() as u64);
            return Ok(Some((chunk, (source, hasher, received, extent))));
        }
        let Extent { key, len, hash, .. } = extent;
        if received != len {
            return Err(runtime(format!("{key}: read {received} of {len} bytes")));
        }
        if *hasher.finalize().as_bytes() != hash {
            return Err(runtime(format!("{key}: content does not match its BLAKE3 hash")));
        }
        Ok(None)
    }))
}
