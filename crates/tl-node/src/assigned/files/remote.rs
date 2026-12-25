//! Range-capable origins decode without staging the complete object, so an
//! input can exceed the node's disk allowance. Every request repeats the
//! pinned ETag precondition. A changed object fails with `VersionGone`.
use bytes::{Buf, Bytes};
use parquet::{
    errors::ParquetError,
    file::{
        metadata::ParquetMetaData,
        reader::{ChunkReader, Length},
    },
};
use std::{
    io::Read,
    ops::Range,
    sync::{Arc, Mutex},
};
use tl_core::{Error, Result, invalid, runtime};
use tl_pack::{RemoteBody, RemoteInput};
use tokio::runtime::Handle;

struct Inner {
    input: RemoteInput,
    handle: Handle,
    // One resident span: the footer tail or whole object, then the
    // current row group.
    span: Mutex<(u64, Bytes)>,
    failure: Mutex<Option<Error>>,
}

/// A Parquet chunk reader that holds at most one row group in memory. The
/// caller decodes one row group at a time and prefetches each with one request.
#[derive(Clone)]
pub(super) struct Ranged(Arc<Inner>);

impl Ranged {
    /// Read the tail once, or the whole object when it fits `whole`. The
    /// tail normally contains the complete footer, which proves the planned
    /// version and serves the metadata parse.
    pub(super) fn open(input: RemoteInput, whole: u64) -> Result<(Self, String)> {
        let handle = Handle::current();
        let len = input.len();
        let start = if len <= whole { 0 } else { len.saturating_sub(64 << 10) };
        let mut tail = handle.block_on(input.read_range(start..len))?;
        let footer = input.footer_len(&tail[tail.len().saturating_sub(64 << 10)..])?;
        let start = if footer > len - start {
            let mut prefix = handle.block_on(input.read_range(len - footer..start))?;
            prefix.append(&mut tail);
            tail = prefix;
            len - footer
        } else {
            start
        };
        let proof = input.footer_proof(&tail);
        let inner =
            Inner { input, handle, span: Mutex::new((start, tail.into())), failure: Mutex::new(None) };
        Ok((Self(Arc::new(inner)), proof))
    }

    pub(super) fn input(&self) -> &RemoteInput {
        &self.0.input
    }

    pub(super) fn version(&self, id: &str, schema: &str, proof: &str) -> String {
        self.0.input.version(id, "parquet", schema, proof)
    }

    /// Make one row group resident with a single request.
    pub(super) fn prefetch(&self, range: Range<u64>) -> Result<()> {
        let mut span = self.0.span.lock().unwrap_or_else(|e| e.into_inner());
        if span.0 <= range.start && range.end <= span.0 + span.1.len() as u64 {
            return Ok(());
        }
        let bytes = self.0.handle.block_on(self.0.input.read_range(range.clone()))?;
        *span = (range.start, bytes.into());
        Ok(())
    }

    /// Prefer the cause recorded by a failed fetch over the decoder's wrapper.
    pub(super) fn error(&self, error: Error) -> Error {
        self.0.failure.lock().unwrap_or_else(|e| e.into_inner()).take().unwrap_or(error)
    }

    fn fetch(&self, start: u64, length: Option<u64>) -> std::result::Result<Bytes, ParquetError> {
        self.load(start, length).map_err(|error| {
            let message = error.to_string();
            *self.0.failure.lock().unwrap_or_else(|e| e.into_inner()) = Some(error);
            ParquetError::General(message)
        })
    }

    fn load(&self, start: u64, length: Option<u64>) -> Result<Bytes> {
        let len = self.0.input.len();
        let end = start.checked_add(length.unwrap_or(1)).filter(|&end| end <= len).ok_or_else(corrupt)?;
        let span = self.0.span.lock().unwrap_or_else(|e| e.into_inner());
        let resident = span.0..span.0 + span.1.len() as u64;
        if resident.start <= start && end <= resident.end {
            let until = length.map_or(resident.end, |_| end);
            return Ok(span.1.slice((start - resident.start) as usize..(until - resident.start) as usize));
        }
        drop(span);
        // Page headers are read only inside the prefetched row group.
        let Some(length) = length else { return Err(corrupt()) };
        Ok(self.0.handle.block_on(self.0.input.read_range(start..start + length))?.into())
    }
}

/// Byte span of each row group's column chunks.
pub(super) fn spans(metadata: &ParquetMetaData, len: u64) -> Result<Vec<Range<u64>>> {
    let mut spans = Vec::with_capacity(metadata.num_row_groups());
    for group in metadata.row_groups() {
        // The lowest start and highest end over the group's column chunks.
        let (mut first, mut last) = (u64::MAX, 0);
        for column in group.columns() {
            let (start, size) = column.byte_range();
            let end = start.checked_add(size).filter(|&end| end <= len).ok_or_else(corrupt)?;
            (first, last) = (first.min(start), last.max(end));
        }
        spans.push(if first > last { 0..0 } else { first..last });
    }
    Ok(spans)
}

fn corrupt() -> Error {
    invalid("invalid Parquet column layout")
}

impl Length for Ranged {
    fn len(&self) -> u64 {
        self.0.input.len()
    }
}

impl ChunkReader for Ranged {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> std::result::Result<Self::T, ParquetError> {
        Ok(self.fetch(start, None)?.reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> std::result::Result<Bytes, ParquetError> {
        self.fetch(start, Some(length as u64))
    }
}

/// The resident network chunk and the offset of its first unread byte.
type Chunk = (Box<dyn AsRef<[u8]> + Send>, usize);

/// A blocking reader over a pinned response. Only the current network
/// chunk is resident. The first error is kept for the caller.
pub(super) struct Streamed {
    body: RemoteBody,
    handle: Handle,
    chunk: Option<Chunk>,
    failure: Arc<Mutex<Option<Error>>>,
}

impl Streamed {
    /// Return the verified head, then the remaining body. A range-capable
    /// origin proves its version from the first 64 KiB before any row is read.
    pub(super) fn open(
        input: &RemoteInput,
        verify: impl FnOnce(&str) -> bool,
    ) -> Result<(impl Read + Send, Arc<Mutex<Option<Error>>>)> {
        let handle = Handle::current();
        let body = handle.block_on(input.open(None))?;
        let mut stream = Self { body, handle, chunk: None, failure: Arc::default() };
        let mut head = Vec::new();
        (&mut stream).take(input.len().min(64 << 10)).read_to_end(&mut head).map_err(|e| stream.cause(e))?;
        if !verify(&input.head_proof(&head)) {
            return Err(Error::VersionGone("external input changed after planning".into()));
        }
        let failure = stream.failure.clone();
        Ok((Read::chain(std::io::Cursor::new(head), stream), failure))
    }

    fn cause(&self, error: std::io::Error) -> Error {
        self.failure.lock().unwrap_or_else(|e| e.into_inner()).take().unwrap_or_else(|| runtime(error))
    }
}

impl Read for Streamed {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        loop {
            if let Some((chunk, offset)) = &mut self.chunk {
                let data = &chunk.as_ref().as_ref()[*offset..];
                if !data.is_empty() {
                    let n = data.len().min(out.len());
                    out[..n].copy_from_slice(&data[..n]);
                    *offset += n;
                    return Ok(n);
                }
            }
            match self.handle.block_on(self.body.next()) {
                Ok(Some(bytes)) => self.chunk = Some((Box::new(bytes), 0)),
                Ok(None) => return Ok(0),
                Err(error) => {
                    let message = error.to_string();
                    *self.failure.lock().unwrap_or_else(|e| e.into_inner()) = Some(error);
                    return Err(std::io::Error::other(message));
                }
            }
        }
    }
}

/// One version check per external input: the probe node's HEAD and the
/// bounded sample that proves it become the source identity the
/// coordinator composes into the input version.
pub(in crate::assigned) async fn version(uri: String, format: String) -> Result<String> {
    let source = tl_pack::RemoteInput::probe(&uri).await?;
    let sample = source.sample(&format).await?;
    Ok(source.source(&sample))
}
