//! Bytes of one pinned Parquet file. The decoder asks for them in small pieces, which come from few requests.
use std::io::Read;
use std::ops::Range;
use std::slice::from_ref;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use parquet::errors::ParquetError;
use parquet::file::metadata::{FooterTail, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::reader::{ChunkReader, Length};
use tl_core::{Error, Result, invalid, runtime};
use tl_objects::{InputFiles, coalesce_ranges};
use tl_types::CasToken;
use tokio::sync::{mpsc, oneshot};

use super::size::{Limits, fits};
use crate::background::Background;

const FOOTER: u64 = 8;
/// Largest part of a column that is fetched when its row group does not fit in RAM.
const WINDOW: u64 = 8 << 20;
/// A store may read a file of this size as a whole, whichever part it returns.
const WHOLE: u64 = 1 << 20;
/// Requests at the same time for columns that are far from each other.
const READS: usize = 8;
/// A page header starts with two numbers of at most this size together.
const PAGE_START: u64 = 12;

/// The version of a file that the run planned with.
pub(super) struct Pinned {
    inputs: InputFiles,
    uri: String,
    version: CasToken,
    len: u64,
    tail: Bytes,
}

impl Pinned {
    pub async fn open(inputs: InputFiles, uri: &str, version: &CasToken, limits: &Limits) -> Result<Self> {
        let len = inputs.size(uri, version).await?;
        let (uri, version) = (uri.to_owned(), version.clone());
        let mut file = Self { inputs, uri, version, len, tail: Bytes::new() };
        file.tail = file.read_one(len.saturating_sub(limits.tail)..len).await?;
        Ok(file)
    }

    /// Parts of the file. Together with what is read between them, they take at most `limit` bytes, unless a
    /// single one is larger.
    async fn read(&self, ranges: &[Range<u64>], limit: u64) -> Result<Vec<Bytes>> {
        if let Some(Range { start, end }) = ranges.iter().find(|r| r.start > r.end || r.end > self.len) {
            return Err(corrupt(format!("it has no bytes {start}..{end}")));
        }
        let start = self.len - self.tail.len() as u64;
        if ranges.iter().all(|range| start <= range.start) {
            let slice = |range: &Range<u64>| {
                self.tail.slice((range.start - start) as usize..(range.end - start) as usize)
            };
            return Ok(ranges.iter().map(slice).collect());
        }
        let (needed, fetched) = (total(ranges), total(coalesce_ranges(ranges)?.fetches()));
        // Parts of one request share its memory, so a few of them would keep all that is between them.
        let dense = fetched <= needed.saturating_add(needed / 8);
        if ranges.len() == 1 || fetched <= limit && (dense || fetched.saturating_add(needed) <= limit) {
            return self.request(ranges, dense).await;
        }
        let parts: Vec<_> = ranges.iter().map(|range| self.request(from_ref(range), true)).collect();
        let parts: Vec<_> = stream::iter(parts).buffered(READS).try_collect().await?;
        Ok(parts.concat())
    }

    /// `dense` parts may keep the memory of the whole request.
    async fn request(&self, ranges: &[Range<u64>], dense: bool) -> Result<Vec<Bytes>> {
        let parts = self.inputs.read_ranges(&self.uri, &self.version, ranges).await?;
        if dense && self.len > WHOLE {
            return Ok(parts);
        }
        Ok(parts.iter().map(|part| Bytes::copy_from_slice(part)).collect())
    }

    async fn read_one(&self, range: Range<u64>) -> Result<Bytes> {
        let mut parts = self.read(from_ref(&range), u64::MAX).await?;
        parts.pop().ok_or_else(|| runtime("a file read returned nothing"))
    }

    /// What the footer says, and where it starts.
    pub async fn metadata(&self, limits: &Limits) -> Result<(ParquetMetaData, u64)> {
        if self.len < FOOTER {
            return Err(corrupt(format!("it has only {} bytes", self.len)));
        }
        let end = self.len - FOOTER;
        let footer = self.read_one(end..self.len).await?;
        let len = FooterTail::try_from(footer.as_ref()).map_err(corrupt)?.metadata_length() as u64;
        let start = end.checked_sub(len).ok_or_else(|| corrupt("its footer is longer than the file"))?;
        fits("the footer", len, limits.footer)?;
        let footer = self.read_one(start..end).await?;
        let decode = move || {
            let metadata = ParquetMetaDataReader::decode_metadata(&footer)?;
            without_false_dictionaries(metadata)
        };
        let metadata = tokio::task::spawn_blocking(decode).await.map_err(runtime)?;
        Ok((metadata.map_err(corrupt)?, start))
    }
}

fn total(ranges: &[Range<u64>]) -> u64 {
    ranges.iter().map(|range| range.end - range.start).fold(0, u64::saturating_add)
}

/// Some writers note a dictionary at 0 or behind the data where there is none. The decoder starts to read a
/// column at its dictionary, so it must not see those.
fn without_false_dictionaries(metadata: ParquetMetaData) -> parquet::errors::Result<ParquetMetaData> {
    let mut metadata = metadata.into_builder();
    let mut groups = metadata.take_row_groups();
    for chunk in groups.iter_mut().flat_map(|group| group.columns_mut()) {
        let data = chunk.data_page_offset();
        if chunk.dictionary_page_offset().is_some_and(|start| start <= 0 || start >= data) {
            *chunk = chunk.clone().into_builder().set_dictionary_page_offset(None).build()?;
        }
    }
    Ok(metadata.set_row_groups(groups).build())
}

pub(super) fn corrupt(cause: impl std::fmt::Display) -> Error {
    invalid(format!("not a readable Parquet file: {cause}"))
}

/// Part of a column chunk that is in RAM.
struct Chunk {
    range: Range<u64>,
    start: u64,
    data: Bytes,
    /// Decoded size of its latest page.
    page: u64,
}

type Request = (Range<u64>, oneshot::Sender<Result<Bytes>>);

struct Inner {
    file: Arc<Pinned>,
    limits: Limits,
    chunks: Mutex<Vec<Chunk>>,
    /// Bytes to fetch at once for a column that is not in RAM as a whole.
    window: u64,
    /// Fetches them on the runtime, for a decoder that waits outside of it.
    requests: mpsc::Sender<Request>,
    _fetcher: Option<Background<()>>,
    /// Why a read failed, which the decoder would turn into text.
    failure: Mutex<Option<Error>>,
}

/// The column chunks of one row group. The decoder may wait for them, so it needs a thread of its own: on the
/// blocking threads of the runtime it could wait for reads that wait for its thread.
#[derive(Clone)]
pub(super) struct Group(Arc<Inner>);

impl Group {
    /// Fetch the whole chunks if they fit in RAM. Otherwise the decoder waits for each part of them.
    pub async fn load(file: Arc<Pinned>, ranges: Vec<Range<u64>>, limits: Limits) -> Result<Self> {
        let whole = total(&ranges) <= limits.group;
        let data =
            if whole { file.read(&ranges, limits.group).await? } else { vec![Bytes::new(); ranges.len()] };
        let window = (limits.group / ranges.len().max(1) as u64).min(WINDOW);
        let chunks = ranges.into_iter().zip(data);
        let chunks = chunks.map(|(range, data)| Chunk { start: range.start, range, data, page: 0 }).collect();
        let (requests, mut asked) = mpsc::channel::<Request>(1);
        let source = file.clone();
        let fetch = async move {
            while let Some((range, reply)) = asked.recv().await {
                // The decoder may have stopped.
                let _gone = reply.send(source.read_one(range).await);
            }
        };
        let _fetcher = (!whole).then(|| Background::spawn(fetch));
        let (chunks, failure) = (Mutex::new(chunks), Mutex::default());
        Ok(Self(Arc::new(Inner { file, limits, chunks, window, requests, _fetcher, failure })))
    }

    /// The error behind one of the decoder.
    pub fn cause(&self, error: impl std::fmt::Display) -> Error {
        let failure = self.0.failure.lock().unwrap_or_else(PoisonError::into_inner).take();
        failure.unwrap_or_else(|| corrupt(error))
    }

    fn fetch(&self, range: Range<u64>) -> Result<Bytes> {
        let stopped = || runtime("the reader of a file stopped");
        let (reply, data) = oneshot::channel();
        self.0.requests.blocking_send((range, reply)).map_err(|_| stopped())?;
        data.blocking_recv().map_err(|_| stopped())?
    }

    /// At least `len` bytes from `start`, and whatever else is there. Fewer only at the end of the chunk.
    fn resident(&self, start: u64, len: u64) -> Result<Bytes> {
        let inner = &self.0;
        let mut chunks = inner.chunks.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(index) = chunks.iter().position(|chunk| chunk.range.contains(&start)) else {
            return Ok(Bytes::new());
        };
        let chunk = &mut chunks[index];
        let end = start.saturating_add(len).min(chunk.range.end);
        if start < chunk.start || chunk.start + (chunk.data.len() as u64) < end {
            fits("a page of the file", end - start, inner.limits.page)?;
            let end = end.max(start.saturating_add(inner.window)).min(chunk.range.end);
            chunk.data = Bytes::new();
            let others: u64 = chunks.iter().map(|chunk| chunk.data.len() as u64).sum();
            if others + (end - start) > inner.limits.page {
                // A large page takes the place of the others, which are fetched again when needed.
                chunks.iter_mut().for_each(|chunk| chunk.data = Bytes::new());
            }
            chunks[index].data = self.fetch(start..end)?;
            chunks[index].start = start;
        }
        let chunk = &chunks[index];
        Ok(chunk.data.slice((start - chunk.start) as usize..))
    }

    /// The start of a page header, unless the page would take too much memory. The decoder would allocate as much
    /// as the header says.
    fn page(&self, start: u64) -> Result<Bytes> {
        let data = self.resident(start, PAGE_START)?;
        if data.is_empty() {
            return Ok(data);
        }
        let size = page_size(&data).ok_or_else(|| corrupt("a page has no valid header"))?;
        let limits = &self.0.limits;
        fits("a decoded page of the file", size, limits.page)?;
        let mut chunks = self.0.chunks.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(chunk) = chunks.iter_mut().find(|chunk| chunk.range.contains(&start)) {
            chunk.page = size;
        }
        let pages = chunks.iter().map(|chunk| chunk.page).fold(0, u64::saturating_add);
        fits("one decoded page of every column", pages, limits.pages)?;
        Ok(data)
    }

    /// Keep the reason of a failure for `cause`.
    fn noted<T>(&self, result: Result<T>) -> parquet::errors::Result<T> {
        result.map_err(|error| {
            let message = error.to_string();
            *self.0.failure.lock().unwrap_or_else(PoisonError::into_inner) = Some(error);
            ParquetError::General(message)
        })
    }
}

/// The decoded size in a page header. Its first fields are the type and this size, both as 32-bit integers in the
/// compact encoding of Thrift.
fn page_size(header: &[u8]) -> Option<u64> {
    const NEXT_I32: u8 = 0x15;
    let mut bytes = header.iter().copied();
    let mut field = || {
        bytes.next().filter(|tag| *tag == NEXT_I32)?;
        let mut value = 0;
        for shift in (0..35).step_by(7) {
            let byte = bytes.next()?;
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Some(value);
            }
        }
        None
    };
    field()?;
    // The lowest bit is the sign.
    field().filter(|size| size % 2 == 0).map(|size| size / 2)
}

impl Length for Group {
    fn len(&self) -> u64 {
        self.0.file.len
    }
}

impl ChunkReader for Group {
    type T = Cursor;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Cursor> {
        Ok(Cursor { group: self.clone(), next: start, data: Bytes::new(), started: false })
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let mut data = self.noted(self.resident(start, length as u64))?;
        if data.len() < length {
            return Err(ParquetError::EOF(format!("a page at byte {start} is longer than its column")));
        }
        data.truncate(length);
        Ok(data)
    }
}

/// Reads a page header, which does not say how long it is.
pub(super) struct Cursor {
    group: Group,
    next: u64,
    data: Bytes,
    started: bool,
}

impl Read for Cursor {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        if self.data.is_empty() {
            let group = &self.group;
            let data = if self.started { group.resident(self.next, 1) } else { group.page(self.next) };
            self.data = group.noted(data).map_err(std::io::Error::other)?;
            self.started = true;
        }
        let part = self.data.split_to(out.len().min(self.data.len()));
        out[..part.len()].copy_from_slice(&part);
        self.next += part.len() as u64;
        Ok(part.len())
    }
}

#[cfg(test)]
mod tests {
    use tl_objects::LocalObjects;

    use super::*;

    #[tokio::test]
    async fn parts_do_not_keep_what_is_between_them() {
        let dir = tempfile::tempdir().unwrap();
        let data: Vec<_> = (0..3 << 20).map(|i: u32| (i % 251) as u8).collect();
        std::fs::write(dir.path().join("a"), &data).unwrap();
        let store = Arc::new(LocalObjects::read_only(dir.path()).unwrap());
        let inputs = InputFiles::default().allow("", store);
        let version = inputs.version("a").await.unwrap();
        let file = Pinned::open(inputs, "a", &version, &Limits::new(1 << 20)).await.unwrap();
        let shared =
            |parts: &[Bytes], distance| parts[0].as_ptr().wrapping_add(distance) == parts[1].as_ptr();
        // One request has both parts. The first pair is all of it, and the second pair is little of it.
        let near = file.read(&[0..5000, 5010..10_000], 1 << 20).await.unwrap();
        assert!(shared(&near, 5010));
        for limit in [1 << 20, 1000] {
            let far = file.read(&[0..100, 500_000..500_100], limit).await.unwrap();
            assert_eq!((&far[0][..], &far[1][..]), (&data[..100], &data[500_000..500_100]));
            assert!(far.iter().all(|part| part.is_unique()) && !shared(&far, 500_000));
        }
        for range in [Range { start: 2, end: 1 }, 0..(3 << 20) + 1] {
            assert!(file.read(&[range], 1 << 20).await.is_err());
        }
    }

    #[test]
    fn the_decoded_size_of_a_page_is_in_its_header() {
        assert_eq!(page_size(&[0x15, 0, 0x15, 0x80, 0x02, 0x15]), Some(128));
        assert_eq!(page_size(&[0x15, 4, 0x15, 0xfe, 0xff, 0xff, 0xff, 0x0f]), Some(i32::MAX as u64));
        for damaged in [&[][..], &[0x15], &[0x15, 0, 0x15, 1], &[0x15, 0, 0x16, 2], &[0xff; 12]] {
            assert_eq!(page_size(damaged), None);
        }
    }
}
