//! Blob packs and 1-RTT range reads (O-D3). A pack `blobs/p<id>.pack` is blobs back to back, then
//! the key-map run of their hashes (key: the first 16 bytes of the BLAKE3 hash; payload: the
//! blob's `Span`), so writing the run costs no extra PUT. Blobs up to 4 MiB share packs of up to
//! 32 MiB; a larger blob is a pack of its own. A blob column stores the hash and the span (`at`),
//! so a cold read is one ranged GET; `locate` probes the key map for a hash without one. Reads go
//! by 256 KiB blocks through the disk cache: a read fetches at least one block ahead, and missing
//! adjacent blocks come in one GET.

use crate::keymap::{self, Run};
use crate::lancefile::Decoded;
use crate::objstore::Store;
use arrow_array::Array;
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_schema::DataType;
use bytes::{Bytes, BytesMut};
use fg_model::formats::{self, Span};
use fg_model::ids::{FileId, Key};
use fg_model::wire::PackFile;
use fg_model::{Error, Result};
use futures::FutureExt;
use futures::future::try_join_all;
use object_store::path::Path;
use std::collections::BTreeSet;
use std::ops::Range;

/// Blobs larger than this get a pack of their own.
pub const OWN_PACK: usize = 4 << 20;
/// A shared pack holds at most this many bytes of blobs.
pub const PACK: usize = 32 << 20;
/// Reads fetch whole blocks of this size: the read-ahead.
pub const BLOCK: u64 = 256 << 10;

pub fn pack_path(id: FileId) -> Path {
    Path::from(format!("blobs/p{}.pack", id.0))
}

/// Packs blobs into `p<id>`.
pub struct PackWriter {
    id: FileId,
    data: BytesMut,
    entries: Vec<(Key, Span)>,
}

impl PackWriter {
    pub fn new(id: FileId) -> Self {
        PackWriter { id, data: BytesMut::new(), entries: vec![] }
    }

    /// Adds a blob; a hash already in the pack adds nothing. The blob comes back when it does not
    /// belong here: over 4 MiB (unless the pack is empty, so it becomes a pack of its own), or
    /// past the 32 MiB a shared pack holds. The caller writes it to another pack.
    pub fn push(&mut self, hash: Key, bytes: Bytes) -> Option<Bytes> {
        if self.entries.iter().any(|e| e.0 == hash) {
            return None;
        }
        let shared = bytes.len() <= OWN_PACK && self.data.len() + bytes.len() <= PACK;
        if !self.entries.is_empty() && !shared {
            return Some(bytes);
        }
        let (off, len) = (self.data.len() as u64, bytes.len() as u64);
        self.entries.push((hash, Span { pack: self.id, off, len }));
        self.data.extend_from_slice(&bytes);
        None
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Writes the pack with its key-map run in the tail. Its blobs also go to the disk cache by
    /// the blocks `read` asks for, so a read in this process after its upload (a run's bundle, a
    /// blob a local op opens) costs no GET.
    pub async fn finish(mut self, store: &Store) -> Result<PackFile> {
        self.entries.sort_by_key(|e| e.0);
        let run = formats::encode(&self.entries)?;
        let start = self.data.len() as u64;
        self.data.extend_from_slice(&run);
        let (path, size, data) = (pack_path(self.id), self.data.len() as u64, self.data.freeze());
        store.put(&path, data.clone()).await?;
        keymap::remember::<Span>(store, &path, start, &run)?;
        for (_, span) in &self.entries {
            for b in 0..span.len.div_ceil(BLOCK) {
                let r = span.off + b * BLOCK..span.off + ((b + 1) * BLOCK).min(span.len);
                store.cache(&path, r.clone(), &data[r.start as usize..r.end as usize]);
            }
        }
        Ok(PackFile { id: self.id, size, tail: start..size })
    }
}

/// The key-map run of a committed pack.
pub fn run(pack: &PackFile) -> Run {
    Run { path: pack_path(pack.id), tail: pack.tail.clone() }
}

/// A blob's content hash: BLAKE3, 64 lowercase hex digits.
pub fn hash(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

/// The key of a blob hash (64 hex digits): its first 16 bytes.
pub fn key(hash: &str) -> Result<Key> {
    let bad = || Error::Invalid(format!("blob hash {hash:?}"));
    let digit = |i: usize| u8::from_str_radix(hash.get(i..i + 2).ok_or_else(bad)?, 16).map_err(|_| bad());
    let bytes = (0..16).map(|i| digit(2 * i)).collect::<Result<Vec<u8>>>()?;
    Ok(Key(bytes.try_into().expect("16 bytes")))
}

/// Where each blob is, by its key, among `runs` (newest first): one parallel probe.
pub async fn locate(store: &Store, runs: &[Run], hashes: &[Key]) -> Result<Vec<Option<Span>>> {
    keymap::lookup::<Span>(store, runs, hashes).await
}

/// The bytes `range` of the blob at `span`. Whole 256 KiB blocks are read and cached, the
/// missing adjacent ones in one GET each run of them, in parallel.
pub async fn read(store: &Store, span: Span, range: Range<u64>) -> Result<Bytes> {
    let range = range.start.min(span.len)..range.end.min(span.len);
    if range.is_empty() {
        return Ok(Bytes::new());
    }
    if let Some(Decoded::Ahead(read)) = store.runs.get(&ahead_key(span))
        && let Ok(bytes) = read.await
        && range.end <= bytes.len() as u64
    {
        return Ok(bytes.slice(range.start as usize..range.end as usize));
    }
    let path = pack_path(span.pack);
    let block = |b: u64| b * BLOCK..((b + 1) * BLOCK).min(span.len);
    let at = |r: Range<u64>| span.off + r.start..span.off + r.end;
    let blocks: Vec<u64> = (range.start / BLOCK..range.end.div_ceil(BLOCK)).collect();
    let mut held: Vec<Option<Bytes>> = blocks.iter().map(|b| store.cached(&path, at(block(*b)))).collect();
    let mut gaps: Vec<Range<usize>> = vec![];
    for i in (0..blocks.len()).filter(|i| held[*i].is_none()) {
        match gaps.last_mut() {
            Some(g) if g.end == i => g.end += 1,
            _ => gaps.push(i..i + 1),
        }
    }
    let path = &path;
    let fetch = gaps.iter().map(|g| {
        let whole = block(blocks[g.start]).start..block(blocks[g.end - 1]).end;
        async move { Ok::<_, Error>((g.clone(), whole.start, store.fetch(path, at(whole)).await?)) }
    });
    for (g, from, bytes) in try_join_all(fetch).await? {
        for i in g {
            let r = block(blocks[i]);
            let piece = bytes.slice((r.start - from) as usize..(r.end - from) as usize);
            store.cache(path, at(r), &piece);
            held[i] = Some(piece);
        }
    }
    let first = blocks[0] * BLOCK;
    let mut out = BytesMut::with_capacity((range.end - range.start) as usize);
    held.into_iter().flatten().for_each(|b| out.extend_from_slice(&b));
    Ok(out.freeze().slice((range.start - first) as usize..(range.end - first) as usize))
}

/// Whether values of type `t` can hold blob cells.
pub fn holds_blobs(t: &DataType) -> bool {
    match t {
        DataType::Struct(f) => formats::is_blob(f) || f.iter().any(|f| holds_blobs(f.data_type())),
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) | DataType::Map(f, _) => {
            holds_blobs(f.data_type())
        }
        _ => false,
    }
}

/// The packs the blob cells in `a` point at, and the keys of those without a location.
pub(crate) fn refs(a: &dyn Array, packs: &mut BTreeSet<FileId>, keys: &mut Vec<Key>) -> Result<()> {
    let mut bad = Ok(());
    cells(a, &mut |hash, span| match span {
        Some(span) => drop(packs.insert(span.pack)),
        None => key(hash).map_or_else(|e| bad = Err(e), |k| keys.push(k)),
    });
    bad
}

/// Calls `f` with the hash and location of each blob cell in `a`.
fn cells(a: &dyn Array, f: &mut dyn FnMut(&str, Option<Span>)) {
    match a.data_type() {
        DataType::Struct(t) if formats::is_blob(t) => {
            let (hash, at) = (a.as_struct().column(0).as_string::<i32>(), a.as_struct().column(2));
            let at = at.as_fixed_size_binary();
            for i in (0..a.len()).filter(|i| a.is_valid(*i)) {
                let span =
                    at.is_valid(i).then(|| formats::blob_span(at.value(i).try_into().expect("16 bytes")));
                f(hash.value(i), span);
            }
        }
        DataType::Struct(_) => a.as_struct().columns().iter().for_each(|c| cells(c, f)),
        DataType::List(_) => cells(a.as_list::<i32>().values(), f),
        DataType::LargeList(_) => cells(a.as_list::<i64>().values(), f),
        DataType::FixedSizeList(..) => cells(a.as_fixed_size_list().values(), f),
        DataType::Map(..) => cells(a.as_map().entries(), f),
        _ => {}
    }
}

/// The most bytes of one blob `ahead` reads, and of all the blobs of one call.
const AHEAD: (u64, u64) = (4 << 20, 64 << 20);

/// Starts reading the located blobs of `rows` (their first `AHEAD.0` bytes, up to `AHEAD.1` in
/// all) at once, so a worker that reads them one after another waits on these GETs and sends
/// none of its own. Blobs the disk cache holds are left to it.
pub fn ahead(store: &Store, rows: &RecordBatch) {
    let (mut spans, mut budget) = (vec![], AHEAD.1);
    rows.columns().iter().for_each(|c| cells(c, &mut |_, span| spans.extend(span)));
    let held = |s: &Span| store.cached(&pack_path(s.pack), s.off..s.off + s.len.min(BLOCK)).is_some();
    spans.retain(|s| !held(s) && store.runs.get(&ahead_key(*s)).is_none());
    for span in spans {
        budget = match budget.checked_sub(span.len.min(AHEAD.0)) {
            Some(left) => left,
            None => break,
        };
        let (s, path, len) = (store.clone(), pack_path(span.pack), span.len.min(AHEAD.0));
        let read = async move { s.fetch(&path, span.off..span.off + len).await.map_err(|e| e.to_string()) };
        let read = read.boxed().shared();
        tokio::spawn(read.clone());
        store.runs.put(ahead_key(span), Decoded::Ahead(read), len as usize);
    }
}

fn ahead_key(span: Span) -> String {
    format!("{}@{}+{}", pack_path(span.pack), span.off, span.len)
}

/// How many blobs pack `p` holds: its key-map footer's count.
pub(crate) async fn count(store: &Store, p: &PackFile) -> Result<u64> {
    Ok(keymap::footer::<Span>(store, &run(p), formats::PAGE as u64).await?.0.count)
}

#[cfg(test)]
#[path = "tests/blobs.rs"]
mod tests;
