//! Blob packs and 1-RTT range reads (O-D3). A pack `blobs/p<id>.pack` is blobs back to back, then
//! the key-map run of their hashes (key: the first 16 bytes of the BLAKE3 hash; payload: the
//! blob's `Span`), so writing the run costs no extra PUT. Blobs up to 4 MiB share packs of up to
//! 32 MiB; a larger blob is a pack of its own. A blob column stores the hash and the span (`at`),
//! so a cold read is one ranged GET; `locate` probes the key map for a hash without one. Reads go
//! by 256 KiB blocks through the disk cache: a read fetches at least one block ahead, and missing
//! adjacent blocks come in one GET.

use crate::keymap::{self, Run};
use crate::objstore::Store;
use bytes::{Bytes, BytesMut};
use fg_model::formats::{self, Span};
use fg_model::ids::{FileId, Key};
use fg_model::wire::PackFile;
use fg_model::{Error, Result};
use futures::future::try_join_all;
use object_store::path::Path;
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

    /// Writes the pack with its key-map run in the tail.
    pub async fn finish(mut self, store: &Store) -> Result<PackFile> {
        self.entries.sort_by_key(|e| e.0);
        let run = formats::encode(&self.entries)?;
        let start = self.data.len() as u64;
        self.data.extend_from_slice(&run);
        let (path, size) = (pack_path(self.id), self.data.len() as u64);
        store.put(&path, self.data.freeze()).await?;
        keymap::remember::<Span>(store, &path, start, &run)?;
        Ok(PackFile { id: self.id, size, tail: start..size })
    }
}

/// The key-map run of a committed pack.
pub fn run(pack: &PackFile) -> Run {
    Run { path: pack_path(pack.id), tail: pack.tail.clone() }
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

#[cfg(test)]
#[path = "tests/blobs.rs"]
mod tests;
