//! `.pk` files: 64-byte aligned chunks followed by a recovery trailer that no read path touches.
//!
//! Trailer, little endian: magic, version `u32`, chunk count `u32`, `{ offset u64, len u64, blake3 }` per
//! chunk, then the length of all that as `u32` and a CRC32 over everything before it as `u32`.
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream;
use tl_core::{Result, invalid, raw_hash, runtime};
use tl_objects::{Objects, Payload};
use tl_types::{Extent, PackId, RawHash};
use uuid::Uuid;

use crate::span::check_name;
use crate::{PackOutput, PackWriter};

const MAX_CHUNKS: usize = 4096;
/// Lets a dense tensor chunk be used in place by vectorized code.
pub(crate) const ALIGNMENT: usize = 64;
const MAGIC: &[u8; 8] = b"TLPACKTR";
const VERSION: u32 = 1;
const HEADER: usize = 16;
const ENTRY: usize = 48;
const FOOTER: usize = 8;

/// One chunk recorded in a pack's recovery trailer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackTrailerEntry {
    pub offset: u64,
    pub len: u64,
    pub hash: RawHash,
}

pub(crate) struct Pack {
    id: PackId,
    scope: String,
    key: String,
    objects: Arc<dyn Objects>,
    /// Chunks and the padding between them, in file order.
    parts: Parts,
    extents: Vec<Extent>,
}

impl Pack {
    pub fn new(scope: &str, objects: Arc<dyn Objects>) -> Self {
        let id = Uuid::now_v7().as_u128();
        let key = format!("packs/{scope}/{id:032x}.pk");
        Self { id, scope: scope.to_owned(), key, objects, parts: Parts::default(), extents: Vec::new() }
    }

    fn trailer(&self) -> Bytes {
        let body = HEADER + ENTRY * self.extents.len();
        let mut out = Vec::with_capacity(body + FOOTER);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.extend_from_slice(&(self.extents.len() as u32).to_le_bytes());
        for extent in &self.extents {
            out.extend_from_slice(&extent.offset.to_le_bytes());
            out.extend_from_slice(&extent.len.to_le_bytes());
            out.extend_from_slice(&extent.hash);
        }
        out.extend_from_slice(&(body as u32).to_le_bytes());
        out.extend_from_slice(&crc32fast::hash(&out).to_le_bytes());
        out.into()
    }
}

#[async_trait]
impl PackWriter for Pack {
    fn pack_id(&self) -> PackId {
        self.id
    }

    fn push(&mut self, bytes: Bytes, hash: RawHash) -> Result<Extent> {
        check_name("pack scope", &self.scope)?;
        if self.extents.len() == MAX_CHUNKS {
            return Err(invalid(format!("a pack holds at most {MAX_CHUNKS} chunks")));
        }
        // The caller hashed the chunk to name it. Hashing again would double the cost of every write.
        debug_assert_eq!(raw_hash(&bytes), hash, "pack chunk does not match its BLAKE3 hash");
        let padding = self.parts.len.next_multiple_of(ALIGNMENT) - self.parts.len;
        self.parts.push(Bytes::from_static(&[0; ALIGNMENT]).slice(..padding));
        let (offset, len) = (self.parts.len as u64, bytes.len() as u64);
        self.parts.push(bytes);
        let extent = Extent { origin: 0, key: self.key.clone(), offset, len, hash };
        self.extents.push(extent.clone());
        Ok(extent)
    }

    async fn finish(mut self: Box<Self>) -> Result<PackOutput> {
        if self.extents.is_empty() {
            return Err(invalid("a pack needs at least one chunk"));
        }
        let trailer = self.trailer();
        self.parts.push(trailer);
        let total_bytes = self.parts.len as u64;
        self.objects.put(&self.key, self.parts.into_payload()).await?;
        Ok(PackOutput {
            pack_id: self.id,
            scope: self.scope,
            key: self.key,
            extents: self.extents,
            total_bytes,
        })
    }
}

/// Buffers that make up one object, kept apart until the upload.
#[derive(Default)]
pub(crate) struct Parts {
    parts: Vec<Bytes>,
    pub len: usize,
}

impl Parts {
    pub fn push(&mut self, part: Bytes) {
        self.len += part.len();
        if !part.is_empty() {
            self.parts.push(part);
        }
    }

    /// Several parts stay apart, since a local file needs no contiguous buffer.
    pub fn into_payload(mut self) -> Payload {
        if self.parts.len() == 1
            && let Some(only) = self.parts.pop()
        {
            return Payload::Bytes(only);
        }
        let stream = Box::pin(stream::iter(self.parts.into_iter().map(Ok)));
        Payload::Stream { len: self.len as u64, stream }
    }
}

/// Chunk locations and hashes of a complete `.pk` file, for inspection and recovery without a manifest.
/// Checks the trailer itself. The caller compares each chunk with its hash.
pub fn read_pack_trailer(bytes: &[u8]) -> Result<Vec<PackTrailerEntry>> {
    parse_trailer(bytes).ok_or_else(|| runtime("pack trailer is missing or corrupt"))
}

/// Whether a `.pk` file has nothing but the chunks of its trailer, with zeros to align them.
pub fn pack_has_only(bytes: &[u8], chunks: &[PackTrailerEntry]) -> bool {
    let mut end = 0;
    let dense = chunks.iter().all(|chunk| {
        let padding = bytes.get(end..chunk.offset as usize);
        end = (chunk.offset + chunk.len) as usize;
        padding.is_some_and(|zeros| zeros.len() < ALIGNMENT && zeros.iter().all(|byte| *byte == 0))
    });
    dense && bytes.len().checked_sub(end) == Some(HEADER + ENTRY * chunks.len() + FOOTER)
}

fn parse_trailer(bytes: &[u8]) -> Option<Vec<PackTrailerEntry>> {
    let (rest, crc) = bytes.split_last_chunk::<4>()?;
    let (rest, body) = rest.split_last_chunk::<4>()?;
    let start = rest.len().checked_sub(u32::from_le_bytes(*body) as usize)?;
    if crc32fast::hash(&bytes[start..bytes.len() - 4]) != u32::from_le_bytes(*crc) {
        return None;
    }
    let entries = rest[start..].strip_prefix(MAGIC)?.strip_prefix(&VERSION.to_le_bytes())?;
    let (count, entries) = entries.split_first_chunk::<4>()?;
    let count = u32::from_le_bytes(*count) as usize;
    if count == 0 || count > MAX_CHUNKS || entries.len() != ENTRY.checked_mul(count)? {
        return None;
    }
    let mut free = 0;
    let entry = |raw: &[u8; ENTRY]| {
        let (offset, raw) = raw.split_first_chunk()?;
        let (len, hash) = raw.split_first_chunk()?;
        let (offset, len) = (u64::from_le_bytes(*offset), u64::from_le_bytes(*len));
        let valid = offset >= free && offset.is_multiple_of(ALIGNMENT as u64);
        free = offset.checked_add(len).filter(|end| valid && *end <= start as u64)?;
        Some(PackTrailerEntry { offset, len, hash: hash.try_into().ok()? })
    };
    entries.as_chunks::<ENTRY>().0.iter().map(entry).collect()
}
