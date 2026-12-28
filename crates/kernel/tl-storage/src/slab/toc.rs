//! 4 KiB table of contents that ends and commits one slab segment.
//!
//! Little endian: magic, generation `u64`, entry count `u32`, `{ key_hash u64, offset u32, len u32, blake3 }`
//! per entry, zeros, then a CRC32 of all that in the last 4 bytes. The top bit of `len` marks a pinned entry.
use tl_types::RawHash;

use super::index::Slot;
use crate::span::low64;

pub(super) const TOC_BYTES: usize = 4096;
const MAGIC: &[u8; 8] = b"TLSLABTC";
const HEADER: usize = 20;
const ENTRY: usize = 48;
const PINNED: u32 = 1 << 31;
/// Keeps the top bit of every length free.
pub(super) const MAX_SEGMENT: usize = PINNED as usize;
/// Entries that fit in one table.
pub(super) const TOC_ENTRIES: usize = (TOC_BYTES - HEADER - 4) / ENTRY;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct TocEntry {
    pub key: u64,
    pub offset: u32,
    pub len: u32,
    /// Hash of these bytes, which are one piece of a large value.
    pub hash: RawHash,
    pub pinned: bool,
}

impl TocEntry {
    pub fn slot(&self, segment: usize, generation: u64) -> Slot {
        Slot { segment, generation, offset: self.offset, len: self.len, tag: low64(&self.hash) }
    }
}

pub(super) fn encode(generation: u64, entries: &[TocEntry]) -> Vec<u8> {
    let mut out = Vec::with_capacity(TOC_BYTES);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&generation.to_le_bytes());
    out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for entry in entries {
        out.extend_from_slice(&entry.key.to_le_bytes());
        out.extend_from_slice(&entry.offset.to_le_bytes());
        out.extend_from_slice(&(entry.len | if entry.pinned { PINNED } else { 0 }).to_le_bytes());
        out.extend_from_slice(&entry.hash);
    }
    out.resize(TOC_BYTES - 4, 0);
    out.extend_from_slice(&crc32fast::hash(&out).to_le_bytes());
    out
}

/// The generation and entries of a committed segment with `capacity` data bytes, or `None` for a torn one.
pub(super) fn decode(toc: &[u8], capacity: usize) -> Option<(u64, Vec<TocEntry>)> {
    let (body, crc) = toc.split_last_chunk::<4>()?;
    if !body.starts_with(MAGIC) || crc32fast::hash(body) != u32::from_le_bytes(*crc) {
        return None;
    }
    let (generation, rest) = body[MAGIC.len()..].split_first_chunk()?;
    let (count, rest) = rest.split_first_chunk()?;
    let generation = u64::from_le_bytes(*generation);
    if generation == 0 || generation == u64::MAX {
        return None;
    }
    let entries = rest.get(..ENTRY.checked_mul(u32::from_le_bytes(*count) as usize)?)?;
    let entry = |raw: &[u8; ENTRY]| {
        let (key, raw) = raw.split_first_chunk()?;
        let (offset, raw) = raw.split_first_chunk()?;
        let (len, hash) = raw.split_first_chunk()?;
        let (offset, len) = (u32::from_le_bytes(*offset), u32::from_le_bytes(*len));
        let (len, pinned) = (len & !PINNED, len & PINNED != 0);
        let inside = (offset as usize).checked_add(len as usize)? <= capacity;
        let (key, hash) = (u64::from_le_bytes(*key), hash.try_into().ok()?);
        inside.then_some(TocEntry { key, offset, len, hash, pinned })
    };
    let entries = entries.as_chunks::<ENTRY>().0.iter().map(entry).collect::<Option<_>>()?;
    Some((generation, entries))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tables_with_impossible_values_are_torn() {
        let entry = |offset, len, pinned| TocEntry { key: 1, offset, len, hash: [3; 32], pinned };
        let entries = [entry(0, 10, true), entry(10, 90, false)];
        let raw = encode(7, &entries);
        assert_eq!(decode(&raw, 100), Some((7, entries.to_vec())));
        assert_eq!(decode(&raw, 99), None);
        assert_eq!(decode(&encode(0, &entries), 100), None);
        assert_eq!(decode(&encode(u64::MAX, &entries), 100), None);
        let mut raw = raw;
        raw[16..20].copy_from_slice(&u32::MAX.to_le_bytes());
        let crc = crc32fast::hash(&raw[..TOC_BYTES - 4]);
        raw[TOC_BYTES - 4..].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(decode(&raw, 100), None);
    }
}
