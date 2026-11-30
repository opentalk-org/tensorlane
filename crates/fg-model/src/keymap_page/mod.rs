//! Key-map runs: sorted unique 16-byte keys with fixed-width payloads.
//!
//! Layout: pages of `PAGE / (16 + width)` entries (key, then payload, little-endian), each page
//! padded to `PAGE` bytes except the last; then the Bloom filter in 32-byte blocks; then the
//! footer: the first key of each page, and the trailer: count u64, pages u32, Bloom blocks u32,
//! payload width u32, magic `FGKM`. A prober holding the footer reads one Bloom block and one page.

use crate::{Error, Result, ids::FileId, key::Key, key::WIDTH};
use std::ops::Range;

pub const PAGE: usize = 16 * 1024;
pub const TRAILER: usize = 24;
const BLOCK: usize = 32;
const MAGIC: &[u8; 4] = b"FGKM";

pub trait Payload: Copy {
    const WIDTH: usize;
    fn put(self, out: &mut Vec<u8>);
    fn get(b: &[u8]) -> Self;
}

/// `_id` of user-keyed tables, `index=` entries and join spill runs: a row of a file.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Row {
    pub file: FileId,
    pub row: u32,
}

/// Cell cache: `n` rows of `file` from `row`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Loc {
    pub file: FileId,
    pub row: u32,
    pub n: u32,
}

/// Blob hash: a byte range of a pack.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Span {
    pub pack: FileId,
    pub off: u64,
    pub len: u64,
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

impl Payload for Row {
    const WIDTH: usize = 12;
    fn put(self, out: &mut Vec<u8>) {
        out.extend(self.file.0.to_le_bytes());
        out.extend(self.row.to_le_bytes());
    }
    fn get(b: &[u8]) -> Row {
        Row {
            file: FileId(u64_at(b, 0)),
            row: u32_at(b, 8),
        }
    }
}

impl Payload for Loc {
    const WIDTH: usize = 16;
    fn put(self, out: &mut Vec<u8>) {
        out.extend(self.file.0.to_le_bytes());
        out.extend(self.row.to_le_bytes());
        out.extend(self.n.to_le_bytes());
    }
    fn get(b: &[u8]) -> Loc {
        Loc {
            file: FileId(u64_at(b, 0)),
            row: u32_at(b, 8),
            n: u32_at(b, 12),
        }
    }
}

impl Payload for Span {
    const WIDTH: usize = 24;
    fn put(self, out: &mut Vec<u8>) {
        out.extend(
            [self.pack.0, self.off, self.len]
                .map(u64::to_le_bytes)
                .concat(),
        );
    }
    fn get(b: &[u8]) -> Span {
        Span {
            pack: FileId(u64_at(b, 0)),
            off: u64_at(b, 8),
            len: u64_at(b, 16),
        }
    }
}

/// splitmix64's finalizer.
fn mix(x: u64) -> u64 {
    let z = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// The Bloom block of `key` among `blocks`, and the 8 bits (one per byte) it sets there. Keys
/// are remixed because `index=` keys start with an order-preserving prefix.
fn bloom_bits(key: &Key, blocks: u32) -> (usize, [u8; 8]) {
    let h = mix(u64_at(&key.0, 0) ^ mix(u64_at(&key.0, 8)));
    (
        ((h as u128 * blocks as u128) >> 64) as usize,
        mix(h).to_le_bytes(),
    )
}

pub fn encode<P: Payload>(entries: &[(Key, P)]) -> Result<Vec<u8>> {
    if !entries.is_sorted_by(|a, b| a.0 < b.0) {
        return Err(Error::Invalid(
            "key-map run: keys not sorted and unique".into(),
        ));
    }
    let per_page = PAGE / (WIDTH + P::WIDTH);
    let mut out = Vec::with_capacity(entries.len() * (WIDTH + P::WIDTH) + PAGE);
    let mut fences = vec![];
    for (i, page) in entries.chunks(per_page).enumerate() {
        out.resize(i * PAGE, 0);
        fences.extend(page[0].0.0);
        for &(key, payload) in page {
            out.extend(key.0);
            payload.put(&mut out);
        }
    }
    let blocks = (entries.len() * 10).div_ceil(BLOCK * 8).max(1) as u32;
    let mut bloom = vec![0u8; blocks as usize * BLOCK];
    for (key, _) in entries {
        let (block, bits) = bloom_bits(key, blocks);
        for bit in bits {
            bloom[block * BLOCK + bit as usize / 8] |= 1 << (bit % 8);
        }
    }
    out.extend(bloom);
    out.extend(fences);
    out.extend((entries.len() as u64).to_le_bytes());
    let pages = (
        entries.len().div_ceil(per_page) as u32,
        blocks,
        P::WIDTH as u32,
    );
    out.extend([pages.0, pages.1, pages.2].map(u32::to_le_bytes).concat());
    out.extend(MAGIC);
    Ok(out)
}

pub fn decode_page<P: Payload>(page: &[u8]) -> Result<Vec<(Key, P)>> {
    if !page.len().is_multiple_of(WIDTH + P::WIDTH) {
        return Err(Error::Corrupt(format!(
            "key-map page of {} bytes",
            page.len()
        )));
    }
    let entry = |e: &[u8]| (Key(e[..WIDTH].try_into().unwrap()), P::get(&e[WIDTH..]));
    Ok(page.chunks(WIDTH + P::WIDTH).map(entry).collect())
}

/// Whether the Bloom block may hold `key`.
pub fn bloom_has(block: &[u8], key: &Key) -> bool {
    let (_, bits) = bloom_bits(key, 1);
    bits.iter()
        .all(|&bit| block[bit as usize / 8] >> (bit % 8) & 1 == 1)
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Footer {
    pub count: u64,
    /// The first key of each page.
    pub fences: Vec<Key>,
    pub bloom_blocks: u32,
    entry: usize,
}

impl Footer {
    /// The footer length, from bytes that end with the trailer.
    pub fn len(end: &[u8]) -> Result<usize> {
        let trailer = end
            .get(end.len().saturating_sub(TRAILER)..)
            .filter(|t| t.len() == TRAILER);
        match trailer {
            Some(t) if &t[20..] == MAGIC => Ok(u32_at(t, 8) as usize * WIDTH + TRAILER),
            _ => Err(Error::Corrupt("key-map run: no trailer".into())),
        }
    }

    /// Decodes the footer at the end of `end`.
    pub fn decode<P: Payload>(end: &[u8]) -> Result<Footer> {
        let len = Footer::len(end)?;
        let short = || Error::Corrupt(format!("key-map footer: needs {len} bytes"));
        let footer = &end[end.len().checked_sub(len).ok_or_else(short)?..];
        let (t, width) = (&footer[footer.len() - TRAILER..], P::WIDTH);
        if u32_at(t, 16) as usize != width {
            let found = u32_at(t, 16);
            return Err(Error::Corrupt(format!(
                "key-map payload width {found}, not {width}"
            )));
        }
        let fences = footer[..footer.len() - TRAILER].chunks(WIDTH);
        let fences = fences.map(|k| Key(k.try_into().unwrap())).collect();
        let (count, bloom_blocks) = (u64_at(t, 0), u32_at(t, 12));
        Ok(Footer {
            count,
            fences,
            bloom_blocks,
            entry: WIDTH + P::WIDTH,
        })
    }

    /// The byte range of page `i`.
    pub fn page(&self, i: usize) -> Range<u64> {
        let per_page = (PAGE / self.entry) as u64;
        let n = per_page.min(self.count - i as u64 * per_page);
        let start = (i * PAGE) as u64;
        start..start + n * self.entry as u64
    }

    /// The byte range of the Bloom block for `key`.
    pub fn bloom_block(&self, key: &Key) -> Range<u64> {
        let bloom = self
            .fences
            .len()
            .checked_sub(1)
            .map_or(0, |last| self.page(last).end);
        let start = bloom + (bloom_bits(key, self.bloom_blocks).0 * BLOCK) as u64;
        start..start + BLOCK as u64
    }
}

#[cfg(test)]
mod tests;
