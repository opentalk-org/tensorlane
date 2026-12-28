//! Binary pages. Leaf and internal pages share one layout: an internal entry maps the first key of a
//! subtree to its encoded `PagePtr`.
//!
//! Little endian: magic, level `u8` (0 is a leaf), 3 zero bytes, entry count `u32`, `{ key_end u16,
//! value_end u16 }` per entry, then the keys and values back to back. Ends count from the first key.
use bytes::Bytes;
use tl_core::{Result, invalid, runtime};
use tl_types::PagePtr;

pub(super) const MAX_PAGE: usize = 64 << 10;
/// Lets an internal page always hold several children.
pub(super) const MAX_KEY: usize = 8 << 10;
pub(super) const HEADER: usize = 12;
const MAGIC: &[u8; 4] = b"TLB1";
const SLOT: usize = 4;
const PTR: usize = 34;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Entry {
    pub key: Bytes,
    pub value: Bytes,
}

impl Entry {
    /// Bytes this entry takes in a page.
    pub fn size(&self) -> usize {
        SLOT + self.key.len() + self.value.len()
    }
}

/// Pointer to a page and the level it must have, unless it is a root.
#[derive(Clone, Copy, Debug)]
pub(super) struct Link {
    pub ptr: PagePtr,
    pub level: Option<u8>,
}

impl Link {
    pub fn root(ptr: PagePtr) -> Self {
        Self { ptr, level: None }
    }
}

/// A page whose entries are known to lie inside its bytes with keys in strictly ascending order.
#[derive(Clone, Debug)]
pub(super) struct Page {
    raw: Bytes,
    level: u8,
    len: usize,
    /// Where the page was read, which its own child pointers are relative to.
    origin_idx: u16,
}

pub(super) fn encode(level: u8, entries: &[Entry]) -> Result<Bytes> {
    let size = HEADER + entries.iter().map(Entry::size).sum::<usize>();
    if size > MAX_PAGE || entries.iter().any(|entry| entry.key.len() > MAX_KEY) {
        return Err(invalid(format!("tree page of {size} bytes or one of its keys is too large")));
    }
    let mut out = Vec::with_capacity(size);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&[level, 0, 0, 0]);
    out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    let mut end = 0;
    for entry in entries {
        for part in [&entry.key, &entry.value] {
            end += part.len();
            out.extend_from_slice(&(end as u16).to_le_bytes());
        }
    }
    for entry in entries {
        out.extend_from_slice(&entry.key);
        out.extend_from_slice(&entry.value);
    }
    Ok(out.into())
}

impl Page {
    pub fn parse(raw: Bytes, origin_idx: u16) -> Result<Self> {
        let page = Self::checked(raw, origin_idx);
        page.ok_or_else(|| runtime("malformed tree page"))
    }

    fn checked(raw: Bytes, origin_idx: u16) -> Option<Self> {
        let (header, rest) = raw.split_first_chunk::<HEADER>()?;
        if !header.starts_with(MAGIC) || header[5..8] != [0; 3] {
            return None;
        }
        let level = header[4];
        let len = u32::from_le_bytes([header[8], header[9], header[10], header[11]]) as usize;
        let (slots, data) = rest.split_at_checked(len.checked_mul(SLOT)?)?;
        let (mut end, mut last) = (0, None);
        for [k0, k1, v0, v1] in slots.as_chunks::<SLOT>().0 {
            let key_end = usize::from(u16::from_le_bytes([*k0, *k1]));
            let value_end = usize::from(u16::from_le_bytes([*v0, *v1]));
            let (key, value) = (data.get(end..key_end)?, data.get(key_end..value_end)?);
            let ascending = last.is_none_or(|last| last < key);
            if !ascending || key.len() > MAX_KEY || (level > 0 && value.len() != PTR) {
                return None;
            }
            (end, last) = (value_end, Some(key));
        }
        if end != data.len() || (level > 0 && len == 0) {
            return None;
        }
        Some(Self { raw, level, len, origin_idx })
    }

    pub fn level(&self) -> u8 {
        self.level
    }

    pub fn len(&self) -> usize {
        self.len
    }

    /// Start of the first key, then end of key and value per entry, as positions in the page.
    fn bound(&self, i: usize) -> usize {
        let data = HEADER + SLOT * self.len;
        let Some(slot) = i.checked_sub(1) else { return data };
        let at = HEADER + 2 * slot;
        data + usize::from(u16::from_le_bytes([self.raw[at], self.raw[at + 1]]))
    }

    fn key_bytes(&self, i: usize) -> &[u8] {
        &self.raw[self.bound(2 * i)..self.bound(2 * i + 1)]
    }

    pub fn key(&self, i: usize) -> Bytes {
        self.raw.slice(self.bound(2 * i)..self.bound(2 * i + 1))
    }

    pub fn value(&self, i: usize) -> Bytes {
        self.raw.slice(self.bound(2 * i + 1)..self.bound(2 * i + 2))
    }

    /// Number of entries with a key below `key`.
    pub fn below(&self, key: &[u8]) -> usize {
        self.search(|probe| probe < key)
    }

    /// The child whose subtree would hold `key`. Keys below the first one belong to the first child.
    pub fn child_for(&self, key: &[u8]) -> usize {
        self.search(|probe| probe <= key).saturating_sub(1)
    }

    fn search(&self, before: impl Fn(&[u8]) -> bool) -> usize {
        let (mut low, mut high) = (0, self.len);
        while low < high {
            let mid = low.midpoint(high);
            if before(self.key_bytes(mid)) { low = mid + 1 } else { high = mid }
        }
        low
    }

    /// Child pointer in the reader's origin table. A page's origin 0 is the store that holds the page.
    pub fn child(&self, i: usize) -> Result<Link> {
        let value = self.value(i);
        let mut ptr = decode_ptr(&value).ok_or_else(|| runtime("malformed tree page pointer"))?;
        if self.origin_idx != 0 {
            if ptr.origin_idx != 0 {
                // Its index means something only in the upstream commit's origin table.
                return Err(invalid(
                    "an upstream tree refers to a third store; read it with its own origins",
                ));
            }
            ptr.origin_idx = self.origin_idx;
        }
        Ok(Link { ptr, level: self.level.checked_sub(1) })
    }

    pub fn children(&self, range: std::ops::Range<usize>) -> Result<Vec<Link>> {
        range.map(|i| self.child(i)).collect()
    }

    pub fn entries(&self) -> Vec<Entry> {
        (0..self.len).map(|i| Entry { key: self.key(i), value: self.value(i) }).collect()
    }
}

/// Bytes an internal page needs for one child.
pub(super) fn link_bytes(key: &[u8]) -> usize {
    SLOT + key.len() + PTR
}

pub(super) fn encode_ptr(ptr: &PagePtr) -> Bytes {
    let mut out = Vec::with_capacity(PTR);
    out.extend_from_slice(&ptr.origin_idx.to_le_bytes());
    out.extend_from_slice(&ptr.mpk_id.to_le_bytes());
    out.extend_from_slice(&ptr.offset.to_le_bytes());
    out.extend_from_slice(&ptr.len.to_le_bytes());
    out.extend_from_slice(&ptr.page_hash.to_le_bytes());
    out.into()
}

fn decode_ptr(raw: &[u8]) -> Option<PagePtr> {
    let (origin_idx, raw) = raw.split_first_chunk()?;
    let (mpk_id, raw) = raw.split_first_chunk()?;
    let (offset, raw) = raw.split_first_chunk()?;
    let (len, raw) = raw.split_first_chunk()?;
    Some(PagePtr {
        origin_idx: u16::from_le_bytes(*origin_idx),
        mpk_id: u128::from_le_bytes(*mpk_id),
        offset: u32::from_le_bytes(*offset),
        len: u32::from_le_bytes(*len),
        page_hash: u64::from_le_bytes(raw.try_into().ok()?),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(key: &[u8], value: &[u8]) -> Entry {
        Entry { key: Bytes::copy_from_slice(key), value: Bytes::copy_from_slice(value) }
    }

    /// Lay entries out without the checks of `encode`.
    fn raw(level: u8, entries: &[(&[u8], &[u8])]) -> Bytes {
        let mut out = [MAGIC.as_slice(), &[level, 0, 0, 0], &(entries.len() as u32).to_le_bytes()].concat();
        let mut end = 0;
        for part in entries.iter().flat_map(|(key, value)| [key, value]) {
            end += part.len() as u16;
            out.extend_from_slice(&end.to_le_bytes());
        }
        entries.iter().for_each(|(key, value)| out.extend_from_slice(&[*key, *value].concat()));
        out.into()
    }

    #[test]
    fn accepts_only_ascending_bounded_entries_and_whole_pointers() {
        let (longest, oversized, ptr) = ([b'z'; MAX_KEY], [b'z'; MAX_KEY + 1], [0; PTR]);
        let good = raw(0, &[(b"", b"1"), (b"a", b""), (&longest[..], b"2")]);
        assert_eq!(good, encode(0, &[entry(b"", b"1"), entry(b"a", b""), entry(&longest, b"2")]).unwrap());
        assert_eq!(Page::parse(good, 0).unwrap().len(), 3);
        assert!(Page::parse(raw(0, &[]), 0).is_ok());
        assert!(Page::parse(raw(1, &[(b"a", &ptr), (b"b", &ptr)]), 0).is_ok());
        for (what, bad) in [
            ("unordered", raw(0, &[(b"b", b"1"), (b"a", b"2")])),
            ("duplicate", raw(0, &[(b"a", b"1"), (b"a", b"2")])),
            ("oversized key", raw(0, &[(&oversized[..], b"1")])),
            ("short pointer", raw(1, &[(b"a", &ptr[1..])])),
            ("long pointer", raw(1, &[(b"a", &[0; PTR + 1])])),
            ("childless", raw(1, &[])),
            ("trailing bytes", [&raw(0, &[(b"a", b"1")])[..], b"x"].concat().into()),
        ] {
            assert!(Page::parse(bad, 0).is_err(), "{what}");
        }
        let mut backwards = raw(0, &[(b"a", b"1"), (b"b", b"2")]).to_vec();
        backwards[HEADER + 2] = 0; // The first value ends before it starts.
        assert!(Page::parse(backwards.into(), 0).is_err());
    }

    #[test]
    fn refuses_to_write_what_it_could_not_read() {
        assert!(encode(0, &[entry(&[0; MAX_KEY + 1], b"")]).is_err());
        let room = MAX_PAGE - HEADER - SLOT;
        assert_eq!(encode(0, &[entry(b"", &vec![0; room])]).unwrap().len(), MAX_PAGE);
        assert!(encode(0, &[entry(b"", &vec![0; room + 1])]).is_err());
    }
}
