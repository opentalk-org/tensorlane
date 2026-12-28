//! The single append position of a slab: fill a segment, commit it with its table, reclaim the oldest one.
use std::cmp::Reverse;
use std::io;

use tl_types::RawHash;

use super::index::{Entry, Index};
use super::ring::Ring;
use super::toc::{TOC_ENTRIES, TocEntry};

pub(super) struct Writer {
    /// Next segment to reclaim, the oldest one.
    next: usize,
    next_generation: u64,
    open: Option<Open>,
}

/// Segment being filled. Its entries are readable at once but only survive a restart once committed.
struct Open {
    segment: usize,
    generation: u64,
    used: usize,
    toc: Vec<TocEntry>,
}

/// One piece to append.
pub(super) struct Piece<'a> {
    pub key: u64,
    pub hash: RawHash,
    pub data: &'a [u8],
    pub hits: u8,
    pub pinned: bool,
}

impl Writer {
    pub fn new(next: usize, next_generation: u64) -> Self {
        Self { next, next_generation, open: None }
    }

    /// Append a piece of at most one segment and make it readable. Readers holding every segment make
    /// this a no-op.
    pub fn append(&mut self, ring: &Ring, index: &Index, piece: &Piece<'_>) -> io::Result<()> {
        let fits =
            |open: &Open| open.used + piece.data.len() <= ring.capacity() && open.toc.len() < TOC_ENTRIES;
        if !self.open.as_ref().is_some_and(fits) {
            self.commit(ring)?;
            self.reclaim(ring, index, piece.data.len())?;
        }
        self.open.as_mut().map_or(Ok(()), |open| open.append(ring, index, piece))
    }

    /// Write the table of the open segment, which makes it survive a restart.
    pub fn commit(&mut self, ring: &Ring) -> io::Result<()> {
        self.open.take().map_or(Ok(()), |open| ring.write_toc(open.segment, open.generation, &open.toc))
    }

    /// Reopen the oldest segment without readers, keeping its pinned and recently read pieces if `need`
    /// still fits.
    fn reclaim(&mut self, ring: &Ring, index: &Index, need: usize) -> io::Result<()> {
        let generation = self.next_generation;
        let following =
            generation.checked_add(1).ok_or_else(|| io::Error::other("generations are used up"))?;
        for _ in 0..ring.segments() {
            let segment = self.next;
            self.next = (segment + 1) % ring.segments();
            // Nothing leaves the index before the segment is certainly free of readers.
            let Some(old) = ring.claim(segment, generation) else { continue };
            self.next_generation = following;

            let toc = ring.read_toc(segment)?.map_or_else(Vec::new, |(_, toc)| toc);
            let live = toc
                .into_iter()
                .filter_map(|entry| Some((index.remove(entry.key, &entry.slot(segment, old))?, entry)));
            let mut kept = Vec::new();
            for (state, entry) in survivors(live.collect(), ring.capacity(), need) {
                let mut data = vec![0; entry.len as usize];
                ring.read(segment, entry.offset as usize, &mut data)?;
                kept.push((state, entry, data));
            }
            ring.clear_toc(segment)?;
            let mut open = Open { segment, generation, used: 0, toc: Vec::with_capacity(TOC_ENTRIES) };
            for (Entry { hits, pinned, .. }, TocEntry { key, hash, .. }, data) in &kept {
                let hits = hits.saturating_sub(1);
                open.append(ring, index, &Piece { key: *key, hash: *hash, data, hits, pinned: *pinned })?;
            }
            self.open = Some(open);
            return Ok(());
        }
        Ok(())
    }
}

/// Entries of a reclaimed segment that move to the front, the most valuable first. Pinned ones may take all
/// the room beside `need`. Moving others only up to half of a segment bounds the extra writes to one per
/// new byte.
fn survivors(mut live: Vec<(Entry, TocEntry)>, capacity: usize, need: usize) -> Vec<(Entry, TocEntry)> {
    let room = capacity - need;
    let (mut used, mut count) = (0, 0);
    live.sort_by_key(|(state, _)| (!state.pinned, Reverse(state.hits)));
    live.retain(|(state, entry)| {
        let (bytes, entries) = match state {
            Entry { pinned: true, .. } => (room, TOC_ENTRIES - 1),
            Entry { hits: 0, .. } => return false,
            _ => (room.min(capacity / 2), TOC_ENTRIES / 2),
        };
        let len = entry.len as usize;
        let fits = used + len <= bytes && count < entries;
        if fits {
            (used, count) = (used + len, count + 1);
        }
        fits
    });
    live
}

impl Open {
    fn append(&mut self, ring: &Ring, index: &Index, piece: &Piece<'_>) -> io::Result<()> {
        let Piece { key, hash, data, hits, pinned } = *piece;
        ring.write(self.segment, self.used, data)?;
        let entry = TocEntry { key, offset: self.used as u32, len: data.len() as u32, hash, pinned };
        self.used += data.len();
        index.insert(key, Entry { slot: entry.slot(self.segment, self.generation), hits, pinned });
        self.toc.push(entry);
        Ok(())
    }
}
