//! Per-store NVMe slab cache: disposable, verified on every hit, written by one process per host.
mod dir;
mod index;
mod ring;
mod toc;
mod writer;

use std::fs::File;
use std::io;
use std::ops::Range;
use std::sync::{Mutex, PoisonError};

use bytes::Bytes;
use tl_core::{Result, invalid, raw_hash, runtime};
use tl_types::RawHash;

use self::dir::StoreDir;
use self::index::{Index, Slot};
use self::ring::Ring;
use self::toc::{MAX_SEGMENT, TOC_BYTES, TOC_ENTRIES};
use self::writer::{Piece, Writer};
use crate::pack::ALIGNMENT;
use crate::span::{Span, check_name, low64};
use crate::{SlabConfig, SlabTier};

pub(crate) struct Slab {
    ring: Ring,
    index: Index,
    /// `None` when another process writes this slab, or after a failed write.
    writer: Mutex<Option<Writer>>,
    /// Held until the writer committed its last segment on drop.
    _lock: Option<File>,
}

impl Slab {
    /// Open the slab of one store and rebuild its index, or `None` if the cache is turned off.
    pub fn open(config: &SlabConfig) -> Result<Option<Self>> {
        if config.max_bytes == 0 {
            return Ok(None);
        }
        check_name("store id", &config.store_id.0)?;
        let SlabConfig { ring_files, segment_bytes, .. } = *config;
        let segments = usize::try_from(config.max_bytes).map_err(runtime)? / segment_bytes.max(1);
        if ring_files == 0
            || segments < 2
            || segment_bytes < 2 * TOC_BYTES
            || !segment_bytes.is_multiple_of(TOC_BYTES)
            || segment_bytes > MAX_SEGMENT
        {
            return Err(invalid("a slab needs ring files and two or more segments of whole 4 KiB pages"));
        }
        Self::load(config, segments).map(Some).map_err(|e| runtime(format!("slab cache: {e}")))
    }

    fn load(config: &SlabConfig, segments: usize) -> io::Result<Self> {
        let dir = StoreDir::open(&config.dir, &config.store_id.0)?;
        let lock = dir.lock()?;
        let owned = lock.is_some();
        let ring = Ring::open(&dir, config.ring_files, segments, config.segment_bytes, owned)?;
        if owned {
            ring.trim()?;
        }
        let index = Index::new(segments * TOC_ENTRIES);
        restore(&ring, &index)?;
        let newest = (0..segments).max_by_key(|&segment| ring.generation(segment)).unwrap_or(0);
        // A table never holds the last generation, so there is a next one.
        let writer = owned.then(|| Writer::new((newest + 1) % segments, ring.generation(newest) + 1));
        Ok(Self { ring, index, writer: Mutex::new(writer), _lock: lock })
    }

    /// Cached bytes that match the span's hash, aligned like a pack chunk. The check also covers a disk
    /// error and, in a process without the writer lock, a segment that the writer has replaced.
    pub fn get(&self, span: &Span, tier: SlabTier) -> Option<Bytes> {
        let (data, slots) = self.assemble(span, tier)?;
        if span.verify(&data).is_none() {
            for (key, slot) in slots {
                self.index.remove(key, &slot);
            }
            return None;
        }
        Some(data)
    }

    /// The unchecked bytes of a span and the slots they came from.
    fn assemble(&self, span: &Span, tier: SlabTier) -> Option<(Bytes, Vec<(u64, Slot)>)> {
        if tier == SlabTier::Bypass {
            return None;
        }
        let find = |(key, range): (u64, Range<usize>)| {
            Some((key, self.index.lookup(key, range.len(), tier == SlabTier::Pin)?))
        };
        let slots = self.pieces(span).map(find).collect::<Option<Vec<_>>>()?;
        let (mut buf, start) = aligned(span.len);
        let mut rest = &mut buf[start..start + span.len];
        for (key, slot) in &slots {
            let (out, after) = rest.split_at_mut(slot.len as usize);
            self.read(*key, slot, out)?;
            rest = after;
        }
        Some((Bytes::from(buf).slice(start..start + span.len), slots))
    }

    /// The cached piece that holds byte `at` of a span, and its place in the span. A piece has its own
    /// hash, so part of a large value can be checked without the rest.
    pub fn get_piece(&self, span: &Span, at: usize) -> Option<(Range<usize>, Bytes)> {
        let (key, range) = self.piece(span, at / self.ring.capacity());
        let slot = self.index.lookup(key, range.len(), false)?;
        let (mut buf, start) = aligned(range.len());
        let out = &mut buf[start..start + range.len()];
        self.read(key, &slot, out)?;
        if low64(&raw_hash(out)) != slot.tag {
            self.index.remove(key, &slot);
            return None;
        }
        let data = Bytes::from(buf).slice(start..start + range.len());
        Some((range, data))
    }

    /// Read a slot, or return `None` if the writer took its segment meanwhile.
    fn read(&self, key: u64, slot: &Slot, out: &mut [u8]) -> Option<()> {
        let _pin = self.ring.pin(slot.segment, slot.generation)?;
        if self.ring.read(slot.segment, slot.offset as usize, out).is_err() {
            // The next read fetches the value again and can admit it.
            self.index.remove(key, slot);
            return None;
        }
        Some(())
    }

    /// Offer bytes with this verified hash after a miss. A failed write ends caching for this process,
    /// because the value itself was read fine.
    pub fn admit(&self, span: &Span, data: &[u8], hash: RawHash, tier: SlabTier) {
        if tier != SlabTier::Bypass {
            let pinned = tier == SlabTier::Pin;
            self.append(span, data, hash, pinned, |key| pinned || self.index.read_before(key));
        }
    }

    /// Cache bytes that were just written, without waiting for a second read.
    pub fn write_through(&self, span: &Span, data: &[u8], hash: RawHash) {
        self.append(span, data, hash, false, |_| true);
    }

    fn append(&self, span: &Span, data: &[u8], hash: RawHash, pinned: bool, wanted: impl Fn(u64) -> bool) {
        // A value of more than half the slab would push out everything else on every read.
        if span.len > self.ring.segments() * self.ring.capacity() / 2 {
            return;
        }
        let mut guard = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(writer) = guard.as_mut() else { return };
        for (key, range) in self.pieces(span) {
            // An entry can outlive its segment if the table on disk was damaged.
            let current = |slot: Slot| self.ring.generation(slot.segment) == slot.generation;
            let cached = self.index.peek(key, range.len()).is_some_and(current);
            if cached || !wanted(key) {
                continue;
            }
            let data = &data[range];
            let hash = if data.len() == span.len { hash } else { raw_hash(data) };
            if writer.append(&self.ring, &self.index, &Piece { key, hash, data, hits: 0, pinned }).is_err() {
                *guard = None;
                return;
            }
        }
    }

    /// Cache keys of a span and the bytes behind each. A value larger than a segment takes several.
    fn pieces(&self, span: &Span) -> impl Iterator<Item = (u64, Range<usize>)> {
        (0..span.len.div_ceil(self.ring.capacity())).map(|i| self.piece(span, i))
    }

    fn piece(&self, span: &Span, i: usize) -> (u64, Range<usize>) {
        let mut key = blake3::Hasher::new();
        for part in [span.origin, span.offset, span.len as u64, span.tag(), i as u64] {
            key.update(&part.to_le_bytes());
        }
        key.update(span.key.as_bytes());
        let start = i * self.ring.capacity();
        (low64(key.finalize().as_bytes()), start..span.len.min(start + self.ring.capacity()))
    }
}

/// A buffer and the position in it from which `len` bytes are aligned.
fn aligned(len: usize) -> (Vec<u8>, usize) {
    let buf = vec![0; len + ALIGNMENT - 1];
    let start = buf.as_ptr().align_offset(ALIGNMENT);
    (buf, start)
}

/// Read the tables of all committed segments, on several threads because a large slab has thousands.
fn restore(ring: &Ring, index: &Index) -> io::Result<()> {
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get()).min(ring.segments());
    let restore_every = |first: usize| {
        for segment in (first..ring.segments()).step_by(threads) {
            let Some((generation, entries)) = ring.read_toc(segment)? else { continue };
            ring.set_generation(segment, generation);
            for entry in entries {
                index.restore(entry.key, entry.slot(segment, generation), entry.pinned);
            }
        }
        Ok(())
    };
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads).map(|first| scope.spawn(move || restore_every(first))).collect();
        let join = |worker: std::thread::ScopedJoinHandle<'_, io::Result<()>>| {
            worker.join().map_err(|_| io::Error::other("index rebuild panicked"))?
        };
        workers.into_iter().try_for_each(join)
    })
}

impl Drop for Slab {
    fn drop(&mut self) {
        let writer = self.writer.get_mut().unwrap_or_else(PoisonError::into_inner);
        if let Some(writer) = writer {
            // Without its table the segment counts as torn and is not used after a restart.
            let _ = writer.commit(&self.ring);
        }
    }
}

#[cfg(test)]
mod dir_tests;
#[cfg(test)]
mod tests;
