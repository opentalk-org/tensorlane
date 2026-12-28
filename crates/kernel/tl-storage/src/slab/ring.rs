//! Ring files of fixed-size segments, and the reader pins that keep the writer off a segment in use.
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::SeqCst};

use rustix::fs::OFlags;

use super::dir::StoreDir;
use super::toc::{self, TOC_BYTES, TocEntry};

pub(super) struct Ring {
    /// `None` for a file that does not exist yet, which only a process without the writer lock meets.
    files: Vec<Option<File>>,
    segments: Vec<Segment>,
    segment_bytes: usize,
}

/// Reader and writer race on these two: a reader raises `readers` and then checks `generation`, the
/// writer changes `generation` and then checks `readers`. With sequential consistency at least one of
/// them sees the other and backs off.
#[derive(Default)]
struct Segment {
    readers: AtomicU32,
    /// 0 while the segment has never been written.
    generation: AtomicU64,
}

/// Keeps one segment from being overwritten.
pub(super) struct Pin<'a>(&'a AtomicU32);

impl Drop for Pin<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, SeqCst);
    }
}

impl Ring {
    /// Only the owner of the writer lock may create or change files.
    pub fn open(
        dir: &StoreDir,
        files: usize,
        segments: usize,
        segment_bytes: usize,
        owned: bool,
    ) -> io::Result<Self> {
        let flags = if owned { OFlags::RDWR | OFlags::CREATE } else { OFlags::RDONLY };
        let open = |i| match dir.file(&format!("slab_{i}.bin"), flags) {
            Err(e) if !owned && e.kind() == io::ErrorKind::NotFound => Ok(None),
            file => file.map(Some),
        };
        let files = (0..files).map(open).collect::<io::Result<_>>()?;
        let segments = (0..segments).map(|_| Segment::default()).collect();
        Ok(Self { files, segments, segment_bytes })
    }

    /// Give back the space of a slab that used to be larger.
    pub fn trim(&self) -> io::Result<()> {
        for (i, file) in self.files.iter().enumerate() {
            let segments = (self.segments.len() + self.files.len() - 1 - i) / self.files.len();
            let limit = (segments * self.segment_bytes) as u64;
            if let Some(file) = file
                && file.metadata()?.len() > limit
            {
                file.set_len(limit)?;
            }
        }
        Ok(())
    }

    pub fn segments(&self) -> usize {
        self.segments.len()
    }

    /// Data bytes per segment.
    pub fn capacity(&self) -> usize {
        self.segment_bytes - TOC_BYTES
    }

    pub fn generation(&self, segment: usize) -> u64 {
        self.segments[segment].generation.load(SeqCst)
    }

    pub fn set_generation(&self, segment: usize, generation: u64) {
        self.segments[segment].generation.store(generation, SeqCst);
    }

    /// Take a segment over for writing and return its old generation. `None` leaves it to its readers.
    pub fn claim(&self, segment: usize, generation: u64) -> Option<u64> {
        let state = &self.segments[segment];
        if state.readers.load(SeqCst) > 0 {
            return None;
        }
        let old = state.generation.swap(generation, SeqCst);
        // A reader that pinned it since the first check may still be reading.
        if state.readers.load(SeqCst) > 0 {
            state.generation.store(old, SeqCst);
            return None;
        }
        Some(old)
    }

    /// Hold the segment if it still has this generation.
    pub fn pin(&self, segment: usize, generation: u64) -> Option<Pin<'_>> {
        let state = &self.segments[segment];
        state.readers.fetch_add(1, SeqCst);
        let pin = Pin(&state.readers);
        (state.generation.load(SeqCst) == generation).then_some(pin)
    }

    /// Segments alternate between the files, so resizing the slab keeps the others in place.
    fn locate(&self, segment: usize, offset: usize) -> io::Result<(&File, u64)> {
        let row = segment / self.files.len();
        // A missing file reads like an empty one.
        let file = self.files[segment % self.files.len()].as_ref().ok_or(io::ErrorKind::UnexpectedEof)?;
        Ok((file, (row * self.segment_bytes + offset) as u64))
    }

    pub fn read(&self, segment: usize, offset: usize, out: &mut [u8]) -> io::Result<()> {
        let (file, at) = self.locate(segment, offset)?;
        file.read_exact_at(out, at)
    }

    pub fn write(&self, segment: usize, offset: usize, data: &[u8]) -> io::Result<()> {
        let (file, at) = self.locate(segment, offset)?;
        file.write_all_at(data, at)
    }

    /// The table of a committed segment, or `None` for one never written, torn or in progress.
    pub fn read_toc(&self, segment: usize) -> io::Result<Option<(u64, Vec<TocEntry>)>> {
        let mut raw = [0; TOC_BYTES];
        match self.read(segment, self.capacity(), &mut raw) {
            Ok(()) => Ok(toc::decode(&raw, self.capacity())),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub fn write_toc(&self, segment: usize, generation: u64, entries: &[TocEntry]) -> io::Result<()> {
        self.write(segment, self.capacity(), &toc::encode(generation, entries))
    }

    pub fn clear_toc(&self, segment: usize) -> io::Result<()> {
        self.write(segment, self.capacity(), &[0; TOC_BYTES])
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;

    #[test]
    fn a_segment_is_never_claimed_under_a_reader() {
        let dir = tempfile::tempdir().unwrap();
        let ring = Ring::open(&StoreDir::open(dir.path(), "s").unwrap(), 1, 1, 2 * TOC_BYTES, true).unwrap();
        // `taken` is the last generation that was overwritten. Nobody may still hold it.
        let (taken, broken, done) = (AtomicU64::new(0), AtomicBool::new(false), AtomicBool::new(false));
        std::thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    while !done.load(SeqCst) {
                        let generation = ring.generation(0);
                        if generation > 0
                            && let Some(_pin) = ring.pin(0, generation)
                        {
                            broken.fetch_or((0..20).any(|_| taken.load(SeqCst) >= generation), SeqCst);
                        }
                    }
                });
            }
            for generation in 1..300_000 {
                if let Some(old) = ring.claim(0, generation) {
                    taken.store(old, SeqCst);
                }
            }
            done.store(true, SeqCst);
        });
        assert!(taken.load(SeqCst) > 0 && !broken.load(SeqCst));
    }
}
