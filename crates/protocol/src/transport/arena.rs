//! The per-connection shared-memory arena: one file under `/dev/shm` that the sender maps
//! writable and the receiver maps read-only. The protocol, for any user of a region:
//!
//! 1. `Arena::write` allocates a free region (`RegionWriter::alloc`) and encodes the batch
//!    into it (`buffers::encode`), each buffer copied once or named where it already is.
//! 2. The sender sends the handle `name, offset, length` (`BodyKind::Buffers`).
//! 3. The receiver maps the arena once (`Mapped::view`); its arrays point into the region.
//! 4. When the last of them is dropped, the receiver sends `Release { offset }` and the
//!    sender's `Arena::release` makes the region reusable. (A buffer named as a `Ref` is
//!    lent instead: the sender holds it until the receiver's `Unref`.) Regions are reused in
//!    allocation order (a ring) that wraps to the start as soon as the start is free, so
//!    the pages touched stay near the bytes in flight and steady-state batches cost one
//!    memory copy and no page faults.

use std::collections::{HashMap, VecDeque};
use std::fs::OpenOptions;
use std::path::Path;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use fg_core::{Error, Result};

use crate::transport::buffers::{BodyHandle, Ref, RegionWriter};
use memmap2::{Mmap, MmapMut};
use tokio::sync::mpsc;

/// Size of each connection's arena, unless `FG_ARENA_BYTES` sets it: a node runtime gives
/// a worker with `memory=` half of it, since the pages a worker's arena holds count against
/// its limit. A batch that finds no room goes as a one-off segment the receiver copies.
pub const ARENA_BYTES: usize = 512 << 20;

fn arena_bytes() -> usize {
    static BYTES: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *BYTES.get_or_init(|| {
        std::env::var("FG_ARENA_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(ARENA_BYTES)
    })
}

const ALIGN: usize = 64;

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// The sending side.
pub struct Arena {
    pub name: String,
    base: NonNull<u8>,
    len: usize,
    _map: MmapMut,
    /// Open with a shared lock while the arena lives: `remove_dead_arenas` takes the
    /// lock of an arena whose process is gone (any pid namespace) and removes its file.
    _owner: std::fs::File,
    /// Regions in allocation order: `(offset, length, released)`.
    regions: Mutex<VecDeque<(usize, usize, bool)>>,
}

// SAFETY: `base` points into `_map`, which lives as long as the arena. Regions are handed
// out under the `regions` lock and each is written by one sender before its handle is
// sent; no two live regions overlap, so concurrent senders never write the same bytes.
unsafe impl Send for Arena {}
// SAFETY: as above; shared access only reads `base`/`len` and locks `regions`.
unsafe impl Sync for Arena {}

impl Arena {
    pub fn create(dir: &Path) -> Result<Arena> {
        static SWEPT: std::sync::Once = std::sync::Once::new();
        SWEPT.call_once(|| remove_dead_arenas(dir));
        let name = format!(
            "fg-arena-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(dir.join(&name))?;
        f.lock_shared()?;
        let len = arena_bytes();
        f.set_len(len as u64)?;
        // SAFETY: the file was just created by this process; only this arena writes it,
        // and only into regions it owns (see `alloc`).
        let mut map = unsafe { MmapMut::map_mut(&f)? };
        let base =
            NonNull::new(map.as_mut_ptr()).ok_or_else(|| Error::Protocol("null map".into()))?;
        Ok(Arena {
            name,
            base,
            len,
            _map: map,
            _owner: f,
            regions: Mutex::default(),
        })
    }

    fn reserve(&self, want: usize) -> Option<usize> {
        let want = want.div_ceil(ALIGN) * ALIGN;
        let mut r = self.regions.lock().unwrap();
        let off = match (r.front(), r.back()) {
            (None, _) | (_, None) => (want <= self.len).then_some(0),
            (Some(&(head, _, _)), Some(&(o, l, _))) => {
                let tail = o + l;
                // Unwrapped while the newest region starts at or after the oldest; a wrapped
                // ring may end exactly at the oldest region, and is then full.
                if o >= head {
                    // Wrap as soon as the start is free: the pages in use stay near the bytes
                    // in flight, and a worker's `memory=` counts the pages it touched.
                    if head >= want {
                        Some(0)
                    } else if self.len - tail >= want {
                        Some(tail)
                    } else {
                        None
                    }
                } else if head - tail >= want {
                    Some(tail)
                } else {
                    None
                }
            }
        }?;
        r.push_back((off, want, false));
        Some(off)
    }

    /// The region at `offset` is no longer read by the peer.
    pub fn release(&self, offset: usize) {
        let mut r = self.regions.lock().unwrap();
        if let Some(e) = r.iter_mut().find(|e| e.0 == offset) {
            e.2 = true;
        }
        while r.front().is_some_and(|e| e.2) {
            r.pop_front();
        }
    }

    /// Encode `batch` into a free region (`buffers::encode`): buffers `can_ref` names stay
    /// where they are, the rest are copied once into the region. `None` when the arena has
    /// no room (the caller falls back to a one-off segment).
    pub fn write(
        &self,
        batch: &RecordBatch,
        can_ref: &dyn Fn(&Buffer) -> Option<Ref>,
    ) -> Result<Option<BodyHandle>> {
        crate::transport::buffers::encode(batch, self, can_ref)
    }
}

impl RegionWriter for Arena {
    fn arena(&self) -> &str {
        &self.name
    }

    #[allow(clippy::mut_from_ref)]
    fn alloc(&self, len: usize) -> Option<(usize, &mut [u8])> {
        if len > self.len / 2 {
            return None;
        }
        let off = self.reserve(len)?;
        // SAFETY: `[off, off + len)` lies inside the mapping (checked by `reserve`) and was
        // just reserved for this caller, so nothing else reads or writes it until its handle
        // is sent and released.
        Some((off, unsafe {
            std::slice::from_raw_parts_mut(self.base.as_ptr().add(off), len)
        }))
    }
}

impl Drop for Arena {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(super::shm::shm_dir().join(&self.name));
    }
}

/// What a receiver sends back once arrays no longer point into memory it was given.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Back {
    /// A region of the peer's arena (`Release`).
    Release(u64),
    /// A buffer the peer lent as a `Ref` (`Unref`).
    Unref(u64),
}

/// A shared-memory file mapped read-only, known to `shareable` while mapped, so buffers
/// pointing into it can be passed on to another process as `Ref`s.
struct MappedFile {
    map: Mmap,
    _known: crate::transport::shareable::Registration,
}

/// Remove the arena files of processes that are gone without removing their own (killed
/// with -9): an arena whose owner's lock this process can take has no owner.
pub fn remove_dead_arenas(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        if !e.file_name().to_string_lossy().starts_with("fg-arena-") {
            continue;
        }
        if let Ok(f) = std::fs::File::open(e.path())
            && f.try_lock().is_ok()
        {
            let _ = std::fs::remove_file(e.path());
        }
    }
}

/// Shared-memory files this connection reads, mapped once each: the peer's arena, and
/// files its `Ref`s name.
#[derive(Default)]
pub struct Mapped {
    maps: HashMap<String, Arc<MappedFile>>,
    dir: Option<std::path::PathBuf>,
}

impl Drop for Mapped {
    fn drop(&mut self) {
        // The connection is gone, and its peer may be: its arena goes once nobody owns it.
        if let Some(dir) = &self.dir {
            remove_dead_arenas(dir);
        }
    }
}

/// Keeps a region or a lent buffer mapped while arrays point into it; tells the peer
/// when they are gone.
struct Held {
    _map: Arc<MappedFile>,
    back: Back,
    to: mpsc::UnboundedSender<Back>,
}

impl Drop for Held {
    fn drop(&mut self) {
        let _ = self.to.send(self.back);
    }
}

impl Mapped {
    fn file(&mut self, dir: &Path, name: &str) -> Result<Arc<MappedFile>> {
        if !crate::transport::shareable::valid_name(name) {
            return Err(Error::Protocol(format!(
                "bad shared-memory file name {name:?}"
            )));
        }
        if let Some(m) = self.maps.get(name) {
            return Ok(m.clone());
        }
        let f = std::fs::File::open(dir.join(name))?;
        // SAFETY: the sender writes an arena region only before sending its handle and does
        // not reuse it before this side releases it, and a lent buffer is kept unchanged by
        // its lender until this side returns it, so the bytes read through this read-only
        // mapping do not change while arrays point at them.
        let map = unsafe { Mmap::map(&f)? };
        let known =
            crate::transport::shareable::register(map.as_ptr() as usize, map.len(), name, 0);
        let m = Arc::new(MappedFile { map, _known: known });
        self.maps.insert(name.to_string(), m.clone());
        Ok(m)
    }

    fn buffer(file: Arc<MappedFile>, offset: usize, len: usize, held: Held) -> Result<Buffer> {
        if offset + len > file.map.len() {
            return Err(Error::Protocol(
                "shared buffer out of its file's bounds".into(),
            ));
        }
        let ptr = NonNull::new(file.map.as_ptr() as *mut u8)
            .ok_or_else(|| Error::Protocol("null mapping".into()))?;
        // SAFETY: `[offset, offset + len)` is inside the mapping (checked above), which
        // `held` keeps alive; the bytes are not written while mapped here (see `file`).
        Ok(unsafe { Buffer::from_custom_allocation(ptr.add(offset), len, Arc::new(held)) })
    }

    /// The region `[offset, offset + len)` of the peer's arena `name`.
    pub fn view(
        &mut self,
        dir: &Path,
        name: &str,
        offset: usize,
        len: usize,
        to: &mpsc::UnboundedSender<Back>,
    ) -> Result<Buffer> {
        if !name.starts_with("fg-arena-") {
            return Err(Error::Protocol(format!("bad arena name {name:?}")));
        }
        self.dir.get_or_insert_with(|| dir.to_path_buf());
        let file = self.file(dir, name)?;
        let held = Held {
            _map: file.clone(),
            back: Back::Release(offset as u64),
            to: to.clone(),
        };
        Self::buffer(file, offset, len, held)
    }

    /// The buffer a `Ref` names, kept lent until the returned buffer is dropped.
    pub fn lent(
        &mut self,
        dir: &Path,
        r: &Ref,
        to: &mpsc::UnboundedSender<Back>,
    ) -> Result<Buffer> {
        let file = self.file(dir, &r.file)?;
        let held = Held {
            _map: file.clone(),
            back: Back::Unref(r.lend),
            to: to.clone(),
        };
        Self::buffer(file, r.offset as usize, r.len as usize, held)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arenas_of_gone_processes_are_removed_live_ones_kept() {
        let dir = tempfile::tempdir().unwrap();
        let live = Arena::create(dir.path()).unwrap();
        // A file no process holds, as a killed process leaves it.
        std::fs::write(dir.path().join("fg-arena-999999-0"), b"").unwrap();
        remove_dead_arenas(dir.path());
        assert!(dir.path().join(&live.name).exists());
        assert!(!dir.path().join("fg-arena-999999-0").exists());
    }

    #[test]
    fn regions_are_reused_after_release() {
        let dir = tempfile::tempdir().unwrap();
        let a = Arena::create(dir.path()).unwrap();
        let x = a.reserve(ARENA_BYTES / 2).unwrap();
        let y = a.reserve(ARENA_BYTES / 4).unwrap();
        assert!(a.reserve(ARENA_BYTES / 2).is_none(), "full");
        a.release(y);
        assert!(a.reserve(ARENA_BYTES / 2).is_none(), "x is still read");
        a.release(x);
        assert_eq!(
            a.reserve(ARENA_BYTES / 2),
            Some(0),
            "both released: from the start"
        );
    }

    #[test]
    fn a_steady_stream_touches_only_the_pages_in_flight() {
        let dir = tempfile::tempdir().unwrap();
        let a = Arena::create(dir.path()).unwrap();
        let mut live = std::collections::VecDeque::new();
        let mut highest = 0;
        for _ in 0..2000 {
            let off = a.reserve(1 << 20).unwrap();
            highest = highest.max(off + (1 << 20));
            live.push_back(off);
            if live.len() > 2 {
                a.release(live.pop_front().unwrap());
            }
        }
        assert!(highest <= 4 << 20, "{highest} bytes of the arena touched");
    }

    #[test]
    fn a_ring_wrapped_up_to_its_oldest_region_is_full() {
        let dir = tempfile::tempdir().unwrap();
        let a = Arena::create(dir.path()).unwrap();
        let q = ARENA_BYTES / 4;
        let r: Vec<usize> = (0..4).map(|_| a.reserve(q).unwrap()).collect();
        a.release(r[0]);
        assert_eq!(a.reserve(q), Some(0), "wraps into the released start");
        // The ring now ends where its oldest live region starts.
        assert_eq!(a.reserve(q), None, "the regions at q.. are still read");
    }

    #[test]
    fn a_batch_is_encoded_into_a_region() {
        let dir = tempfile::tempdir().unwrap();
        let a = Arena::create(dir.path()).unwrap();
        let b = RecordBatch::try_from_iter([(
            "x",
            std::sync::Arc::new(arrow_array::Int64Array::from_iter_values(0..(1 << 20)))
                as arrow_array::ArrayRef,
        )])
        .unwrap();
        let h = a.write(&b, &|_| None).unwrap().expect("fits");
        let (rel, _rx) = mpsc::unbounded_channel::<Back>();
        let view = Mapped::default()
            .view(
                dir.path(),
                &h.arena,
                h.offset as usize,
                h.len as usize,
                &rel,
            )
            .unwrap();
        let back =
            crate::transport::buffers::decode(view, &crate::transport::buffers::no_refs).unwrap();
        assert_eq!(back, b);
    }
}
