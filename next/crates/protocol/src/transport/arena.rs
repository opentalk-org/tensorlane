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
use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use fg_core::{Error, Result};

use crate::transport::buffers::{BodyHandle, Ref, RegionGuard, RegionWriter};
use crate::transport::shm;
use memmap2::{Mmap, MmapMut};
use tokio::sync::mpsc;

/// Size of each connection's arena, unless `FG_ARENA_BYTES` sets it: a node runtime gives
/// a worker with `memory=` half of it, since the pages a worker's arena holds count against
/// its limit. A batch that finds no room goes as a one-off segment the receiver copies.
pub const ARENA_BYTES: usize = 512 << 20;

/// Maximum distinct read-only mappings kept strongly cached per connection (prevents
/// `vm.max_map_count` exhaustion from unlinked shm files while keeping active arenas hot).
const MAX_CACHED_MAPS: usize = 16;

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

#[derive(Clone, Copy, PartialEq, Eq)]
enum RegionState {
    /// A sender holds `&mut [u8]`; wire `Release` must ignore it.
    Writing,
    /// Finalized and in flight to the peer; wire `Release` may free it.
    InFlight,
}

struct Region {
    offset: usize,
    len: usize,
    state: RegionState,
}

#[derive(Default)]
struct Regions {
    /// Live regions sorted by `offset`.
    entries: Vec<Region>,
    /// Highest byte offset backed by `fallocate_range` so writes cannot SIGBUS.
    high_water: usize,
}

/// The sending side.
pub struct Arena {
    pub name: String,
    dir: PathBuf,
    base: NonNull<u8>,
    len: usize,
    _map: MmapMut,
    /// Open with a shared lock while the arena lives: `remove_dead_arenas` takes the
    /// lock of an arena whose process is gone (any pid namespace) and removes its file.
    owner: std::fs::File,
    /// Regions in allocation order.
    regions: Mutex<Regions>,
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
        let mut len = arena_bytes();
        if let Some(avail) = shm::available_bytes(dir) {
            let cap = usize::try_from(avail / 2).unwrap_or(usize::MAX) & !4095;
            len = len.min(cap);
            if len < 2 * shm::SHM_MIN_BYTES {
                return Err(std::io::Error::from_raw_os_error(libc::ENOSPC).into());
            }
        }
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let name = format!("fg-arena-{pid}-{seq}");
        // Create under a temp name outside `fg-arena-*` and acquire the shared lock before
        // renaming so `remove_dead_arenas` can never unlink a freshly created live arena.
        let tmp_path = dir.join(format!(".fg-arena-tmp-{pid}-{seq}"));
        let final_path = dir.join(&name);
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        let setup = (|| -> Result<MmapMut> {
            f.lock_shared()?;
            f.set_len(len as u64)?;
            // SAFETY: the file was just created by this process; only this arena writes it,
            // and only into regions it owns and has backed via `fallocate_range`.
            let map = unsafe { MmapMut::map_mut(&f)? };
            std::fs::rename(&tmp_path, &final_path)?;
            Ok(map)
        })();
        let mut map = match setup {
            Ok(m) => m,
            Err(e) => {
                drop(f);
                let _ = std::fs::remove_file(&tmp_path);
                return Err(e);
            }
        };
        let base =
            NonNull::new(map.as_mut_ptr()).ok_or_else(|| Error::Protocol("null map".into()))?;
        Ok(Arena {
            name,
            dir: dir.to_path_buf(),
            base,
            len,
            _map: map,
            owner: f,
            regions: Mutex::default(),
        })
    }

    fn reserve(&self, want: usize) -> Option<usize> {
        // Never push a 0-length region, which would alias the next offset.
        let want = want.max(1).checked_add(ALIGN - 1)? / ALIGN * ALIGN;
        let mut r = self.regions.lock().unwrap_or_else(|e| e.into_inner());
        let mut cursor = 0usize;
        let mut at = r.entries.len();
        for (i, e) in r.entries.iter().enumerate() {
            if e.offset >= cursor && e.offset - cursor >= want {
                at = i;
                break;
            }
            cursor = cursor.max(e.offset.checked_add(e.len)?);
        }
        let end = cursor.checked_add(want)?;
        if end > self.len {
            return None;
        }
        if end > r.high_water {
            shm::fallocate_range(&self.owner, r.high_water as u64, (end - r.high_water) as u64)
                .ok()?;
            r.high_water = end;
        }
        r.entries.insert(
            at,
            Region {
                offset: cursor,
                len: want,
                state: RegionState::Writing,
            },
        );
        Some(cursor)
    }

    /// The region at `offset` is no longer read by the peer. Ignores premature releases of
    /// regions still being written or duplicate releases.
    pub fn release(&self, offset: usize) {
        let mut r = self.regions.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(i) = r
            .entries
            .iter()
            .position(|e| e.offset == offset && e.state == RegionState::InFlight)
        {
            r.entries.remove(i);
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

    fn alloc(&self, len: usize) -> Option<RegionGuard<'_>> {
        if len > self.len / 2 {
            return None;
        }
        let off = self.reserve(len)?;
        // SAFETY: `[off, off + len)` lies inside the mapping (checked by `reserve`), has
        // backing pages via `fallocate_range`, and stays in `RegionState::Writing` (immune to
        // wire `Release`) until `RegionGuard` commits or aborts.
        let buf = unsafe { std::slice::from_raw_parts_mut(self.base.as_ptr().add(off), len) };
        Some(RegionGuard::new(self, off, buf))
    }

    fn commit(&self, offset: usize) {
        let mut r = self.regions.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(e) = r
            .entries
            .iter_mut()
            .find(|e| e.offset == offset && e.state == RegionState::Writing)
        {
            e.state = RegionState::InFlight;
        }
    }

    fn abort(&self, offset: usize) {
        let mut r = self.regions.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(i) = r
            .entries
            .iter()
            .position(|e| e.offset == offset && e.state == RegionState::Writing)
        {
            r.entries.remove(i);
        }
    }
}

impl Drop for Arena {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(self.dir.join(&self.name));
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
    // Declared before `map` so Drop unregisters the pointer range before `munmap` runs.
    _known: crate::transport::shareable::Registration,
    map: Mmap,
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
    maps: HashMap<String, Weak<MappedFile>>,
    recent: VecDeque<(String, Arc<MappedFile>)>,
    dir: Option<PathBuf>,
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
    fn remember(&mut self, name: &str, m: &Arc<MappedFile>) {
        if let Some(i) = self.recent.iter().position(|(n, _)| n == name) {
            let entry = self.recent.remove(i).unwrap();
            self.recent.push_back(entry);
            return;
        }
        self.recent.push_back((name.to_string(), m.clone()));
        while self.recent.len() > MAX_CACHED_MAPS {
            self.recent.pop_front();
        }
        if self.maps.len() > MAX_CACHED_MAPS * 2 {
            self.maps.retain(|_, w| w.strong_count() > 0);
        }
    }

    fn file(&mut self, dir: &Path, name: &str) -> Result<Arc<MappedFile>> {
        if !crate::transport::shareable::valid_name(name) {
            return Err(Error::Protocol(format!(
                "bad shared-memory file name {name:?}"
            )));
        }
        if let Some(m) = self.maps.get(name).and_then(Weak::upgrade) {
            self.remember(name, &m);
            return Ok(m);
        }
        let f = std::fs::File::open(dir.join(name))?;
        // SAFETY: the sender writes an arena region only before sending its handle and does
        // not reuse it before this side releases it, and a lent buffer is kept unchanged by
        // its lender until this side returns it, so the bytes read through this read-only
        // mapping do not change while arrays point at them.
        let map = unsafe { Mmap::map(&f)? };
        let known =
            crate::transport::shareable::register(map.as_ptr() as usize, map.len(), name, 0);
        let m = Arc::new(MappedFile { _known: known, map });
        self.maps.insert(name.to_string(), Arc::downgrade(&m));
        self.remember(name, &m);
        Ok(m)
    }

    fn buffer(file: Arc<MappedFile>, offset: usize, len: usize, held: Held) -> Result<Buffer> {
        let end = offset
            .checked_add(len)
            .ok_or_else(|| Error::Protocol("shared buffer offset overflow".into()))?;
        if end > file.map.len() {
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
        let offset = usize::try_from(r.offset)
            .map_err(|_| Error::Protocol("lent buffer offset overflow".into()))?;
        let len = usize::try_from(r.len)
            .map_err(|_| Error::Protocol("lent buffer length overflow".into()))?;
        let file = self.file(dir, &r.file)?;
        let held = Held {
            _map: file.clone(),
            back: Back::Unref(r.lend),
            to: to.clone(),
        };
        Self::buffer(file, offset, len, held)
    }
}
