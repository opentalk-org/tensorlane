//! The per-connection shared-memory arena: one file under `/dev/shm` that the sender maps
//! writable and the receiver maps read-only. The sender encodes a batch's Arrow IPC stream
//! straight into a free region (the one copy) and sends `name, offset, length`; the
//! receiver's arrays point into the region, and when the last of them is dropped the
//! receiver sends `Release` and the sender reuses the region. Pages are touched once, so
//! steady-state batches cost one memory copy and no page faults.

use std::collections::{HashMap, VecDeque};
use std::fs::OpenOptions;
use std::path::Path;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::writer::StreamWriter;
use fg_core::{Error, Result};
use memmap2::{Mmap, MmapMut};
use tokio::sync::mpsc;

/// Size of each connection's arena.
pub const ARENA_BYTES: usize = 512 << 20;

const ALIGN: usize = 64;

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// The sending side.
pub struct Arena {
    pub name: String,
    base: NonNull<u8>,
    len: usize,
    _map: MmapMut,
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
        f.set_len(ARENA_BYTES as u64)?;
        // SAFETY: the file was just created by this process; only this arena writes it,
        // and only into regions it owns (see `alloc`).
        let mut map = unsafe { MmapMut::map_mut(&f)? };
        let base =
            NonNull::new(map.as_mut_ptr()).ok_or_else(|| Error::Protocol("null map".into()))?;
        Ok(Arena {
            name,
            base,
            len: ARENA_BYTES,
            _map: map,
            regions: Mutex::default(),
        })
    }

    fn alloc(&self, want: usize) -> Option<usize> {
        let want = want.div_ceil(ALIGN) * ALIGN;
        let mut r = self.regions.lock().unwrap();
        let off = match (r.front(), r.back()) {
            (None, _) | (_, None) => (want <= self.len).then_some(0),
            (Some(&(head, _, _)), Some(&(o, l, _))) => {
                let tail = o + l;
                if tail >= head {
                    if self.len - tail >= want {
                        Some(tail)
                    } else if head >= want {
                        Some(0)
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

    /// Encode `batch` into a free region; `(offset, length)`, or `None` when the arena has
    /// no room (the caller falls back to a one-off segment).
    pub fn write(&self, batch: &RecordBatch) -> Result<Option<(usize, usize)>> {
        // The IPC stream is the buffers plus metadata and padding; Arrow's writer pads more
        // than the buffers' own sizes suggest (8.39 MB of int64 encode to 8.52 MB).
        let mem = batch.get_array_memory_size();
        let bound = mem + mem / 16 + (1 << 20);
        if bound > self.len / 2 {
            return Ok(None);
        }
        let Some(off) = self.alloc(bound) else {
            return Ok(None);
        };
        // SAFETY: `[off, off + bound)` lies inside the mapping (checked by `alloc`) and was
        // just allocated to this call, so nothing else reads or writes it until its handle
        // is sent.
        let region = unsafe { std::slice::from_raw_parts_mut(self.base.as_ptr().add(off), bound) };
        let mut cursor = std::io::Cursor::new(region);
        let written = (|| -> std::result::Result<usize, arrow_schema::ArrowError> {
            let mut w = StreamWriter::try_new(&mut cursor, &batch.schema())?;
            w.write(batch)?;
            w.finish()?;
            drop(w);
            Ok(cursor.position() as usize)
        })();
        match written {
            Ok(n) => Ok(Some((off, n))),
            Err(_) => {
                self.release(off);
                Ok(None)
            }
        }
    }
}

impl Drop for Arena {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(super::shm::shm_dir().join(&self.name));
    }
}

/// Arenas of the peer this connection reads from, mapped once each.
#[derive(Default)]
pub struct Mapped {
    maps: HashMap<String, Arc<Mmap>>,
}

/// Keeps a region mapped while arrays point into it; tells the peer when they are gone.
struct Region {
    _map: Arc<Mmap>,
    offset: usize,
    release: mpsc::UnboundedSender<u64>,
}

impl Drop for Region {
    fn drop(&mut self) {
        let _ = self.release.send(self.offset as u64);
    }
}

impl Mapped {
    pub fn view(
        &mut self,
        dir: &Path,
        name: &str,
        offset: usize,
        len: usize,
        release: &mpsc::UnboundedSender<u64>,
    ) -> Result<Buffer> {
        if name.contains('/') || !name.starts_with("fg-arena-") {
            return Err(Error::Protocol(format!("bad arena name {name:?}")));
        }
        let map = match self.maps.get(name) {
            Some(m) => m.clone(),
            None => {
                let path = dir.join(name);
                let f = std::fs::File::open(&path)?;
                // SAFETY: the sender only writes regions it has not yet sent and does not
                // reuse a region before this side releases it, so the bytes read through
                // this read-only mapping do not change while arrays point at them.
                let m = Arc::new(unsafe { Mmap::map(&f)? });
                // Both sides have it mapped; the file goes away with the last mapping.
                let _ = std::fs::remove_file(&path);
                self.maps.insert(name.to_string(), m.clone());
                m
            }
        };
        if offset + len > map.len() {
            return Err(Error::Protocol("arena region out of bounds".into()));
        }
        let ptr = NonNull::new(map.as_ptr() as *mut u8)
            .ok_or_else(|| Error::Protocol("null mapping".into()))?;
        let owner = Arc::new(Region {
            _map: map,
            offset,
            release: release.clone(),
        });
        // SAFETY: `[offset, offset + len)` is inside the mapping (checked above), which
        // `owner` keeps alive; the region is not written while mapped here (see above).
        Ok(unsafe { Buffer::from_custom_allocation(ptr.add(offset), len, owner) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn regions_are_reused_after_release() {
        let dir = tempfile::tempdir().unwrap();
        let a = Arena::create(dir.path()).unwrap();
        let x = a.alloc(ARENA_BYTES / 2).unwrap();
        let y = a.alloc(ARENA_BYTES / 4).unwrap();
        assert!(a.alloc(ARENA_BYTES / 2).is_none(), "full");
        a.release(y);
        assert!(a.alloc(ARENA_BYTES / 2).is_none(), "x is still read");
        a.release(x);
        assert_eq!(
            a.alloc(ARENA_BYTES / 2),
            Some(0),
            "both released: from the start"
        );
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
        let (off, len) = a.write(&b).unwrap().expect("fits");
        assert_eq!(len, fg_protocol::ipc_bytes(&b).unwrap().len());
        let (rel, _rx) = mpsc::unbounded_channel();
        let view = Mapped::default()
            .view(dir.path(), &a.name, off, len, &rel)
            .unwrap();
        assert_eq!(fg_protocol::ipc_decode(view).unwrap(), b);
    }
}
