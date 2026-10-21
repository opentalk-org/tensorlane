//! The shared-memory arena: frame bodies above a threshold are written once into a
//! segment under `/dev/shm`, and only its name crosses the socket. The receiver maps the
//! segment and hands out Arrow arrays that point into the mapping, so a batch crosses
//! processes with one copy (into the arena) and none through the socket.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_buffer::Buffer;
use fg_core::{Error, Result};
use memmap2::{Mmap, MmapMut};

/// Bodies at least this large go through shared memory; smaller ones stay inline.
pub const SHM_MIN_BYTES: usize = 64 << 10;

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// Where segments live. Test settings may point it elsewhere.
pub fn shm_dir() -> PathBuf {
    std::env::var_os("FG_SHM_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/dev/shm"))
}

/// Whether this process can create segments.
pub fn available(dir: &Path) -> bool {
    let probe = dir.join(format!("fg-probe-{}", std::process::id()));
    let ok = File::create(&probe).is_ok();
    let _ = std::fs::remove_file(&probe);
    ok
}

/// Write `bytes` into a new segment; returns its name (a file name under `shm_dir()`).
/// The receiver unlinks it once mapped.
pub fn write_segment(dir: &Path, bytes: &[u8]) -> Result<String> {
    let name = format!(
        "fg-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    );
    let path = dir.join(&name);
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)?;
    if bytes.len() < (1 << 20) {
        f.write_all(bytes)?;
        return Ok(name);
    }
    f.set_len(bytes.len() as u64)?;
    // SAFETY: the file was just created by this process with `create_new` and nobody else
    // knows its name yet, so no other mapping or writer can alias the region while it is
    // filled.
    let mut map = unsafe { MmapMut::map_mut(&f)? };
    map.copy_from_slice(bytes);
    map.flush_async()?;
    Ok(name)
}

/// Map a segment named by its writer and unlink it; the returned buffer keeps the
/// mapping alive for as long as any array points into it.
pub fn read_segment(dir: &Path, name: &str, len: usize) -> Result<Buffer> {
    if name.contains('/') || !name.starts_with("fg-") {
        return Err(Error::Protocol(format!("bad segment name {name:?}")));
    }
    let path = dir.join(name);
    let f = File::open(&path)?;
    let _ = std::fs::remove_file(&path);
    if len == 0 {
        return Ok(Buffer::from_vec(Vec::<u8>::new()));
    }
    // SAFETY: the writer finished writing before it sent the segment's name and never
    // touches the file again; the file is unlinked, so no later writer can open it. The
    // mapping is read-only.
    let map = unsafe { Mmap::map(&f)? };
    if map.len() < len {
        return Err(Error::Protocol(format!(
            "segment {name} holds {} bytes, frame says {len}",
            map.len()
        )));
    }
    let ptr = NonNull::new(map.as_ptr() as *mut u8)
        .ok_or_else(|| Error::Protocol("null mapping".into()))?;
    let owner: Arc<Mmap> = Arc::new(map);
    // SAFETY: `ptr` points at `len` readable bytes of the mapping owned by `owner`, which
    // the buffer keeps alive; the mapping is never written while mapped here.
    Ok(unsafe { Buffer::from_custom_allocation(ptr, len, owner) })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_round_trip_and_unlink() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        assert!(available(d));
        for size in [10usize, 3_000_000] {
            let data: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
            let name = write_segment(d, &data).unwrap();
            assert!(d.join(&name).exists());
            let buf = read_segment(d, &name, data.len()).unwrap();
            assert!(!d.join(&name).exists(), "receiver unlinks");
            assert_eq!(buf.as_slice(), &data[..]);
        }
        assert!(read_segment(d, "../etc/passwd", 1).is_err());
        assert_eq!(std::fs::read_dir(d).unwrap().count(), 0);
    }
}
