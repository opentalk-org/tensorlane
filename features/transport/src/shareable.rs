//! Shared memory a buffer already lives in (design §6: "queues pass handles"). A buffer
//! inside a mapping another process on this machine can open is sent as a `Ref` instead
//! of being copied: a region of a peer's arena this process mapped (an input a worker
//! passes on), or a shared-memory file the sender announced for the frame (a NumPy
//! `memmap` of a `/dev/shm` file, a torch tensor in shared memory). Anything else, and
//! anything smaller than `REF_MIN_BYTES`, is copied. Only shared-memory connections send
//! `Ref`s, and those are settled at `Hello` only between processes with one host id, so
//! across machines bytes are always copied.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, RwLock};

use arrow_buffer::Buffer;

/// Buffers smaller than this are copied: naming one costs about as much as copying it.
pub(crate) const REF_MIN_BYTES: usize = 64 << 10;

struct Entry {
    end: usize,
    file: String,
    file_offset: u64,
}

/// Known mappings by `(start address, registration id)`; ids let one range be registered
/// twice (a peer's arena mapped by two connections).
static KNOWN: LazyLock<RwLock<BTreeMap<(usize, u64), Entry>>> = LazyLock::new(Default::default);
static IDS: AtomicU64 = AtomicU64::new(0);

/// A mapping of `file` (a name under the shared-memory dir) known while this lives.
pub struct Registration {
    key: (usize, u64),
}

impl Drop for Registration {
    fn drop(&mut self) {
        KNOWN.write().unwrap().remove(&self.key);
    }
}

/// Bytes `[start, start + len)` of this process are bytes `[file_offset, ...)` of `file`.
pub fn register(start: usize, len: usize, file: &str, file_offset: u64) -> Registration {
    let key = (start, IDS.fetch_add(1, Ordering::Relaxed));
    KNOWN.write().unwrap().insert(
        key,
        Entry {
            end: start + len,
            file: file.to_string(),
            file_offset,
        },
    );
    Registration { key }
}

/// `(file, offset)` where `b` lives, when it lies wholly inside a known mapping.
pub(crate) fn lookup(b: &Buffer) -> Option<(String, u64)> {
    let ptr = b.as_ptr() as usize;
    let end = ptr + b.len();
    let known = KNOWN.read().unwrap();
    known
        .range(..=(ptr, u64::MAX))
        .rev()
        .find(|((start, _), e)| *start <= ptr && end <= e.end)
        .map(|((start, _), e)| (e.file.clone(), e.file_offset + (ptr - start) as u64))
}

/// Whether `name` may be mapped from the shared-memory dir: a plain file name.
pub(crate) fn valid_name(name: &str) -> bool {
    !name.is_empty() && !name.contains('/') && !name.starts_with('.')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffers_inside_a_registration_are_found_until_it_drops() {
        let data = Buffer::from_vec(vec![0u8; 4096]);
        let start = data.as_ptr() as usize;
        let reg = register(start, 4096, "fg-arena-x", 100);
        assert_eq!(
            lookup(&data.slice_with_length(1000, 10)),
            Some(("fg-arena-x".to_string(), 1100))
        );
        let outside = Buffer::from_vec(vec![0u8; 16]);
        assert_eq!(lookup(&outside), None);
        let past_end = data.slice_with_length(4090, 6);
        assert!(lookup(&past_end).is_some());
        drop(reg);
        assert_eq!(lookup(&data.slice_with_length(1000, 10)), None);
    }

    #[test]
    fn names_stay_inside_the_shared_memory_dir() {
        assert!(valid_name("torch_12_34"));
        assert!(!valid_name("../etc/passwd"));
        assert!(!valid_name(".hidden"));
        assert!(!valid_name(""));
    }
}
