//! Where payloads go that do not fit into the RAM ring.
use std::fs::File;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use tl_core::{Result, raw_hash, runtime};
use tl_storage::Storage;
use tokio::sync::Notify;

use crate::credit::until;
use crate::payload::{Form, PayloadRef};

/// Overflow files open at once in one spool. Each holds what one eviction took out of the ring, so this
/// bounds the payloads a spool keeps track of as well.
const MAX_FILES: u64 = 256;

/// Destination of payloads that a slow consumer leaves behind.
#[derive(Clone)]
pub enum Overflow {
    /// Unnamed files in a local directory, which vanish with their last payload or with the process. They
    /// never hold more than `max_bytes` together.
    Local { dir: PathBuf, max_bytes: u64 },
    /// Durable packs. The consumer gets `PayloadRef::Stored`. Never use it for `temp` data, which must not
    /// be uploaded.
    Packs { storage: Arc<dyn Storage>, scope: String },
}

/// Counts every release of RAM or disk space, so that nobody who waits for one can miss it.
#[derive(Default)]
pub(super) struct Freed {
    count: AtomicU64,
    changed: Notify,
}

impl Freed {
    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Acquire)
    }

    pub fn signal(&self) {
        self.count.fetch_add(1, Ordering::AcqRel);
        self.changed.notify_waiters();
    }

    /// Wait for a release after the one that `count` returned.
    pub async fn after(&self, seen: u64) {
        until(&self.changed, || (self.count() != seen).then_some(())).await;
    }
}

/// Disk space that the overflow files of one spool take.
#[derive(Default)]
pub(super) struct Disk {
    bytes: AtomicU64,
    /// All bytes ever written, which never sinks.
    written: AtomicU64,
    files: AtomicU64,
    pub freed: Freed,
}

impl Disk {
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Acquire)
    }

    pub fn written(&self) -> u64 {
        self.written.load(Ordering::Acquire)
    }

    /// Bytes that another file may take.
    pub fn room(&self, max_bytes: u64) -> u64 {
        let full = self.files.load(Ordering::Acquire) >= MAX_FILES;
        if full { 0 } else { max_bytes.saturating_sub(self.bytes()) }
    }
}

/// The disk space of one file. The system frees it all at once, however few of its payloads are left.
struct Usage {
    disk: Arc<Disk>,
    bytes: u64,
}

impl Usage {
    fn new(disk: Arc<Disk>) -> Self {
        disk.files.fetch_add(1, Ordering::AcqRel);
        Self { disk, bytes: 0 }
    }

    fn grow(&mut self, bytes: u64) {
        self.disk.bytes.fetch_add(bytes, Ordering::AcqRel);
        self.disk.written.fetch_add(bytes, Ordering::AcqRel);
        self.bytes += bytes;
    }
}

impl Drop for Usage {
    fn drop(&mut self) {
        self.disk.bytes.fetch_sub(self.bytes, Ordering::AcqRel);
        self.disk.files.fetch_sub(1, Ordering::AcqRel);
        self.disk.freed.signal();
    }
}

/// Fields drop in this order: the space counts as used until the file is closed.
struct Backing {
    file: File,
    _usage: Usage,
}

/// A payload in a local overflow file.
#[derive(Clone)]
pub(super) struct Spilled {
    backing: Arc<Backing>,
    form: Form,
    offset: u64,
    len: u64,
}

pub(super) enum Moved {
    Local(Spilled),
    Stored(PayloadRef),
}

impl Overflow {
    /// Payload bytes that can still move out of RAM.
    pub(super) fn room(&self, disk: &Disk) -> u64 {
        match self {
            Self::Local { max_bytes, .. } => disk.room(*max_bytes),
            Self::Packs { .. } => u64::MAX,
        }
    }

    /// Write `payloads` together, with one file or one PUT. Returns the places of those that fit, which are
    /// the first ones.
    pub(super) async fn write(&self, payloads: Vec<PayloadRef>, disk: &Arc<Disk>) -> Result<Vec<Moved>> {
        match self {
            Self::Local { dir, max_bytes } => {
                let (dir, disk, max_bytes) = (dir.clone(), disk.clone(), *max_bytes);
                blocking(move || write_file(&dir, &payloads, &disk, max_bytes)).await
            }
            Self::Packs { storage, scope } => {
                let hashed = blocking(move || {
                    let hash = |payload: &PayloadRef| {
                        let (form, data) = payload.encode()?;
                        let hash = raw_hash(&data);
                        Ok((form, data, hash))
                    };
                    payloads.iter().map(hash).collect::<Result<Vec<_>>>()
                });
                let mut pack = storage.pack(scope);
                let mut forms = Vec::new();
                for (form, data, hash) in hashed.await? {
                    pack.push(data, hash)?;
                    forms.push(form);
                }
                let stored = |(form, extent)| {
                    Moved::Stored(match form {
                        Form::Batch => PayloadRef::StoredBatch(extent),
                        _ => PayloadRef::Stored(extent),
                    })
                };
                Ok(forms.into_iter().zip(pack.finish().await?.extents).map(stored).collect())
            }
        }
    }
}

fn write_file(
    dir: &std::path::Path,
    payloads: &[PayloadRef],
    disk: &Arc<Disk>,
    max_bytes: u64,
) -> Result<Vec<Moved>> {
    let failed = |e: std::io::Error| runtime(format!("spool file: {e}"));
    let mut file = tempfile::tempfile_in(dir).map_err(failed)?;
    // Only this eviction adds to the disk, so the room can only grow while it writes.
    let (room, mut usage) = (disk.room(max_bytes), Usage::new(disk.clone()));
    let mut places = Vec::with_capacity(payloads.len());
    for payload in payloads {
        let (form, data) = payload.encode()?;
        let (offset, len) = (usage.bytes, data.len() as u64);
        // An encoded batch is larger than its rows.
        if offset + len > room {
            break;
        }
        usage.grow(len);
        file.write_all(&data).map_err(failed)?;
        places.push((form, offset, len));
    }
    let backing = Arc::new(Backing { file, _usage: usage });
    let place = |(form, offset, len)| Moved::Local(Spilled { backing: backing.clone(), form, offset, len });
    Ok(places.into_iter().map(place).collect())
}

impl Spilled {
    pub async fn read(self) -> Result<PayloadRef> {
        blocking(move || {
            let mut data = vec![0; usize::try_from(self.len).map_err(runtime)?];
            let read = self.backing.file.read_exact_at(&mut data, self.offset);
            read.map_err(|e| runtime(format!("spool file: {e}")))?;
            PayloadRef::decode(self.form, Bytes::from(data))
        })
        .await
    }
}

async fn blocking<T: Send + 'static>(work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(work).await.map_err(runtime)?
}
