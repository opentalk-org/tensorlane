//! One local project host or joined node owns one payload session.
//! Hosted coordinators never publish their process counters.
use super::{Bytes, R2, Range, Result};
use std::{
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::Instant,
};

static READ: AtomicU64 = AtomicU64::new(0);
static CACHED: AtomicU64 = AtomicU64::new(0);
static WRITTEN: AtomicU64 = AtomicU64::new(0);
static PENDING: AtomicU64 = AtomicU64::new(0);
static WAIT: AtomicU64 = AtomicU64::new(0);
static QUEUED: AtomicU64 = AtomicU64::new(0);
static ACTIVE: AtomicU64 = AtomicU64::new(0);

// Enter when the pack is ready to persist, leave when the signed PUT
// or local reservation is available. Drop also covers cancelled tasks.
pub fn queue_upload() -> impl Drop {
    struct Waiting(Instant);
    impl Drop for Waiting {
        fn drop(&mut self) {
            WAIT.fetch_add(self.0.elapsed().as_micros() as u64, Relaxed);
            QUEUED.fetch_sub(1, Relaxed);
        }
    }
    QUEUED.fetch_add(1, Relaxed);
    Waiting(Instant::now())
}

pub fn take_node_traffic(sample: &mut tl_run::NodeUsage) {
    sample.cache_read_bytes = CACHED.load(Relaxed);
    sample.payload_read_bytes = READ.load(Relaxed);
    sample.payload_written_bytes = WRITTEN.load(Relaxed);
    sample.pending_uploads = PENDING.load(Relaxed);
    sample.upload_wait_ms = WAIT.load(Relaxed) / 1000;
    sample.queued_uploads = QUEUED.load(Relaxed);
    sample.upload_time_ms = ACTIVE.load(Relaxed) / 1000;
}

pub fn count_received(bytes: u64, cached: bool) {
    (if cached { &CACHED } else { &READ }).fetch_add(bytes, Relaxed);
}

pub(super) async fn download(url: &str, etag: &str, range: &Range<u64>) -> Result<Bytes> {
    let bytes = R2::download(url, etag, range).await?;
    count_received(bytes.len() as u64, false);
    Ok(bytes.into())
}

pub async fn count_upload<T>(len: u64, work: impl Future<Output = Result<T>>) -> Result<T> {
    // Cancellation must release the pending count even on a lost lease.
    struct Pending(Instant);
    impl Drop for Pending {
        fn drop(&mut self) {
            ACTIVE.fetch_add(self.0.elapsed().as_micros() as u64, Relaxed);
            PENDING.fetch_sub(1, Relaxed);
        }
    }
    PENDING.fetch_add(1, Relaxed);
    let _active = Pending(Instant::now());
    let result = work.await?;
    WRITTEN.fetch_add(len, Relaxed);
    Ok(result)
}
