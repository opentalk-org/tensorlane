//! The worker's blob client. Descriptors are capabilities for one
//! invocation. Only the trusted node registers input arrays, after projection
//! and before handing them to the child.
mod ahead;
pub(crate) mod layout;
mod prefetch;
mod read;
pub(crate) mod scratch;
mod staging;
pub(crate) mod value;
use crate::{PART_BYTES, ReadGrant, Residency, WriteGrant};
use arrow_array::RecordBatch;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, future::BoxFuture, stream};
pub(crate) use layout::upload_blobs;
pub(crate) use scratch::Pool;
use std::{
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use tl_columns::visible_blobs;
use tl_core::{Error, Map, Result, Set, invalid};
pub(crate) use value::{Blob, INLINE_BYTES, PACK_BYTES, PACKED_BYTES, Parts, blob_part_size};

type Descriptor = [u8; 52];

/// One blob operation the embedded store performs for a local job.
pub enum Operation {
    Check,
    Read(Descriptor, Range<u64>),
    Dense(Vec<Descriptor>),
    Write(Vec<Bytes>),
    File(std::fs::File, u64, usize),
}

pub type BlobChannel<'a> =
    Box<dyn Fn(BlobPacket, Option<Bytes>) -> BoxFuture<'a, Result<BlobReply>> + Send + Sync + 'a>;

/// The embedded store's side of a local job's blob operations.
pub type LocalTransfer = Box<dyn Fn(Operation) -> BoxFuture<'static, Result<Vec<Bytes>>> + Send + Sync>;

/// A packed upload: each value's id and length.
type PackRequest = Vec<(String, u64)>;

#[derive(serde::Serialize, serde::Deserialize)]
pub enum BlobPacket {
    Read(Vec<(String, Range<u64>)>),
    /// Whole packed values. The reply covers every request exactly once.
    Dense(Vec<String>),
    Write(PackRequest),
    Share(String, Vec<(usize, String)>),
    Parts(u64, Vec<String>),
    Complete(String, Vec<String>),
}

#[derive(serde::Serialize, serde::Deserialize)]
pub enum BlobReply {
    Reads(Vec<ReadGrant>),
    /// One grant per abutting run, with (request index, offset in run).
    Dense(Vec<(ReadGrant, Vec<(u32, u64)>)>),
    Parts(Vec<WriteGrant>),
    Done,
}

enum Transfer<'a> {
    Local(LocalTransfer),
    Joined(BlobChannel<'a>),
}

pub struct WorkerBlobs<'a> {
    transfer: Transfer<'a>,
    pool: Option<Pool>,
    temporary: Arc<AtomicBool>,
    own_blob_bytes: Option<Arc<AtomicU64>>,
    share: Set<String>,
    disk: Option<Residency>,
    order: Vec<Descriptor>,
    reads: Map<(String, u64, u64), ReadGrant>,
    cached: Option<(String, u64, Bytes)>,
    ready: prefetch::Ready,
    ahead: ahead::Ahead,
    allowed: Set<Descriptor>,
    pending: Vec<Bytes>,
    /// Descriptors of `pending`: a read of one of them must flush first.
    staged: Set<Descriptor>,
    /// The previous pack, written in the background with its descriptors.
    writing: Option<staging::Writing>,
    bytes: usize,
}

impl<'a> WorkerBlobs<'a> {
    pub fn joined(channel: BlobChannel<'a>) -> Self {
        Self::open(Transfer::Joined(channel))
    }

    fn open(transfer: Transfer<'a>) -> Self {
        Self {
            transfer,
            pool: None,
            temporary: Arc::new(AtomicBool::new(false)),
            own_blob_bytes: None,
            share: Set::new(),
            disk: None,
            allowed: Set::new(),
            pending: Vec::new(),
            staged: Set::new(),
            writing: None,
            bytes: 0,
            order: Vec::new(),
            reads: Map::new(),
            cached: None,
            ready: Default::default(),
            ahead: Default::default(),
        }
    }

    /// A local job's client: every operation goes through the embedded
    /// store, which checks the job's lease before and after it.
    pub fn local(
        transfer: LocalTransfer,
        temporary: Arc<AtomicBool>,
        own_blob_bytes: Arc<AtomicU64>,
        pool: Pool,
    ) -> Self {
        let mut blobs = Self::open(Transfer::Local(transfer));
        blobs.temporary = temporary;
        blobs.own_blob_bytes = Some(own_blob_bytes);
        blobs.pool = Some(pool);
        blobs
    }

    /// Publish durable passthrough descriptors to these subscribers and read
    /// through this residency index.
    pub fn publishing(mut self, share: Set<String>, disk: Option<Residency>) -> Self {
        self.share = share;
        self.disk = disk;
        self
    }

    pub fn with_own_bytes(mut self, counter: Arc<AtomicU64>) -> Self {
        self.own_blob_bytes = Some(counter);
        self
    }

    fn record_own(&self, len: u64) {
        if let Some(counter) = &self.own_blob_bytes {
            counter.fetch_add(len, Ordering::Relaxed);
        }
    }

    /// Values readable by this job's workers without being stored.
    pub fn scratch(&self) -> Pool {
        self.pool.clone().unwrap_or_default()
    }

    pub fn is_temp(&self) -> bool {
        self.temporary.load(Ordering::Acquire)
    }

    pub fn own_blob_size(&self, d: &[u8; 52]) -> Result<Option<u64>> {
        match &self.pool {
            Some(pool) => pool.own_blob_size(d),
            None => Ok(None),
        }
    }

    pub async fn promote_batch(&mut self, batch: &mut RecordBatch) -> Result<()> {
        self.promote([batch]).await
    }

    pub fn reset(&mut self) {
        self.order.clear();
        self.cached = None;
        self.ready = Default::default();
        self.reads.clear();
        self.allowed.clear();
        self.pending.clear();
        self.staged.clear();
        self.bytes = 0;
    }

    fn register(&mut self, descriptor: Descriptor) -> Result<bool> {
        let new = self.allowed.insert(descriptor);
        if self.allowed.len() > 65_536 {
            return Err(invalid("worker blob grant limit exceeded"));
        }
        if new {
            self.order.push(descriptor);
        }
        Ok(new)
    }

    pub fn input(&mut self, batch: &RecordBatch) -> Result<bool> {
        for d in batch.columns().iter().flat_map(visible_blobs) {
            self.register(d.try_into().map_err(|_| Error::PlanStale)?)?;
        }
        Ok(!self.allowed.is_empty())
    }

    fn check(&self, d: &[u8]) -> Result<()> {
        if self.allowed.contains(d) { Ok(()) } else { Err(Error::PermissionDenied("unassigned blob".into())) }
    }

    pub fn mounted_name(&self, d: &Descriptor) -> Result<String> {
        self.check(d)?;
        Ok(blake3::Hash::from_bytes(d[..32].try_into().unwrap()).to_hex().to_string())
    }

    pub async fn file(&mut self, file: std::fs::File, len: u64, ram: usize) -> Result<Descriptor> {
        self.file_inner(file, len, ram, true).await
    }

    pub(super) async fn file_inner(
        &mut self,
        file: std::fs::File,
        len: u64,
        ram: usize,
        count: bool,
    ) -> Result<Descriptor> {
        self.flush().await?;
        if self.is_temp() {
            let d = self.pool.as_ref().ok_or(Error::PlanStale)?.copy(file, len, ram).await?;
            if self.register(d)? && count {
                self.record_own(len);
            }
            return Ok(d);
        }
        let hash = match &self.transfer {
            Transfer::Local(local) => {
                local(Operation::File(file, len, ram)).await?.pop().ok_or(Error::PlanStale)?
            }
            Transfer::Joined(channel) => {
                let mut file = Parts::open(file, len, ram)?;
                let count = len.div_ceil(blob_part_size(len)?) as usize;
                let mut issued = 0;
                let mut tags = Vec::new();
                while issued < count {
                    let BlobReply::Parts(urls) = channel(BlobPacket::Parts(len, tags), None).await? else {
                        return Err(Error::PlanStale);
                    };
                    if urls.len() != (count - issued).min(32) {
                        return Err(Error::PlanStale);
                    }
                    issued += urls.len();
                    let slots = if urls.iter().any(WriteGrant::ordered) { 1 } else { file.slots };
                    // Poll the part receiver directly. An async `unfold` over a
                    // borrowed receiver is not provably `Send` for every lifetime.
                    let (rx, mut urls) = (&mut file.chunks, urls.into_iter());
                    let page = stream::poll_fn(move |cx| {
                        if urls.len() == 0 {
                            return std::task::Poll::Ready(None);
                        }
                        rx.poll_recv(cx)
                            .map(|bytes| Some(bytes.and_then(|b| urls.next().map(|url| (url, b)))))
                    });
                    tags = page
                        .map(|part| async move {
                            let (url, bytes) = part.ok_or_else(|| invalid("missing blob part"))?;
                            url.upload(bytes.into()).await
                        })
                        .buffered(slots)
                        .try_collect()
                        .await?;
                }
                let digest = file.digest.await.map_err(tl_core::runtime)??;
                let finish = BlobPacket::Complete(digest.to_hex().to_string(), tags);
                if !matches!(channel(finish, None).await?, BlobReply::Done) {
                    return Err(Error::PlanStale);
                }
                Bytes::copy_from_slice(digest.as_bytes())
            }
        };
        let mut d = [0; 52];
        d[..32].copy_from_slice(&hash);
        d[44..].copy_from_slice(&len.to_le_bytes());
        if self.register(d)? && count {
            self.record_own(len);
        }
        Ok(d)
    }

    pub(crate) async fn upload(&mut self, data: Bytes) -> Result<Descriptor> {
        let d = tl_columns::blob_descriptor(&data);
        if self.register(d)? {
            let len = data.len() as u64;
            self.stage(d, data).await?;
            self.record_own(len);
        }
        Ok(d)
    }

    /// Only release a converted page after all new descriptors are durable.
    pub async fn with_pack(
        &mut self,
        convert: impl FnOnce(&mut dyn FnMut(arrow_buffer::Buffer) -> Result<Descriptor>) -> Result<RecordBatch>
        + Send,
    ) -> Result<RecordBatch> {
        if !self.pending.is_empty() {
            return Err(Error::PlanStale);
        }
        self.reset();
        // A SQL batch can span several packs. Hold only slices of its input
        // arrays here, limited by register(), and fill one pack at a time.
        let mut values = Vec::new();
        let page = convert(&mut |value| {
            let d = tl_columns::blob_descriptor(value.as_slice());
            if self.register(d)? {
                values.push((d, value));
            }
            Ok(d)
        })?;
        for (d, value) in values {
            self.stage(d, Bytes::copy_from_slice(value.as_slice())).await?;
        }
        self.flush().await?;
        Ok(page)
    }

    pub async fn output(&mut self, batch: &RecordBatch) -> Result<()> {
        for d in batch.columns().iter().flat_map(visible_blobs) {
            self.check(d)?;
        }
        self.flush().await
    }
}

impl WorkerBlobs<'_> {
    // Bind durable passthrough descriptors to the projected edge before
    // publishing the first live frame, even if its block is still open.
    async fn share(
        &self,
        port: &str,
        batch: &RecordBatch,
        sent: &mut Set<(usize, Descriptor)>,
    ) -> Result<()> {
        let Transfer::Joined(channel) = &self.transfer else { return Err(Error::PlanStale) };
        let mut entries = Vec::new();
        for (i, column) in batch.columns().iter().enumerate() {
            for value in visible_blobs(column) {
                let d: Descriptor = value.try_into().map_err(|_| Error::PlanStale)?;
                if !sent.insert((i, d)) {
                    continue;
                }
                if sent.len() > 65536 {
                    return Err(invalid("too many stream blob grants"));
                }
                if self.is_temp() && self.pool.as_ref().ok_or(Error::PlanStale)?.lookup(&d)?.is_some() {
                    continue;
                }
                let id = blake3::Hash::from_bytes(d[..32].try_into().unwrap()).to_hex().to_string();
                entries.push((i, id));
            }
        }
        for page in entries.chunks(4096) {
            if !matches!(channel(BlobPacket::Share(port.into(), page.to_vec()), None).await?, BlobReply::Done)
            {
                return Err(Error::PlanStale);
            }
        }
        Ok(())
    }
}
