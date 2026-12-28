//! An unpublished path belongs to the stream, not to the child process.
//! The private copy survives worker exit. A durable descendant promotes each
//! referenced file through the normal scoped uploader before sealing its page.
mod budget;
mod inline;
mod join;
mod promote;
use super::*;
use budget::{Claim, POOL_MEMORY, memory};
use std::io::{Read, Write};
use tempfile::NamedTempFile;
use tl_core::runtime;

enum Data {
    Memory(Bytes),
    File(NamedTempFile, usize),
    /// A range of the pool's joined values.
    Joined(Arc<std::fs::File>, u64),
}

pub(super) struct Item {
    value: Data,
    durable: tokio::sync::Mutex<bool>,
}

#[derive(Default)]
struct Files {
    items: Map<Descriptor, Arc<Item>>,
    memory: usize,
    disk: u64,
    joined: join::Joined,
}

#[derive(Clone, Default)]
pub struct Pool {
    own: Arc<Mutex<Files>>,
    sources: Vec<Arc<Mutex<Files>>>,
}

impl Pool {
    /// Also read values another job's pool holds: a live peer stream's
    /// unpublished blobs stay readable by its consumers.
    pub fn inherit(&mut self, other: &Pool) {
        for source in std::iter::once(&other.own).chain(&other.sources) {
            if !self.sources.iter().any(|s| Arc::ptr_eq(s, source)) {
                self.sources.push(source.clone());
            }
        }
    }

    pub(super) fn own_blob_size(&self, d: &Descriptor) -> Result<Option<u64>> {
        let files = self.own.lock().map_err(|_| Error::PlanStale)?;
        Ok(files.items.contains_key(d).then(|| u64::from_le_bytes(d[44..].try_into().unwrap())))
    }

    pub(super) fn lookup(&self, d: &Descriptor) -> Result<Option<Arc<Item>>> {
        for files in std::iter::once(&self.own).chain(&self.sources) {
            let files = files.lock().map_err(|_| Error::PlanStale)?;
            if let Some(item) = files.items.get(d) {
                return Ok(Some(item.clone()));
            }
        }
        Ok(None)
    }

    fn insert(&self, d: Descriptor, mut value: Data, claim: Option<Claim>) -> Result<()> {
        let mut files = self.own.lock().map_err(|_| Error::PlanStale)?;
        if files.items.contains_key(&d) {
            return Ok(());
        }
        if files.items.len() - files.joined.count >= 65_536 {
            return Err(invalid("temporary blob count exceeds capacity"));
        }
        let mut claim = claim;
        if let Data::Memory(bytes) = &value {
            if files.memory + bytes.len() <= POOL_MEMORY && memory(bytes.len()) {
                files.memory += bytes.len();
            } else {
                claim = Some(Claim::disk(bytes.len() as u64)?);
                let mut file = NamedTempFile::new().map_err(runtime)?;
                file.write_all(bytes).map_err(runtime)?;
                value = Data::File(file, 0);
            }
        }
        if matches!(value, Data::File(..)) {
            let mut claim = match claim {
                Some(claim) => claim,
                None => Claim::disk(u64::from_le_bytes(d[44..].try_into().unwrap()))?,
            };
            // The pool now owns the reservation and returns it on drop.
            files.disk += std::mem::take(&mut claim.0);
        }
        files.items.insert(d, Arc::new(Item { value, durable: Default::default() }));
        Ok(())
    }

    pub(super) async fn save(&self, values: Vec<Bytes>) -> Result<()> {
        let pool = self.clone();
        tokio::task::spawn_blocking(move || {
            for bytes in values {
                pool.insert(tl_columns::blob_descriptor(&bytes), Data::Memory(bytes), None)?;
            }
            Ok(())
        })
        .await
        .map_err(runtime)?
    }

    pub(super) async fn copy(&self, mut file: std::fs::File, len: u64, ram: usize) -> Result<Descriptor> {
        let pool = self.clone();
        tokio::task::spawn_blocking(move || {
            let claim = Claim::disk(len)?;
            let mut to = NamedTempFile::new().map_err(runtime)?;
            let mut buffer = vec![0u8; 1 << 20];
            let mut size = 0u64;
            let mut hash = blake3::Hasher::new();
            loop {
                let n = file.read(&mut buffer).map_err(runtime)?;
                if n == 0 {
                    break;
                }
                size += n as u64;
                if size > len {
                    return Err(invalid("temporary file grew during transfer"));
                }
                hash.update(&buffer[..n]);
                to.write_all(&buffer[..n]).map_err(runtime)?;
            }
            if size != len {
                return Err(invalid("temporary file changed during transfer"));
            }
            let mut d = [0; 52];
            d[..32].copy_from_slice(hash.finalize().as_bytes());
            d[44..].copy_from_slice(&len.to_le_bytes());
            pool.insert(d, Data::File(to, ram), Some(claim))?;
            Ok(d)
        })
        .await
        .map_err(runtime)?
    }

    pub(super) async fn read(&self, d: &Descriptor, range: Range<u64>) -> Result<Option<Bytes>> {
        let Some(item) = self.lookup(d)? else { return Ok(None) };
        let len = u64::from_le_bytes(d[44..].try_into().unwrap());
        if range.start > range.end || range.end > len || range.end - range.start > PART_BYTES {
            return Err(invalid("invalid temporary blob range"));
        }
        match &item.value {
            Data::Memory(data) => Ok(Some(data.slice(range.start as usize..range.end as usize))),
            Data::Joined(file, start) => {
                let (file, start) = (file.clone(), start + range.start);
                tokio::task::spawn_blocking(move || {
                    use std::os::unix::fs::FileExt;
                    let mut data = vec![0; (range.end - range.start) as usize];
                    file.read_exact_at(&mut data, start).map_err(runtime)?;
                    Ok(Some(Bytes::from(data)))
                })
                .await
                .map_err(runtime)?
            }
            Data::File(file, _) => {
                let mut file = file.reopen().map_err(runtime)?;
                tokio::task::spawn_blocking(move || {
                    use std::io::{Seek, SeekFrom};
                    file.seek(SeekFrom::Start(range.start)).map_err(runtime)?;
                    let mut data = vec![0; (range.end - range.start) as usize];
                    file.read_exact(&mut data).map_err(runtime)?;
                    Ok(Some(Bytes::from(data)))
                })
                .await
                .map_err(runtime)?
            }
        }
    }
}

impl<'a> WorkerBlobs<'a> {
    pub fn temporary_shared(mut self, pool: Pool, temporary: Arc<AtomicBool>) -> Self {
        self.pool = Some(pool);
        self.temporary = temporary;
        self
    }
}

/// Transfer only files referenced by the approved projection. A directory
/// handle or a path from another machine never travels over the wire.
pub struct Bridge {
    pool: Pool,
    seen: Set<Descriptor>,
}

impl Bridge {
    pub fn new(pool: Pool) -> Self {
        Self { pool, seen: Set::new() }
    }

    fn fresh(&mut self, array: &arrow_array::ArrayRef) -> Result<Vec<Descriptor>> {
        let mut descriptors = Vec::new();
        for d in visible_blobs(array) {
            let d = d.try_into().map_err(|_| Error::PlanStale)?;
            if self.seen.insert(d) {
                descriptors.push(d);
            }
            if self.seen.len() > 65_536 {
                return Err(invalid("temporary file stream exceeds capacity"));
            }
        }
        Ok(descriptors)
    }

    pub async fn send<F: Future<Output = Result<()>> + Send>(
        &mut self,
        array: &arrow_array::ArrayRef,
        send: &mut (impl FnMut(Bytes) -> F + Send),
    ) -> Result<()> {
        for d in self.fresh(array)? {
            if self.pool.lookup(&d)?.is_none() {
                send(Bytes::from_static(&[2])).await?;
                continue;
            }
            send(Bytes::from_static(&[3])).await?;
            let len = u64::from_le_bytes(d[44..].try_into().unwrap());
            for offset in (0..len).step_by(PART_BYTES as usize) {
                let bytes = self
                    .pool
                    .read(&d, offset..(offset + PART_BYTES).min(len))
                    .await?
                    .ok_or(Error::PlanStale)?;
                send(bytes).await?;
            }
        }
        Ok(())
    }

    pub async fn receive<F: Future<Output = Result<Bytes>> + Send>(
        &mut self,
        array: &arrow_array::ArrayRef,
        receive: &mut (impl FnMut() -> F + Send),
    ) -> Result<()> {
        for d in self.fresh(array)? {
            match &*receive().await? {
                [2] => continue,
                [3] => (),
                _ => return Err(Error::PlanStale),
            }
            let len = u64::from_le_bytes(d[44..].try_into().unwrap());
            if len > 64 << 30 {
                return Err(invalid("temporary blob disk budget exceeded"));
            }
            let mut file = NamedTempFile::new().map_err(runtime)?;
            let mut hash = blake3::Hasher::new();
            for offset in (0..len).step_by(PART_BYTES as usize) {
                let bytes = receive().await?;
                if bytes.len() as u64 != (len - offset).min(PART_BYTES) {
                    return Err(Error::PlanStale);
                }
                (file, hash) = tokio::task::spawn_blocking(move || {
                    hash.update(&bytes);
                    file.write_all(&bytes).map_err(runtime)?;
                    Ok::<_, Error>((file, hash))
                })
                .await
                .map_err(runtime)??;
            }
            if hash.finalize().as_bytes() != &d[..32] {
                return Err(invalid("temporary blob checksum mismatch"));
            }
            let ram = if len > 32 << 20 { 128 << 20 } else { 0 };
            self.pool.insert(d, Data::File(file, ram), None)?;
        }
        Ok(())
    }
}
