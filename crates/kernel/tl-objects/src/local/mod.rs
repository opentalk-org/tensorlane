//! Objects as plain files. Payload writes stage and rename without locks; conditional writes take a
//! per-key `flock` outside the root. Nothing but file contents carries state, so `cp -r` copies a store.
mod list;
mod root;
mod write;

use std::fs::{self, File, Metadata};
use std::io::{self, Read, Seek, SeekFrom};
use std::ops::Range;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream;
use tl_core::{Error, Result, invalid, raw_hash, runtime};
use tl_types::CasToken;

use self::root::{Dir, Root, is_absent, resolve};
use self::write::Unsynced;
use crate::keys::{STAGING, check_key, check_prefix};
use crate::{ByteStream, ObjectEntry, ObjectMeta, Objects, Payload, coalesce_ranges};

/// Objects up to this size are identified by content. Refs and commits always fit.
const HASH_LIMIT: u64 = 1 << 20;
const STREAM_CHUNK: u64 = 1 << 20;

/// Local disk store configuration (`LocalObjects`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalObjectsConfig {
    pub root: PathBuf,
    /// Holds one lock file per conditional write in progress. Must lie outside `root`.
    pub lock_dir: PathBuf,
}

/// Object store in a local directory, safe for concurrent use by several processes.
#[derive(Clone)]
pub struct LocalObjects(Arc<Disk>);

struct Disk {
    root: Root,
    /// `None` if the files belong to somebody else, and nothing may be written.
    staging: Option<Dir>,
    lock_dir: PathBuf,
    unsynced: Mutex<Unsynced>,
    /// Held for a whole sync so that a second commit waits for payloads the first one is syncing.
    syncing: Mutex<()>,
}

impl LocalObjects {
    /// Open or create the store directory and drop writes abandoned by crashed processes.
    pub fn open(config: LocalObjectsConfig) -> Result<Self> {
        Self::at(config, true)
    }

    /// The same for a store directory that is there. This never makes one.
    pub fn existing(config: LocalObjectsConfig) -> Result<Self> {
        Self::at(config, false)
    }

    fn at(config: LocalObjectsConfig, create: bool) -> Result<Self> {
        let root = resolve(&config.root).map_err(|e| io_error("store root", e))?;
        let lock_dir = resolve(&config.lock_dir).map_err(|e| io_error("lock directory", e))?;
        if lock_dir.starts_with(&root) {
            return Err(invalid("lock directory lies inside the store"));
        }
        if create {
            fs::create_dir_all(&root).map_err(|e| io_error("store root", e))?;
        }
        let root = Root::open(&root).map_err(|e| io_error("store root", e))?;
        fs::create_dir_all(&lock_dir).map_err(|e| io_error("lock directory", e))?;
        let staging = root.create_dir(STAGING).map_err(|e| io_error(STAGING, e))?;
        let staging = Some(staging);
        let disk = Disk { root, staging, lock_dir, unsynced: Mutex::default(), syncing: Mutex::default() };
        disk.sweep_staging().map_err(|e| io_error(STAGING, e))?;
        Ok(Self(Arc::new(disk)))
    }

    /// Existing files that this handle can only read. Nothing is created next to them.
    pub fn read_only(root: &Path) -> Result<Self> {
        let root = Root::open(root).map_err(|e| io_error("input files", e))?;
        let (lock_dir, unsynced, syncing) = (PathBuf::new(), Mutex::default(), Mutex::default());
        Ok(Self(Arc::new(Disk { root, staging: None, lock_dir, unsynced, syncing })))
    }

    /// Make every completed `put` and delete of this handle durable. Conditional writes do this first, so a ref or
    /// commit never reaches disk before the payloads it names. A process that hands its payloads to
    /// another one for publication calls it before reporting them.
    pub async fn sync(&self) -> Result<()> {
        self.blocking(Disk::sync).await
    }

    async fn blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Disk) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let disk = self.0.clone();
        tokio::task::spawn_blocking(move || work(&disk)).await.map_err(runtime)?
    }
}

/// One open version of an object. A concurrent replacement leaves this file untouched.
struct Object {
    file: File,
    meta: Metadata,
}

impl Object {
    fn read(&mut self, range: Range<u64>) -> io::Result<Bytes> {
        let len = range.end.saturating_sub(range.start);
        if range.end > self.meta.len() {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "byte range past the end"));
        }
        let mut data = Vec::with_capacity(usize::try_from(len).map_err(io::Error::other)?);
        self.file.seek(SeekFrom::Start(range.start))?;
        if (&self.file).take(len).read_to_end(&mut data)? as u64 != len {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "object shrank during the read"));
        }
        Ok(data.into())
    }

    /// The version token, plus the content when it had to be read. A small object is hashed, so two
    /// writes within one clock tick still differ.
    fn token(&mut self) -> io::Result<(CasToken, Option<Bytes>)> {
        let len = self.meta.len();
        if len <= HASH_LIMIT {
            let data = self.read(0..len)?;
            return Ok((content_token(&data), Some(data)));
        }
        Ok((large_token(&self.meta), None))
    }

    /// Fail when a large file was edited in place since it was opened. Renames and deletes are harmless.
    fn unchanged(&self) -> Result<()> {
        let now = self.file.metadata().map_err(runtime)?;
        let version = |meta: &Metadata| (meta.len(), meta.mtime(), meta.mtime_nsec());
        if version(&now) == version(&self.meta) { Ok(()) } else { Err(Error::PlanStale) }
    }
}

fn content_token(data: &[u8]) -> CasToken {
    CasToken { etag: format!("blake3-{}", hex(&raw_hash(data))), provider_gen: None }
}

/// A large object is told apart by inode, length and change time, which every replacement and in-place
/// edit alters.
fn large_token(meta: &Metadata) -> CasToken {
    let (inode, len, sec, nsec) = (meta.ino(), meta.len(), meta.ctime(), meta.ctime_nsec());
    CasToken { etag: format!("file-{inode:x}-{len:x}-{sec:x}.{nsec:x}"), provider_gen: None }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn io_error(what: &str, error: io::Error) -> Error {
    match error.kind() {
        io::ErrorKind::PermissionDenied => Error::PermissionDenied(format!("{what}: {error}")),
        _ => runtime(format!("{what}: {error}")),
    }
}

fn unix_ms(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

impl Disk {
    fn find(&self, key: &str) -> Result<Option<Object>> {
        check_key(key)?;
        let open = || {
            let file = self.root.open_file(key)?;
            let meta = file.metadata()?;
            Ok(meta.is_file().then_some(Object { file, meta }))
        };
        open().or_else(|e| if is_absent(&e) { Ok(None) } else { Err(io_error(key, e)) })
    }

    /// Open the version `if_match`, or the current one. Returns its content if checking it read it.
    fn open_version(&self, key: &str, if_match: Option<&CasToken>) -> Result<(Object, Option<Bytes>)> {
        let mut object = self.find(key)?.ok_or_else(|| Error::NotFound(key.into()))?;
        let Some(expected) = if_match else { return Ok((object, None)) };
        let (token, content) = object.token().map_err(|e| io_error(key, e))?;
        if token == *expected { Ok((object, content)) } else { Err(Error::PlanStale) }
    }

    fn get_ranges(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        if_match: Option<&CasToken>,
    ) -> Result<Vec<Bytes>> {
        let plan = coalesce_ranges(ranges)?;
        let (mut object, content) = self.open_version(key, if_match)?;
        let read = |fetch: &Range<u64>| match &content {
            Some(data) if fetch.end <= data.len() as u64 => {
                Ok(data.slice(fetch.start as usize..fetch.end as usize))
            }
            _ => object.read(fetch.clone()).map_err(|e| io_error(key, e)),
        };
        let bodies = plan.fetches().iter().map(read).collect::<Result<Vec<_>>>()?;
        if if_match.is_some() && content.is_none() {
            object.unchanged()?;
        }
        plan.slice(&bodies)
    }
}

#[async_trait]
impl Objects for LocalObjects {
    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        let key = key.to_owned();
        self.blocking(move |disk| {
            let Some(mut object) = disk.find(&key)? else { return Ok(None) };
            let (token, _) = object.token().map_err(|e| io_error(&key, e))?;
            Ok(Some(ObjectMeta { len: object.meta.len(), token }))
        })
        .await
    }

    async fn get(&self, key: &str) -> Result<Option<(Bytes, CasToken)>> {
        let key = key.to_owned();
        self.blocking(move |disk| {
            let Some(mut object) = disk.find(&key)? else { return Ok(None) };
            let (token, content) = object.token().map_err(|e| io_error(&key, e))?;
            let data = match content {
                Some(data) => data,
                None => object.read(0..object.meta.len()).map_err(|e| io_error(&key, e))?,
            };
            Ok(Some((data, token)))
        })
        .await
    }

    async fn get_ranges(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        if_match: Option<&CasToken>,
    ) -> Result<Vec<Bytes>> {
        let (key, ranges, if_match) = (key.to_owned(), ranges.to_vec(), if_match.cloned());
        self.blocking(move |disk| disk.get_ranges(&key, &ranges, if_match.as_ref())).await
    }

    async fn get_stream(
        &self,
        key: &str,
        range: Option<Range<u64>>,
        if_match: Option<&CasToken>,
    ) -> Result<ByteStream> {
        if let Some(Range { start, end }) = range.as_ref().filter(|range| range.start > range.end) {
            return Err(invalid(format!("reversed byte range {start}..{end}")));
        }
        let (path, expected) = (key.to_owned(), if_match.cloned());
        let (object, content) =
            self.blocking(move |disk| disk.open_version(&path, expected.as_ref())).await?;
        let range = range.unwrap_or(0..object.meta.len());
        if range.is_empty() {
            return Ok(Box::pin(stream::empty()));
        }
        if range.end > object.meta.len() {
            return Err(runtime(format!("{key}: byte range past the end")));
        }
        if let Some(data) = content {
            let part = data.slice(range.start as usize..range.end as usize);
            return Ok(Box::pin(stream::iter([Ok(part)])));
        }
        let pinned = if_match.is_some();
        let key = key.to_owned();
        Ok(Box::pin(stream::try_unfold((self.clone(), object, range), move |(store, mut object, range)| {
            let key = key.clone();
            async move {
                if range.is_empty() {
                    return Ok(None);
                }
                let next = range.end.min(range.start.saturating_add(STREAM_CHUNK));
                let work = move |_: &Disk| {
                    let data = object.read(range.start..next).map_err(|e| io_error(&key, e))?;
                    if pinned {
                        object.unchanged()?;
                    }
                    Ok((data, object))
                };
                let (data, object) = store.blocking(work).await?;
                Ok(Some((data, (store, object, next..range.end))))
            }
        })))
    }

    async fn put(&self, key: &str, data: Payload) -> Result<CasToken> {
        check_key(key)?;
        let key = key.to_owned();
        match data {
            Payload::Stream { len, stream } if len > HASH_LIMIT => {
                let staged = self.stage_stream(&key, len, stream).await?;
                self.blocking(move |disk| disk.finish(staged, &key, None)).await
            }
            small => {
                let data = small.into_bytes().await?;
                self.blocking(move |disk| disk.put(&key, &data)).await
            }
        }
    }

    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<Option<CasToken>> {
        let key = key.to_owned();
        self.blocking(move |disk| disk.put_if(&key, None, &data)).await
    }

    async fn put_payload_if_absent(&self, key: &str, data: Payload) -> Result<Option<CasToken>> {
        check_key(key)?;
        let key = key.to_owned();
        match data {
            Payload::Stream { len, stream } if len > HASH_LIMIT => {
                let staged = self.stage_stream(&key, len, stream).await?;
                self.blocking(move |disk| disk.create(staged, &key)).await
            }
            small => self.put_if_absent(&key, small.into_bytes().await?).await,
        }
    }

    async fn put_if_match(&self, key: &str, expected: &CasToken, data: Bytes) -> Result<Option<CasToken>> {
        let (key, expected) = (key.to_owned(), expected.clone());
        self.blocking(move |disk| disk.put_if(&key, Some(&expected), &data)).await
    }

    async fn delete_batch(&self, keys: &[String]) -> Result<u64> {
        let keys = keys.to_vec();
        self.blocking(move |disk| disk.delete(&keys)).await
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<ObjectEntry>> {
        check_prefix(prefix)?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let (prefix, after) = (prefix.to_owned(), after.unwrap_or_default().to_owned());
        self.blocking(move |disk| disk.list(&prefix, &after, limit)).await
    }

    async fn server_time_ms(&self) -> Result<u64> {
        Ok(unix_ms(SystemTime::now()))
    }
}
