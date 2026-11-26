//! The disk caches (spec 5.2, 5.3, 5.45, 5.46, 5.57): `BlockCache` (pieces of immutable
//! store objects, blobs, graphs, spill directories, bounded by `FG_DISK_CACHE`), the
//! `Cached` object store Lance reads through, the two store pipes (`StoreRead`, `StorePut`),
//! multipart uploads (spec 3.8a) and the coordinator's pinned id pages (`IdPages`).
//!
//! Every key of `BlockCache` (`know_size`, `size`, `put_range`, `keep`, `release`, `pin`,
//! `fill`) is an object's full path as Lance's object store sees it (`Store::path`).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use fg_core::{Error, Result};
use fg_protocol::{Pipe, PipeOpts, PipeSend, Retry, Window};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartId,
    MultipartUpload,
};
use object_store::{
    ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parking_lot::{Mutex, RwLock};
use tokio::task::JoinHandle;

use crate::layout::Store;
use crate::store_err;
use crate::tables::Tables;
use crate::tables::indexes::IdFilter;

/// 16 MiB blocks (K-BLOCK, §4.1).
pub const BLOCK: u64 = 16 << 20;
/// `FG_DISK_CACHE` default.
pub const DEFAULT_LIMIT: u64 = 64 << 30;
/// Data-file tail prefetch (§9.3 rule 3, spec 5.46).
const TAIL: u64 = 64 << 10;
/// Lance inlines a transaction of at most this many bytes in its manifest
/// (`MAX_INLINE_TRANSACTION_BYTES` in lance's `io/commit.rs`).
const INLINE_TRANSACTION_BYTES: usize = 20 * 1024 * 1024;
/// Directories whose files the LRU may evict (spill directories are live data of running
/// edges and are counted, never evicted).
const EVICTABLE: [&str; 3] = ["blobs", "blocks", "graphs"];

/// `pins`: a file path under the cache root, or the piece name of an object path;
/// `priority`: `disk_cache=True` tables' object path prefixes, swept last; `sizes`: object
/// sizes told by manifests (no HEAD), the one size map of the process (H12). plan gap: the
/// signatures list no field for the rest: `pieces` per object (by piece name of its path),
/// `kept` (paths `keep` pinned durably, listed in `<root>/kept`), `waiting` (a `reserve`
/// waits on pins).
pub struct BlockCache {
    root: PathBuf,
    limit: u64,
    held: AtomicU64,
    inflight: AtomicU64,
    pins: Mutex<HashMap<PathBuf, u32>>,
    priority: Mutex<HashSet<String>>,
    sizes: Mutex<HashMap<String, u64>>,
    pieces: Mutex<HashMap<String, Vec<Piece>>>,
    kept: Mutex<BTreeSet<String>>,
    waiting: AtomicBool,
    freed: tokio::sync::Notify,
}

#[derive(Clone, Debug)]
struct Piece {
    range: Range<u64>,
    file: PathBuf,
}

impl std::fmt::Debug for BlockCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "BlockCache({})", self.root.display())
    }
}

/// The piece-file name of an object path: 32 hex of its BLAKE3.
fn name(path: &str) -> String {
    blake3::hash(path.as_bytes()).to_hex()[..32].to_string()
}

/// `blocks/[p]<name>.<start>-<end>` → (name, range).
fn parse_piece(file: &str) -> Option<(String, Range<u64>)> {
    let (n, r) = file.strip_prefix('p').unwrap_or(file).split_once('.')?;
    let (s, e) = r.split_once('-')?;
    Some((n.to_string(), s.parse().ok()?..e.parse().ok()?))
}

/// A Lance file written once under a unique name, or a fieldgraph sidecar: safe to cache.
fn written_once(location: &str) -> bool {
    let dirs = [
        ".lance/data/",
        ".lance/_indices/",
        ".lance/_deletions/",
        ".lance/_fg/",
        "blobs/",
    ];
    dirs.iter().any(|d| location.contains(d))
        || (location.contains(".lance/_versions/") && location.ends_with(".manifest"))
}

/// The files of `<root>/<kind>` (not temp files): (file name, path, metadata).
fn files_of(dir: PathBuf) -> impl Iterator<Item = (String, PathBuf, std::fs::Metadata)> {
    let entries = std::fs::read_dir(dir).into_iter().flatten().flatten();
    entries
        .filter_map(|e| {
            Some((
                e.file_name().to_string_lossy().into_owned(),
                e.path(),
                e.metadata().ok()?,
            ))
        })
        .filter(|(_, _, m)| m.is_file())
}

/// Recursive total bytes of all regular files under `dir`.
fn dir_bytes(dir: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    for e in entries.flatten() {
        let Ok(meta) = e.metadata() else { continue };
        if meta.is_file() {
            total += meta.len();
        } else if meta.is_dir() {
            total += dir_bytes(&e.path());
        }
    }
    total
}

fn warn(r: Result<()>) {
    if let Err(e) = r {
        tracing::warn!("disk cache: {e}")
    }
}

impl BlockCache {
    pub fn open(root: &Path, limit: u64) -> Result<Arc<Self>> {
        std::fs::create_dir_all(root.join("blocks"))?;
        let mut held = 0u64;
        let mut pieces: HashMap<String, Vec<Piece>> = HashMap::new();
        for kind in ["blobs", "blocks", "graphs"] {
            for (file, path, meta) in files_of(root.join(kind)) {
                if kind == "blocks" && file.starts_with('.') {
                    let _ = std::fs::remove_file(path); // a temp file of a crashed write
                    continue;
                }
                if let Some((n, range)) = (kind == "blocks").then(|| parse_piece(&file)).flatten() {
                    pieces
                        .entry(n)
                        .or_default()
                        .push(Piece { range, file: path });
                }
                held += meta.len();
            }
        }
        held += dir_bytes(&root.join("spill"));
        let kept = std::fs::read_to_string(root.join("kept")).unwrap_or_default();
        let kept = kept
            .lines()
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect();
        Ok(Arc::new(BlockCache {
            root: root.to_path_buf(),
            limit,
            held: AtomicU64::new(held),
            inflight: AtomicU64::new(0),
            pins: Mutex::default(),
            priority: Mutex::default(),
            sizes: Mutex::default(),
            pieces: Mutex::new(pieces),
            kept: Mutex::new(kept),
            waiting: AtomicBool::new(false),
            freed: tokio::sync::Notify::new(),
        }))
    }

    pub fn wrap(self: &Arc<Self>) -> Arc<dyn lance::io::WrappingObjectStore> {
        Arc::new(BlockWrap(self.clone()))
    }

    /// A `Pipe<StoreRead>` over the store's raw client with this cache (spec 5.45).
    pub fn read_ahead(self: &Arc<Self>, store: &Store) -> Pipe<StoreRead> {
        pipe(
            StoreRead {
                store: store.object_store.clone(),
                cache: self.clone(),
            },
            "StoreRead",
        )
    }

    /// Unpinned on drop. Note: takes `self: &Arc<Self>` (the plan's `&self` cannot build the
    /// `Pin`'s `Arc<BlockCache>`).
    pub fn pin(self: &Arc<Self>, path: &str) -> Pin {
        let key = pin_key(path);
        *self.pins.lock().entry(key.clone()).or_insert(0) += 1;
        Pin {
            cache: self.clone(),
            path: key,
        }
    }

    /// The coordinator's durable pin of a whole object (spec 5.2, dedup C19).
    pub fn keep(&self, path: &str, bytes: &[u8]) -> Result<()> {
        self.put_range(path, 0, bytes)?;
        self.know_size(path, bytes.len() as u64);
        let mut kept = self.kept.lock();
        if kept.insert(path.to_string()) {
            self.save_kept(&kept)?;
        }
        Ok(())
    }

    /// Drops a `keep` pin; the pieces are then evicted as any other.
    pub fn release(&self, path: &str) {
        let mut kept = self.kept.lock();
        if kept.remove(path) {
            warn(self.save_kept(&kept));
        }
    }

    fn save_kept(&self, kept: &BTreeSet<String>) -> Result<()> {
        let tmp = self.root.join(format!(".kept.{}", std::process::id()));
        std::fs::write(
            &tmp,
            kept.iter().map(|p| format!("{p}\n")).collect::<String>(),
        )?;
        Ok(std::fs::rename(&tmp, self.root.join("kept"))?)
    }

    /// spec 5.3: `evict(held − limit)`; bytes freed.
    pub async fn sweep(&self) -> Result<u64> {
        self.evict(self.held.load(Ordering::Relaxed).saturating_sub(self.limit))
    }

    /// Writes `bytes` as the range at `offset` of the object `path`.
    pub fn put_range(&self, path: &str, offset: u64, bytes: &[u8]) -> Result<()> {
        let range = offset..offset + bytes.len() as u64;
        let n = name(path);
        if bytes.is_empty()
            || self
                .pieces
                .lock()
                .get(&n)
                .is_some_and(|ps| ps.iter().any(|p| p.range == range))
        {
            return Ok(());
        }
        let over =
            (self.held.load(Ordering::Relaxed) + bytes.len() as u64).saturating_sub(self.limit);
        if over > 0 {
            self.evict(over.max(self.limit / 16))?;
        }
        let prio = self
            .priority
            .lock()
            .iter()
            .any(|p| path.starts_with(p.as_str()));
        let file = format!(
            "{}{n}.{}-{}",
            if prio { "p" } else { "" },
            range.start,
            range.end
        );
        self.write_file("blocks", &file, bytes)?;
        let file = self.root.join("blocks").join(file);
        let mut pieces = self.pieces.lock();
        let entry = pieces.entry(n).or_default();
        if !entry.iter().any(|p| p.range == range) {
            entry.push(Piece { range, file });
            self.held.fetch_add(bytes.len() as u64, Ordering::Relaxed);
        }
        Ok(())
    }

    pub fn know_size(&self, path: &str, size: u64) {
        self.sizes.lock().insert(path.to_string(), size);
    }

    pub fn size(&self, path: &str) -> Option<u64> {
        self.sizes.lock().get(path).copied()
    }

    /// The last 64 KiB of each file (path, size), in the background, within the limit.
    pub fn prefetch_tails(
        self: &Arc<Self>,
        store: &Store,
        files: Vec<(String, u64)>,
    ) -> JoinHandle<()> {
        let (cache, raw) = (self.clone(), store.object_store.clone());
        tokio::spawn(async move {
            let one = |(p, size): (String, u64)| {
                let (cache, raw) = (cache.clone(), raw.clone());
                async move {
                    if size == 0 || cache.held.load(Ordering::Relaxed) + TAIL > cache.limit {
                        return;
                    }
                    cache.know_size(&p, size);
                    if let Err(e) = cache
                        .fill(
                            &raw,
                            &ObjectPath::from(p.as_str()),
                            size.saturating_sub(TAIL)..size,
                            false,
                        )
                        .await
                    {
                        tracing::debug!("tail prefetch of {p}: {e}");
                    }
                }
            };
            futures::stream::iter(files)
                .for_each_concurrent(16, one)
                .await
        })
    }

    pub fn set_priority(&self, prefixes: BTreeSet<String>) {
        *self.priority.lock() = prefixes.into_iter().collect();
    }

    pub fn add_priority(&self, prefixes: impl IntoIterator<Item = String>) {
        self.priority.lock().extend(prefixes);
    }

    pub fn is_priority(&self, path: &str) -> bool {
        self.priority
            .lock()
            .iter()
            .any(|p| path.starts_with(p.as_str()))
    }

    pub fn has_range(&self, key: &str, range: &Range<u64>) -> bool {
        let n = name(key);
        self.pieces
            .lock()
            .get(&n)
            .is_some_and(|ps| {
                ps.iter()
                    .any(|p| p.range.start <= range.start && p.range.end >= range.end)
            })
    }

    pub fn unhold(&self, bytes: u64) {
        self.release_held(bytes);
    }

    pub fn limit(&self) -> u64 {
        self.limit
    }

    /// `"graphs"`, `"spill"`, or `"idpages"`, created on first use; any other kind is a coding error.
    pub fn dir(&self, kind: &str) -> PathBuf {
        assert!(
            matches!(kind, "graphs" | "spill" | "idpages"),
            "BlockCache::dir({kind:?}): only graphs, spill, and idpages"
        );
        let d = self.root.join(kind);
        if let Err(e) = std::fs::create_dir_all(&d) {
            tracing::warn!("disk cache {}: {e}", d.display());
        }
        d
    }

    fn recount_held(&self) -> u64 {
        let mut total = self.inflight.load(Ordering::Relaxed);
        for kind in EVICTABLE {
            for (file, _, meta) in files_of(self.root.join(kind)) {
                if !file.starts_with('.') {
                    total += meta.len();
                }
            }
        }
        total += dir_bytes(&self.root.join("spill"));
        self.held.store(total, Ordering::Relaxed);
        total
    }

    /// spec 5.57: evicts unpinned files until `used + bytes ≤ FG_DISK_CACHE`; waits while
    /// pins or active spills fill the budget. Never deadlocks on a single item larger than
    /// `FG_DISK_CACHE` or when nothing is pinned.
    pub async fn reserve(self: &Arc<Self>, bytes: u64) -> Result<Reserved> {
        loop {
            let held = self.held.load(Ordering::Relaxed);
            if held + bytes <= self.limit {
                self.held.fetch_add(bytes, Ordering::Relaxed);
                self.inflight.fetch_add(bytes, Ordering::Relaxed);
                self.waiting.store(false, Ordering::Relaxed);
                return Ok(Reserved {
                    cache: self.clone(),
                    bytes,
                });
            }
            if self.evict(held + bytes - self.limit)? > 0 {
                continue;
            }
            let actual = self.recount_held();
            if actual + bytes <= self.limit {
                continue;
            }
            let waitable = bytes <= self.limit
                && (!self.pins.lock().is_empty()
                    || self.inflight.load(Ordering::Relaxed) > 0
                    || dir_bytes(&self.root.join("spill")) > 0);
            if !waitable {
                self.held.fetch_add(bytes, Ordering::Relaxed);
                self.inflight.fetch_add(bytes, Ordering::Relaxed);
                self.waiting.store(false, Ordering::Relaxed);
                return Ok(Reserved {
                    cache: self.clone(),
                    bytes,
                });
            }
            if !self.waiting.swap(true, Ordering::Relaxed) {
                tracing::warn!(
                    "disk cache {}: disk cache full of pinned data",
                    self.root.display()
                );
            }
            let _ = tokio::time::timeout(Duration::from_secs(1), self.freed.notified()).await;
        }
    }

    /// The one "block cache, else GET, keep" path (dedup H11, H22).
    pub(crate) async fn fill(
        &self,
        store: &Arc<dyn ObjectStore>,
        path: &ObjectPath,
        range: Range<u64>,
        whole_blocks: bool,
    ) -> Result<Bytes> {
        self.fill_os(store, path, range, whole_blocks)
            .await
            .map_err(store_err)
    }

    /// `fill` keeping object_store's own errors (`Cached` returns them to Lance).
    async fn fill_os(
        &self,
        store: &Arc<dyn ObjectStore>,
        path: &ObjectPath,
        range: Range<u64>,
        whole_blocks: bool,
    ) -> object_store::Result<Bytes> {
        let key = path.as_ref();
        if range.start >= range.end {
            return Ok(Bytes::new());
        }
        if let Some(b) = self.lookup(key, &range) {
            return Ok(b);
        }
        if !whole_blocks {
            return self.get_keep(store, path, range).await;
        }
        let size = self.size(key);
        let blocks = (range.start / BLOCK..=(range.end - 1) / BLOCK).map(|n| {
            let br = n * BLOCK..size.map_or((n + 1) * BLOCK, |s| ((n + 1) * BLOCK).min(s));
            async move {
                match self.lookup(key, &br) {
                    Some(b) => Ok((n, b)),
                    None => self.get_keep(store, path, br).await.map(|b| (n, b)),
                }
            }
        });
        let mut out = Vec::with_capacity((range.end - range.start) as usize);
        for (n, b) in futures::future::try_join_all(blocks).await? {
            let from = range.start.saturating_sub(n * BLOCK) as usize;
            let to = ((range.end - n * BLOCK) as usize).min(b.len());
            out.extend_from_slice(&b[from.min(to)..to]);
        }
        Ok(out.into())
    }

    /// One ranged GET, its bytes kept as a piece (a failed keep is logged, not raised).
    async fn get_keep(
        &self,
        store: &Arc<dyn ObjectStore>,
        path: &ObjectPath,
        range: Range<u64>,
    ) -> object_store::Result<Bytes> {
        let r = store
            .get_opts(
                path,
                GetOptions {
                    range: Some(GetRange::Bounded(range)),
                    ..Default::default()
                },
            )
            .await?;
        self.know_size(path.as_ref(), r.meta.size);
        let start = r.range.start;
        let b = r.bytes().await?;
        warn(self.put_range(path.as_ref(), start, &b));
        Ok(b)
    }

    /// The bytes of `range` when one cached piece holds them; touches it (LRU).
    fn lookup(&self, key: &str, range: &Range<u64>) -> Option<Bytes> {
        let n = name(key);
        let piece = self
            .pieces
            .lock()
            .get(&n)?
            .iter()
            .find(|p| p.range.start <= range.start && p.range.end >= range.end)
            .cloned()?;
        let read = || -> std::io::Result<Vec<u8>> {
            let mut f = std::fs::File::open(&piece.file)?;
            f.seek(SeekFrom::Start(range.start - piece.range.start))?;
            let mut buf = vec![0; (range.end - range.start) as usize];
            f.read_exact(&mut buf)?;
            Ok(buf)
        };
        let Ok(buf) = read() else {
            if let Some(ps) = self.pieces.lock().get_mut(&n) {
                ps.retain(|p| p.file != piece.file);
            }
            return None;
        };
        touch(&piece.file);
        Some(buf.into())
    }

    /// True while a `reserve` waits on pins.
    pub fn full_of_pins(&self) -> bool {
        self.waiting.load(Ordering::Relaxed)
    }

    /// temp + rename under `<root>/<kind>`; ENOSPC is the OS error (`Error::Io`).
    fn write_file(&self, kind: &str, file: &str, bytes: &[u8]) -> Result<()> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = self.root.join(kind);
        std::fs::create_dir_all(&dir)?;
        let tmp = dir.join(format!(
            ".{file}.{}.{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::write(&tmp, bytes)?;
        std::fs::rename(&tmp, dir.join(file))?;
        Ok(())
    }

    /// The one eviction loop (`reserve`, `put_range`, `sweep`): unpinned files of
    /// `EVICTABLE`, least recently used first, priority pieces last; bytes freed.
    fn evict(&self, need: u64) -> Result<u64> {
        if need == 0 {
            return Ok(0);
        }
        let pins: HashSet<PathBuf> = self.pins.lock().keys().cloned().collect();
        let kept: HashSet<String> = self.kept.lock().iter().map(|p| name(p)).collect();
        let mut files = Vec::new();
        for kind in EVICTABLE {
            for (file, path, meta) in
                files_of(self.root.join(kind)).filter(|(f, _, _)| !f.starts_with('.'))
            {
                let piece = (kind == "blocks")
                    .then(|| parse_piece(&file))
                    .flatten()
                    .map(|(n, _)| n);
                if pins.contains(&path)
                    || piece
                        .as_ref()
                        .is_some_and(|n| kept.contains(n) || pins.contains(&PathBuf::from(n)))
                {
                    continue;
                }
                let prio = kind == "blocks" && file.starts_with('p');
                files.push((prio, meta.modified()?, meta.len(), path, piece));
            }
        }
        files.sort();
        let mut freed = 0;
        for (_, _, len, path, piece) in files {
            if freed >= need {
                break;
            }
            match std::fs::remove_file(&path) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                r => r?,
            }
            let mut unpacked = path.as_os_str().to_owned();
            unpacked.push(".d");
            let _ = std::fs::remove_dir_all(PathBuf::from(unpacked));
            freed += len;
            if let Some(n) = piece
                && let Some(ps) = self.pieces.lock().get_mut(&n)
            {
                ps.retain(|p| p.file != path);
            }
        }
        self.release_held(freed);
        Ok(freed)
    }

    fn release_held(&self, bytes: u64) {
        let _ = self
            .held
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |h| {
                Some(h.saturating_sub(bytes))
            });
        if bytes > 0 {
            self.freed.notify_waiters();
        }
    }
}

/// A pin key: a local file path as is, an object path by its piece name.
fn pin_key(path: &str) -> PathBuf {
    if path.starts_with('/') {
        PathBuf::from(path)
    } else {
        PathBuf::from(name(path))
    }
}

/// Mark a file the most recently used.
pub(crate) fn touch(p: &Path) -> bool {
    std::fs::File::options()
        .append(true)
        .open(p)
        .map(|f| f.set_modified(std::time::SystemTime::now()))
        .is_ok()
}

/// Reserved bytes; released on drop unless the write lands (`keep`).
pub struct Reserved {
    cache: Arc<BlockCache>,
    bytes: u64,
}

impl Reserved {
    /// The write landed: its bytes stay counted (the file must not be counted again).
    pub fn keep(mut self) {
        if self.bytes > 0 {
            let b = self.bytes;
            self.bytes = 0;
            let _ = self
                .cache
                .inflight
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |h| {
                    Some(h.saturating_sub(b))
                });
        }
    }
}

impl Drop for Reserved {
    fn drop(&mut self) {
        if self.bytes > 0 {
            let b = self.bytes;
            let _ = self
                .cache
                .inflight
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |h| {
                    Some(h.saturating_sub(b))
                });
            self.cache.release_held(b);
        }
    }
}

/// Unpins its path on drop.
pub struct Pin {
    cache: Arc<BlockCache>,
    path: PathBuf,
}

impl Drop for Pin {
    fn drop(&mut self) {
        let removed = {
            let mut pins = self.cache.pins.lock();
            if let Some(n) = pins.get_mut(&self.path) {
                *n -= 1;
                if *n == 0 {
                    pins.remove(&self.path);
                    true
                } else {
                    false
                }
            } else {
                false
            }
        };
        if removed {
            self.cache.freed.notify_waiters();
        }
    }
}

/// `WrappingObjectStore` that routes Lance I/O through `Cached`.
#[derive(Debug)]
pub(crate) struct BlockWrap(pub(crate) Arc<BlockCache>);

impl lance::io::WrappingObjectStore for BlockWrap {
    fn wrap(&self, _prefix: &str, original: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(Cached {
            inner: original,
            cache: self.0.clone(),
        })
    }

    fn wrap_paginated(
        &self,
        _prefix: &str,
        original: Arc<dyn object_store::list::PaginatedListStore>,
    ) -> Option<Arc<dyn object_store::list::PaginatedListStore>> {
        Some(original)
    }
}

/// A Lance `_transactions/*.txn` file whose manifest holds it inline (kept, S/disk.rs:573-578).
fn is_inline_transaction(location: &ObjectPath, payload: &PutPayload) -> bool {
    is_txn_path(location) && payload.content_length() <= INLINE_TRANSACTION_BYTES
}

fn is_txn_path(location: &ObjectPath) -> bool {
    let p = location.as_ref();
    p.ends_with(".txn") && (p.starts_with("_transactions/") || p.contains("/_transactions/"))
}

/// `ObjectStore` over the block cache: written-once objects are read through
/// `BlockCache::fill(.., false)`; an inline-sized `_transactions/*.txn` PUT or delete is
/// answered Ok with no request (spec 5.33); written-once files tell their size and keep
/// their tail. Errors are object_store's own (NotFound stays NotFound).
#[derive(Debug)]
pub(crate) struct Cached {
    inner: Arc<dyn ObjectStore>,
    cache: Arc<BlockCache>,
}

impl std::fmt::Display for Cached {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Cached({})", self.inner)
    }
}

fn result(meta: ObjectMeta, range: Range<u64>, bytes: Bytes) -> GetResult {
    let payload = GetResultPayload::Stream(futures::stream::once(async { Ok(bytes) }).boxed());
    GetResult {
        payload,
        meta,
        range,
        attributes: Default::default(),
        extensions: Default::default(),
    }
}

#[async_trait::async_trait]
impl ObjectStore for Cached {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if is_inline_transaction(location, &payload) {
            return Ok(PutResult {
                e_tag: None,
                version: None,
                extensions: Default::default(),
            });
        }
        let r = self.inner.put_opts(location, payload.clone(), opts).await?;
        let key = location.as_ref();
        if written_once(key) {
            let size = payload.content_length() as u64;
            self.cache.know_size(key, size);
            let start = size.saturating_sub(TAIL);
            let (mut tail, mut at) = (Vec::with_capacity((size - start) as usize), 0u64);
            for chunk in payload.iter() {
                if at + chunk.len() as u64 > start {
                    tail.extend_from_slice(&chunk[(start.saturating_sub(at)) as usize..]);
                }
                at += chunk.len() as u64;
            }
            warn(self.cache.put_range(key, start, &tail));
        }
        Ok(r)
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let key = location.as_ref();
        let o = &options;
        let plain = o.if_match.is_none()
            && o.if_none_match.is_none()
            && o.if_modified_since.is_none()
            && o.if_unmodified_since.is_none()
            && o.version.is_none();
        let size = self.cache.size(key);
        if !plain || !written_once(key) || (options.head && size.is_none()) {
            return self.inner.get_opts(location, options).await;
        }
        let meta = |size: u64| ObjectMeta {
            location: location.clone(),
            last_modified: chrono::Utc::now(),
            size,
            e_tag: None,
            version: None,
        };
        let range = match (&options.range, size) {
            (_, Some(s)) if options.head => return Ok(result(meta(s), 0..s, Bytes::new())),
            (Some(r), Some(s)) => r.as_range(s).map_err(|e| object_store::Error::Generic {
                store: "disk cache",
                source: e.to_string().into(),
            })?,
            (None, Some(s)) => 0..s,
            (Some(GetRange::Bounded(r)), None) => r.clone(),
            _ => {
                // An open-ended read of an object of unknown size: one GET, then kept.
                let r = self.inner.get_opts(location, options).await?;
                let (m, range) = (r.meta.clone(), r.range.clone());
                let b = r.bytes().await?;
                self.cache.know_size(key, m.size);
                warn(self.cache.put_range(key, range.start, &b));
                return Ok(result(m, range, b));
            }
        };
        let whole = size.is_some_and(|s| s <= BLOCK) && key.contains(".lance/data/");
        let b = self
            .cache
            .fill_os(&self.inner, location, range.clone(), whole)
            .await?;
        Ok(result(
            meta(self.cache.size(key).unwrap_or(range.end)),
            range,
            b,
        ))
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        // spec 5.33: a transaction file was never sent, so its delete sends nothing either,
        // but Lance's delete_stream expects one Ok(path) per requested location.
        let inner = self.inner.clone();
        locations
            .flat_map(move |item| match item {
                Ok(p) if is_txn_path(&p) => futures::stream::once(async move { Ok(p) }).boxed(),
                other => inner
                    .delete_stream(futures::stream::once(async move { other }).boxed()),
            })
            .boxed()
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&ObjectPath>,
        offset: &ObjectPath,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    // Note: object_store 0.14 has `copy_opts` where the plan names `copy`/`copy_if_not_exists`.
    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// spec §3 "Links": node or coordinator → store.
#[derive(Clone, Debug)]
pub struct ReadRange {
    pub path: ObjectPath,
    pub range: Range<u64>,
}

pub struct StoreRead {
    store: Arc<dyn ObjectStore>,
    cache: Arc<BlockCache>,
}

impl PipeSend for StoreRead {
    type Req = ReadRange;
    type Resp = Bytes;
    fn bytes(&self, req: &ReadRange) -> u64 {
        req.range.end.saturating_sub(req.range.start)
    }
    fn send<'a>(&'a self, _key: u64, req: &'a ReadRange) -> BoxFuture<'a, Result<Bytes>> {
        self.cache
            .fill(&self.store, &req.path, req.range.clone(), true)
            .boxed()
    }
}

/// One PUT request of the store write path (spec 3.8a).
#[derive(Clone, Debug)]
pub enum PutReq {
    Whole {
        path: ObjectPath,
        bytes: Bytes,
        mode: PutMode,
    },
    Part {
        path: ObjectPath,
        upload: MultipartId,
        idx: u32,
        bytes: Bytes,
    },
}

/// `created` false: a `Create` found the object present (spec 3.8a).
#[derive(Clone, Debug)]
pub enum PutDone {
    Whole { created: bool },
    Part(PartId),
}

pub struct StorePut {
    store: Arc<dyn ObjectStore>,
    multipart: Option<Arc<dyn MultipartStore>>,
}

impl PipeSend for StorePut {
    type Req = PutReq;
    type Resp = PutDone;
    fn bytes(&self, req: &PutReq) -> u64 {
        match req {
            PutReq::Whole { bytes, .. } | PutReq::Part { bytes, .. } => bytes.len() as u64,
        }
    }
    fn send<'a>(&'a self, _key: u64, req: &'a PutReq) -> BoxFuture<'a, Result<PutDone>> {
        async move {
            match req {
                PutReq::Whole { path, bytes, mode } => {
                    let opts = PutOptions {
                        mode: mode.clone(),
                        ..Default::default()
                    };
                    match self.store.put_opts(path, bytes.clone().into(), opts).await {
                        Ok(_) => Ok(PutDone::Whole { created: true }),
                        Err(
                            object_store::Error::AlreadyExists { .. }
                            | object_store::Error::Precondition { .. },
                        ) if matches!(mode, PutMode::Create) => {
                            Ok(PutDone::Whole { created: false })
                        }
                        Err(e) => Err(store_err(e)),
                    }
                }
                PutReq::Part {
                    path,
                    upload,
                    idx,
                    bytes,
                } => {
                    let Some(m) = &self.multipart else {
                        return Err(Error::Storage(format!(
                            "{path}: a multipart part on a store without multipart uploads"
                        )));
                    };
                    m.put_part(path, upload, *idx as usize, bytes.clone().into())
                        .await
                        .map(PutDone::Part)
                        .map_err(store_err)
                }
            }
        }
        .boxed()
    }
}

/// One multipart upload through `store.puts` (spec 3.8a).
pub struct MultipartPut {
    store: Arc<Store>,
    path: ObjectPath,
    id: MultipartId,
    next: u32,
    total: u64,
    parts: Vec<BoxFuture<'static, Result<PutDone>>>,
    done: bool,
}

impl MultipartPut {
    /// Errors: `Storage` when `store.multipart` is None (callers check first).
    pub async fn start(store: &Arc<Store>, path: ObjectPath) -> Result<MultipartPut> {
        let m = multipart_of(store)?;
        let create = || {
            let (m, p) = (m.clone(), path.clone());
            async move { m.create_multipart(&p).await.map_err(store_err) }.boxed()
        };
        let id = Retry::STORE.run(create).await?;
        Ok(MultipartPut {
            store: store.clone(),
            path,
            id,
            next: 0,
            total: 0,
            parts: Vec::new(),
            done: false,
        })
    }

    /// Pushes part `next` and returns at once; the window paces.
    pub fn part(&mut self, bytes: Bytes) {
        self.total += bytes.len() as u64;
        let req = PutReq::Part {
            path: self.path.clone(),
            upload: self.id.clone(),
            idx: self.next,
            bytes,
        };
        self.next += 1;
        let store = self.store.clone();
        let h = tokio::spawn(async move { store.puts.call(req).await });
        self.parts.push(
            async move {
                h.await
                    .map_err(|e| Error::Storage(format!("multipart part: {e}")))?
            }
            .boxed(),
        );
    }

    /// Awaits every part, then completes; bytes written.
    pub async fn finish(mut self) -> Result<u64> {
        let mut ids = Vec::new();
        for p in std::mem::take(&mut self.parts) {
            let e = match p.await {
                Ok(PutDone::Part(id)) => {
                    ids.push(id);
                    continue;
                }
                Ok(PutDone::Whole { .. }) => {
                    Error::Storage(format!("{}: a part answered as a whole object", self.path))
                }
                Err(e) => e,
            };
            return Err(self.abort_with(e).await);
        }
        let m = multipart_of(&self.store)?;
        let mut attempt = 0u32;
        let complete = || {
            attempt += 1;
            let (m, p, id, ids, retried) = (
                m.clone(),
                self.path.clone(),
                self.id.clone(),
                ids.clone(),
                attempt > 1,
            );
            async move {
                match m.complete_multipart(&p, &id, ids).await {
                    Ok(_) => Ok(true),
                    // A retried complete whose first try landed: checked by one HEAD below.
                    Err(object_store::Error::NotFound { .. }) if retried => Ok(false),
                    Err(e) => Err(store_err(e)),
                }
            }
            .boxed()
        };
        match Retry::STORE.run(complete).await {
            Err(e) => Err(self.abort_with(e).await),
            Ok(landed) => {
                self.done = true;
                let head = GetOptions {
                    head: true,
                    ..Default::default()
                };
                if landed
                    || self
                        .store
                        .object_store
                        .get_opts(&self.path, head)
                        .await
                        .map_err(store_err)?
                        .meta
                        .size
                        == self.total
                {
                    return Ok(self.total);
                }
                Err(Error::Storage(format!(
                    "{}: multipart upload lost",
                    self.path
                )))
            }
        }
    }

    pub async fn abort(mut self) {
        self.abort_now().await;
    }

    async fn abort_with(&mut self, e: Error) -> Error {
        self.abort_now().await;
        e
    }

    async fn abort_now(&mut self) {
        if std::mem::replace(&mut self.done, true) {
            return;
        }
        if let Some(m) = self.store.multipart.clone()
            && let Err(e) = m.abort_multipart(&self.path, &self.id).await
        {
            tracing::warn!("aborting the multipart upload of {}: {e}", self.path);
        }
    }
}

impl Drop for MultipartPut {
    fn drop(&mut self) {
        let (Some(m), Ok(rt), false) = (
            self.store.multipart.clone(),
            tokio::runtime::Handle::try_current(),
            self.done,
        ) else {
            return;
        };
        let (path, id) = (self.path.clone(), self.id.clone());
        rt.spawn(async move {
            if let Err(e) = m.abort_multipart(&path, &id).await {
                tracing::warn!("aborting the multipart upload of {path}: {e}");
            }
        });
    }
}

fn multipart_of(store: &Store) -> Result<Arc<dyn MultipartStore>> {
    let root = &store.root;
    store
        .multipart
        .clone()
        .ok_or_else(|| Error::Storage(format!("{root}: the store takes no multipart uploads")))
}

/// A store pipe over one sender (spec §3 "Links": unbounded byte window, retry `STORE`, striped).
fn pipe<S: PipeSend + 'static>(sender: S, link: &'static str) -> Pipe<S> {
    let conn = Arc::new(sender);
    let opts = PipeOpts {
        window: Window::Bytes {
            floor: BLOCK,
            cap: u64::MAX,
        },
        retry: Retry::STORE,
        start: None,
        stripe: true,
        link,
    };
    Pipe::new(
        Arc::new(move || futures::future::ready(Ok(conn.clone())).boxed()),
        opts,
    )
}

/// The two pipes of a store, built once by `Store::open`.
pub fn store_pipes(
    raw: Arc<dyn ObjectStore>,
    multipart: Option<Arc<dyn MultipartStore>>,
    cache: Arc<BlockCache>,
) -> (Pipe<StoreRead>, Pipe<StorePut>) {
    let puts = pipe(
        StorePut {
            store: raw.clone(),
            multipart,
        },
        "StorePut",
    );
    (pipe(StoreRead { store: raw, cache }, "StoreRead"), puts)
}

/// Writes one object with a unique name: ≤ 16 MiB or no multipart client → one
/// `Whole{Overwrite}`; else a `MultipartPut` of 16 MiB parts. Bytes written.
pub async fn put_object(store: &Arc<Store>, path: ObjectPath, bytes: Bytes) -> Result<u64> {
    let len = bytes.len() as u64;
    if len <= BLOCK || store.multipart.is_none() {
        store.put(&path, bytes, PutMode::Overwrite).await?;
        return Ok(len);
    }
    let mut up = MultipartPut::start(store, path).await?;
    for at in (0..bytes.len()).step_by(BLOCK as usize) {
        up.part(bytes.slice(at..(at + BLOCK as usize).min(bytes.len())));
    }
    up.finish().await
}

/// Coordinator only, cluster only (spec 5.2, 5.29): `__fg_id_idx` pages and each segment's
/// `IdFilter`, under `<root>/index/<table>/<segment>/` and `<root>/index/<table>/<segment>.bloom`.
pub struct IdPages {
    root: PathBuf,
    tables: RwLock<HashMap<String, TablePages>>,
}

#[derive(Default)]
struct TablePages {
    segments: Vec<SegmentPages>,
}

/// plan gap: the plan gives `lookup: (first id, page)` and a `meta` map without saying what
/// a page is or where its bytes come from. Here a page is one byte object named by the
/// first `_id` it holds (hex in its file name), given by `add_segment`; `lookup` is sorted by
/// first id; `page_data` metadata is not kept (Lance reads it through `Cached`).
struct SegmentPages {
    name: String,
    filter: Arc<IdFilter>,
    lookup: Vec<(String, String)>,
}

fn hex(s: &str) -> String {
    s.bytes().map(|b| format!("{b:02x}")).collect()
}

fn unhex(s: &str) -> Option<String> {
    let bytes: Option<Vec<u8>> = (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
        .collect();
    String::from_utf8(bytes?).ok()
}

fn file_names(dir: PathBuf) -> impl Iterator<Item = (String, PathBuf)> {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| (e.file_name().to_string_lossy().into_owned(), e.path()))
}

impl IdPages {
    /// Rebuilds the lookups from local files, no store request.
    pub fn open(root: &Path) -> Result<Arc<Self>> {
        let dir = root.join("index");
        std::fs::create_dir_all(&dir)?;
        let mut tables = HashMap::new();
        for (table, tdir) in file_names(dir) {
            let mut pages = TablePages::default();
            for (file, path) in file_names(tdir.clone()) {
                let Some(segment) = file.strip_suffix(".bloom") else {
                    continue;
                };
                let filter = IdFilter::from_bytes(segment, Bytes::from(std::fs::read(path)?))?;
                let mut lookup: Vec<_> = file_names(tdir.join(segment))
                    .filter_map(|(page, _)| Some((unhex(&page)?, page)))
                    .collect();
                lookup.sort();
                pages.segments.push(SegmentPages {
                    name: segment.to_string(),
                    filter: Arc::new(filter),
                    lookup,
                });
            }
            tables.insert(table, pages);
        }
        Ok(Arc::new(IdPages {
            root: root.to_path_buf(),
            tables: RwLock::new(tables),
        }))
    }

    /// Background: the filter (`_fg/idbloom/<segment>.bin`) of every segment with pages on
    /// disk and no filter yet (1 GET each).
    pub fn refill(self: &Arc<Self>, tables: &Tables) -> JoinHandle<()> {
        let mut missing = Vec::new();
        for (table, tdir) in file_names(self.root.join("index")) {
            let Ok(store) = tables.store_for(&table) else {
                continue;
            };
            let rel = tables.rel(&table);
            for (seg, path) in file_names(tdir.clone()) {
                if path.is_dir() && !tdir.join(format!("{seg}.bloom")).exists() {
                    missing.push((table.clone(), seg, store.clone(), rel.clone()));
                }
            }
        }
        let me = self.clone();
        tokio::spawn(async move {
            for (table, seg, store, rel) in missing {
                let path = store.path(&format!("{rel}/_fg/idbloom/{seg}.bin"));
                let added = async {
                    let b = store
                        .object_store
                        .get_opts(&path, GetOptions::default())
                        .await
                        .map_err(store_err)?;
                    let filter = IdFilter::from_bytes(&seg, b.bytes().await.map_err(store_err)?)?;
                    me.add_segment(&table, &seg, filter, Vec::new())
                };
                if let Err(e) = added.await {
                    tracing::warn!("id pages of {table} segment {seg}: {e}");
                }
            }
        })
    }

    /// Segments of a table's `__fg_id_idx` with their filters (spec 6.7).
    pub fn segments(&self, table: &str) -> Vec<(String, Arc<IdFilter>)> {
        let tables = self.tables.read();
        tables
            .get(table)
            .map(|t| {
                t.segments
                    .iter()
                    .map(|s| (s.name.clone(), s.filter.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The page that would hold `id`: the local file. plan gap: the store object of a
    /// page is not defined, so a page not on disk is None (the caller probes through Lance
    /// and the block cache).
    pub async fn page(&self, table: &str, segment: &str, id: &str) -> Result<Option<Bytes>> {
        let page = {
            let tables = self.tables.read();
            let Some(seg) = tables
                .get(table)
                .and_then(|t| t.segments.iter().find(|s| s.name == segment))
            else {
                return Ok(None);
            };
            match seg
                .lookup
                .partition_point(|(first, _)| first.as_str() <= id)
            {
                0 => return Ok(None),
                i => seg.lookup[i - 1].1.clone(),
            }
        };
        match tokio::fs::read(self.root.join("index").join(table).join(segment).join(page)).await {
            Ok(b) => Ok(Some(b.into())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// A new segment (delta or merge): `pages` are (first `_id` of the page, its bytes),
    /// written from the buffers the coordinator PUT (0 requests).
    pub fn add_segment(
        &self,
        table: &str,
        segment: &str,
        filter: IdFilter,
        pages: Vec<(String, Bytes)>,
    ) -> Result<()> {
        let dir = self.root.join("index").join(table);
        std::fs::create_dir_all(dir.join(segment))?;
        let mut lookup = Vec::new();
        for (first, bytes) in pages {
            let page = hex(&first);
            std::fs::write(dir.join(segment).join(&page), &bytes)?;
            lookup.push((first, page));
        }
        let tmp = dir.join(format!(".{segment}.bloom"));
        std::fs::write(&tmp, filter.to_bytes())?;
        std::fs::rename(&tmp, dir.join(format!("{segment}.bloom")))?;
        let mut tables = self.tables.write();
        let t = tables.entry(table.to_string()).or_default();
        let filter = Arc::new(filter);
        lookup.sort();
        match t.segments.iter_mut().find(|s| s.name == segment) {
            Some(s) => {
                s.filter = filter;
                s.lookup.extend(lookup);
                s.lookup.sort();
            }
            None => t.segments.push(SegmentPages {
                name: segment.to_string(),
                filter,
                lookup,
            }),
        }
        Ok(())
    }

    pub fn drop_segment(&self, table: &str, segment: &str) {
        let dir = self.root.join("index").join(table);
        let _ = std::fs::remove_dir_all(dir.join(segment));
        let _ = std::fs::remove_file(dir.join(format!("{segment}.bloom")));
        if let Some(t) = self.tables.write().get_mut(table) {
            t.segments.retain(|s| s.name != segment);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_range_put_is_read_back_and_a_pinned_piece_survives_eviction() {
        let dir = tempfile::tempdir().unwrap();
        let cache = BlockCache::open(dir.path(), 1 << 20).unwrap();
        cache
            .put_range("root/tables/t.lance/data/a.lance", 10, &[7u8; 100])
            .unwrap();
        assert_eq!(
            &cache
                .lookup("root/tables/t.lance/data/a.lance", &(20..30))
                .unwrap()[..],
            &[7u8; 10]
        );
        assert!(
            cache
                .lookup("root/tables/t.lance/data/a.lance", &(0..30))
                .is_none()
        );
        let _pin = cache.pin("root/tables/t.lance/data/a.lance");
        assert_eq!(cache.evict(u64::MAX).unwrap(), 0);
        cache
            .keep("root/tables/t.lance/_deletions/1.arrow", b"del")
            .unwrap();
        let again = BlockCache::open(dir.path(), 1 << 20).unwrap();
        assert_eq!(again.kept.lock().len(), 1, "kept paths survive a restart");
        assert!(
            again
                .lookup("root/tables/t.lance/_deletions/1.arrow", &(0..3))
                .is_some()
        );
    }
}
