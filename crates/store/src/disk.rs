//! The node disk cache (design §7): one directory per store on each machine, bounded by
//! `FG_DISK_CACHE`, holding immutable stored objects only.
//! - `blobs/<hash>`: blobs, by content hash (`BlobStore`).
//! - `blocks/<hash of path>.<n>`: 4 MB blocks of Lance data, index and deletion files, with
//!   `<hash of path>.meta` holding the object's size and tag (`BlockCache`).
//!
//! Objects of `disk_cache=True` tables are kept; everything else cached here is transient:
//! `release` drops it once no job of the project runs. Past the limit the least recently
//! used go (file times; a read touches its file), so a file just handed to a reader stays
//! while older ones remain. Manifests are
//! never cached, so a read always sees the latest version.

use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use fg_core::{Error, Result};
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
};

/// Bytes per cached block of a Lance file.
pub(crate) const BLOCK: u64 = 4 << 20;

pub(crate) struct DiskCache {
    root: PathBuf,
    limit: u64,
    /// Bytes held as far as this process knows; `u64::MAX` until the first eviction counts.
    held: AtomicU64,
    transient: Mutex<HashSet<PathBuf>>,
    /// Never evicted nor released: blobs waiting for their commit are the only copy.
    pinned: Mutex<HashSet<PathBuf>>,
    /// The largest excess over `limit` logged so far.
    over: AtomicU64,
}

impl DiskCache {
    pub(crate) fn new(root: PathBuf, limit: u64) -> DiskCache {
        DiskCache {
            root,
            limit,
            held: AtomicU64::new(u64::MAX),
            transient: Default::default(),
            pinned: Default::default(),
            over: AtomicU64::new(0),
        }
    }

    pub(crate) fn dir(&self, kind: &str) -> PathBuf {
        self.root.join(kind)
    }

    /// A file of `len` bytes entered the cache.
    pub(crate) fn added(&self, path: &Path, len: u64, transient: bool) {
        let held = self
            .held
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |h| {
                (h != u64::MAX).then(|| h + len)
            });
        if transient {
            self.transient.lock().unwrap().insert(path.to_path_buf());
        }
        match held {
            Ok(h) => self.report(h + len),
            // The first file counts what the cache holds (and evicts past the limit).
            Err(_) => {
                if let Err(e) = self.evict() {
                    tracing::warn!("disk cache {}: {e}", self.root.display());
                }
            }
        }
    }

    /// Log the bytes held past `limit` when the excess first appears and each time it
    /// doubles: pinned files hold it there, since eviction never takes them.
    fn report(&self, held: u64) {
        let over = held.saturating_sub(self.limit);
        if over > 2 * self.over.load(Ordering::Relaxed) {
            self.over.store(over, Ordering::Relaxed);
            tracing::warn!(
                "disk cache {} holds {} MB, {} MB over FG_DISK_CACHE ({} MB): blobs waiting for \
                 their commit and the file being read are never evicted",
                self.root.display(),
                held >> 20,
                over >> 20,
                self.limit >> 20
            );
        }
    }

    pub(crate) fn keep(&self, path: &Path) {
        self.transient.lock().unwrap().remove(path);
    }

    pub(crate) fn pin(&self, path: &Path) {
        self.pinned.lock().unwrap().insert(path.to_path_buf());
    }

    pub(crate) fn unpin(&self, path: &Path) {
        self.pinned.lock().unwrap().remove(path);
    }

    /// The directory, the files eviction must not take (blobs waiting for their commit),
    /// and the transient ones (`release` would drop them); the rest are kept.
    pub(crate) fn state(&self) -> (PathBuf, HashSet<PathBuf>, HashSet<PathBuf>) {
        (
            self.root.clone(),
            self.pinned.lock().unwrap().clone(),
            self.transient.lock().unwrap().clone(),
        )
    }

    /// Delete the transient files.
    pub(crate) fn release(&self) -> Result<()> {
        let gone: Vec<PathBuf> = {
            let pinned = self.pinned.lock().unwrap();
            let mut transient = self.transient.lock().unwrap();
            let gone: Vec<PathBuf> = transient
                .iter()
                .filter(|p| !pinned.contains(*p))
                .cloned()
                .collect();
            for p in &gone {
                transient.remove(p);
            }
            gone
        };
        for p in gone {
            self.remove(&p)?;
        }
        Ok(())
    }

    fn remove(&self, p: &Path) -> Result<u64> {
        let len = match std::fs::metadata(p) {
            Ok(m) => m.len(),
            Err(_) => return Ok(0),
        };
        match std::fs::remove_file(p) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(e.into()),
        }
        // The directory a reader unpacked from a blob (`fieldgraph.tables.codec`).
        let mut d = p.as_os_str().to_owned();
        d.push(".d");
        let _ = std::fs::remove_dir_all(PathBuf::from(d));
        let _ = self
            .held
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |h| {
                (h != u64::MAX).then(|| h.saturating_sub(len))
            });
        Ok(len)
    }

    /// Past the limit, delete the least recently used files until the cache fits.
    pub(crate) fn evict(&self) -> Result<()> {
        self.evict_but(None)
    }

    /// `evict`, keeping `just` (a file being handed to its reader, however large).
    pub(crate) fn evict_but(&self, just: Option<&Path>) -> Result<()> {
        if self.held.load(Ordering::Relaxed) <= self.limit {
            return Ok(());
        }
        let mut files = Vec::new();
        let mut held = 0u64;
        for kind in ["blobs", "blocks"] {
            let Ok(dir) = std::fs::read_dir(self.dir(kind)) else {
                continue;
            };
            for e in dir.flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                let Ok(meta) = e.metadata() else { continue };
                if !meta.is_file() || name.starts_with('.') || name.ends_with(".meta") {
                    continue;
                }
                held += meta.len();
                files.push((meta.modified()?, meta.len(), e.path()));
            }
        }
        {
            let pinned = self.pinned.lock().unwrap();
            files.retain(|(_, _, p)| !pinned.contains(p) && Some(p.as_path()) != just);
            files.sort();
        }
        for (_, len, p) in files {
            if held <= self.limit {
                break;
            }
            std::fs::remove_file(&p).or_else(|e| match e.kind() {
                std::io::ErrorKind::NotFound => Ok(()),
                _ => Err(e),
            })?;
            held -= len;
            self.transient.lock().unwrap().remove(&p);
            let mut d = p.into_os_string();
            d.push(".d");
            let _ = std::fs::remove_dir_all(PathBuf::from(d));
        }
        self.held.store(held, Ordering::Relaxed);
        self.report(held);
        Ok(())
    }
}

/// Mark a file the most recently used.
pub(crate) fn touch(p: &Path) -> bool {
    match std::fs::File::options().append(true).open(p) {
        Ok(f) => {
            let _ = f.set_modified(std::time::SystemTime::now());
            true
        }
        Err(_) => false,
    }
}

/// A temp file name no other writer uses.
pub(crate) fn temp_name(dir: &Path, name: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    dir.join(format!(".{name}.{}.{n}", std::process::id()))
}

/// Which Lance files of a store this machine caches, by path under the store root.
pub(crate) struct BlockCache {
    disk: Arc<DiskCache>,
    /// The store root as an object path (`bucket/prefix`).
    prefix: String,
    sets: Mutex<Sets>,
    /// The ends (`TAIL`) of Lance files this process wrote or read: data, index and deletion
    /// files and version manifests are written once under unique names, and Lance opens
    /// one by reading its end in several ranges, one after another, at every open.
    small: Mutex<Small>,
}

/// Bytes of a file's end read at its first read: a file this small comes whole, and of a
/// bigger one Lance's footer and column metadata, which it reads first, one after another.
const TAIL: u64 = 64 << 10;
/// Bytes of file ends a store keeps in memory, oldest out first.
const SMALL_FILES: usize = 256 << 20;

#[derive(Default)]
struct Small {
    files: HashMap<String, (ObjectMeta, Bytes)>,
    order: VecDeque<String>,
    bytes: usize,
}

impl Small {
    fn insert(&mut self, meta: ObjectMeta, data: Bytes) {
        let key = meta.location.to_string();
        if self.files.contains_key(&key) {
            return;
        }
        while self.bytes + data.len() > SMALL_FILES {
            let Some(old) = self.order.pop_front() else {
                break;
            };
            if let Some((_, b)) = self.files.remove(&old) {
                self.bytes -= b.len();
            }
        }
        self.bytes += data.len();
        self.order.push_back(key.clone());
        self.files.insert(key, (meta, data));
    }

    fn remove(&mut self, key: &str) {
        if let Some((_, b)) = self.files.remove(key) {
            self.bytes -= b.len();
            self.order.retain(|k| k != key);
        }
    }
}

/// A Lance file written once under a unique name: a data, index or deletion file, or the
/// manifest of one version.
fn written_once(location: &ObjectPath) -> bool {
    let path = location.as_ref();
    [".lance/data/", ".lance/_indices/", ".lance/_deletions/"]
        .iter()
        .any(|d| path.contains(d))
        || (path.contains(".lance/_versions/") && path.ends_with(".manifest"))
}

/// A read served from a file's held end (`data`, its last bytes), when it falls in it.
fn from_tail(
    meta: ObjectMeta,
    data: &Bytes,
    range: &Option<GetRange>,
    head: bool,
) -> object_store::Result<Option<GetResult>> {
    let start = meta.size - data.len() as u64;
    let range = match range {
        Some(r) => r.as_range(meta.size).map_err(os_err)?,
        None => 0..meta.size,
    };
    if range.start < start && !head {
        return Ok(None);
    }
    let bytes = match head {
        true => Bytes::new(),
        false => data.slice((range.start - start) as usize..(range.end - start) as usize),
    };
    Ok(Some(GetResult {
        payload: GetResultPayload::Stream(futures::stream::once(async { Ok(bytes) }).boxed()),
        meta,
        range,
        attributes: Default::default(),
        extensions: Default::default(),
    }))
}

#[derive(Default)]
struct Sets {
    /// Dataset directories (`tables/t.lance`) holding `disk_cache=True` tables: the files
    /// this machine writes there are cached (transient until kept), and their index and
    /// deletion files are kept.
    datasets: HashSet<String>,
    /// Data files kept: read through and written through.
    files: HashSet<String>,
}

struct Meta {
    size: u64,
    e_tag: Option<String>,
    last_modified: chrono::DateTime<chrono::Utc>,
}

enum Use {
    None,
    Transient,
    Kept,
}

impl BlockCache {
    /// Files held in memory (`small`), by path relative to the store: those named, and
    /// those under the directories named, smallest first, up to `budget` bytes in all.
    pub(crate) fn held_files(
        &self,
        names: &[String],
        dirs: &[String],
        budget: usize,
    ) -> Vec<(String, Bytes)> {
        let full = |rel: &str| match self.prefix.is_empty() {
            true => rel.to_string(),
            false => format!("{}/{rel}", self.prefix),
        };
        let small = self.small.lock().unwrap();
        let mut found: Vec<(String, Bytes)> = names
            .iter()
            .filter_map(|n| small.files.get(&full(n)).map(|f| (n.clone(), f)))
            .filter(|(_, (meta, b))| b.len() as u64 == meta.size)
            .map(|(n, (_, b))| (n, b.clone()))
            .collect();
        let dirs: Vec<String> = dirs.iter().map(|d| format!("{}/", full(d))).collect();
        let mut under: Vec<(String, Bytes)> = small
            .files
            .iter()
            .filter(|(k, _)| dirs.iter().any(|d| k.starts_with(d.as_str())))
            .filter(|(_, (meta, b))| b.len() as u64 == meta.size)
            .filter_map(|(k, (_, b))| Some((self.rel_of(k)?.to_string(), b.clone())))
            .collect();
        under.sort_by_key(|(_, b)| b.len());
        found.extend(under);
        let mut left = budget;
        found.retain(|(_, b)| {
            let fits = b.len() <= left;
            if fits {
                left -= b.len();
            }
            fits
        });
        found
    }

    /// Hold files another process sent (`held_files`): their reads here make no request.
    pub(crate) fn hold_files(&self, files: impl IntoIterator<Item = (String, Bytes)>) {
        let mut small = self.small.lock().unwrap();
        for (rel, data) in files {
            let location = match self.prefix.is_empty() {
                true => ObjectPath::from(rel),
                false => ObjectPath::from(format!("{}/{rel}", self.prefix)),
            };
            if !written_once(&location) {
                continue;
            }
            let meta = ObjectMeta {
                location,
                last_modified: chrono::Utc::now(),
                size: data.len() as u64,
                e_tag: None,
                version: None,
            };
            small.insert(meta, data);
        }
    }

    fn rel_of<'a>(&self, key: &'a str) -> Option<&'a str> {
        if self.prefix.is_empty() {
            return Some(key);
        }
        key.strip_prefix(self.prefix.as_str())?.strip_prefix('/')
    }

    pub(crate) fn new(disk: Arc<DiskCache>, prefix: String) -> BlockCache {
        BlockCache {
            disk,
            prefix,
            sets: Default::default(),
            small: Default::default(),
        }
    }

    /// Cache what this machine writes in these datasets (directories under the store root).
    pub(crate) fn datasets<I: IntoIterator<Item = String>>(&self, dirs: I) {
        self.sets.lock().unwrap().datasets.extend(dirs);
    }

    /// Whether this machine caches the files it writes in dataset `dir` (`tables/t.lance`).
    pub(crate) fn caches(&self, dir: &str) -> bool {
        self.sets.lock().unwrap().datasets.contains(dir)
    }

    /// Keep these data files (paths under the store root), cached or once cached.
    pub(crate) fn keep<I: IntoIterator<Item = String>>(&self, files: I) {
        let mut sets = self.sets.lock().unwrap();
        for f in files {
            for p in self.block_files(&f) {
                self.disk.keep(&p);
            }
            sets.files.insert(f);
        }
    }

    /// Forget which datasets and files are kept (no job of the project runs).
    pub(crate) fn clear(&self) {
        *self.sets.lock().unwrap() = Sets::default();
    }

    fn rel<'a>(&self, location: &'a ObjectPath) -> Option<&'a str> {
        let rel = location.as_ref();
        if self.prefix.is_empty() {
            return Some(rel);
        }
        rel.strip_prefix(self.prefix.as_str())?.strip_prefix('/')
    }

    fn of(&self, rel: &str, writing: bool) -> Use {
        let sets = self.sets.lock().unwrap();
        if sets.files.contains(rel) {
            return Use::Kept;
        }
        let Some((dir, inner)) = rel.split_once(".lance/") else {
            return Use::None;
        };
        if !sets.datasets.contains(&format!("{dir}.lance")) {
            return Use::None;
        }
        if inner.starts_with("_indices/") || inner.starts_with("_deletions/") {
            Use::Kept
        } else if writing && inner.starts_with("data/") {
            Use::Transient
        } else {
            Use::None
        }
    }

    fn name(rel: &str) -> String {
        blake3::hash(rel.as_bytes()).to_hex()[..32].to_string()
    }

    fn block_path(&self, rel: &str, n: u64) -> PathBuf {
        self.disk
            .dir("blocks")
            .join(format!("{}.{n}", Self::name(rel)))
    }

    fn meta_path(&self, rel: &str) -> PathBuf {
        self.disk
            .dir("blocks")
            .join(format!("{}.meta", Self::name(rel)))
    }

    fn block_files(&self, rel: &str) -> Vec<PathBuf> {
        match self.meta(rel) {
            Some(m) => (0..m.size.div_ceil(BLOCK))
                .map(|n| self.block_path(rel, n))
                .collect(),
            None => Vec::new(),
        }
    }

    fn meta(&self, rel: &str) -> Option<Meta> {
        let v: serde_json::Value =
            serde_json::from_slice(&std::fs::read(self.meta_path(rel)).ok()?).ok()?;
        Some(Meta {
            size: v["size"].as_u64()?,
            e_tag: v["e_tag"].as_str().map(str::to_string),
            last_modified: chrono::DateTime::from_timestamp_micros(v["modified"].as_i64()?)?,
        })
    }

    fn write_meta(&self, rel: &str, m: &Meta) -> Result<()> {
        let dir = self.disk.dir("blocks");
        std::fs::create_dir_all(&dir)?;
        let tmp = temp_name(&dir, &Self::name(rel));
        let v = serde_json::json!({
            "size": m.size,
            "e_tag": m.e_tag,
            "modified": m.last_modified.timestamp_micros(),
        });
        std::fs::write(&tmp, serde_json::to_vec(&v).map_err(Error::storage)?)?;
        std::fs::rename(&tmp, self.meta_path(rel))?;
        Ok(())
    }

    fn write_block(&self, rel: &str, n: u64, bytes: &[u8], transient: bool) -> Result<()> {
        let dir = self.disk.dir("blocks");
        std::fs::create_dir_all(&dir)?;
        let dest = self.block_path(rel, n);
        let tmp = temp_name(&dir, &Self::name(rel));
        std::fs::write(&tmp, bytes)?;
        let new = !dest.exists();
        std::fs::rename(&tmp, &dest)?;
        if new {
            self.disk.added(&dest, bytes.len() as u64, transient);
        }
        Ok(())
    }
}

/// The `WrappingObjectStore` Lance builds this store's object store with.
#[derive(Clone)]
pub(crate) struct BlockWrap(pub(crate) Arc<BlockCache>);

impl std::fmt::Debug for BlockWrap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "BlockWrap({})", self.0.prefix)
    }
}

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

/// Lance inlines a transaction of at most this many bytes in its manifest
/// (`MAX_INLINE_TRANSACTION_BYTES` in lance's `io/commit.rs`).
const INLINE_TRANSACTION_BYTES: usize = 20 * 1024 * 1024;

/// A Lance `_transactions/*.txn` file whose manifest holds it inline.
fn is_inline_transaction(location: &ObjectPath, payload: &PutPayload) -> bool {
    let path = location.as_ref();
    path.ends_with(".txn")
        && path.contains("/_transactions/")
        && payload.content_length() <= INLINE_TRANSACTION_BYTES
}

/// An object store that serves the cached Lance files of a store from local blocks.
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

impl std::fmt::Debug for BlockCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "BlockCache({})", self.prefix)
    }
}

fn os_err(e: impl std::fmt::Display) -> object_store::Error {
    object_store::Error::Generic {
        store: "disk cache",
        source: e.to_string().into(),
    }
}

impl Cached {
    pub(crate) fn new(inner: Arc<dyn ObjectStore>, cache: Arc<BlockCache>) -> Cached {
        Cached { inner, cache }
    }

    /// Cache a whole file of a dataset whose written files this machine caches, as if it
    /// had written it: one the coordinator wrote from this machine's commit log.
    pub(crate) async fn fill(&self, location: &ObjectPath) -> object_store::Result<()> {
        let Some(rel) = self.cache.rel(location) else {
            return Ok(());
        };
        let transient = match self.cache.of(rel, true) {
            Use::None => return Ok(()),
            Use::Transient => true,
            Use::Kept => false,
        };
        let meta = self.meta(location, rel).await?;
        for n in 0..meta.size.div_ceil(BLOCK) {
            if self.cache.block_path(rel, n).exists() {
                continue;
            }
            let start = n * BLOCK;
            let b = self
                .inner
                .get_opts(
                    location,
                    GetOptions {
                        range: Some(GetRange::Bounded(start..(start + BLOCK).min(meta.size))),
                        ..Default::default()
                    },
                )
                .await?
                .bytes()
                .await?;
            self.cache
                .write_block(rel, n, &b, transient)
                .map_err(os_err)?;
        }
        self.cache.disk.evict().map_err(os_err)
    }

    /// A cached object's size and tag, asked of the store once.
    async fn meta(&self, location: &ObjectPath, rel: &str) -> object_store::Result<Meta> {
        if let Some(m) = self.cache.meta(rel) {
            return Ok(m);
        }
        let m = self
            .inner
            .get_opts(
                location,
                GetOptions {
                    head: true,
                    ..Default::default()
                },
            )
            .await?
            .meta;
        let m = Meta {
            size: m.size,
            e_tag: m.e_tag,
            last_modified: m.last_modified,
        };
        self.cache.write_meta(rel, &m).map_err(os_err)?;
        Ok(m)
    }

    /// The bytes `range` of a cached object, each missing block fetched from the store once.
    async fn read(
        &self,
        location: &ObjectPath,
        rel: &str,
        range: Range<u64>,
        meta: &Meta,
        transient: bool,
    ) -> object_store::Result<Bytes> {
        let c = &self.cache;
        // Every block the range touches at once: a read spanning blocks costs one round trip.
        let blocks = (range.start / BLOCK..range.end.div_ceil(BLOCK)).map(|n| async move {
            let start = n * BLOCK;
            let p = c.block_path(rel, n);
            let block = if touch(&p) {
                Bytes::from(std::fs::read(&p).map_err(os_err)?)
            } else {
                let end = (start + BLOCK).min(meta.size);
                let b = self
                    .inner
                    .get_opts(
                        location,
                        GetOptions {
                            range: Some(GetRange::Bounded(start..end)),
                            ..Default::default()
                        },
                    )
                    .await?
                    .bytes()
                    .await?;
                c.write_block(rel, n, &b, transient).map_err(os_err)?;
                b
            };
            Ok::<_, object_store::Error>((n, block))
        });
        let mut out = Vec::with_capacity((range.end - range.start) as usize);
        for (n, block) in futures::future::try_join_all(blocks).await? {
            let start = n * BLOCK;
            let from = range.start.saturating_sub(start) as usize;
            let to = ((range.end - start) as usize).min(block.len());
            if from > to {
                return Err(os_err(format!("{location}: cached block {n} is short")));
            }
            out.extend_from_slice(&block[from..to]);
        }
        self.cache.disk.evict().map_err(os_err)?;
        Ok(out.into())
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
        // A Lance transaction file is written before its manifest, which holds the same
        // transaction inline up to 20 MB; every reader takes the inline copy. The file goes up
        // beside the manifest's write instead of before it: one round trip less per commit.
        if is_inline_transaction(location, &payload) {
            let (inner, location) = (self.inner.clone(), location.clone());
            tokio::spawn(async move {
                if let Err(e) = inner.put_opts(&location, payload, opts).await {
                    tracing::warn!(%location, "a transaction file (its manifest holds it too): {e}");
                }
            });
            return Ok(PutResult {
                e_tag: None,
                version: None,
                extensions: Default::default(),
            });
        }
        let r = self.inner.put_opts(location, payload.clone(), opts).await?;
        if written_once(location) {
            let size = payload.content_length() as u64;
            let skip = size.saturating_sub(TAIL) as usize;
            let data = Bytes::from(
                payload
                    .iter()
                    .flat_map(|b| b.iter().copied())
                    .skip(skip)
                    .collect::<Vec<u8>>(),
            );
            let meta = ObjectMeta {
                location: location.clone(),
                last_modified: chrono::Utc::now(),
                size,
                e_tag: r.e_tag.clone(),
                version: r.version.clone(),
            };
            self.cache.small.lock().unwrap().insert(meta, data);
        }
        if let Some(rel) = self.cache.rel(location) {
            let transient = match self.cache.of(rel, true) {
                Use::None => return Ok(r),
                Use::Transient => true,
                Use::Kept => false,
            };
            let bytes: Vec<u8> = payload.iter().flat_map(|b| b.iter().copied()).collect();
            for (n, chunk) in bytes.chunks(BLOCK as usize).enumerate() {
                self.cache
                    .write_block(rel, n as u64, chunk, transient)
                    .map_err(os_err)?;
            }
            self.cache
                .write_meta(
                    rel,
                    &Meta {
                        size: bytes.len() as u64,
                        e_tag: r.e_tag.clone(),
                        last_modified: chrono::Utc::now(),
                    },
                )
                .map_err(os_err)?;
            self.cache.disk.evict().map_err(os_err)?;
        }
        Ok(r)
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let upload = self.inner.put_multipart_opts(location, opts).await?;
        let Some(rel) = self.cache.rel(location) else {
            return Ok(upload);
        };
        let transient = match self.cache.of(rel, true) {
            Use::None => return Ok(upload),
            Use::Transient => true,
            Use::Kept => false,
        };
        Ok(Box::new(Tee {
            inner: upload,
            cache: self.cache.clone(),
            rel: rel.to_string(),
            transient,
            block: Vec::new(),
            written: 0,
            failed: false,
        }))
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let plain = options.if_match.is_none()
            && options.if_none_match.is_none()
            && options.if_modified_since.is_none()
            && options.if_unmodified_since.is_none()
            && options.version.is_none();
        // Files the disk cache keeps go through it; the others small enough through memory.
        let on_disk = self
            .cache
            .rel(location)
            .is_some_and(|rel| !matches!(self.cache.of(rel, false), Use::None));
        if plain && !on_disk && written_once(location) {
            let held = self
                .cache
                .small
                .lock()
                .unwrap()
                .files
                .get(location.as_ref())
                .cloned();
            if let Some((meta, data)) = held
                && let Some(r) = from_tail(meta, &data, &options.range, options.head)?
            {
                return Ok(r);
            }
            // The first read of a file takes its end: a small file whole, else what Lance
            // reads first. Later reads in it make no request.
            if !options.head
                && !self
                    .cache
                    .small
                    .lock()
                    .unwrap()
                    .files
                    .contains_key(location.as_ref())
            {
                let tail = GetOptions {
                    range: Some(GetRange::Suffix(TAIL)),
                    ..Default::default()
                };
                let r = self.inner.get_opts(location, tail).await?;
                let meta = r.meta.clone();
                let data = r.bytes().await?;
                self.cache
                    .small
                    .lock()
                    .unwrap()
                    .insert(meta.clone(), data.clone());
                if let Some(r) = from_tail(meta, &data, &options.range, false)? {
                    return Ok(r);
                }
            }
        }
        let Some(rel) = self.cache.rel(location).filter(|_| plain) else {
            return self.inner.get_opts(location, options).await;
        };
        let transient = match self.cache.of(rel, false) {
            Use::None => return self.inner.get_opts(location, options).await,
            Use::Transient => true,
            Use::Kept => false,
        };
        let meta = self.meta(location, rel).await?;
        let object = ObjectMeta {
            location: location.clone(),
            last_modified: meta.last_modified,
            size: meta.size,
            e_tag: meta.e_tag.clone(),
            version: None,
        };
        let range = match &options.range {
            Some(r) => r.as_range(meta.size).map_err(os_err)?,
            None => 0..meta.size,
        };
        let bytes = if options.head {
            Bytes::new()
        } else {
            self.read(location, rel, range.clone(), &meta, transient)
                .await?
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(futures::stream::once(async { Ok(bytes) }).boxed()),
            meta: object,
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        let cache = self.cache.clone();
        let locations = locations.inspect(move |l| {
            if let Ok(l) = l {
                cache.small.lock().unwrap().remove(l.as_ref());
            }
        });
        self.inner.delete_stream(locations.boxed())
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

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A multipart upload that also writes the object's blocks into the cache.
#[derive(Debug)]
struct Tee {
    inner: Box<dyn MultipartUpload>,
    cache: Arc<BlockCache>,
    rel: String,
    transient: bool,
    block: Vec<u8>,
    written: u64,
    failed: bool,
}

impl Tee {
    fn absorb(&mut self, data: &PutPayload) -> Result<()> {
        for chunk in data.iter() {
            let mut rest: &[u8] = chunk;
            while !rest.is_empty() {
                let take = rest.len().min(BLOCK as usize - self.block.len());
                self.block.extend_from_slice(&rest[..take]);
                rest = &rest[take..];
                if self.block.len() == BLOCK as usize {
                    self.flush_block()?;
                }
            }
        }
        Ok(())
    }

    fn drop_blocks(&self) {
        for n in 0..=self.written / BLOCK {
            let _ = self.cache.disk.remove(&self.cache.block_path(&self.rel, n));
        }
    }

    fn flush_block(&mut self) -> Result<()> {
        let n = self.written / BLOCK;
        self.cache
            .write_block(&self.rel, n, &self.block, self.transient)?;
        self.written += self.block.len() as u64;
        self.block.clear();
        Ok(())
    }
}

#[async_trait::async_trait]
impl MultipartUpload for Tee {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        if !self.failed
            && let Err(e) = self.absorb(&data)
        {
            tracing::warn!("disk cache of {}: {e}", self.rel);
            self.failed = true;
            self.drop_blocks();
        }
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let r = self.inner.complete().await?;
        if self.failed {
            return Ok(r);
        }
        if !self.block.is_empty() {
            self.flush_block().map_err(os_err)?;
        }
        self.cache
            .write_meta(
                &self.rel,
                &Meta {
                    size: self.written,
                    e_tag: r.e_tag.clone(),
                    last_modified: chrono::Utc::now(),
                },
            )
            .map_err(os_err)?;
        self.cache.disk.evict().map_err(os_err)?;
        Ok(r)
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.drop_blocks();
        self.inner.abort().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;

    /// The store, counting the bytes its reads return.
    #[derive(Debug, Default)]
    struct Counting {
        inner: InMemory,
        read: AtomicU64,
    }

    impl std::fmt::Display for Counting {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Counting")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Counting {
        async fn put_opts(
            &self,
            l: &ObjectPath,
            p: PutPayload,
            o: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(
            &self,
            l: &ObjectPath,
            o: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(&self, l: &ObjectPath, o: GetOptions) -> object_store::Result<GetResult> {
            let head = o.head;
            let r = self.inner.get_opts(l, o).await?;
            if !head {
                self.read
                    .fetch_add(r.range.end - r.range.start, Ordering::Relaxed);
            }
            Ok(r)
        }
        fn delete_stream(
            &self,
            l: BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(l)
        }
        fn list(
            &self,
            p: Option<&ObjectPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(p)
        }
        async fn list_with_delimiter(
            &self,
            p: Option<&ObjectPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy_opts(
            &self,
            f: &ObjectPath,
            t: &ObjectPath,
            o: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(f, t, o).await
        }
    }

    fn setup(dir: &Path, limit: u64) -> (Arc<Counting>, Arc<BlockCache>, Cached) {
        let disk = Arc::new(DiskCache::new(dir.to_path_buf(), limit));
        let cache = Arc::new(BlockCache::new(disk, "root".into()));
        let inner = Arc::new(Counting::default());
        let store = Cached {
            inner: inner.clone(),
            cache: cache.clone(),
        };
        (inner, cache, store)
    }

    fn bytes(n: usize, seed: u8) -> Vec<u8> {
        (0..n)
            .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
            .collect()
    }

    #[tokio::test]
    async fn kept_files_are_written_and_read_through() {
        let dir = tempfile::tempdir().unwrap();
        let (inner, cache, store) = setup(dir.path(), u64::MAX);
        cache.datasets(["tables/t.lance".to_string()]);
        let written = ObjectPath::from("root/tables/t.lance/data/a.lance");
        let data = bytes(9 << 20, 1);
        store.put(&written, data.clone().into()).await.unwrap();
        cache.keep(["tables/t.lance/data/a.lance".to_string()]);
        let got = store.get_range(&written, 3..(5 << 20)).await.unwrap();
        assert_eq!(&got[..], &data[3..5 << 20]);
        assert_eq!(
            store.get(&written).await.unwrap().bytes().await.unwrap(),
            data
        );
        assert_eq!(inner.read.load(Ordering::Relaxed), 0, "written through");

        // Another machine's file: fetched once, block by block, then read from disk.
        let other = ObjectPath::from("root/tables/t.lance/data/b.lance");
        let data = bytes(5 << 20, 2);
        inner.put(&other, data.clone().into()).await.unwrap();
        cache.keep(["tables/t.lance/data/b.lance".to_string()]);
        assert_eq!(
            &store.get_range(&other, 10..20).await.unwrap()[..],
            &data[10..20]
        );
        assert_eq!(inner.read.load(Ordering::Relaxed), BLOCK);
        assert_eq!(
            store.get(&other).await.unwrap().bytes().await.unwrap(),
            data
        );
        let fetched = inner.read.load(Ordering::Relaxed);
        assert_eq!(fetched, 5 << 20);
        assert_eq!(
            &store.get_range(&other, 0..100).await.unwrap()[..],
            &data[..100]
        );
        assert_eq!(inner.read.load(Ordering::Relaxed), fetched);

        // A version manifest is written once: read once, then held.
        let manifest = ObjectPath::from("root/tables/t.lance/_versions/1.manifest");
        inner.put(&manifest, vec![7; 10].into()).await.unwrap();
        store.get(&manifest).await.unwrap().bytes().await.unwrap();
        store.get(&manifest).await.unwrap().bytes().await.unwrap();
        assert_eq!(inner.read.load(Ordering::Relaxed), fetched + 10);
    }

    #[tokio::test]
    async fn a_file_filled_in_is_read_from_disk_and_kept_like_one_written_here() {
        let dir = tempfile::tempdir().unwrap();
        let (inner, cache, store) = setup(dir.path(), u64::MAX);
        let file = ObjectPath::from("root/tables/t.lance/data/c.lance");
        let data = bytes(5 << 20, 3);
        inner.put(&file, data.clone().into()).await.unwrap();
        store.fill(&file).await.unwrap();
        assert_eq!(
            inner.read.load(Ordering::Relaxed),
            0,
            "not a cached dataset"
        );

        cache.datasets(["tables/t.lance".to_string()]);
        store.fill(&file).await.unwrap();
        let fetched = inner.read.load(Ordering::Relaxed);
        assert_eq!(fetched, 5 << 20);
        cache.keep(["tables/t.lance/data/c.lance".to_string()]);
        cache.disk.release().unwrap();
        assert_eq!(store.get(&file).await.unwrap().bytes().await.unwrap(), data);
        assert_eq!(
            inner.read.load(Ordering::Relaxed),
            fetched,
            "read from disk"
        );
        store.fill(&file).await.unwrap();
        assert_eq!(inner.read.load(Ordering::Relaxed), fetched, "held already");
    }

    #[test]
    fn an_excess_of_pinned_files_is_reported_as_it_appears_and_when_it_doubles() {
        let dir = tempfile::tempdir().unwrap();
        let disk = DiskCache::new(dir.path().to_path_buf(), 1 << 20);
        let blobs = dir.path().join("blobs");
        std::fs::create_dir_all(&blobs).unwrap();
        let pinned = |name: &str, len: usize| {
            let p = blobs.join(name);
            std::fs::write(&p, vec![0; len]).unwrap();
            disk.pin(&p);
            disk.added(&p, len as u64, false);
            assert!(p.exists(), "a pinned file is never evicted");
            disk.over.load(Ordering::Relaxed)
        };
        assert_eq!(pinned("a", 512 << 10), 0, "within the limit");
        assert_eq!(
            pinned("b", 1 << 20),
            512 << 10,
            "reported when it first appears"
        );
        assert_eq!(
            pinned("c", 256 << 10),
            512 << 10,
            "not again until it doubles"
        );
        assert_eq!(
            pinned("d", 1 << 20),
            1792 << 10,
            "reported once it more than doubled"
        );
    }

    #[tokio::test]
    async fn files_not_kept_go_on_release_and_the_cache_evicts_the_least_recently_used() {
        let dir = tempfile::tempdir().unwrap();
        let (inner, cache, store) = setup(dir.path(), 10 << 20);
        cache.datasets(["tables/t.lance".to_string()]);
        let path = |n: u32| ObjectPath::from(format!("root/tables/t.lance/data/{n}.lance"));
        let rel = |n: u32| format!("tables/t.lance/data/{n}.lance");
        let files_held = || -> u64 {
            std::fs::read_dir(dir.path().join("blocks"))
                .unwrap()
                .flatten()
                .filter(|e| !e.file_name().to_string_lossy().ends_with(".meta"))
                .map(|e| e.metadata().unwrap().len())
                .sum()
        };
        // Written, not kept: on disk until released.
        store.put(&path(0), bytes(1 << 20, 0).into()).await.unwrap();
        assert_eq!(files_held(), 1 << 20);
        cache.disk.release().unwrap();
        assert_eq!(files_held(), 0, "a file not kept leaves once released");

        for n in 1..=3 {
            cache.keep([rel(n)]);
            store
                .put(&path(n), bytes(4 << 20, n as u8).into())
                .await
                .unwrap();
            if n == 2 {
                // File 1 becomes the most recently used.
                store.get_range(&path(1), 0..10).await.unwrap();
            }
        }
        assert!(files_held() <= 10 << 20, "{} bytes held", files_held());
        let before = inner.read.load(Ordering::Relaxed);
        store.get_range(&path(1), 0..10).await.unwrap();
        store.get_range(&path(3), 0..10).await.unwrap();
        assert_eq!(inner.read.load(Ordering::Relaxed), before, "1 and 3 stayed");
        assert_eq!(
            &store.get_range(&path(2), 5..9).await.unwrap()[..],
            &bytes(4 << 20, 2)[5..9]
        );
        assert_eq!(
            inner.read.load(Ordering::Relaxed),
            before + BLOCK,
            "2 was evicted"
        );
    }
}
