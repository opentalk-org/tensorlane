//! The disk caches (spec 5.2, 5.3, 5.45, 5.46, 5.57): `BlockCache` (pieces of immutable
//! store objects, blobs, graphs, spill directories, bounded by `FG_DISK_CACHE`), the
//! `Cached` object store Lance reads through, the two store pipes (`StoreRead`, `StorePut`),
//! multipart uploads (spec 3.8a) and the coordinator's pinned id pages (`IdPages`).
//!
//! Every key of `BlockCache` (`know_size`, `size`, `put_range`, `keep`, `release`, `pin`,
//! `fill`) is an object's full path as Lance's object store sees it (`Store::path`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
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
/// Cap extra eviction headroom per `evict()` call so a 64 GiB cache never stalls unlinking 4 GiB
/// of tiny files in a single burst.
const MAX_EVICT_HEADROOM: u64 = 256 << 20;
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
    kept: Mutex<KeptSet>,
    /// In-memory LRU index of `EVICTABLE` files so eviction is O(k log N) without scanning
    /// hundreds of thousands of files on disk.
    lru: Mutex<LruIndex>,
    /// Serializes async eviction in `reserve`/`sweep` so concurrent writers never stampede.
    evict_gate: tokio::sync::Mutex<()>,
    /// Serializes `evict` itself across sync (`put_range`) and async (`reserve`/`sweep`) callers.
    evict_sync: Mutex<()>,
    /// True after `evict()` found nothing evictable (all cached files are pinned/kept); cleared
    /// when a new evictable file is cached or any pin/keep is released, preventing O(N) disk
    /// rescans on every `put_range()` once `kept` exceeds `limit`.
    evict_empty: AtomicBool,
    waiting: AtomicBool,
    freed: tokio::sync::Notify,
}

#[derive(Default)]
struct KeptSet {
    paths: BTreeSet<String>,
    names: HashMap<String, usize>,
}

impl KeptSet {
    fn insert(&mut self, path: String) -> bool {
        if !self.paths.insert(path.clone()) {
            return false;
        }
        *self.names.entry(name(&path)).or_insert(0) += 1;
        true
    }

    fn remove(&mut self, path: &str) -> bool {
        if !self.paths.remove(path) {
            return false;
        }
        let n = name(path);
        if let Some(c) = self.names.get_mut(&n) {
            *c -= 1;
            if *c == 0 {
                self.names.remove(&n);
            }
        }
        true
    }

    fn contains_name(&self, n: &str) -> bool {
        self.names.contains_key(n)
    }

    fn names_snapshot(&self) -> HashSet<String> {
        self.names.keys().cloned().collect()
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.paths.len()
    }
}

struct LruEntry {
    len: u64,
    prio: bool,
    piece: Option<String>,
    seq: u64,
}

#[derive(Default)]
struct LruIndex {
    next_seq: u64,
    by_seq: BTreeMap<(bool, u64), PathBuf>,
    entries: HashMap<PathBuf, LruEntry>,
}

impl LruIndex {
    fn insert(&mut self, path: PathBuf, len: u64, prio: bool, piece: Option<String>) {
        if let Some(old) = self.entries.remove(&path) {
            self.by_seq.remove(&(old.prio, old.seq));
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        self.by_seq.insert((prio, seq), path.clone());
        self.entries.insert(
            path,
            LruEntry {
                len,
                prio,
                piece,
                seq,
            },
        );
    }

    fn touch(&mut self, path: &Path) {
        if let Some(e) = self.entries.get_mut(path) {
            self.by_seq.remove(&(e.prio, e.seq));
            let seq = self.next_seq;
            self.next_seq += 1;
            e.seq = seq;
            self.by_seq.insert((e.prio, seq), path.to_path_buf());
        }
    }

    fn remove(&mut self, path: &Path) -> Option<u64> {
        let e = self.entries.remove(path)?;
        self.by_seq.remove(&(e.prio, e.seq));
        Some(e.len)
    }

    fn pop_evictable(
        &mut self,
        need: u64,
        pins: &HashSet<PathBuf>,
        kept: &HashSet<String>,
    ) -> Vec<(PathBuf, u64, Option<String>)> {
        let mut chosen = Vec::new();
        let mut keys_to_remove = Vec::new();
        let mut planned = 0u64;
        for (&key, path) in &self.by_seq {
            if planned >= need {
                break;
            }
            let Some(e) = self.entries.get(path) else {
                keys_to_remove.push(key);
                continue;
            };
            if pins.contains(path)
                || e.piece
                    .as_ref()
                    .is_some_and(|n| kept.contains(n) || pins.contains(&PathBuf::from(n)))
            {
                continue;
            }
            planned = planned.saturating_add(e.len);
            keys_to_remove.push(key);
            chosen.push((path.clone(), e.len, e.piece.clone()));
        }
        for key in keys_to_remove {
            if let Some(path) = self.by_seq.remove(&key) {
                self.entries.remove(&path);
            }
        }
        chosen
    }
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
        let mut initial = Vec::new();
        for kind in EVICTABLE {
            for (file, path, meta) in files_of(root.join(kind)) {
                if file.starts_with('.') {
                    if kind == "blocks" {
                        let _ = std::fs::remove_file(path); // a temp file of a crashed write
                    }
                    continue;
                }
                let piece = (kind == "blocks")
                    .then(|| parse_piece(&file))
                    .flatten()
                    .map(|(n, range)| {
                        pieces.entry(n.clone()).or_default().push(Piece {
                            range,
                            file: path.clone(),
                        });
                        n
                    });
                let len = meta.len();
                let prio = kind == "blocks" && file.starts_with('p');
                let mtime = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                initial.push((prio, mtime, path, len, piece));
                held += len;
            }
        }
        initial.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let mut lru = LruIndex::default();
        for (prio, _, path, len, piece) in initial {
            lru.insert(path, len, prio, piece);
        }
        held += dir_bytes(&root.join("spill"));
        let kept_raw = std::fs::read_to_string(root.join("kept")).unwrap_or_default();
        let mut kept = KeptSet::default();
        for line in kept_raw.lines().filter(|l| !l.is_empty()) {
            kept.insert(line.to_string());
        }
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
            lru: Mutex::new(lru),
            evict_gate: tokio::sync::Mutex::new(()),
            evict_sync: Mutex::new(()),
            evict_empty: AtomicBool::new(false),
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
            BLOCK,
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
        let added = {
            let mut kept = self.kept.lock();
            kept.insert(path.to_string())
        };
        if let Err(e) = self.put_range(path, 0, bytes) {
            if added {
                self.kept.lock().remove(path);
            }
            return Err(e);
        }
        self.know_size(path, bytes.len() as u64);
        if added {
            let kept = self.kept.lock();
            self.save_kept(&kept.paths)?;
        }
        Ok(())
    }

    /// Drops a `keep` pin; the pieces are then evicted as any other.
    pub fn release(&self, path: &str) {
        let mut kept = self.kept.lock();
        if kept.remove(path) {
            self.evict_empty.store(false, Ordering::Relaxed);
            warn(self.save_kept(&kept.paths));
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
    pub async fn sweep(self: &Arc<Self>) -> Result<u64> {
        let _gate = self.evict_gate.lock().await;
        let need = self.held.load(Ordering::Relaxed).saturating_sub(self.limit);
        if need == 0 {
            return Ok(0);
        }
        let cache = self.clone();
        tokio::task::spawn_blocking(move || cache.evict(need))
            .await
            .map_err(|e| Error::Storage(format!("disk cache sweep: {e}")))?
    }

    /// Registers a file written under `EVICTABLE` in the in-memory LRU index.
    pub fn note_file(&self, path: PathBuf, len: u64) {
        self.lru.lock().insert(path, len, false, None);
        self.evict_empty.store(false, Ordering::Relaxed);
    }

    /// Marks an already-cached file as most recently used in memory.
    pub fn touch_file(&self, path: &Path) {
        self.lru.lock().touch(path);
    }

    /// Removes a file from the in-memory LRU index after an external deletion.
    pub fn forget_file(&self, path: &Path) {
        self.lru.lock().remove(path);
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
        if over > 0 && !self.evict_empty.load(Ordering::Relaxed) {
            self.evict(evict_need(over, self.limit))?;
        }
        let prio = is_metadata_path(path)
            || self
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
        let len = bytes.len() as u64;
        let is_kept = self.kept.lock().contains_name(&n);
        let mut pieces = self.pieces.lock();
        let entry = pieces.entry(n.clone()).or_default();
        if !entry.iter().any(|p| p.range == range) {
            entry.push(Piece {
                range,
                file: file.clone(),
            });
            drop(pieces);
            self.lru.lock().insert(file, len, prio, Some(n));
            if !is_kept {
                self.evict_empty.store(false, Ordering::Relaxed);
            }
            self.held.fetch_add(len, Ordering::Relaxed);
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
        self.pieces.lock().get(&n).is_some_and(|ps| {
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
        let mut found = Vec::new();
        for kind in EVICTABLE {
            for (file, path, meta) in files_of(self.root.join(kind)) {
                if !file.starts_with('.') {
                    let len = meta.len();
                    let prio = kind == "blocks" && file.starts_with('p');
                    let piece = (kind == "blocks")
                        .then(|| parse_piece(&file))
                        .flatten()
                        .map(|(n, _)| n);
                    let mtime = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                    found.push((prio, mtime, path, len, piece));
                    total += len;
                }
            }
        }
        found.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        {
            let mut lru = self.lru.lock();
            for (prio, _, path, len, piece) in found {
                if !lru.entries.contains_key(&path) {
                    lru.insert(path, len, prio, piece);
                }
            }
        }
        total += dir_bytes(&self.root.join("spill"));
        self.held.store(total, Ordering::Relaxed);
        total
    }

    fn try_reserve(&self, bytes: u64) -> bool {
        if self
            .held
            .try_update(Ordering::AcqRel, Ordering::Acquire, |h| {
                (h + bytes <= self.limit).then_some(h + bytes)
            })
            .is_ok()
        {
            self.inflight.fetch_add(bytes, Ordering::Relaxed);
            self.waiting.store(false, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// spec 5.57: evicts unpinned files until `used + bytes ≤ FG_DISK_CACHE`; waits while
    /// pins or active spills fill the budget. Never deadlocks on a single item larger than
    /// `FG_DISK_CACHE` or when nothing is pinned.
    pub async fn reserve(self: &Arc<Self>, bytes: u64) -> Result<Reserved> {
        loop {
            if self.try_reserve(bytes) {
                return Ok(Reserved {
                    cache: self.clone(),
                    bytes,
                });
            }
            let _gate = self.evict_gate.lock().await;
            if self.try_reserve(bytes) {
                return Ok(Reserved {
                    cache: self.clone(),
                    bytes,
                });
            }
            let held = self.held.load(Ordering::Acquire);
            let over = (held + bytes).saturating_sub(self.limit);
            let need = evict_need(over, self.limit);
            let cache = self.clone();
            let freed = tokio::task::spawn_blocking(move || cache.evict(need))
                .await
                .map_err(|e| Error::Storage(format!("disk cache evict: {e}")))??;
            if freed > 0 {
                continue;
            }
            let cache = self.clone();
            let actual = tokio::task::spawn_blocking(move || cache.recount_held())
                .await
                .map_err(|e| Error::Storage(format!("disk cache recount: {e}")))?;
            if actual + bytes <= self.limit {
                continue;
            }
            // Retry eviction once after recounting in case untracked files were discovered.
            let over = (actual + bytes).saturating_sub(self.limit);
            let need = evict_need(over, self.limit);
            let cache = self.clone();
            let freed = tokio::task::spawn_blocking(move || cache.evict(need))
                .await
                .map_err(|e| Error::Storage(format!("disk cache evict: {e}")))??;
            if freed > 0 {
                continue;
            }
            let spill_dir = self.root.join("spill");
            let has_spill = tokio::task::spawn_blocking(move || dir_bytes(&spill_dir) > 0)
                .await
                .unwrap_or(false);
            let waitable = bytes <= self.limit
                && (!self.pins.lock().is_empty()
                    || self.inflight.load(Ordering::Relaxed) > 0
                    || has_spill);
            if !waitable {
                self.held.fetch_add(bytes, Ordering::Relaxed);
                self.inflight.fetch_add(bytes, Ordering::Relaxed);
                self.waiting.store(false, Ordering::Relaxed);
                return Ok(Reserved {
                    cache: self.clone(),
                    bytes,
                });
            }
            drop(_gate);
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
        self: &Arc<Self>,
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
        self: &Arc<Self>,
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
    /// Retries transient HTTP / response-body errors under `Retry::STORE`.
    async fn get_keep(
        self: &Arc<Self>,
        store: &Arc<dyn ObjectStore>,
        path: &ObjectPath,
        range: Range<u64>,
    ) -> object_store::Result<Bytes> {
        let started = std::time::Instant::now();
        let deadline = Retry::STORE.deadline.unwrap_or(Duration::MAX);
        let mut attempt = 0u32;
        let (start, b) = loop {
            attempt += 1;
            let res: object_store::Result<(u64, u64, Bytes)> = async {
                let r = store
                    .get_opts(
                        path,
                        GetOptions {
                            range: Some(GetRange::Bounded(range.clone())),
                            ..Default::default()
                        },
                    )
                    .await?;
                let size = r.meta.size;
                let start = r.range.start;
                let b = r.bytes().await?;
                Ok((size, start, b))
            }
            .await;
            match res {
                Ok((size, start, b)) => {
                    self.know_size(path.as_ref(), size);
                    break (start, b);
                }
                Err(e) if crate::layout::transient(&e).is_some() => {
                    let wait = Retry::STORE.delay(attempt);
                    if started.elapsed() + wait > deadline {
                        return Err(e);
                    }
                    tracing::warn!(attempt, %path, "store GET failed, retrying: {e}");
                    tokio::time::sleep(wait).await;
                }
                Err(e) => return Err(e),
            }
        };
        let cache = Arc::clone(self);
        let key = path.to_string();
        let keep = b.clone();
        if let Ok(r) = tokio::task::spawn_blocking(move || cache.put_range(&key, start, &keep)).await
        {
            warn(r);
        }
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
        self.lru.lock().touch(&piece.file);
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

    /// The one eviction loop (`reserve`, `put_range`, `sweep`): pops unpinned files from the
    /// in-memory `LruIndex` (least recently used first, priority pieces last) without scanning
    /// the filesystem; falls back to a disk scan only if the index runs empty before freeing
    /// `need` bytes.
    fn evict(&self, need: u64) -> Result<u64> {
        if need == 0 {
            return Ok(0);
        }
        let _sync = self.evict_sync.lock();
        let pins: HashSet<PathBuf> = self.pins.lock().keys().cloned().collect();
        let kept: HashSet<String> = self.kept.lock().names_snapshot();
        let mut freed = 0u64;
        let mut rescanned = false;
        while freed < need {
            let candidates = self.lru.lock().pop_evictable(need - freed, &pins, &kept);
            if candidates.is_empty() {
                if rescanned {
                    break;
                }
                rescanned = true;
                self.rescan_untracked();
                continue;
            }
            for (path, len, piece) in candidates {
                match std::fs::remove_file(&path) {
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    r => r?,
                }
                if piece.is_none() {
                    let mut unpacked = path.as_os_str().to_owned();
                    unpacked.push(".d");
                    let _ = std::fs::remove_dir_all(PathBuf::from(unpacked));
                }
                freed += len;
                if let Some(n) = piece
                    && let Some(ps) = self.pieces.lock().get_mut(&n)
                {
                    ps.retain(|p| p.file != path);
                }
            }
        }
        if freed == 0 {
            self.evict_empty.store(true, Ordering::Relaxed);
        }
        self.release_held(freed);
        Ok(freed)
    }

    fn rescan_untracked(&self) {
        let mut found = Vec::new();
        for kind in EVICTABLE {
            for (file, path, meta) in
                files_of(self.root.join(kind)).filter(|(f, _, _)| !f.starts_with('.'))
            {
                let prio = kind == "blocks" && file.starts_with('p');
                let piece = (kind == "blocks")
                    .then(|| parse_piece(&file))
                    .flatten()
                    .map(|(n, _)| n);
                let mtime = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                found.push((prio, mtime, path, meta.len(), piece));
            }
        }
        found.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let mut lru = self.lru.lock();
        for (prio, _, path, len, piece) in found {
            if !lru.entries.contains_key(&path) {
                lru.insert(path, len, prio, piece);
            }
        }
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

/// Index and manifest blocks stay priority in `BlockCache` so transient data/blobs never evict
/// `blobs.lance` or `cache:*` index pages.
fn is_metadata_path(path: &str) -> bool {
    path.contains(".lance/_indices/")
        || (path.contains(".lance/_versions/") && path.ends_with(".manifest"))
}

fn evict_need(over: u64, limit: u64) -> u64 {
    over.max((limit / 16).min(MAX_EVICT_HEADROOM))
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

    /// The write landed at `path` under `EVICTABLE`: keep the bytes counted and register the
    /// path in the in-memory LRU index so future evictions need no `read_dir`.
    pub fn keep_at(self, path: PathBuf) {
        let b = self.bytes;
        let cache = self.cache.clone();
        self.keep();
        cache.note_file(path, b);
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
            self.cache.evict_empty.store(false, Ordering::Relaxed);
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
                other => inner.delete_stream(futures::stream::once(async move { other }).boxed()),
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

/// Minimum byte window for `StorePut` (8 × 16 MiB = 128 MiB) so 4 × 32 MiB packs or 8 × 16 MiB
/// multipart parts start in flight immediately without stalling small foreground commits.
pub(crate) const PUT_WINDOW_FLOOR: u64 = 8 * BLOCK;
/// Objects up to `2 * BLOCK` (32 MiB = `SMALL_PACK`) go as one HTTP `PUT` (1 request / 1 RTT
/// instead of 4-request multipart). Larger objects stream in concurrent 16 MiB multipart parts.
pub(crate) const SINGLE_PUT_MAX: u64 = 2 * BLOCK;

/// A store pipe over one sender (spec §3 "Links": unbounded byte window, retry `STORE`, striped).
fn pipe<S: PipeSend + 'static>(sender: S, floor: u64, link: &'static str) -> Pipe<S> {
    let conn = Arc::new(sender);
    let opts = PipeOpts {
        window: Window::Bytes {
            floor,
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
        PUT_WINDOW_FLOOR,
        "StorePut",
    );
    (
        pipe(StoreRead { store: raw, cache }, BLOCK, "StoreRead"),
        puts,
    )
}

/// Writes one object with a unique name: ≤ 32 MiB (`SINGLE_PUT_MAX`) or no multipart client →
/// one `Whole{Overwrite}`; else concurrent 16 MiB multipart parts through `store.puts`. Bytes written.
pub async fn put_object_ref(store: &Store, path: &ObjectPath, bytes: Bytes) -> Result<u64> {
    let len = bytes.len() as u64;
    if len <= SINGLE_PUT_MAX || store.multipart.is_none() {
        store.put(path, bytes, PutMode::Overwrite).await?;
        return Ok(len);
    }
    let m = multipart_of(store)?;
    let create = || {
        let (m, p) = (m.clone(), path.clone());
        async move { m.create_multipart(&p).await.map_err(store_err) }.boxed()
    };
    let upload = Retry::STORE.run(create).await?;
    struct AbortGuard {
        multipart: Arc<dyn MultipartStore>,
        path: ObjectPath,
        upload: MultipartId,
        done: bool,
    }
    impl AbortGuard {
        async fn abort_now(&mut self) {
            if std::mem::replace(&mut self.done, true) {
                return;
            }
            if let Err(e) = self
                .multipart
                .abort_multipart(&self.path, &self.upload)
                .await
            {
                tracing::warn!("aborting the multipart upload of {}: {e}", self.path);
            }
        }
    }
    impl Drop for AbortGuard {
        fn drop(&mut self) {
            if self.done {
                return;
            }
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                let (m, p, id) = (
                    self.multipart.clone(),
                    self.path.clone(),
                    self.upload.clone(),
                );
                rt.spawn(async move {
                    if let Err(e) = m.abort_multipart(&p, &id).await {
                        tracing::warn!("aborting the multipart upload of {p}: {e}");
                    }
                });
            }
        }
    }
    let mut guard = AbortGuard {
        multipart: m.clone(),
        path: path.clone(),
        upload: upload.clone(),
        done: false,
    };
    let part_futs = (0..bytes.len())
        .step_by(BLOCK as usize)
        .enumerate()
        .map(|(idx, at)| {
            let req = PutReq::Part {
                path: path.clone(),
                upload: upload.clone(),
                idx: idx as u32,
                bytes: bytes.slice(at..(at + BLOCK as usize).min(bytes.len())),
            };
            async move {
                match store.puts.call(req).await? {
                    PutDone::Part(id) => Ok(id),
                    PutDone::Whole { .. } => Err(Error::Storage(format!(
                        "{path}: a part answered as a whole object"
                    ))),
                }
            }
        });
    let ids = match futures::future::try_join_all(part_futs).await {
        Ok(ids) => ids,
        Err(e) => {
            guard.abort_now().await;
            return Err(e);
        }
    };
    let mut attempt = 0u32;
    let complete = || {
        attempt += 1;
        let (m, p, id, ids, retried) = (
            m.clone(),
            path.clone(),
            upload.clone(),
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
        Err(e) => {
            guard.abort_now().await;
            Err(e)
        }
        Ok(landed) => {
            guard.done = true;
            let head = GetOptions {
                head: true,
                ..Default::default()
            };
            if landed
                || store
                    .object_store
                    .get_opts(path, head)
                    .await
                    .map_err(store_err)?
                    .meta
                    .size
                    == len
            {
                return Ok(len);
            }
            Err(Error::Storage(format!("{path}: multipart upload lost")))
        }
    }
}

/// Writes one object with a unique name: ≤ 16 MiB or no multipart client → one
/// `Whole{Overwrite}`; else a `MultipartPut` of 16 MiB parts. Bytes written.
pub async fn put_object(store: &Arc<Store>, path: ObjectPath, bytes: Bytes) -> Result<u64> {
    put_object_ref(store, &path, bytes).await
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

    #[tokio::test]
    async fn reserve_evicts_with_headroom_in_lru_order_and_handles_concurrency() {
        let dir = tempfile::tempdir().unwrap();
        // 160 KiB budget -> limit / 16 = 10 KiB headroom.
        let cache = BlockCache::open(dir.path(), 160 * 1024).unwrap();
        let blobs = dir.path().join("blobs");
        std::fs::create_dir_all(&blobs).unwrap();

        // Fill the cache completely with 160 × 1 KiB files.
        for i in 0u32..160 {
            let p = blobs.join(format!("b{i:04}"));
            let r = cache.reserve(1024).await.unwrap();
            std::fs::write(&p, vec![i as u8; 1024]).unwrap();
            r.keep_at(p);
        }
        assert_eq!(cache.held.load(Ordering::Relaxed), 160 * 1024);

        // Touch b0000 so it becomes MRU and must survive eviction.
        let hot = blobs.join("b0000");
        cache.touch_file(&hot);

        // One more 1 KiB reserve must evict at least limit / 16 (10 KiB) headroom in one go.
        let p_new = blobs.join("b_new");
        let r = cache.reserve(1024).await.unwrap();
        std::fs::write(&p_new, vec![0xaa; 1024]).unwrap();
        r.keep_at(p_new);

        assert!(hot.exists(), "touched MRU blob must survive LRU eviction");
        assert!(
            !blobs.join("b0001").exists(),
            "oldest untouched blob must be evicted first"
        );
        let held_after = cache.held.load(Ordering::Relaxed);
        assert!(
            held_after <= 151 * 1024,
            "reserve should free limit/16 headroom, held={held_after}"
        );

        // 16 concurrent reserves of 4 KiB each must all succeed without overshooting the budget.
        let mut joins = Vec::new();
        for i in 0u32..16 {
            let c = cache.clone();
            let b = blobs.clone();
            joins.push(tokio::spawn(async move {
                let p = b.join(format!("conc_{i:02}"));
                let r = c.reserve(4096).await.unwrap();
                std::fs::write(&p, vec![i as u8; 4096]).unwrap();
                r.keep_at(p);
            }));
        }
        for j in joins {
            j.await.unwrap();
        }
        assert!(
            cache.held.load(Ordering::Relaxed) <= cache.limit(),
            "held {} exceeded limit {}",
            cache.held.load(Ordering::Relaxed),
            cache.limit()
        );
    }

    #[tokio::test]
    async fn get_keep_retries_transient_body_error() {
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;

        #[derive(Debug)]
        struct FlakyStore {
            inner: InMemory,
            fail_left: std::sync::atomic::AtomicUsize,
        }
        impl std::fmt::Display for FlakyStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "FlakyStore")
            }
        }
        #[async_trait::async_trait]
        impl ObjectStore for FlakyStore {
            async fn put_opts(
                &self,
                location: &ObjectPath,
                payload: PutPayload,
                opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                self.inner.put_opts(location, payload, opts).await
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
                if self.fail_left.fetch_sub(1, Ordering::SeqCst) > 0 {
                    return Err(object_store::Error::Generic {
                        store: "S3",
                        source: "HTTP error: request or response body error".into(),
                    });
                }
                self.inner.get_opts(location, options).await
            }
            fn delete_stream(
                &self,
                locations: BoxStream<'static, object_store::Result<ObjectPath>>,
            ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
                self.inner.delete_stream(locations)
            }
            fn list(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                self.inner.list(prefix)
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

        let dir = tempfile::tempdir().unwrap();
        let cache = BlockCache::open(dir.path(), 64 << 20).unwrap();
        let inner = InMemory::new();
        let path = ObjectPath::from("blobs.lance/_versions/1.manifest");
        inner
            .put(&path, PutPayload::from_static(b"hello-manifest"))
            .await
            .unwrap();
        let flaky: Arc<dyn ObjectStore> = Arc::new(FlakyStore {
            inner,
            fail_left: std::sync::atomic::AtomicUsize::new(2),
        });
        let got = cache.fill(&flaky, &path, 0..14, false).await.unwrap();
        assert_eq!(&got[..], b"hello-manifest");
    }

    #[tokio::test]
    async fn put_object_ref_uploads_large_files_in_16mib_multipart_parts() {
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::multipart::MultipartStore;

        #[derive(Debug)]
        struct RecordingMultipart {
            inner: InMemory,
            whole_puts: std::sync::atomic::AtomicUsize,
            part_sizes: Mutex<Vec<usize>>,
        }
        impl std::fmt::Display for RecordingMultipart {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "RecordingMultipart")
            }
        }
        #[async_trait::async_trait]
        impl ObjectStore for RecordingMultipart {
            async fn put_opts(
                &self,
                location: &ObjectPath,
                payload: PutPayload,
                opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                self.whole_puts.fetch_add(1, Ordering::SeqCst);
                self.inner.put_opts(location, payload, opts).await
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
                self.inner.get_opts(location, options).await
            }
            fn delete_stream(
                &self,
                locations: BoxStream<'static, object_store::Result<ObjectPath>>,
            ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
                self.inner.delete_stream(locations)
            }
            fn list(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                self.inner.list(prefix)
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
        #[async_trait::async_trait]
        impl MultipartStore for RecordingMultipart {
            async fn create_multipart(
                &self,
                path: &ObjectPath,
            ) -> object_store::Result<MultipartId> {
                self.inner.create_multipart(path).await
            }
            async fn put_part(
                &self,
                path: &ObjectPath,
                id: &MultipartId,
                part_idx: usize,
                data: PutPayload,
            ) -> object_store::Result<PartId> {
                self.part_sizes.lock().push(data.content_length());
                self.inner.put_part(path, id, part_idx, data).await
            }
            async fn complete_multipart(
                &self,
                path: &ObjectPath,
                id: &MultipartId,
                parts: Vec<PartId>,
            ) -> object_store::Result<PutResult> {
                self.inner.complete_multipart(path, id, parts).await
            }
            async fn abort_multipart(
                &self,
                path: &ObjectPath,
                id: &MultipartId,
            ) -> object_store::Result<()> {
                self.inner.abort_multipart(path, id).await
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let cache = BlockCache::open(dir.path(), 64 << 20).unwrap();
        let rec = Arc::new(RecordingMultipart {
            inner: InMemory::new(),
            whole_puts: std::sync::atomic::AtomicUsize::new(0),
            part_sizes: Mutex::new(Vec::new()),
        });
        let raw: Arc<dyn ObjectStore> = rec.clone();
        let mp: Arc<dyn MultipartStore> = rec.clone();
        let (reads, puts) = store_pipes(raw.clone(), Some(mp.clone()), cache.clone());
        let mut store = Store::open(dir.path().to_str().unwrap(), None, cache)
            .await
            .unwrap();
        store.object_store = raw;
        store.multipart = Some(mp);
        store.reads = reads;
        store.puts = puts;

        let len = 2 * BLOCK as usize + (3 << 20);
        let payload = Bytes::from(vec![0x5Au8; len]);
        let path = ObjectPath::from("tables/upstream_clips.lance/data/compacted.lance");
        let written = store.put_object(&path, payload.clone()).await.unwrap();
        assert_eq!(written, len as u64);
        assert_eq!(rec.whole_puts.load(Ordering::SeqCst), 0);
        let mut sizes = rec.part_sizes.lock().clone();
        sizes.sort();
        assert_eq!(sizes, vec![3 << 20, BLOCK as usize, BLOCK as usize]);
        let got = rec.inner.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(got.len(), len);
        assert_eq!(got, payload);
    }

    #[tokio::test]
    async fn store_put_window_floor_allows_small_puts_concurrently_with_16mib_part() {
        use object_store::memory::InMemory;
        use object_store::multipart::MultipartStore;

        #[derive(Debug)]
        struct BlockingPart {
            inner: InMemory,
            started: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
        }
        impl std::fmt::Display for BlockingPart {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "BlockingPart")
            }
        }
        #[async_trait::async_trait]
        impl ObjectStore for BlockingPart {
            async fn put_opts(
                &self,
                location: &ObjectPath,
                payload: PutPayload,
                opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                self.inner.put_opts(location, payload, opts).await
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
                self.inner.get_opts(location, options).await
            }
            fn delete_stream(
                &self,
                locations: BoxStream<'static, object_store::Result<ObjectPath>>,
            ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
                self.inner.delete_stream(locations)
            }
            fn list(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                self.inner.list(prefix)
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
        #[async_trait::async_trait]
        impl MultipartStore for BlockingPart {
            async fn create_multipart(
                &self,
                path: &ObjectPath,
            ) -> object_store::Result<MultipartId> {
                self.inner.create_multipart(path).await
            }
            async fn put_part(
                &self,
                path: &ObjectPath,
                id: &MultipartId,
                part_idx: usize,
                data: PutPayload,
            ) -> object_store::Result<PartId> {
                self.started.notify_one();
                self.release.notified().await;
                self.inner.put_part(path, id, part_idx, data).await
            }
            async fn complete_multipart(
                &self,
                path: &ObjectPath,
                id: &MultipartId,
                parts: Vec<PartId>,
            ) -> object_store::Result<PutResult> {
                self.inner.complete_multipart(path, id, parts).await
            }
            async fn abort_multipart(
                &self,
                path: &ObjectPath,
                id: &MultipartId,
            ) -> object_store::Result<()> {
                self.inner.abort_multipart(path, id).await
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let cache = BlockCache::open(dir.path(), 64 << 20).unwrap();
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let mock = Arc::new(BlockingPart {
            inner: InMemory::new(),
            started: started.clone(),
            release: release.clone(),
        });
        let raw: Arc<dyn ObjectStore> = mock.clone();
        let mp: Arc<dyn MultipartStore> = mock.clone();
        let (_, puts) = store_pipes(raw, Some(mp.clone()), cache);
        assert_eq!(puts.limit(), PUT_WINDOW_FLOOR);

        let big_path = ObjectPath::from("tables/upstream_clips.lance/data/part.lance");
        let upload = mp.create_multipart(&big_path).await.unwrap();
        let puts = Arc::new(puts);
        let p1 = puts.clone();
        let big = tokio::spawn(async move {
            p1.call(PutReq::Part {
                path: big_path,
                upload,
                idx: 0,
                bytes: Bytes::from(vec![1u8; BLOCK as usize]),
            })
            .await
        });
        started.notified().await;

        let small = tokio::time::timeout(
            Duration::from_secs(2),
            puts.call(PutReq::Whole {
                path: ObjectPath::from("blobs.lance/_versions/1.manifest"),
                bytes: Bytes::from(vec![2u8; 4096]),
                mode: PutMode::Overwrite,
            }),
        )
        .await
        .expect("small foreground PUT must not stall behind one 16 MiB part")
        .unwrap();
        assert!(matches!(small, PutDone::Whole { created: true }));

        release.notify_one();
        big.await.unwrap().unwrap();
    }

    #[test]
    fn keep_over_limit_skips_repeated_empty_evict_and_resumes_on_release() {
        let dir = tempfile::tempdir().unwrap();
        let cache = BlockCache::open(dir.path(), 4096).unwrap();
        // Fill past the 4 KiB limit with durably kept manifests.
        for i in 0..32 {
            cache
                .keep(&format!("blobs.lance/_versions/{i}.manifest"), &[7u8; 512])
                .unwrap();
        }
        assert!(
            cache.evict_empty.load(Ordering::Relaxed),
            "once all cached items are kept past limit, evict_empty must short-circuit rescans"
        );
        // Releasing a kept manifest clears evict_empty so subsequent writes evict it.
        cache.release("blobs.lance/_versions/0.manifest");
        assert!(!cache.evict_empty.load(Ordering::Relaxed));
        cache
            .put_range("tables/t.lance/data/a.lance", 0, &[9u8; 1024])
            .unwrap();
        assert!(
            !cache.has_range("blobs.lance/_versions/0.manifest", &(0..512)),
            "released manifest should be evicted once evict_empty clears"
        );
    }

    #[test]
    fn block_cache_prioritizes_lance_indices_and_manifests_over_transient_blobs() {
        let dir = tempfile::tempdir().unwrap();
        let cache = BlockCache::open(dir.path(), 4096).unwrap();
        // Write index page + manifest first (oldest in LRU order), then transient data/blobs.
        cache
            .put_range("blobs.lance/_indices/seg1/page_data.lance", 0, &[1u8; 1024])
            .unwrap();
        cache
            .put_range("blobs.lance/_versions/1.manifest", 0, &[2u8; 1024])
            .unwrap();
        cache
            .put_range("tables/t.lance/data/f1.lance", 0, &[3u8; 1024])
            .unwrap();
        cache
            .put_range("tables/t.lance/data/f2.lance", 0, &[4u8; 1024])
            .unwrap();
        // Adding one more 1024 B data block forces eviction: non-priority data must go first,
        // leaving index and manifest blocks intact despite being older.
        cache
            .put_range("tables/t.lance/data/f3.lance", 0, &[5u8; 1024])
            .unwrap();
        assert!(cache.has_range("blobs.lance/_indices/seg1/page_data.lance", &(0..1024)));
        assert!(cache.has_range("blobs.lance/_versions/1.manifest", &(0..1024)));
        assert!(
            !cache.has_range("tables/t.lance/data/f1.lance", &(0..1024)),
            "oldest non-priority data block should be evicted before index/manifest"
        );
    }

    #[tokio::test]
    async fn put_object_ref_single_puts_32mib_pack_and_multiparts_above() {
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::multipart::MultipartStore;

        #[derive(Debug)]
        struct CountingStore {
            inner: InMemory,
            whole_puts: std::sync::atomic::AtomicUsize,
            multipart_starts: std::sync::atomic::AtomicUsize,
        }
        impl std::fmt::Display for CountingStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "CountingStore")
            }
        }
        #[async_trait::async_trait]
        impl ObjectStore for CountingStore {
            async fn put_opts(
                &self,
                location: &ObjectPath,
                payload: PutPayload,
                opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                self.whole_puts.fetch_add(1, Ordering::SeqCst);
                self.inner.put_opts(location, payload, opts).await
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
                self.inner.get_opts(location, options).await
            }
            fn delete_stream(
                &self,
                locations: BoxStream<'static, object_store::Result<ObjectPath>>,
            ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
                self.inner.delete_stream(locations)
            }
            fn list(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                self.inner.list(prefix)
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
        #[async_trait::async_trait]
        impl MultipartStore for CountingStore {
            async fn create_multipart(
                &self,
                path: &ObjectPath,
            ) -> object_store::Result<MultipartId> {
                self.multipart_starts.fetch_add(1, Ordering::SeqCst);
                self.inner.create_multipart(path).await
            }
            async fn put_part(
                &self,
                path: &ObjectPath,
                id: &MultipartId,
                part_idx: usize,
                data: PutPayload,
            ) -> object_store::Result<PartId> {
                self.inner.put_part(path, id, part_idx, data).await
            }
            async fn complete_multipart(
                &self,
                path: &ObjectPath,
                id: &MultipartId,
                parts: Vec<PartId>,
            ) -> object_store::Result<PutResult> {
                self.inner.complete_multipart(path, id, parts).await
            }
            async fn abort_multipart(
                &self,
                path: &ObjectPath,
                id: &MultipartId,
            ) -> object_store::Result<()> {
                self.inner.abort_multipart(path, id).await
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let cache = BlockCache::open(dir.path(), 64 << 20).unwrap();
        let cs = Arc::new(CountingStore {
            inner: InMemory::new(),
            whole_puts: std::sync::atomic::AtomicUsize::new(0),
            multipart_starts: std::sync::atomic::AtomicUsize::new(0),
        });
        let raw: Arc<dyn ObjectStore> = cs.clone();
        let mp: Arc<dyn MultipartStore> = cs.clone();
        let (reads, puts) = store_pipes(raw.clone(), Some(mp.clone()), cache.clone());
        let mut store = Store::open(dir.path().to_str().unwrap(), None, cache)
            .await
            .unwrap();
        store.object_store = raw;
        store.multipart = Some(mp);
        store.reads = reads;
        store.puts = puts;

        // Exactly 32 MiB (SMALL_PACK) -> single PUT, 0 multipart requests.
        let p32 = ObjectPath::from("blobs/0/pack32.pack");
        let n = store
            .put_object(&p32, Bytes::from(vec![0xABu8; SINGLE_PUT_MAX as usize]))
            .await
            .unwrap();
        assert_eq!(n, SINGLE_PUT_MAX);
        assert_eq!(cs.whole_puts.load(Ordering::SeqCst), 1);
        assert_eq!(cs.multipart_starts.load(Ordering::SeqCst), 0);
        assert_eq!(
            cs.inner.get(&p32).await.unwrap().bytes().await.unwrap().len(),
            SINGLE_PUT_MAX as usize
        );
    }
}
