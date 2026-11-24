use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, AsArray, FixedSizeBinaryArray, Int64Array, LargeBinaryArray, RecordBatch,
    RecordBatchIterator,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use fg_core::{BLOB_CHUNK, Error, Result};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use lance::Dataset;
use lance::dataset::cleanup::CleanupPolicyBuilder;
use lance::dataset::optimize::{
    CompactionOptions, CompactionPlan, CompactionPlanner, TaskData, compact_files_with_planner,
};
use lance::dataset::{WriteMode, WriteParams};
use lance::index::DatasetIndexExt;
use lance::table::format::Fragment;
use lance_index::IndexType;
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::ScalarIndexParams;
use object_store::ObjectStoreExt as _;

use crate::LanceSession;
use crate::credentials::Credentials;
use crate::disk::{DiskCache, temp_name, touch};

/// Bytes of blobs a process keeps waiting for their commit (design §7: "blobs waiting for
/// upload are bounded, so a slow object store blocks the producer"): past it, a put writes
/// the waiting blobs out before it returns.
pub const UPLOAD_BYTES: usize = 256 << 20;

const HASH: &str = "hash";
const BYTES: &str = "bytes";
const WRITTEN: &str = "written";
const HASH_INDEX: &str = "hash_idx";
/// Hashes per `IN (...)` lookup.
const LOOKUP: usize = 1000;
/// Bytes of small blobs per write batch.
const BATCH_BYTES: usize = 8 << 20;
/// Unindexed rows that make a commit merge them into the hash index.
const UNINDEXED_ROWS: u64 = 10_000;
/// Unindexed packs that make a commit index them as a delta.
const UNINDEXED_PACKS: u64 = 32;
/// Blob fetches from peers in flight per batch's fetch.
pub const BLOB_READS: usize = 64;
/// Bytes of the ranged reads of `fetch_many` in flight per process, at most: a read counts
/// as `READ_MIN` at least (so 256 small reads), and a larger one as its size, up to
/// `BLOB_CHUNK`.
const READ_BYTES: u64 = 64 << 20;
const READ_MIN: u64 = 256 << 10;

/// Content-addressed blobs packed into one Lance dataset, `store/blobs.lance` (design §8):
/// `hash` (BLAKE3, indexed), `bytes` (Lance blob encoding: a read takes a byte range of the
/// pack's `.blob` file) and `written`. Each `settle` writes the blobs waiting for it as one
/// fragment, so a commit of a node is one pack, and a hash already stored is never written
/// again.
///
/// Every blob passes through this process's disk cache: a worker on the same machine gets
/// the cache file's path, and peers fetch from it (design §6). `put_file` and `put_bytes`
/// return once the blob is in the store; `put_file_later` returns once it is cached, and its
/// committer calls `settle` before the commit that names it.
#[derive(Clone)]
pub struct BlobStore {
    uri: String,
    credentials: Option<Arc<Credentials>>,
    cache: PathBuf,
    /// Blobs cached and waiting for `settle`: hash → cache file.
    pending: Arc<tokio::sync::Mutex<Pending>>,
    /// One writer at a time per process.
    writing: Arc<tokio::sync::Mutex<()>>,
    /// The dataset as last opened; reopened when a lookup misses (another process wrote).
    dataset: Arc<tokio::sync::Mutex<Option<Arc<Dataset>>>>,
    disk: Arc<DiskCache>,
    lance: Arc<LanceSession>,
    /// Blobs named by `disk_cache=True` tables and call values: kept when cached (until `release`).
    keep: Arc<std::sync::Mutex<HashSet<String>>>,
    /// KB of the ranged reads of `fetch_many` in flight (`READ_BYTES`).
    reads: Arc<tokio::sync::Semaphore>,
    /// The hash index update of the last pack, which runs after its commit.
    indexing: Arc<std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>>,
    /// Blobs `exists` found: asked again (each run names its code bundle) with no lookup.
    /// Cleared when this process removes blobs.
    known: Arc<std::sync::Mutex<HashSet<String>>>,
}

#[derive(Default)]
struct Pending {
    blobs: Vec<(String, PathBuf)>,
    hashes: HashSet<String>,
    bytes: usize,
}

impl BlobStore {
    pub(crate) fn new(
        uri: String,
        disk: Arc<DiskCache>,
        credentials: Option<Arc<Credentials>>,
        lance: Arc<LanceSession>,
    ) -> Self {
        BlobStore {
            uri,
            credentials,
            cache: disk.dir("blobs"),
            pending: Default::default(),
            writing: Default::default(),
            dataset: Default::default(),
            disk,
            lance,
            keep: Default::default(),
            reads: Arc::new(tokio::sync::Semaphore::new((READ_BYTES >> 10) as usize)),
            indexing: Default::default(),
            known: Default::default(),
        }
    }

    /// `store/blobs.lance`.
    pub fn uri(&self) -> &str {
        &self.uri
    }

    /// Hash a file by content and store it. Returns the hex hash; the blob is durable.
    pub async fn put_file(&self, path: &Path) -> Result<String> {
        let hash = self.put_file_later(path).await?;
        self.settle_these(std::slice::from_ref(&hash)).await?;
        Ok(hash)
    }

    /// Store bytes (e.g. an encoded return value). Returns the hex hash; the blob is durable.
    pub async fn put_bytes(&self, bytes: Vec<u8>) -> Result<String> {
        let hash = self.put_bytes_later(bytes).await?;
        self.settle_these(std::slice::from_ref(&hash)).await?;
        Ok(hash)
    }

    /// `put_file_later` for bytes in memory.
    pub async fn put_bytes_later(&self, bytes: Vec<u8>) -> Result<String> {
        let hash = blake3::hash(&bytes).to_hex().to_string();
        // Pinned before it is cached: `release` and eviction never take the only copy.
        self.disk.pin(&self.cache.join(&hash));
        if self.cached(&hash).is_none() {
            self.cache_bytes(&hash, &bytes).await?;
        }
        self.wait_for_commit(&hash, bytes.len()).await?;
        Ok(hash)
    }

    /// Hash a file and keep it in the disk cache, where workers and peers read it; it is
    /// written to the store by the next `settle`.
    pub async fn put_file_later(&self, path: &Path) -> Result<String> {
        let src = path.to_path_buf();
        let hash = tokio::task::spawn_blocking(move || -> Result<String> {
            let mut hasher = blake3::Hasher::new();
            hasher.update_mmap(&src)?;
            Ok(hasher.finalize().to_hex().to_string())
        })
        .await
        .map_err(Error::storage)??;
        let cached = self.cache.join(&hash);
        self.disk.pin(&cached);
        if !cached.exists() {
            std::fs::create_dir_all(&self.cache)?;
            let tmp = temp_name(&self.cache, &hash);
            if std::fs::hard_link(path, &tmp).is_err() {
                std::fs::copy(path, &tmp)?;
            }
            std::fs::rename(&tmp, &cached)?;
            self.cached_now(&hash, std::fs::metadata(&cached)?.len());
        }
        self.wait_for_commit(&hash, std::fs::metadata(&cached)?.len() as usize)
            .await?;
        Ok(hash)
    }

    async fn wait_for_commit(&self, hash: &str, bytes: usize) -> Result<()> {
        let over = {
            let mut p = self.pending.lock().await;
            if p.hashes.insert(hash.to_string()) {
                self.disk.pin(&self.cache.join(hash));
                p.blobs.push((hash.to_string(), self.cache.join(hash)));
                p.bytes += bytes;
            }
            p.bytes > UPLOAD_BYTES
        };
        if over {
            self.settle().await?;
        }
        Ok(())
    }

    /// Write every blob waiting for its commit, as one fragment, skipping hashes the store
    /// already holds. They are durable when this returns; on an error they wait for the
    /// next `settle`.
    pub async fn settle(&self) -> Result<()> {
        self.settle_where(|_| true).await
    }

    /// `settle` for the waiting blobs not among `hashes`.
    pub async fn settle_except(&self, hashes: &[String]) -> Result<()> {
        let skip: HashSet<&str> = hashes.iter().map(String::as_str).collect();
        self.settle_where(|h| !skip.contains(h)).await
    }

    /// `settle` for the waiting blobs among `hashes` only (the blobs one commit names).
    pub async fn settle_these(&self, hashes: &[String]) -> Result<()> {
        if hashes.is_empty() {
            return Ok(());
        }
        let wanted: HashSet<&str> = hashes.iter().map(String::as_str).collect();
        self.settle_where(|h| wanted.contains(h)).await
    }

    /// Only settling removes pending blobs, under `writing`, so the ones it wrote are
    /// still pending when it is done.
    async fn settle_where(&self, pick: impl Fn(&str) -> bool) -> Result<()> {
        let _one = self.writing.lock().await;
        // The blobs stay pending until written: `exists` and peers see them meanwhile.
        let blobs: Vec<(String, PathBuf)> = {
            let p = self.pending.lock().await;
            p.blobs.iter().filter(|(h, _)| pick(h)).cloned().collect()
        };
        if blobs.is_empty() {
            return Ok(());
        }
        self.write(&blobs).await?;
        {
            let mut guard = self.pending.lock().await;
            let p = &mut *guard;
            let written: HashSet<&str> = blobs.iter().map(|(h, _)| h.as_str()).collect();
            p.blobs.retain(|(h, _)| !written.contains(h.as_str()));
            for (h, path) in &blobs {
                p.hashes.remove(h);
                let len = std::fs::metadata(path).map_or(0, |m| m.len() as usize);
                p.bytes -= len.min(p.bytes);
                self.disk.unpin(path);
            }
        }
        self.evict().await
    }

    /// Past `FG_DISK_CACHE`, make room (`DiskCache::evict`). An evicted blob is fetched again
    /// from the store when read.
    async fn evict(&self) -> Result<()> {
        self.disk.evict()
    }

    /// Make the blobs among `hashes` durable in `to`, the blob store of the table whose
    /// rows name them (design §8: blobs go to the store of the table that holds them): the
    /// ones waiting here move to `to`, and those `to` lacks otherwise are copied there from
    /// this store. Returns once `to` holds them all.
    pub async fn settle_into(&self, to: &BlobStore, hashes: &[String]) -> Result<()> {
        if hashes.is_empty() {
            return Ok(());
        }
        let mut rest: HashSet<&str> = hashes.iter().map(String::as_str).collect();
        let moved: Vec<(String, PathBuf)> = {
            let _one = self.writing.lock().await;
            let mut guard = self.pending.lock().await;
            let p = &mut *guard;
            let (moved, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut p.blobs)
                .into_iter()
                .partition(|(h, _)| rest.contains(h.as_str()));
            p.blobs = kept;
            for (h, path) in &moved {
                p.hashes.remove(h);
                let len = std::fs::metadata(path).map_or(0, |m| m.len() as usize);
                p.bytes -= len.min(p.bytes);
            }
            moved
        };
        for (h, path) in moved {
            rest.remove(h.as_str());
            // Still pinned: the disk cache is shared, and `to` unpins it once written.
            let len = std::fs::metadata(&path)?.len() as usize;
            to.wait_for_commit(&h, len).await?;
        }
        let rest: Vec<String> = rest.into_iter().map(str::to_string).collect();
        if !rest.is_empty() {
            let (stored, _) = to.lookup(&rest, true).await?;
            for h in rest.iter().filter(|h| !stored.contains_key(*h)) {
                let path = self.path(h).await?;
                let len = std::fs::metadata(&path)?.len() as usize;
                self.disk.pin(&path);
                to.wait_for_commit(h, len).await?;
            }
        }
        to.settle_these(hashes).await
    }

    async fn write(&self, blobs: &[(String, PathBuf)]) -> Result<()> {
        let hashes: Vec<String> = blobs.iter().map(|(h, _)| h.clone()).collect();
        let (stored, ds) = self.lookup(&hashes, true).await?;
        let new: Vec<(String, PathBuf)> = blobs
            .iter()
            .filter(|(h, _)| !stored.contains_key(h))
            .cloned()
            .collect();
        self.known.lock().unwrap().extend(hashes.iter().cloned());
        if new.is_empty() {
            return Ok(());
        }
        let written = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_micros() as i64);
        let mut opened = ds;
        let ds = loop {
            let schema = schema();
            let batches = Batches {
                schema: schema.clone(),
                blobs: new.clone().into_iter(),
                written,
            };
            let params = WriteParams {
                mode: match opened {
                    Some(_) => WriteMode::Append,
                    None => WriteMode::Create,
                },
                // One commit, one fragment: a pack.
                max_rows_per_file: usize::MAX,
                max_bytes_per_file: usize::MAX,
                store_params: self.store_params().await?,
                session: Some(self.lance.session()),
                data_storage_version: Some(
                    crate::LANCE_FORMAT
                        .parse()
                        .expect("LANCE_FORMAT is a Lance file version"),
                ),
                external_blob_mode: lance::dataset::write::ExternalBlobMode::Ingest,
                ..Default::default()
            };
            let reader = RecordBatchIterator::new(batches, schema);
            // Appended to the version the lookup read: no listing of the latest first.
            let written = match &opened {
                Some(ds) => {
                    lance::dataset::InsertBuilder::new(ds.clone())
                        .with_params(&params)
                        .execute_stream(reader)
                        .await
                }
                None => Dataset::write(reader, self.uri.as_str(), Some(params)).await,
            };
            match written {
                Ok(ds) => break ds,
                Err(e) if opened.is_some() => return Err(Error::storage(e)),
                // Another process created it first: append to it.
                Err(e) => match self.open(true).await? {
                    Some(ds) => opened = Some(ds),
                    None => return Err(Error::storage(e)),
                },
            }
        };
        *self.dataset.lock().await = Some(Arc::new(ds.clone()));
        // The blobs are durable: the commit naming them goes on while the index is updated,
        // and a failed update only slows later lookups. One runs at a time; the next pack's
        // takes the packs a running one leaves out.
        let mut indexing = self.indexing.lock().unwrap();
        if indexing.as_ref().is_none_or(|h| h.is_finished()) {
            let this = self.clone();
            *indexing = Some(tokio::spawn(async move {
                let mut ds = ds;
                if let Err(e) = this.index(&mut ds).await {
                    tracing::warn!("blob store hash index: {e}");
                    return;
                }
                let mut slot = this.dataset.lock().await;
                if slot
                    .as_ref()
                    .is_none_or(|d| d.version().version < ds.version().version)
                {
                    *slot = Some(Arc::new(ds));
                }
            }));
        }
        Ok(())
    }

    /// Wait for the hash index update of the last pack.
    pub async fn indexed(&self) {
        let running = self.indexing.lock().unwrap().take();
        if let Some(h) = running {
            let _ = h.await;
        }
    }

    /// Fold new fragments into the hash index: lookups then probe it instead of scanning.
    async fn index(&self, ds: &mut Dataset) -> Result<()> {
        let indexed = ds
            .load_indices()
            .await
            .map_err(Error::storage)?
            .iter()
            .any(|i| i.name == HASH_INDEX);
        if !indexed {
            ds.create_index(
                &[HASH],
                IndexType::BTree,
                Some(HASH_INDEX.to_string()),
                &ScalarIndexParams::default(),
                true,
            )
            .await
            .map_err(Error::storage)?;
            return Ok(());
        }
        let stats: serde_json::Value = serde_json::from_str(
            &ds.index_statistics(HASH_INDEX)
                .await
                .map_err(Error::storage)?,
        )
        .map_err(Error::storage)?;
        // A lookup scans every unindexed pack. Merging into the index costs a pass over it,
        // so it waits until the unindexed rows are a quarter of the indexed ones (each row is
        // merged O(1) times); before that, every `UNINDEXED_PACKS` packs get a delta index.
        let unindexed = stats["num_unindexed_rows"].as_u64().unwrap_or(0);
        let indexed = stats["num_indexed_rows"].as_u64().unwrap_or(0);
        let packs = stats["num_unindexed_fragments"].as_u64().unwrap_or(0);
        let options = if unindexed >= UNINDEXED_ROWS.max(indexed / 4) {
            OptimizeOptions::default()
        } else if packs >= UNINDEXED_PACKS {
            OptimizeOptions::append()
        } else {
            return Ok(());
        };
        ds.optimize_indices(&options)
            .await
            .map_err(Error::storage)?;
        Ok(())
    }

    /// Row addresses of the stored hashes among `hashes`, in the dataset version they were
    /// found in.
    async fn lookup(
        &self,
        hashes: &[String],
        fresh: bool,
    ) -> Result<(HashMap<String, u64>, Option<Arc<Dataset>>)> {
        match self.lookup_in(hashes, fresh).await {
            // `fg gc` in another process may have rewritten packs of the version held here.
            Err(_) if !fresh => self.lookup_in(hashes, true).await,
            r => r,
        }
    }

    async fn lookup_in(
        &self,
        hashes: &[String],
        fresh: bool,
    ) -> Result<(HashMap<String, u64>, Option<Arc<Dataset>>)> {
        let mut found = HashMap::new();
        let Some(ds) = self.open(fresh).await? else {
            return Ok((found, None));
        };
        for chunk in hashes.chunks(LOOKUP) {
            let list: Vec<String> = chunk
                .iter()
                .filter(|h| blake3::Hash::from_hex(h.as_str()).is_ok())
                .map(|h| format!("X'{h}'"))
                .collect();
            if list.is_empty() {
                continue;
            }
            let mut scan = ds.scan();
            scan.project(&[HASH]).map_err(Error::storage)?;
            scan.filter(&format!("{HASH} IN ({})", list.join(", ")))
                .map_err(Error::storage)?;
            scan.with_row_address();
            let mut rows = scan.try_into_stream().await.map_err(Error::storage)?;
            while let Some(b) = rows.try_next().await.map_err(Error::storage)? {
                let h = b.column_by_name(HASH).unwrap().as_fixed_size_binary();
                let a = b
                    .column_by_name("_rowaddr")
                    .unwrap()
                    .as_primitive::<arrow::datatypes::UInt64Type>();
                for i in 0..b.num_rows() {
                    found.entry(hex(h.value(i))).or_insert(a.value(i));
                }
            }
        }
        Ok((found, Some(ds)))
    }

    async fn open(&self, fresh: bool) -> Result<Option<Arc<Dataset>>> {
        let mut slot = self.dataset.lock().await;
        if let (false, Some(ds)) = (fresh, slot.as_ref()) {
            return Ok(Some(ds.clone()));
        }
        let mut open = lance::dataset::builder::DatasetBuilder::from_uri(&self.uri)
            .with_session(self.lance.session());
        if let Some(c) = &self.credentials {
            open = open.with_storage_options(c.options().await?.into_iter().collect());
        }
        match open.load().await {
            Ok(ds) => {
                self.lance.hold(&ds).await;
                let ds = Arc::new(ds);
                *slot = Some(ds.clone());
                Ok(Some(ds))
            }
            Err(lance::Error::DatasetNotFound { .. }) | Err(lance::Error::NotFound { .. }) => {
                Ok(None)
            }
            Err(e) => Err(Error::storage(e)),
        }
    }

    async fn store_params(&self) -> Result<Option<lance::io::ObjectStoreParams>> {
        let Some(c) = &self.credentials else {
            return Ok(None);
        };
        Ok(Some(lance::io::ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(
                lance::io::StorageOptionsAccessor::with_static_options(
                    c.options().await?.into_iter().collect(),
                ),
            )),
            ..Default::default()
        }))
    }

    /// A local path holding the blob: this process's disk cache, filled from the store with a
    /// ranged read of that blob alone on a miss.
    pub async fn path(&self, hash: &str) -> Result<PathBuf> {
        if blake3::Hash::from_hex(hash).is_err() {
            return Err(Error::NotFound(format!("not a blob hash: {hash:?}")));
        }
        if let Some(p) = self.cached(hash) {
            return Ok(p);
        }
        // A cached version may predate the blob, or a compaction may have moved it since:
        // the second try reads the latest version.
        let mut last = None;
        for fresh in [false, true] {
            let (at, ds) = self.lookup(&[hash.to_string()], fresh).await?;
            let (Some(addr), Some(ds)) = (at.get(hash), ds) else {
                continue;
            };
            match self.fetch_one(&ds, *addr, hash).await {
                Ok(p) => {
                    self.disk.evict_but(Some(&p))?;
                    return Ok(p);
                }
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or_else(|| Error::NotFound(format!("blob {hash}"))))
    }

    /// Bring blobs into this process's disk cache ahead of their readers: one lookup for
    /// all the uncached ones, then their ranged reads (`spans`: neighbors in a pack share
    /// one), `READ_BYTES` in flight per process. A blob not found or not read here is left
    /// to `path`, which fetches it or fails.
    pub async fn fetch_many(&self, hashes: &[String]) -> Result<()> {
        let mut want: Vec<String> = hashes
            .iter()
            .filter(|h| self.cached(h).is_none())
            .cloned()
            .collect();
        want.sort_unstable();
        want.dedup();
        if want.is_empty() {
            return Ok(());
        }
        let (mut at, mut ds) = self.lookup(&want, false).await?;
        if at.len() < want.len() {
            (at, ds) = self.lookup(&want, true).await?;
        }
        let Some(ds) = ds else {
            return Ok(());
        };
        let (hashes, addrs): (Vec<String>, Vec<u64>) = at.into_iter().unzip();
        let files = ds
            .take_blobs_by_addresses(&addrs, BYTES)
            .await
            .map_err(Error::storage)?;
        let blobs = hashes.into_iter().zip(files).filter_map(|(hash, file)| {
            let file = file?;
            let at = file.position()..file.position() + file.size();
            Some((file.data_path().clone(), at, hash))
        });
        let store = ds.object_store(None).await.map_err(Error::storage)?;
        futures::stream::iter(spans(blobs.collect()))
            .map(|span| {
                let store = store.clone();
                async move {
                    let len = span.range.end - span.range.start;
                    let kb = (len.clamp(READ_MIN, BLOB_CHUNK as u64) >> 10) as u32;
                    let _slot = self.reads.acquire_many(kb).await.map_err(Error::storage)?;
                    if let [(_, hash)] = &span.blobs[..]
                        && len > BLOB_CHUNK as u64
                    {
                        let p = self
                            .cache_range(&store, &span.path, span.range.clone(), hash)
                            .await?;
                        return self.disk.evict_but(Some(&p));
                    }
                    let bytes = if span.range.is_empty() {
                        bytes::Bytes::new()
                    } else {
                        store
                            .inner
                            .get_range(&span.path, span.range.clone())
                            .await
                            .map_err(Error::storage)?
                    };
                    if bytes.len() as u64 != span.range.end - span.range.start {
                        return Err(Error::Storage(format!(
                            "{}: {} bytes read of {:?}",
                            span.path,
                            bytes.len(),
                            span.range
                        )));
                    }
                    for (at, hash) in span.blobs {
                        let at = (at.start - span.range.start) as usize
                            ..(at.end - span.range.start) as usize;
                        let p = self.cache_bytes(&hash, &bytes[at]).await?;
                        self.disk.evict_but(Some(&p))?;
                    }
                    Ok(())
                }
            })
            .buffer_unordered((READ_BYTES / READ_MIN) as usize)
            .try_collect::<()>()
            .await
    }

    /// The blob's file when this process holds it, without fetching it.
    pub fn cached(&self, hash: &str) -> Option<PathBuf> {
        blake3::Hash::from_hex(hash).ok()?;
        let p = self.cache.join(hash);
        // The file time orders eviction: a read makes the blob the most recently used.
        touch(&p).then_some(p)
    }

    /// Keep bytes in the disk cache, checked against their hash.
    pub async fn cache_bytes(&self, hash: &str, bytes: &[u8]) -> Result<PathBuf> {
        if blake3::hash(bytes).to_hex().as_str() != hash {
            return Err(Error::Storage(format!("bytes do not hash to {hash}")));
        }
        std::fs::create_dir_all(&self.cache)?;
        let dest = self.cache.join(hash);
        let new = !dest.exists();
        let tmp = temp_name(&self.cache, hash);
        tokio::fs::write(&tmp, bytes).await?;
        tokio::fs::rename(&tmp, &dest).await?;
        if new {
            self.cached_now(hash, bytes.len() as u64);
        }
        Ok(dest)
    }

    /// Keep a blob that arrives in pieces in the disk cache, checked against its hash; one
    /// piece is in memory at a time.
    pub async fn cache_chunks<B: AsRef<[u8]>>(
        &self,
        hash: &str,
        chunks: impl futures::Stream<Item = Result<B>>,
    ) -> Result<PathBuf> {
        use tokio::io::AsyncWriteExt;
        std::fs::create_dir_all(&self.cache)?;
        let tmp = temp_name(&self.cache, hash);
        let written = async {
            let mut file = tokio::fs::File::create(&tmp).await?;
            let mut hasher = blake3::Hasher::new();
            let mut len = 0u64;
            futures::pin_mut!(chunks);
            while let Some(chunk) = chunks.try_next().await? {
                let chunk = chunk.as_ref();
                hasher.update(chunk);
                file.write_all(chunk).await?;
                len += chunk.len() as u64;
            }
            file.flush().await?;
            if hasher.finalize().to_hex().as_str() != hash {
                return Err(Error::Storage(format!("bytes do not hash to {hash}")));
            }
            Ok(len)
        }
        .await;
        let len = match written {
            Ok(len) => len,
            Err(e) => {
                let _ = std::fs::remove_file(&tmp);
                return Err(e);
            }
        };
        let dest = self.cache.join(hash);
        let new = !dest.exists();
        tokio::fs::rename(&tmp, &dest).await?;
        if new {
            self.cached_now(hash, len);
        }
        Ok(dest)
    }

    /// Add the next part of upload `upload` (a sender's id for one blob); the last part makes
    /// it a blob (`put_file_later`) and returns its hash.
    pub async fn upload_part(
        &self,
        upload: &str,
        part: &[u8],
        last: bool,
    ) -> Result<Option<String>> {
        use tokio::io::AsyncWriteExt;
        if upload.is_empty()
            || upload.len() > 64
            || !upload
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err(Error::Protocol(format!("not an upload id: {upload:?}")));
        }
        std::fs::create_dir_all(&self.cache)?;
        let path = self.cache.join(format!(".upload-{upload}"));
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .await?;
        file.write_all(part).await?;
        file.flush().await?;
        drop(file);
        if !last {
            return Ok(None);
        }
        let hash = self.put_file_later(&path).await;
        let _ = std::fs::remove_file(&path);
        Ok(Some(hash?))
    }

    /// Cache the blob at a row address: ranged reads of that blob alone, `BLOB_CHUNK` each.
    async fn fetch_one(&self, ds: &Arc<Dataset>, addr: u64, hash: &str) -> Result<PathBuf> {
        let file = ds
            .take_blobs_by_addresses(&[addr], BYTES)
            .await
            .map_err(Error::storage)?
            .into_iter()
            .next()
            .flatten()
            .ok_or_else(|| Error::NotFound(format!("blob at row {addr}")))?;
        let store = ds.object_store(None).await.map_err(Error::storage)?;
        let at = file.position()..file.position() + file.size();
        self.cache_range(&store, file.data_path(), at, hash).await
    }

    /// Cache the blob `hash` that `range` of the file at `path` holds, `BLOB_CHUNK` at a time.
    async fn cache_range(
        &self,
        store: &lance::io::ObjectStore,
        path: &object_store::path::Path,
        range: Range<u64>,
        hash: &str,
    ) -> Result<PathBuf> {
        let chunks = futures::stream::iter(
            (range.start..range.end)
                .step_by(BLOB_CHUNK)
                .map(move |at| at..(at + BLOB_CHUNK as u64).min(range.end)),
        )
        .then(|at| async move {
            let bytes = store
                .inner
                .get_range(path, at.clone())
                .await
                .map_err(Error::storage)?;
            if bytes.len() as u64 != at.end - at.start {
                return Err(Error::Storage(format!(
                    "{path}: {} bytes read of {at:?}",
                    bytes.len()
                )));
            }
            Ok(bytes)
        });
        self.cache_chunks(hash, chunks).await
    }

    fn cached_now(&self, hash: &str, len: u64) {
        let kept = self.keep.lock().unwrap().contains(hash);
        self.disk.added(&self.cache.join(hash), len, !kept);
    }

    /// Keep these blobs in the disk cache (named by a `disk_cache=True` table or a call value): the
    /// cached ones stay, and the others stay once cached.
    pub fn keep<I: IntoIterator<Item = String>>(&self, hashes: I) {
        let mut keep = self.keep.lock().unwrap();
        for h in hashes {
            self.disk.keep(&self.cache.join(&h));
            keep.insert(h);
        }
    }

    /// Forget which blobs are kept: the next job names its own.
    pub(crate) fn clear_keep(&self) {
        self.keep.lock().unwrap().clear();
    }

    /// Every stored blob with the time it was written (microseconds since the epoch),
    /// streamed.
    pub fn list_stream(&self) -> BoxStream<'static, Result<(String, i64)>> {
        let me = self.clone();
        futures::stream::once(async move {
            let Some(ds) = me.open(true).await? else {
                return Ok::<_, Error>(futures::stream::empty().boxed());
            };
            let mut scan = ds.scan();
            scan.project(&[HASH, WRITTEN]).map_err(Error::storage)?;
            let rows = scan.try_into_stream().await.map_err(Error::storage)?;
            Ok(rows
                .map_err(Error::storage)
                .map_ok(|b| {
                    let h = b
                        .column_by_name(HASH)
                        .unwrap()
                        .as_fixed_size_binary()
                        .clone();
                    let w = b
                        .column_by_name(WRITTEN)
                        .unwrap()
                        .as_primitive::<arrow::datatypes::Int64Type>()
                        .clone();
                    futures::stream::iter(
                        (0..b.num_rows())
                            .map(move |i| Ok((hex(h.value(i)), w.value(i))))
                            .collect::<Vec<_>>(),
                    )
                })
                .try_flatten()
                .boxed())
        })
        .try_flatten()
        .boxed()
    }

    /// Erase blobs from the store and from this machine's disk cache, then merge runs of
    /// small packs (`PackPlanner`), which drops their deleted blobs. Versions of
    /// `blobs.lance` older than `cleanup_before` (microseconds) are removed, which frees the
    /// bytes of deleted blobs.
    pub async fn remove_many(&self, hashes: &[String], cleanup_before: i64) -> Result<u64> {
        let _one = self.writing.lock().await;
        self.known.lock().unwrap().clear();
        let mut freed = 0;
        if let Some(ds) = self.open(true).await? {
            let mut ds = (*ds).clone();
            let now = chrono::Utc::now();
            let before =
                chrono::DateTime::from_timestamp_micros(cleanup_before).map_or(now, |t| t.min(now));
            // When the version this starts from may go, so may the ones this call writes
            // before its last: the packs they still reference with deleted blobs go too.
            let collectible = ds.version().timestamp < before;
            for chunk in hashes.chunks(LOOKUP) {
                let list: Vec<String> = chunk.iter().map(|h| format!("X'{h}'")).collect();
                ds.delete(&format!("{HASH} IN ({})", list.join(", ")))
                    .await
                    .map_err(Error::storage)?;
            }
            // Lance rewrites a run of packs only when each index segment covers all or none
            // of it: fold every segment and unindexed pack into one index first.
            if ds
                .load_indices()
                .await
                .map_err(Error::storage)?
                .iter()
                .any(|i| i.name == HASH_INDEX)
            {
                ds.optimize_indices(&OptimizeOptions::merge(usize::MAX))
                    .await
                    .map_err(Error::storage)?;
            }
            compact_files_with_planner(&mut ds, None, &PackPlanner)
                .await
                .map_err(Error::storage)?;
            let before = if collectible {
                ds.version().timestamp
            } else {
                before
            };
            let policy = CleanupPolicyBuilder::default()
                .before_timestamp(before)
                .build();
            freed = ds
                .cleanup_with_policy(policy)
                .await
                .map_err(Error::storage)?
                .bytes_removed;
            *self.dataset.lock().await = Some(Arc::new(ds));
        }
        for h in hashes {
            let cached = self.cache.join(h);
            if cached.exists() {
                std::fs::remove_file(cached)?;
            }
        }
        Ok(freed)
    }

    /// Whether the store holds a blob, or this process has it waiting for its commit (so a
    /// sender can skip sending it).
    /// Whether this process knows the store holds `hash` or will (a pending blob), without
    /// a store request.
    pub async fn held(&self, hash: &str) -> bool {
        self.pending.lock().await.hashes.contains(hash) || self.known.lock().unwrap().contains(hash)
    }

    pub async fn exists(&self, hash: &str) -> Result<bool> {
        if blake3::Hash::from_hex(hash).is_err() {
            return Ok(false);
        }
        if self.pending.lock().await.hashes.contains(hash)
            || self.known.lock().unwrap().contains(hash)
        {
            return Ok(true);
        }
        // The dataset as last opened holds every blob stored before it; only a miss reloads,
        // and only when a dataset was there.
        for fresh in [false, true] {
            let (found, ds) = self.lookup(&[hash.to_string()], fresh).await?;
            if !found.is_empty() {
                self.known.lock().unwrap().insert(hash.to_string());
                return Ok(true);
            }
            if ds.is_none() {
                break;
            }
        }
        Ok(false)
    }

    /// The size of each of `hashes` that is stored, from the blobs' descriptions: no blob
    /// bytes are read.
    pub async fn sizes(&self, hashes: &[String]) -> Result<HashMap<String, u64>> {
        let (mut at, mut ds) = self.lookup(hashes, false).await?;
        if at.len() < hashes.len() {
            (at, ds) = self.lookup(hashes, true).await?;
        }
        let Some(ds) = ds else {
            return Ok(HashMap::new());
        };
        let (hashes, addrs): (Vec<String>, Vec<u64>) = at.into_iter().unzip();
        let files = ds
            .take_blobs_by_addresses(&addrs, BYTES)
            .await
            .map_err(Error::storage)?;
        Ok(hashes
            .into_iter()
            .zip(files)
            .filter_map(|(h, f)| Some((h, f?.size())))
            .collect())
    }

    pub async fn read(&self, hash: &str) -> Result<Vec<u8>> {
        Ok(tokio::fs::read(self.path(hash).await?).await?)
    }
}

/// Bytes of one merged ranged read of `fetch_many` at most; the reads in flight hold
/// `READ_BYTES` at most. A larger blob is read alone, `BLOB_CHUNK` at a time.
const SPAN_BYTES: u64 = BLOB_CHUNK as u64;

/// One ranged read of a pack file: `range` holds the blobs `blobs` (hash and byte range in
/// the file), `wanted` bytes in all.
#[derive(Debug)]
struct Span {
    path: object_store::path::Path,
    range: Range<u64>,
    wanted: u64,
    blobs: Vec<(Range<u64>, String)>,
}

/// The ranged reads of `blobs` (file, byte range, hash): neighbors in one file share a read
/// while the bytes it reads between them are at most half of its blob bytes, and the read
/// is at most `SPAN_BYTES` (a larger blob is read alone).
fn spans(mut blobs: Vec<(object_store::path::Path, Range<u64>, String)>) -> Vec<Span> {
    blobs.sort_by(|a, b| (&a.0, a.1.start).cmp(&(&b.0, b.1.start)));
    let mut out: Vec<Span> = Vec::new();
    for (path, at, hash) in blobs {
        let len = at.end - at.start;
        if let Some(s) = out.last_mut()
            && s.path == path
            && at.start >= s.range.end
        {
            let (read, wanted) = (at.end - s.range.start, s.wanted + len);
            if read <= SPAN_BYTES && 2 * (read - wanted) <= wanted {
                s.range.end = at.end;
                s.wanted = wanted;
                s.blobs.push((at, hash));
                continue;
            }
        }
        out.push(Span {
            path,
            range: at.clone(),
            wanted: len,
            blobs: vec![(at, hash)],
        });
    }
    out
}

/// `fg gc` merges runs of adjacent packs smaller than this into packs of about this size.
const SMALL_PACK: u64 = 32 << 20;

/// Which packs `fg gc` rewrites: runs of adjacent small packs, by blob bytes, and every pack
/// holding deleted blobs, so their bytes leave the store. Other large packs are never
/// rewritten, so pack count stays near bytes stored / `SMALL_PACK` plus the large packs.
struct PackPlanner;

#[async_trait::async_trait]
impl CompactionPlanner for PackPlanner {
    async fn plan(&self, ds: &Dataset) -> lance::Result<CompactionPlan> {
        let bytes_of = pack_bytes(ds).await?;
        let mut tasks = Vec::new();
        let mut run: Vec<Fragment> = Vec::new();
        let mut run_bytes = 0u64;
        let worth =
            |run: &[Fragment]| run.len() > 1 || run.iter().any(|f| f.deletion_file.is_some());
        for f in ds.fragments().iter() {
            let bytes = bytes_of.get(&(f.id as u32)).copied().unwrap_or(0);
            if bytes < SMALL_PACK {
                run.push(f.clone());
                run_bytes += bytes;
            }
            if bytes >= SMALL_PACK || run_bytes >= SMALL_PACK {
                if worth(&run) {
                    tasks.push(TaskData {
                        fragments: std::mem::take(&mut run),
                    });
                }
                run.clear();
                run_bytes = 0;
            }
            if bytes >= SMALL_PACK && f.deletion_file.is_some() {
                tasks.push(TaskData {
                    fragments: vec![f.clone()],
                });
            }
        }
        if worth(&run) {
            tasks.push(TaskData { fragments: run });
        }
        Ok(CompactionPlan {
            tasks,
            read_version: ds.manifest.version,
            options: CompactionOptions {
                target_rows_per_fragment: usize::MAX,
                max_bytes_per_file: Some(usize::MAX),
                materialize_deletions_threshold: 0.0,
                ..CompactionOptions::default()
            },
        })
    }
}

/// Blob bytes per pack (fragment id), from the blob descriptors: no blob is read.
async fn pack_bytes(ds: &Dataset) -> lance::Result<HashMap<u32, u64>> {
    let mut scan = ds.scan();
    scan.project(&[BYTES])?;
    scan.with_row_address();
    let mut rows = scan.try_into_stream().await?;
    let mut out: HashMap<u32, u64> = HashMap::new();
    while let Some(b) = rows.try_next().await? {
        let desc = b.column_by_name(BYTES).expect("bytes").as_struct();
        let size = desc
            .column_by_name("size")
            .expect("a blob descriptor has a size")
            .as_primitive::<arrow::datatypes::UInt64Type>();
        let addr = b
            .column_by_name("_rowaddr")
            .expect("row addresses")
            .as_primitive::<arrow::datatypes::UInt64Type>();
        for i in 0..b.num_rows() {
            *out.entry((addr.value(i) >> 32) as u32).or_default() += size.value(i);
        }
    }
    Ok(out)
}

/// `bytes` is a Lance blob v2 column: values stored apart, read by byte range. Inline size
/// 0: every blob goes to the pack's `.blob` file, so a hash lookup, which reads the data
/// file's footer (its last 64 KB on an object store), never reads payload bytes.
fn schema() -> SchemaRef {
    let blob = lance::blob::blob_field_with_options(
        BYTES,
        false,
        lance::blob::BlobFieldOptions::default().with_inline_size_threshold(0),
    );
    Arc::new(Schema::new(vec![
        Field::new(HASH, DataType::FixedSizeBinary(32), false),
        blob,
        Field::new(WRITTEN, DataType::Int64, false),
    ]))
}

/// The waiting blobs as record batches read from their cache files: small ones together up
/// to `BATCH_BYTES`, so a write holds little of a pack in memory. A blob larger than
/// `BLOB_CHUNK` goes as its cache file's URI, which Lance copies into the pack piece by piece.
struct Batches {
    schema: SchemaRef,
    blobs: std::vec::IntoIter<(String, PathBuf)>,
    written: i64,
}

impl Iterator for Batches {
    type Item = std::result::Result<RecordBatch, arrow::error::ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let io = |e: std::io::Error| arrow::error::ArrowError::ExternalError(Box::new(e));
        let mut hashes: Vec<[u8; 32]> = Vec::new();
        // Every small blob of the batch read straight into the array's one value buffer.
        let mut data: Vec<u8> = Vec::new();
        let mut offsets: Vec<i64> = vec![0];
        let mut uris: Vec<Option<String>> = Vec::new();
        while data.len() < BATCH_BYTES {
            let Some((h, path)) = self.blobs.next() else {
                break;
            };
            let read = std::fs::File::open(&path).and_then(|mut f| {
                let len = f.metadata()?.len() as usize;
                if len > BLOB_CHUNK {
                    let uri = url::Url::from_file_path(std::path::absolute(&path)?)
                        .map_err(|_| std::io::Error::other(format!("{path:?} as a URI")))?;
                    return Ok(Some(uri.to_string()));
                }
                data.reserve(len);
                std::io::Read::read_to_end(&mut f, &mut data)?;
                Ok(None)
            });
            match read {
                Ok(uri) => uris.push(uri),
                Err(e) => return Some(Err(io(e))),
            }
            offsets.push(data.len() as i64);
            hashes.push(*blake3::Hash::from_hex(&h).expect("a blob hash").as_bytes());
        }
        if hashes.is_empty() {
            return None;
        }
        let n = hashes.len();
        let inline: arrow::buffer::NullBuffer = uris.iter().map(Option::is_none).collect();
        let values = LargeBinaryArray::try_new(
            arrow::buffer::OffsetBuffer::new(offsets.into()),
            arrow::buffer::Buffer::from_vec(data),
            Some(inline),
        );
        let values = match values {
            Ok(v) => v,
            Err(e) => return Some(Err(e)),
        };
        let DataType::Struct(fields) = self.schema.field(1).data_type() else {
            unreachable!("the blob column is a struct");
        };
        let blobs = arrow::array::StructArray::try_new(
            fields.clone(),
            vec![
                Arc::new(values),
                Arc::new(arrow::array::StringArray::from(uris)),
            ],
            None,
        );
        let blobs = match blobs {
            Ok(b) => b,
            Err(e) => return Some(Err(e)),
        };
        let cols: Vec<ArrayRef> = vec![
            Arc::new(FixedSizeBinaryArray::try_from_iter(hashes.iter()).expect("32 bytes")),
            Arc::new(blobs),
            Arc::new(Int64Array::from(vec![self.written; n])),
        ];
        Some(RecordBatch::try_new(self.schema.clone(), cols))
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Store;

    async fn store(dir: &Path, cache: &str) -> Store {
        Store::open(dir.join("store").to_str().unwrap(), &dir.join(cache))
            .await
            .unwrap()
    }

    fn file(dir: &Path, name: &str, bytes: &[u8]) -> PathBuf {
        let p = dir.join(name);
        std::fs::write(&p, bytes).unwrap();
        p
    }

    #[tokio::test]
    async fn a_commit_packs_its_blobs_into_one_fragment() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path(), "cache-a").await;
        let mut hashes = Vec::new();
        for i in 0..50u8 {
            let p = file(dir.path(), &format!("f{i}"), &[i; 3000]);
            hashes.push(s.blobs().put_file_later(&p).await.unwrap());
        }
        let elsewhere = store(dir.path(), "cache-c").await;
        assert!(
            !elsewhere.blobs().exists(&hashes[0]).await.unwrap(),
            "not in the store yet"
        );
        assert!(
            s.blobs().exists(&hashes[0]).await.unwrap(),
            "waiting here for its commit"
        );
        assert!(
            s.blobs().cached(&hashes[0]).is_some(),
            "peers can fetch it from the cache"
        );
        s.blobs().settle().await.unwrap();
        let ds = Dataset::open(s.blobs().uri()).await.unwrap();
        assert_eq!(ds.get_fragments().len(), 1, "one commit, one pack");
        // Another machine reads each blob by hash, through its own cache.
        let other = store(dir.path(), "cache-b").await;
        for (i, h) in hashes.iter().enumerate() {
            assert_eq!(other.blobs().read(h).await.unwrap(), vec![i as u8; 3000]);
        }
    }

    #[tokio::test]
    async fn a_pack_data_file_holds_no_payload() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path(), "cache").await;
        let payload: Vec<u8> = (0..20_000u32).map(|i| (i * 7 % 251) as u8).collect();
        let h = s.blobs().put_bytes(payload.clone()).await.unwrap();
        let data = Path::new(s.blobs().uri()).join("data");
        let lance_files: Vec<PathBuf> = std::fs::read_dir(&data)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "lance"))
            .collect();
        assert_eq!(lance_files.len(), 1);
        let file = std::fs::read(&lance_files[0]).unwrap();
        assert!(
            !file.windows(64).any(|w| w == &payload[1000..1064]),
            "the payload is in the pack's .blob file, not its data file"
        );
        let other = store(dir.path(), "cache-b").await;
        assert_eq!(other.blobs().read(&h).await.unwrap(), payload);
    }

    #[tokio::test]
    async fn a_blob_larger_than_a_chunk_goes_in_and_out_in_pieces() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path(), "cache").await;
        let big: Vec<u8> = (0..2 * BLOB_CHUNK + 5000)
            .map(|i| (i % 251) as u8)
            .collect();
        let hb = s.blobs().put_bytes(big.clone()).await.unwrap();
        let hs = s.blobs().put_bytes(b"small".to_vec()).await.unwrap();
        let other = store(dir.path(), "cache-b").await;
        assert_eq!(other.blobs().read(&hb).await.unwrap(), big);
        assert_eq!(other.blobs().read(&hs).await.unwrap(), b"small");
        let third = store(dir.path(), "cache-c").await;
        third.blobs().fetch_many(&[hb.clone(), hs]).await.unwrap();
        let cached = third.blobs().cached(&hb).expect("fetch_many caches it");
        assert_eq!(std::fs::read(cached).unwrap(), big);
    }

    #[tokio::test]
    async fn a_hash_is_stored_once() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path(), "cache").await;
        let h = s.blobs().put_bytes(b"same".to_vec()).await.unwrap();
        let other = store(dir.path(), "cache-2").await;
        assert_eq!(other.blobs().put_bytes(b"same".to_vec()).await.unwrap(), h);
        let ds = Dataset::open(s.blobs().uri()).await.unwrap();
        assert_eq!(ds.count_rows(None).await.unwrap(), 1);
        assert_eq!(
            ds.get_fragments().len(),
            1,
            "nothing new to write: no fragment"
        );
    }

    #[tokio::test]
    async fn the_disk_cache_evicts_the_least_recently_read_committed_blobs() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir
            .path()
            .join("blobs.lance")
            .to_string_lossy()
            .into_owned();
        let disk = Arc::new(DiskCache::new(dir.path().join("cache"), 3 << 20));
        let cache = disk.dir("blobs");
        let b = BlobStore::new(uri, disk, None, Default::default());
        let cached_bytes = || -> u64 {
            std::fs::read_dir(&cache)
                .unwrap()
                .map(|e| e.unwrap().metadata().unwrap().len())
                .sum()
        };
        let mut hashes: Vec<String> = Vec::new();
        for i in 0..10u8 {
            if i == 5 {
                // Read blob 2 of the cached 2, 3, 4: blob 3 is the least recently used now.
                assert!(b.cached(&hashes[2]).is_some());
            }
            let p = file(dir.path(), &format!("f{i}"), &vec![i; 1 << 20]);
            hashes.push(b.put_file_later(&p).await.unwrap());
            b.settle().await.unwrap();
            assert!(cached_bytes() <= 3 << 20, "{} bytes cached", cached_bytes());
            if i == 5 {
                assert!(b.cached(&hashes[2]).is_some() && b.cached(&hashes[3]).is_none());
            }
        }
        assert!(b.cached(&hashes[1]).is_none());
        assert!(b.cached(&hashes[9]).is_some());
        let again = std::fs::read(b.path(&hashes[1]).await.unwrap()).unwrap();
        assert_eq!(blake3::hash(&again).to_hex().as_str(), hashes[1]);
        assert!(cached_bytes() <= 3 << 20);
    }

    fn data_files(s: &Store) -> std::collections::BTreeSet<String> {
        std::fs::read_dir(Path::new(s.blobs().uri()).join("data"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect()
    }

    #[tokio::test]
    async fn gc_merges_small_packs_and_keeps_large_live_ones() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path(), "cache").await;
        let mut hashes = Vec::new();
        let put = |name: String, bytes: Vec<u8>| {
            let p = file(dir.path(), &name, &bytes);
            let s = s.clone();
            async move {
                let h = s.blobs().put_file_later(&p).await.unwrap();
                s.blobs().settle().await.unwrap();
                h
            }
        };
        // One large pack between small ones: the small runs on either side merge.
        // 40 packs: past `UNINDEXED_PACKS`, so the run spans index segments.
        for i in 0..40u8 {
            hashes.push(put(format!("a{i}"), vec![i; 4096]).await);
        }
        let small = data_files(&s);
        let large = put("large".into(), vec![9; (SMALL_PACK + 1) as usize]).await;
        let large_pack: Vec<String> = data_files(&s).difference(&small).cloned().collect();
        for i in 0..5u8 {
            hashes.push(put(format!("b{i}"), vec![100 + i; 4096]).await);
        }
        let ds = Dataset::open(s.blobs().uri()).await.unwrap();
        assert_eq!(ds.get_fragments().len(), 46, "one pack per settle");
        let gone = vec![hashes[0].clone(), hashes[41].clone()];
        let freed = s.blobs().remove_many(&gone, i64::MAX).await.unwrap();
        assert!(freed >= 2 * 4096, "deleted bytes leave the store: {freed}");
        let ds = Dataset::open(s.blobs().uri()).await.unwrap();
        assert_eq!(
            ds.get_fragments().len(),
            3,
            "two merged runs and the large pack"
        );
        let now = data_files(&s);
        assert!(
            large_pack.iter().all(|f| now.contains(f)),
            "the large pack is not rewritten"
        );
        let fresh = store(dir.path(), "cache-2").await;
        assert!(!fresh.blobs().exists(&gone[0]).await.unwrap());
        assert!(fresh.blobs().read(&gone[1]).await.is_err());
        assert_eq!(fresh.blobs().read(&hashes[3]).await.unwrap(), vec![3; 4096]);
        assert_eq!(
            fresh.blobs().read(&hashes[43]).await.unwrap(),
            vec![103; 4096]
        );
        assert_eq!(
            fresh.blobs().read(&large).await.unwrap().len(),
            (SMALL_PACK + 1) as usize
        );
        let listed: Vec<_> = fresh.blobs().list_stream().try_collect().await.unwrap();
        assert_eq!(listed.len(), 44);
    }

    fn blob(file: &str, start: u64, len: u64) -> (object_store::path::Path, Range<u64>, String) {
        (file.into(), start..start + len, format!("{file}@{start}"))
    }

    fn reads(spans: &[Span]) -> Vec<usize> {
        spans.iter().map(|s| s.blobs.len()).collect()
    }

    #[test]
    fn neighboring_blobs_share_a_read_unless_it_wastes_more_than_half() {
        let k = 1000;
        let adjacent = (0..100).map(|i| blob("a", i * k, k)).collect();
        assert_eq!(reads(&spans(adjacent)), [100]);
        let every_other = (0..10).rev().map(|i| blob("a", 2 * i * k, k)).collect();
        let s = spans(every_other);
        assert_eq!(reads(&s), [2; 5], "a gap of one blob per two: half wasted");
        assert_eq!(s[0].range, 0..3 * k);
        let every_third = (0..10).map(|i| blob("a", 3 * i * k, k)).collect();
        assert_eq!(reads(&spans(every_third)), [1; 10]);
        let two_files = vec![blob("a", 0, k), blob("b", k, k)];
        assert_eq!(reads(&spans(two_files)), [1, 1]);
        let big = 5 << 20;
        let large = vec![
            blob("a", 0, big),
            blob("a", big, big),
            blob("a", 2 * big, 4 * big),
        ];
        assert_eq!(
            reads(&spans(large)),
            [1, 1, 1],
            "a read is SPAN_BYTES at most"
        );
        let empty = vec![blob("a", 0, 0), blob("a", 0, k)];
        assert_eq!(reads(&spans(empty)), [2]);

        // Random layouts: every blob is read once, inside its read, and every read of more
        // than one blob wastes at most half of its blob bytes.
        let mut seed = 7u64;
        let mut next = |n: u64| {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) % n
        };
        for _ in 0..200 {
            let mut blobs = Vec::new();
            let mut at = 0;
            for _ in 0..next(300) {
                let bits = next(23);
                let len = next(1 << bits);
                if next(3) > 0 {
                    blobs.push(blob(["a", "b"][next(2) as usize], at, len));
                }
                at += len;
            }
            let n = blobs.len();
            let s = spans(blobs);
            assert_eq!(s.iter().map(|s| s.blobs.len()).sum::<usize>(), n);
            for s in &s {
                let wanted: u64 = s.blobs.iter().map(|(r, _)| r.end - r.start).sum();
                assert_eq!(wanted, s.wanted);
                assert!(s.blobs.iter().all(|(r, h)| {
                    s.range.start <= r.start
                        && r.end <= s.range.end
                        && h.starts_with(s.path.as_ref())
                }));
                if s.blobs.len() > 1 {
                    let read = s.range.end - s.range.start;
                    assert!(read <= SPAN_BYTES);
                    assert!(2 * (read - wanted) <= wanted, "{read} read for {wanted}");
                }
            }
        }
    }

    #[tokio::test]
    async fn fetch_many_caches_the_bytes_of_blobs_read_together() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path(), "cache-a").await;
        let mut blobs = Vec::new();
        for i in 0..60u32 {
            let bytes: Vec<u8> = (0..(i * 997 % 5000)).map(|j| (i + j) as u8).collect();
            let h = s.blobs().put_bytes_later(bytes.clone()).await.unwrap();
            blobs.push((h, bytes));
        }
        s.blobs().settle().await.unwrap();
        let other = store(dir.path(), "cache-b").await;
        let every_other: Vec<String> = blobs.iter().step_by(2).map(|(h, _)| h.clone()).collect();
        other.blobs().fetch_many(&every_other).await.unwrap();
        for (i, (h, bytes)) in blobs.iter().enumerate() {
            match other.blobs().cached(h) {
                Some(p) => assert_eq!(&std::fs::read(p).unwrap(), bytes),
                None => assert!(i % 2 == 1, "blob {i} fetched"),
            }
        }
        let all: Vec<String> = blobs.iter().map(|(h, _)| h.clone()).collect();
        // Half cached, then all from a cold cache: runs of neighbors share a read.
        for reader in [other, store(dir.path(), "cache-c").await] {
            reader.blobs().fetch_many(&all).await.unwrap();
            for (h, bytes) in &blobs {
                let p = reader.blobs().cached(h).unwrap();
                assert_eq!(&std::fs::read(p).unwrap(), bytes);
            }
        }
    }

    #[tokio::test]
    async fn release_drops_uploaded_blobs_unless_kept() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path(), "cache").await;
        let once = s
            .blobs()
            .put_bytes_later(b"one pass".to_vec())
            .await
            .unwrap();
        let kept = s.blobs().put_bytes_later(b"kept".to_vec()).await.unwrap();
        s.blobs().keep([kept.clone()]);
        s.release_disk_cache().unwrap();
        assert!(s.blobs().cached(&once).is_some(), "waiting for its commit");
        s.blobs().settle().await.unwrap();
        s.release_disk_cache().unwrap();
        assert!(s.blobs().cached(&once).is_none(), "uploaded, then dropped");
        assert!(s.blobs().cached(&kept).is_some());
        assert_eq!(s.blobs().read(&once).await.unwrap(), b"one pass");
    }

    #[tokio::test]
    async fn cached_bytes_must_match_their_hash() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path(), "cache").await;
        let h = blake3::hash(b"x").to_hex().to_string();
        assert!(s.blobs().cache_bytes(&h, b"not these bytes").await.is_err());
        assert!(s.blobs().cache_bytes(&h, b"x").await.is_ok());
    }
}
