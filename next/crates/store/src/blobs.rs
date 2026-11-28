//! Blobs (spec 5.37-5.42, 5.59): content-addressed bytes in pack objects under `blobs/`,
//! located by the `blobs.lance` rows (hash, pack, offset, len, written) and its `hash_idx`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow::array::{
    Array, AsArray, FixedSizeBinaryArray, Int64Array, LargeBinaryArray, RecordBatch, StringArray,
    UInt64Array,
};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef, UInt64Type};
use bytes::Bytes;
use fg_core::{BLOB_CHUNK, Error, Key, Result};
use fg_protocol::{BlobLoc, Body, CacheHead, FragmentRef, Pipe, PipeOpts, PipeSend, Retry, Window};
use futures::{FutureExt, TryStreamExt};
use futures::future::BoxFuture;
use lance::Dataset;
use object_store::path::Path as ObjectPath;
use object_store::{GetOptions, GetRange};
use parking_lot::Mutex;
use tokio::io::AsyncReadExt;
use tokio::sync::{Semaphore, oneshot};

use crate::cache::keyset::{KEYSET_CAP, KeySet, missing_from};
use crate::cache::store::OpCache;
use crate::disk::{BLOCK, MultipartPut, put_object};
use crate::lance_err;
use crate::layout::Store;
use crate::tables::Head;
use crate::tables::write::FragmentDeletes;
use crate::{new_uuid, store_err};

pub const SMALL_PACK: u64 = 32 << 20;
/// Blobs ≤ this ride inline over coordinator TCP (§4.4).
pub const INLINE_BLOB: u64 = 256 << 10;
/// Blobs ≤ this are packed together into `SMALL_PACK` objects on batched uploads rather than
/// uploading one S3/R2 object per blob (keeps 200 KB–4 MB files at full line rate).
pub const PACK_BLOB_MAX: u64 = 4 << 20;
/// Concurrent stat / small I/O fan-out per batch.
pub const PACK_CONCURRENCY: usize = 32;
/// Maximum `SMALL_PACK` (32 MiB) buffers held in flight node-wide per `Blobs` instance
/// (16 × 32 MiB = 512 MiB cap, preventing OOM when 1→N ops return tens of thousands of files).
pub const MAX_CONCURRENT_PACKS: usize = 16;
const HASH: &str = "hash";
const PACK: &str = "pack";
const OFFSET: &str = "offset";
const LEN: &str = "len";
const WRITTEN: &str = "written";
/// The `blobs.lance` hash index (`OpCache::open` names it for "blobs.lance").
#[allow(dead_code)]
const HASH_INDEX: &str = "hash_idx";
/// plan gap: lru not in the lockfile; a capped HashMap, cleared when full.
const LOCATIONS_CAP: usize = 1 << 20;

/// Maximum coalesced pack GETs in flight per `Blobs` instance.
const MAX_CONCURRENT_READS: usize = 64;

struct ReadWaiter {
    path: ObjectPath,
    range: Range<u64>,
    tx: oneshot::Sender<Result<Bytes>>,
}

#[derive(Default)]
struct ReadQueue {
    pending: Vec<ReadWaiter>,
    scheduled: bool,
}

#[derive(Default)]
struct LocateQueue {
    pending: Vec<(Vec<Key>, oneshot::Sender<Result<()>>)>,
    running: bool,
}

type BlobIndexEntry = (u64, Vec<u64>, Arc<OpCache>);

pub struct Blobs {
    /// its `cache` is the node disk cache (dedup D21)
    store: Arc<Store>,
    /// hash → location, rows of packs this process wrote or read and `loc`s producers sent
    locations: Mutex<HashMap<Key, BlobLoc>>,
    /// the `blobs.lance` version to probe, as the shared `OpCache` form
    index: Mutex<Option<BlobIndexEntry>>,
    /// node-to-node fetch (fg-node implements it)
    peer: Option<Arc<dyn BlobPeer>>,
    /// hashes kept across jobs (`disk_cache=True` tables, call values, code bundles);
    /// still evictable LRU under `FG_DISK_CACHE`, skipped by `release_transient`.
    kept: Mutex<HashSet<Key>>,
    locate_queue: Mutex<LocateQueue>,
    read_queue: Mutex<ReadQueue>,
    read_slots: Arc<Semaphore>,
    pack_slots: Arc<Semaphore>,
}

pub struct PackFile {
    pub name: String,
    pub path: String,
    pub hashes: Vec<Key>,
    pub bytes: u64,
}

/// A peer node that may hold a blob (implemented in fg-node over the bulk connections).
pub trait BlobPeer: Send + Sync {
    fn fetch<'a>(&'a self, peer: &'a str, range: &'a BlobRange) -> BoxFuture<'a, Result<Bytes>>;
}

/// node → peer node, then store (spec §3 "Links"). `offset`/`len` are within the blob.
#[derive(Clone, Debug)]
pub struct BlobRange {
    pub hash: Key,
    pub loc: Option<BlobLoc>,
    pub offset: u64,
    pub len: u64,
}

pub struct BlobFetch {
    peers: Vec<String>,
    peer: Option<Arc<dyn BlobPeer>>,
    blobs: Arc<Blobs>,
}

/// Output of [`Blobs::prune`]: `blobs.lance` deletions, repacked live rows to append,
/// count of dead blobs removed, and pack file keys still referenced by live rows.
pub struct PrunePlan {
    pub deletes: Vec<FragmentDeletes>,
    pub appends: Option<RecordBatch>,
    pub dead_blobs: u64,
    pub live_packs: KeySet,
}

impl Blobs {
    pub fn new(store: Arc<Store>, peer: Option<Arc<dyn BlobPeer>>) -> Self {
        Blobs {
            store,
            locations: Mutex::new(HashMap::new()),
            index: Mutex::new(None),
            peer,
            kept: Mutex::default(),
            locate_queue: Mutex::default(),
            read_queue: Mutex::default(),
            read_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_READS)),
            pack_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_PACKS)),
        }
    }

    /// Acquires one node-wide pack upload slot (caps concurrent 32 MiB pack buffers in RAM).
    pub async fn pack_permit(&self) -> tokio::sync::OwnedSemaphorePermit {
        Arc::clone(&self.pack_slots)
            .acquire_owned()
            .await
            .expect("pack semaphore open")
    }

    /// The `blobs.lance` version and unindexed fragments to probe.
    pub fn set_head(&self, head: &CacheHead, body: &Body) -> Result<()> {
        let mut slot = self.index.lock();
        if slot
            .as_ref()
            .is_some_and(|(v, u, _)| *v == head.version && *u == head.unindexed)
        {
            return Ok(());
        }
        let c = OpCache::open(&self.store, "blobs.lance", head, body)?;
        *slot = Some((head.version, head.unindexed.clone(), Arc::new(c)));
        Ok(())
    }

    /// One pack object whose bytes are `blobs`' values, and its `blobs.lance` rows (dedup H14).
    pub async fn put_pack(
        &self,
        hashes: &FixedSizeBinaryArray,
        blobs: &LargeBinaryArray,
    ) -> Result<(PackFile, RecordBatch)> {
        let n = blobs.len();
        if hashes.len() != n || hashes.value_length() != 32 {
            return Err(Error::Storage(format!(
                "put_pack: {} hashes for {n} blobs",
                hashes.len()
            )));
        }
        let offsets = blobs.value_offsets();
        let (start, end) = (offsets[0] as usize, offsets[n] as usize);
        let bytes = Bytes::copy_from_slice(&blobs.values()[start..end]);
        let mut entries = Vec::with_capacity(n);
        for i in 0..n {
            if hashes.is_null(i) || blobs.is_null(i) {
                return Err(Error::Storage(format!("put_pack: blob {i} is null")));
            }
            let mut k = [0u8; 32];
            k.copy_from_slice(hashes.value(i));
            let at = offsets[i] as u64 - start as u64;
            entries.push((Key(k), at, offsets[i + 1] as u64 - offsets[i] as u64));
        }
        self.put_pack_bytes(&entries, bytes).await
    }

    /// Uploads one pre-assembled pack buffer `(entries: (key, offset, len), bytes)`.
    pub async fn put_pack_bytes(
        &self,
        entries: &[(Key, u64, u64)],
        bytes: Bytes,
    ) -> Result<(PackFile, RecordBatch)> {
        let name = new_uuid();
        let path = self.store.pack_path(&name);
        let written = put_object(&self.store, path.clone(), bytes).await?;
        let batch = rows(path.as_ref(), entries, now_ms())?;
        self.learn_written(&batch);
        let pack = PackFile {
            name,
            path: path.to_string(),
            hashes: entries.iter().map(|e| e.0).collect(),
            bytes: written,
        };
        Ok((pack, batch))
    }

    /// spec 5.59: one file → one pack; one read both hashes and streams. A known hash ends
    /// with an empty `PackFile` and a 0-row batch (the multipart is aborted).
    pub async fn put_file(&self, path: &Path) -> Result<(Key, PackFile, RecordBatch)> {
        let name = new_uuid();
        let dest = self.store.pack_path(&name);
        let size = tokio::fs::metadata(path).await?.len();
        let (key, written) = if let Some(local) = &self.store.local {
            // A local store takes the file by hard link (or a copy across devices).
            let p = path.to_path_buf();
            let key = tokio::task::spawn_blocking(move || -> Result<Key> {
                let mut h = blake3::Hasher::new();
                h.update_mmap(&p)?;
                Ok(Key(*h.finalize().as_bytes()))
            })
            .await
            .map_err(|e| Error::Storage(format!("hashing {}: {e}", path.display())))??;
            if self.known(&[key]).await?.first().copied().unwrap_or(false) {
                let _ = self.cache_file(&key, path).await;
                return Ok((key, empty_pack(), rows("", &[], 0)?));
            }
            let x = name.get(..1).unwrap_or("0");
            let file = local.join(format!("blobs/{x}/{name}.pack"));
            if let Some(dir) = file.parent() {
                tokio::fs::create_dir_all(dir).await?;
            }
            if tokio::fs::hard_link(path, &file).await.is_err() {
                tokio::fs::copy(path, &file).await?;
            }
            let _ = self.cache_file(&key, &file).await;
            (key, size)
        } else if size <= BLOCK || self.store.multipart.is_none() {
            let bytes = Bytes::from(tokio::fs::read(path).await?);
            let key = Key::of(&bytes);
            let _ = self.cache(&key, &bytes).await;
            if self.known(&[key]).await?.first().copied().unwrap_or(false) {
                return Ok((key, empty_pack(), rows("", &[], 0)?));
            }
            (key, put_object(&self.store, dest.clone(), bytes).await?)
        } else {
            let mut up = MultipartPut::start(&self.store, dest.clone()).await?;
            let mut h = blake3::Hasher::new();
            let mut f = tokio::fs::File::open(path).await?;
            loop {
                let mut buf = Vec::with_capacity(BLOCK as usize);
                let got = (&mut f).take(BLOCK).read_to_end(&mut buf).await;
                let got = match got {
                    Ok(g) => g,
                    Err(e) => {
                        up.abort().await;
                        return Err(e.into());
                    }
                };
                if got == 0 {
                    break;
                }
                h.update(&buf);
                up.part(Bytes::from(buf));
            }
            let key = Key(*h.finalize().as_bytes());
            let _ = self.cache_file(&key, path).await;
            if self.known(&[key]).await?.first().copied().unwrap_or(false) {
                up.abort().await;
                return Ok((key, empty_pack(), rows("", &[], 0)?));
            }
            (key, up.finish().await?)
        };
        let batch = rows(dest.as_ref(), &[(key, 0, written)], now_ms())?;
        self.learn_written(&batch);
        Ok((
            key,
            PackFile {
                name,
                path: dest.to_string(),
                hashes: vec![key],
                bytes: written,
            },
            batch,
        ))
    }

    /// Puts a batch of files with bounded memory: stats all paths first (metadata only), partitions
    /// files ≤ `PACK_BLOB_MAX` into `SMALL_PACK` (32 MiB) groups, and streams at most
    /// `MAX_CONCURRENT_PACKS` groups concurrently (reading, hashing, deduplicating, uploading, and
    /// freeing each 32 MiB buffer before moving on). Larger files stream through `put_file`.
    pub async fn put_files(
        &self,
        paths: &[&Path],
    ) -> Result<(Vec<Key>, Vec<PackFile>, Option<RecordBatch>)> {
        use futures::stream::{self, StreamExt};

        if paths.is_empty() {
            return Ok((Vec::new(), Vec::new(), None));
        }
        if paths.len() == 1 {
            let (k, pack, batch) = self.put_file(paths[0]).await?;
            let has_rows = batch.num_rows() > 0;
            let packs = if has_rows { vec![pack] } else { Vec::new() };
            return Ok((vec![k], packs, has_rows.then_some(batch)));
        }

        let owned: Vec<(usize, PathBuf)> = paths
            .iter()
            .enumerate()
            .map(|(i, p)| (i, p.to_path_buf()))
            .collect();
        let mut sizes: Vec<(usize, PathBuf, u64)> = stream::iter(owned)
            .map(|(i, p)| async move {
                let size = tokio::fs::metadata(&p).await?.len();
                Ok::<_, Error>((i, p, size))
            })
            .buffer_unordered(PACK_CONCURRENCY)
            .try_collect()
            .await?;
        sizes.sort_unstable_by_key(|(i, _, _)| *i);

        let mut small_groups: Vec<Vec<(usize, PathBuf)>> = Vec::new();
        let mut cur_group: Vec<(usize, PathBuf)> = Vec::new();
        let mut cur_bytes: u64 = 0;
        let mut large: Vec<usize> = Vec::new();
        for (i, p, size) in sizes {
            if size <= PACK_BLOB_MAX {
                if !cur_group.is_empty() && cur_bytes + size > SMALL_PACK {
                    small_groups.push(std::mem::take(&mut cur_group));
                    cur_bytes = 0;
                }
                cur_group.push((i, p));
                cur_bytes += size;
            } else {
                large.push(i);
            }
        }
        if !cur_group.is_empty() {
            small_groups.push(cur_group);
        }

        let mut keys: Vec<Option<Key>> = vec![None; paths.len()];
        let mut packs: Vec<PackFile> = Vec::new();
        let mut batches: Vec<RecordBatch> = Vec::new();

        if !small_groups.is_empty() {
            let results: Vec<(Vec<(usize, Key)>, Option<(PackFile, RecordBatch)>)> =
                stream::iter(small_groups)
                    .map(|group| async move {
                        let _permit = self.pack_permit().await;
                        let read: Vec<(usize, Key, Vec<u8>)> = stream::iter(group)
                            .map(|(i, p)| async move {
                                let bytes = tokio::fs::read(&p).await?;
                                let k = Key::of(&bytes);
                                Ok::<_, Error>((i, k, bytes))
                            })
                            .buffer_unordered(16)
                            .try_collect()
                            .await?;

                        let mut group_keys = Vec::with_capacity(read.len());
                        let mut unique: Vec<(Key, Vec<u8>)> = Vec::with_capacity(read.len());
                        let mut seen = HashSet::with_capacity(read.len());
                        for (i, k, b) in read {
                            group_keys.push((i, k));
                            if seen.insert(k) {
                                unique.push((k, b));
                            }
                        }
                        let probe_keys: Vec<Key> = unique.iter().map(|(k, _)| *k).collect();
                        let known = self.known(&probe_keys).await?;
                        let mut entries: Vec<(Key, u64, u64)> = Vec::new();
                        let mut pack_buf: Vec<u8> = Vec::new();
                        for ((k, b), is_known) in unique.into_iter().zip(known) {
                            let _ = self.cache(&k, &b).await;
                            if is_known {
                                continue;
                            }
                            let offset = pack_buf.len() as u64;
                            let len = b.len() as u64;
                            pack_buf.extend_from_slice(&b);
                            entries.push((k, offset, len));
                        }
                        let uploaded = if entries.is_empty() {
                            None
                        } else {
                            Some(self.put_pack_bytes(&entries, Bytes::from(pack_buf)).await?)
                        };
                        Ok::<_, Error>((group_keys, uploaded))
                    })
                    .buffer_unordered(MAX_CONCURRENT_PACKS)
                    .try_collect()
                    .await?;

            for (group_keys, uploaded) in results {
                for (i, k) in group_keys {
                    keys[i] = Some(k);
                }
                if let Some((pf, batch)) = uploaded {
                    packs.push(pf);
                    batches.push(batch);
                }
            }
        }
        if !large.is_empty() {
            let uploaded: Vec<(usize, Key, PackFile, RecordBatch)> = stream::iter(large)
                .map(|i| async move {
                    let _permit = self.pack_permit().await;
                    let (k, pf, batch) = self.put_file(paths[i]).await?;
                    Ok::<_, Error>((i, k, pf, batch))
                })
                .buffer_unordered(MAX_CONCURRENT_PACKS)
                .try_collect()
                .await?;
            for (i, k, pf, batch) in uploaded {
                keys[i] = Some(k);
                if batch.num_rows() > 0 {
                    packs.push(pf);
                    batches.push(batch);
                }
            }
        }
        let keys = keys.into_iter().map(|k| k.expect("filled")).collect();
        let batch = if batches.is_empty() {
            None
        } else {
            Some(
                arrow::compute::concat_batches(&blobs_schema(), &batches)
                    .map_err(Error::storage)?,
            )
        };
        Ok((keys, packs, batch))
    }

    /// Which hashes are already committed (UD052, UD056). Checks in-memory locations first.
    pub async fn known(&self, hashes: &[Key]) -> Result<Vec<bool>> {
        let mut out: Vec<bool> = {
            let cache = self.locations.lock();
            hashes.iter().map(|k| cache.contains_key(k)).collect()
        };
        let missing: Vec<usize> = (0..hashes.len()).filter(|i| !out[*i]).collect();
        if missing.is_empty() {
            return Ok(out);
        }
        let Some(index) = self.index.lock().as_ref().map(|(_, _, c)| c.clone()) else {
            return Ok(out);
        };
        let raw: Vec<&[u8]> = missing.iter().map(|i| &hashes[*i].0[..]).collect();
        let p = index.probe_raw(&raw).await?;
        for (i, hit) in missing.into_iter().zip(p.hits) {
            out[i] = hit.is_some();
        }
        Ok(out)
    }

    /// Where each blob is: the location cache, else one coalesced `probe_raw` for all missing.
    pub async fn locate(&self, hashes: &[Key]) -> Result<Vec<Option<BlobLoc>>> {
        let mut out: Vec<Option<BlobLoc>> = {
            let cache = self.locations.lock();
            hashes.iter().map(|k| cache.get(k).cloned()).collect()
        };
        let missing: Vec<usize> = (0..hashes.len()).filter(|i| out[*i].is_none()).collect();
        if missing.is_empty() {
            return Ok(out);
        }
        let Some(index) = self.index.lock().as_ref().map(|(_, _, c)| c.clone()) else {
            return Ok(out);
        };
        let missing_keys: Vec<Key> = missing.iter().map(|i| hashes[*i]).collect();
        struct ResetLocate<'a>(&'a Mutex<LocateQueue>);
        impl Drop for ResetLocate<'_> {
            fn drop(&mut self) {
                let mut q = self.0.lock();
                if q.running {
                    q.running = false;
                    q.pending.clear();
                }
            }
        }
        loop {
            let (tx, rx) = oneshot::channel();
            let leader = {
                let mut q = self.locate_queue.lock();
                q.pending.push((missing_keys.clone(), tx));
                if !q.running {
                    q.running = true;
                    true
                } else {
                    false
                }
            };
            if leader {
                let _reset = ResetLocate(&self.locate_queue);
                tokio::task::yield_now().await;
                if self.store.local.is_none() {
                    tokio::time::sleep(Duration::from_millis(3)).await;
                }
                loop {
                    let batch = {
                        let mut q = self.locate_queue.lock();
                        if q.pending.is_empty() {
                            q.running = false;
                            break;
                        }
                        std::mem::take(&mut q.pending)
                    };
                    let mut unique: Vec<Key> = {
                        let cache = self.locations.lock();
                        batch
                            .iter()
                            .flat_map(|(ks, _)| ks.iter().copied())
                            .filter(|k| !cache.contains_key(k))
                            .collect()
                    };
                    unique.sort_unstable();
                    unique.dedup();
                    let res = if unique.is_empty() {
                        Ok(())
                    } else {
                        let raw: Vec<&[u8]> = unique.iter().map(|k| &k.0[..]).collect();
                        match index.probe_raw(&raw).await {
                            Ok(p) => match loc_columns(&p.values) {
                                Ok((packs, offs, lens)) => {
                                    let mut cache = self.locations.lock();
                                    for (j, key) in unique.iter().enumerate() {
                                        if let Some(r) = p.hits[j] {
                                            let r = r as usize;
                                            let loc = BlobLoc {
                                                pack: packs.value(r).to_string(),
                                                offset: offs.value(r),
                                                len: lens.value(r),
                                            };
                                            remember(&mut cache, *key, loc);
                                        }
                                    }
                                    Ok(())
                                }
                                Err(e) => Err(e),
                            },
                            Err(e) => Err(e),
                        }
                    };
                    match res {
                        Ok(()) => {
                            for (_, wtx) in batch {
                                let _ = wtx.send(Ok(()));
                            }
                        }
                        Err(e) => {
                            for (_, wtx) in batch {
                                let _ = wtx.send(Err(clone_store_err(&e)));
                            }
                        }
                    }
                }
            }
            match rx.await {
                Ok(res) => {
                    res?;
                    break;
                }
                Err(_) => continue,
            }
        }
        let cache = self.locations.lock();
        for i in missing {
            out[i] = cache.get(&hashes[i]).cloned();
        }
        Ok(out)
    }

    /// Adds rows (hash, pack, offset, len) to the location cache (first row wins, spec 5.59).
    pub fn learn(&self, rows: &RecordBatch) {
        self.learn_rows(rows, false);
    }

    /// Removes collected hashes from the in-memory location cache.
    pub fn forget(&self, hashes: &[Key]) {
        let mut cache = self.locations.lock();
        for k in hashes {
            cache.remove(k);
        }
    }

    fn learn_written(&self, rows: &RecordBatch) {
        self.learn_rows(rows, true);
    }

    fn learn_rows(&self, rows: &RecordBatch, overwrite: bool) {
        let Some(hash) = rows
            .column_by_name(HASH)
            .map(|c| c.as_fixed_size_binary().clone())
        else {
            return;
        };
        let Ok((packs, offs, lens)) = loc_columns(rows) else {
            return;
        };
        let mut cache = self.locations.lock();
        for i in 0..rows.num_rows() {
            if hash.is_null(i) || hash.value_length() != 32 {
                continue;
            }
            let mut k = [0u8; 32];
            k.copy_from_slice(hash.value(i));
            if overwrite || !cache.contains_key(&Key(k)) {
                let loc = BlobLoc {
                    pack: packs.value(i).to_string(),
                    offset: offs.value(i),
                    len: lens.value(i),
                };
                remember(&mut cache, Key(k), loc);
            }
        }
    }

    /// The `Pipe<BlobFetch>` of spec 3 "Links".
    /// plan gap: takes `self: &Arc<Self>` (`BlobFetch` holds an `Arc<Blobs>`).
    pub fn fetch(self: &Arc<Self>, peers: &[String]) -> Pipe<BlobFetch> {
        let f = Arc::new(BlobFetch {
            peers: peers.to_vec(),
            peer: self.peer.clone(),
            blobs: self.clone(),
        });
        Pipe::new(
            Arc::new(move || {
                let f = f.clone();
                async move { Ok(f) }.boxed()
            }),
            PipeOpts {
                window: Window::Bytes {
                    floor: 0,
                    cap: u64::MAX,
                },
                retry: Retry::STORE,
                start: None,
                stripe: true,
                link: "BlobFetch",
            },
        )
    }

    /// The node disk cache path of a blob; `NotFound` when it is not cached.
    pub async fn path(&self, hash: &Key) -> Result<PathBuf> {
        let p = self.blob_dir().join(hash.to_hex());
        if tokio::fs::try_exists(&p).await? {
            self.store.cache.touch_file(&p);
            Ok(p)
        } else {
            Err(Error::NotFound(format!("blob {hash} in the disk cache")))
        }
    }

    /// Keeps blob bytes in `blobs/<hash>` of the disk cache, through `BlockCache::reserve`.
    pub async fn cache(&self, hash: &Key, bytes: &[u8]) -> Result<PathBuf> {
        let dir = self.blob_dir();
        let p = dir.join(hash.to_hex());
        if tokio::fs::try_exists(&p).await? {
            self.store.cache.touch_file(&p);
            return Ok(p);
        }
        let reserved = self.store.cache.reserve(bytes.len() as u64).await?;
        tokio::fs::create_dir_all(&dir).await?;
        let tmp = dir.join(format!(".{}.{}", hash.to_hex(), new_uuid()));
        tokio::fs::write(&tmp, bytes).await?;
        tokio::fs::rename(&tmp, &p).await?;
        reserved.keep_at(p.clone());
        Ok(p)
    }

    /// Keeps an on-disk file in `blobs/<hash>` of the disk cache (hard link or copy).
    pub async fn cache_file(&self, hash: &Key, src: &Path) -> Result<PathBuf> {
        let dir = self.blob_dir();
        let p = dir.join(hash.to_hex());
        if tokio::fs::try_exists(&p).await? {
            self.store.cache.touch_file(&p);
            return Ok(p);
        }
        let size = tokio::fs::metadata(src).await?.len();
        let reserved = self.store.cache.reserve(size).await?;
        tokio::fs::create_dir_all(&dir).await?;
        let tmp = dir.join(format!(".{}.{}", hash.to_hex(), new_uuid()));
        if tokio::fs::hard_link(src, &tmp).await.is_err() {
            tokio::fs::copy(src, &tmp).await?;
        }
        if let Err(e) = tokio::fs::rename(&tmp, &p).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            if tokio::fs::try_exists(&p).await? {
                return Ok(p);
            }
            return Err(e.into());
        }
        reserved.keep_at(p.clone());
        Ok(p)
    }

    /// Marks blobs as kept across jobs (`disk_cache=True` tables, call values, code bundles).
    pub fn keep(&self, hashes: &[Key]) {
        self.kept.lock().extend(hashes.iter().copied());
    }

    /// Removes cached blobs not marked `keep` once no job of the project is running.
    pub fn release_transient(&self) -> Result<u64> {
        let dir = self.blob_dir();
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return Ok(0);
        };
        let kept = self.kept.lock().clone();
        let mut freed = 0u64;
        for e in entries.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if name.starts_with('.') {
                continue;
            }
            if Key::from_hex(&name).is_some_and(|k| kept.contains(&k)) {
                continue;
            }
            let path = e.path();
            let Ok(meta) = e.metadata() else { continue };
            if !meta.is_file() {
                continue;
            }
            match std::fs::remove_file(&path) {
                Ok(()) => {
                    self.store.cache.forget_file(&path);
                    freed += meta.len();
                    let mut unpacked = path.as_os_str().to_owned();
                    unpacked.push(".d");
                    let _ = std::fs::remove_dir_all(PathBuf::from(unpacked));
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
            }
        }
        if freed > 0 {
            self.store.cache.unhold(freed);
        }
        Ok(freed)
    }

    /// Tries peers before consulting `blobs.lance` (producers announce blobs before commit).
    pub async fn fetch_from_peers(&self, peers: &[String], hash: &Key) -> Option<PathBuf> {
        if let Ok(p) = self.path(hash).await {
            return Some(p);
        }
        let peer_impl = self.peer.as_ref()?;
        let chunk = BLOB_CHUNK as u64;
        for peer in peers {
            let first = match peer_impl
                .fetch(
                    peer,
                    &BlobRange {
                        hash: *hash,
                        loc: None,
                        offset: 0,
                        len: chunk,
                    },
                )
                .await
            {
                Ok(b) => b,
                Err(e) => {
                    tracing::debug!(peer, hash = %hash, "peer blob fetch: {e}");
                    continue;
                }
            };
            if (first.len() as u64) < chunk {
                if let Ok(p) = self.cache(hash, &first).await {
                    return Some(p);
                }
                continue;
            }
            let dir = self.blob_dir();
            if tokio::fs::create_dir_all(&dir).await.is_err() {
                continue;
            }
            let tmp = dir.join(format!(".{}.{}", hash.to_hex(), new_uuid()));
            let streamed = async {
                use tokio::io::AsyncWriteExt;
                let mut f = tokio::fs::File::create(&tmp).await?;
                f.write_all(&first).await?;
                let mut offset = first.len() as u64;
                loop {
                    let b = peer_impl
                        .fetch(
                            peer,
                            &BlobRange {
                                hash: *hash,
                                loc: None,
                                offset,
                                len: chunk,
                            },
                        )
                        .await?;
                    if b.is_empty() {
                        break;
                    }
                    f.write_all(&b).await?;
                    offset += b.len() as u64;
                    if (b.len() as u64) < chunk {
                        break;
                    }
                }
                f.flush().await?;
                Ok::<u64, Error>(offset)
            }
            .await;
            let Ok(total) = streamed else {
                let _ = tokio::fs::remove_file(&tmp).await;
                continue;
            };
            let dest = dir.join(hash.to_hex());
            let Ok(reserved) = self.store.cache.reserve(total).await else {
                let _ = tokio::fs::remove_file(&tmp).await;
                continue;
            };
            if tokio::fs::rename(&tmp, &dest).await.is_ok() {
                reserved.keep_at(dest.clone());
                return Some(dest);
            }
            let _ = tokio::fs::remove_file(&tmp).await;
            if tokio::fs::try_exists(&dest).await.unwrap_or(false) {
                return Some(dest);
            }
        }
        None
    }

    /// spec 5.66: GETs each pack range of `hashes` and PUTs packs (≤ `SMALL_PACK` each)
    /// into `to`'s root. Returns the concatenated `blobs.lance` rows of every written pack so
    /// the caller can commit them to `to`'s `blobs.lance`.
    pub async fn copy_into(&self, to: &Blobs, hashes: &[Key]) -> Result<Option<RecordBatch>> {
        if hashes.is_empty() {
            return Ok(None);
        }
        let locs = self.locate(hashes).await?;
        let gone: Vec<String> = hashes
            .iter()
            .zip(&locs)
            .filter(|(_, l)| l.is_none())
            .map(|(k, _)| k.to_hex())
            .collect();
        if !gone.is_empty() {
            return Err(Error::BlobGone { ids: gone });
        }
        let want: Vec<(ObjectPath, Range<u64>, Key)> = hashes
            .iter()
            .zip(locs)
            .filter_map(|(k, l)| {
                l.map(|l| (ObjectPath::from(l.pack), l.offset..l.offset + l.len, *k))
            })
            .collect();
        let mut keys: Vec<Key> = Vec::new();
        let mut values: Vec<Bytes> = Vec::new();
        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut held = 0u64;
        for s in spans(want) {
            let b = self.get_exact(&s.path, s.range.clone()).await?;
            for (k, r) in s.parts {
                let at = (r.start - s.range.start) as usize..(r.end - s.range.start) as usize;
                held += r.end - r.start;
                keys.push(k);
                values.push(b.slice(at));
            }
            if held >= SMALL_PACK {
                if let Some(batch) = flush(to, &mut keys, &mut values).await? {
                    batches.push(batch);
                }
                held = 0;
            }
        }
        if let Some(batch) = flush(to, &mut keys, &mut values).await? {
            batches.push(batch);
        }
        if batches.is_empty() {
            Ok(None)
        } else {
            Ok(Some(
                arrow::compute::concat_batches(&blobs_schema(), &batches).map_err(Error::storage)?,
            ))
        }
    }

    /// gc: removes dead `blobs.lance` rows older than `older_than` (hashes absent from `live`)
    /// and repacks pack objects whose live share fell under half (UD050). Returns the deletes
    /// and repacked rows to commit to `blobs.lance`, plus the `live_packs` key set for pack
    /// object sweeping.
    pub async fn prune(
        &self,
        blobs_head: &Head,
        live: KeySet,
        older_than: SystemTime,
    ) -> Result<PrunePlan> {
        let cutoff_ms = older_than
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let ds = &blobs_head.dataset;
        let mut scan = ds.scan();
        scan.project(&[HASH, PACK, OFFSET, LEN, WRITTEN])
            .map_err(lance_err)?;
        scan.with_row_address();
        let mut stream = scan.try_into_stream().await.map_err(lance_err)?;

        #[derive(Clone)]
        struct Entry {
            hash: Key,
            pack: String,
            offset: u64,
            len: u64,
            written: i64,
            addr: u64,
        }
        let mut entries: Vec<Entry> = Vec::new();
        let mut candidates = KeySet::new(KEYSET_CAP);
        while let Some(b) = stream.try_next().await.map_err(lance_err)? {
            let (Some(hcol), Some(pcol), Some(ocol), Some(lcol), Some(wcol), Some(acol)) = (
                b.column_by_name(HASH),
                b.column_by_name(PACK),
                b.column_by_name(OFFSET),
                b.column_by_name(LEN),
                b.column_by_name(WRITTEN),
                b.column_by_name(lance_core::ROW_ADDR),
            ) else {
                continue;
            };
            let hashes = hcol.as_fixed_size_binary();
            let packs = pcol.as_string::<i32>();
            let offs = ocol.as_primitive::<UInt64Type>();
            let lens = lcol.as_primitive::<UInt64Type>();
            let writtens = wcol.as_primitive::<Int64Type>();
            let addrs = acol.as_primitive::<UInt64Type>();
            for i in 0..b.num_rows() {
                if hashes.is_null(i) || hashes.value_length() != 32 {
                    continue;
                }
                let mut k = [0u8; 32];
                k.copy_from_slice(hashes.value(i));
                let key = Key(k);
                candidates.push(key)?;
                entries.push(Entry {
                    hash: key,
                    pack: packs.value(i).to_string(),
                    offset: offs.value(i),
                    len: lens.value(i),
                    written: writtens.value(i),
                    addr: addrs.value(i),
                });
            }
        }
        let dead_set: std::collections::HashSet<Key> =
            missing_from(candidates, live)?.into_iter().collect();

        // Group by pack to decide dead deletes and <50% live-share repacks (UD050).
        let mut by_pack: HashMap<String, Vec<Entry>> = HashMap::new();
        for e in entries {
            by_pack.entry(e.pack.clone()).or_default().push(e);
        }

        let mut del_map: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
        let mut dead_blobs = 0u64;
        let mut repack_want: Vec<(ObjectPath, Range<u64>, Key)> = Vec::new();
        let mut live_packs = KeySet::new(KEYSET_CAP);

        for (pack, rows) in by_pack {
            let mut total_bytes = 0u64;
            let mut live_bytes = 0u64;
            let mut pack_live: Vec<Entry> = Vec::new();
            let mut pack_dead: Vec<Entry> = Vec::new();
            for e in rows {
                total_bytes += e.len;
                let removable = dead_set.contains(&e.hash) && e.written <= cutoff_ms;
                if removable {
                    pack_dead.push(e);
                } else {
                    live_bytes += e.len;
                    pack_live.push(e);
                }
            }
            for d in &pack_dead {
                dead_blobs += 1;
                del_map
                    .entry(d.addr >> 32)
                    .or_default()
                    .push((d.addr & 0xFFFF_FFFF) as u32);
            }
            if pack_live.is_empty() {
                // Entire pack is dead (and past cutoff): no live rows keep this pack.
                continue;
            }
            if !pack_dead.is_empty() && live_bytes * 2 < total_bytes {
                // Live share fell under half: repack surviving blobs and delete old rows.
                for l in pack_live {
                    repack_want.push((
                        ObjectPath::from(l.pack),
                        l.offset..l.offset + l.len,
                        l.hash,
                    ));
                    del_map
                        .entry(l.addr >> 32)
                        .or_default()
                        .push((l.addr & 0xFFFF_FFFF) as u32);
                }
            } else {
                live_packs.push(crate::gc::file_key(&pack))?;
            }
        }

        // Write repacked packs into this store and keep their pack paths live.
        let mut new_batches: Vec<RecordBatch> = Vec::new();
        if !repack_want.is_empty() {
            let mut keys: Vec<Key> = Vec::new();
            let mut values: Vec<Bytes> = Vec::new();
            let mut held = 0u64;
            for s in spans(repack_want) {
                let b = self.get_exact(&s.path, s.range.clone()).await?;
                for (k, r) in s.parts {
                    let at = (r.start - s.range.start) as usize..(r.end - s.range.start) as usize;
                    held += r.end - r.start;
                    keys.push(k);
                    values.push(b.slice(at));
                }
                if held >= SMALL_PACK {
                    if let Some(batch) = flush(self, &mut keys, &mut values).await? {
                        if let Some(p) = batch
                            .column_by_name(PACK)
                            .and_then(|c| c.as_string_opt::<i32>())
                            .and_then(|s| (!s.is_empty()).then(|| s.value(0)))
                        {
                            live_packs.push(crate::gc::file_key(p))?;
                        }
                        new_batches.push(batch);
                    }
                    held = 0;
                }
            }
            if let Some(batch) = flush(self, &mut keys, &mut values).await? {
                if let Some(p) = batch
                    .column_by_name(PACK)
                    .and_then(|c| c.as_string_opt::<i32>())
                    .and_then(|s| (!s.is_empty()).then(|| s.value(0)))
                {
                    live_packs.push(crate::gc::file_key(p))?;
                }
                new_batches.push(batch);
            }
        }

        let deletes = del_map
            .into_iter()
            .map(|(frag, mut offsets)| {
                offsets.sort_unstable();
                offsets.dedup();
                FragmentDeletes {
                    fragment: FragmentRef::Id(frag),
                    offsets,
                }
            })
            .collect();
        let appends = if new_batches.is_empty() {
            None
        } else {
            Some(
                arrow::compute::concat_batches(&blobs_schema(), &new_batches)
                    .map_err(Error::storage)?,
            )
        };
        Ok(PrunePlan {
            deletes,
            appends,
            dead_blobs,
            live_packs,
        })
    }

    /// plan gap: `BlockCache::dir` allows only `graphs` and `spill`; blobs sit beside them.
    fn blob_dir(&self) -> PathBuf {
        let graphs = self.store.cache.dir("graphs");
        graphs
            .parent()
            .map(|p| p.join("blobs"))
            .unwrap_or_else(|| graphs.join("blobs"))
    }

    /// One GET of exactly `range` on the raw client (never `Cached`, dedup H22).
    async fn get_exact(&self, path: &ObjectPath, range: Range<u64>) -> Result<Bytes> {
        let opts = GetOptions {
            range: Some(GetRange::Bounded(range)),
            ..Default::default()
        };
        let r = self
            .store
            .object_store
            .get_opts(path, opts)
            .await
            .map_err(store_err)?;
        r.bytes().await.map_err(store_err)
    }

    /// Coalesces concurrent pack reads ≤ `BLOB_CHUNK` into one ranged GET per contiguous run
    /// of a pack, dispatching distinct spans concurrently for read-ahead.
    async fn get_coalesced(self: &Arc<Self>, path: ObjectPath, range: Range<u64>) -> Result<Bytes> {
        if range.start >= range.end {
            return Ok(Bytes::new());
        }
        if range.end - range.start > BLOB_CHUNK as u64 {
            return self.get_exact(&path, range).await;
        }
        let (tx, rx) = oneshot::channel();
        let spawn = {
            let mut q = self.read_queue.lock();
            q.pending.push(ReadWaiter { path, range, tx });
            if !q.scheduled {
                q.scheduled = true;
                true
            } else {
                false
            }
        };
        if spawn {
            let blobs = self.clone();
            tokio::spawn(async move {
                blobs.flush_reads().await;
            });
        }
        rx.await
            .map_err(|_| Error::Storage("blob read coalescer cancelled".into()))?
    }

    async fn flush_reads(self: Arc<Self>) {
        tokio::task::yield_now().await;
        if self.store.local.is_none() {
            let mut prev = self.read_queue.lock().pending.len();
            for _ in 0..4 {
                tokio::time::sleep(Duration::from_millis(4)).await;
                let now = self.read_queue.lock().pending.len();
                if now == prev {
                    break;
                }
                prev = now;
            }
        }
        let batch = {
            let mut q = self.read_queue.lock();
            q.scheduled = false;
            std::mem::take(&mut q.pending)
        };
        for span in coalesce_reads(batch) {
            let blobs = self.clone();
            tokio::spawn(async move {
                let Ok(_permit) = blobs.read_slots.clone().acquire_owned().await else {
                    return;
                };
                match blobs.get_exact(&span.path, span.range.clone()).await {
                    Ok(bytes) => {
                        let expected = (span.range.end - span.range.start) as usize;
                        if bytes.len() < expected {
                            let msg = format!(
                                "{}: short read {} < {expected} bytes for {:?}",
                                span.path,
                                bytes.len(),
                                span.range
                            );
                            for (_, tx) in span.waiters {
                                let _ = tx.send(Err(Error::Storage(msg.clone())));
                            }
                            return;
                        }
                        for (r, tx) in span.waiters {
                            let at = (r.start - span.range.start) as usize
                                ..(r.end - span.range.start) as usize;
                            let _ = tx.send(Ok(bytes.slice(at)));
                        }
                    }
                    Err(e) => {
                        for (_, tx) in span.waiters {
                            let _ = tx.send(Err(clone_store_err(&e)));
                        }
                    }
                }
            });
        }
    }
}

impl PipeSend for BlobFetch {
    type Req = BlobRange;
    type Resp = Bytes;

    fn bytes(&self, req: &BlobRange) -> u64 {
        req.len
    }

    /// Peers first; else `locate` and one GET of exactly the span on the raw client, kept
    /// in `blobs/<hash>` when it is the whole blob.
    fn send<'a>(&'a self, _key: u64, req: &'a BlobRange) -> BoxFuture<'a, Result<Bytes>> {
        async move {
            if let Some(p) = &self.peer {
                for peer in &self.peers {
                    match p.fetch(peer, req).await {
                        Ok(b) => return Ok(b),
                        Err(e) => tracing::debug!(peer, hash = %req.hash, "peer blob fetch: {e}"),
                    }
                }
            }
            let loc = match &req.loc {
                Some(l) => l.clone(),
                None => self
                    .blobs
                    .locate(&[req.hash])
                    .await?
                    .pop()
                    .flatten()
                    .ok_or_else(|| Error::BlobGone {
                        ids: vec![req.hash.to_hex()],
                    })?,
            };
            let start = loc.offset + req.offset;
            let b = self
                .blobs
                .get_coalesced(ObjectPath::from(loc.pack.clone()), start..start + req.len)
                .await?;
            if req.offset == 0 {
                tracing::info!(
                    target: "fg_node::blobs",
                    hash = %req.hash,
                    "blob from the object store"
                );
            }
            if req.offset == 0
                && req.len == loc.len
                && let Err(e) = self.blobs.cache(&req.hash, &b).await
            {
                tracing::warn!(hash = %req.hash, "caching a fetched blob: {e}");
            }
            Ok(b)
        }
        .boxed()
    }
}

/// `blobs.lance` schema (§4.4 rows).
pub fn blobs_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(HASH, DataType::FixedSizeBinary(32), false),
        Field::new(PACK, DataType::Utf8, false),
        Field::new(OFFSET, DataType::UInt64, false),
        Field::new(LEN, DataType::UInt64, false),
        Field::new(WRITTEN, DataType::Int64, false),
    ]))
}

struct Span {
    path: ObjectPath,
    range: Range<u64>,
    parts: Vec<(Key, Range<u64>)>,
}

struct ReadSpan {
    path: ObjectPath,
    range: Range<u64>,
    waiters: Vec<(Range<u64>, oneshot::Sender<Result<Bytes>>)>,
}

fn coalesce_reads(mut waiters: Vec<ReadWaiter>) -> Vec<ReadSpan> {
    waiters.sort_by(|a, b| (&a.path, a.range.start, a.range.end).cmp(&(&b.path, b.range.start, b.range.end)));
    let mut out: Vec<(ReadSpan, u64)> = Vec::new();
    for w in waiters {
        let len = w.range.end - w.range.start;
        if let Some((s, wanted)) = out.last_mut()
            && s.path == w.path
        {
            if w.range.start < s.range.end {
                let new_end = s.range.end.max(w.range.end);
                if new_end - s.range.start <= BLOB_CHUNK as u64 {
                    *wanted += w.range.end.saturating_sub(s.range.end);
                    s.range.end = new_end;
                    s.waiters.push((w.range, w.tx));
                    continue;
                }
            } else {
                let read = w.range.end - s.range.start;
                let want = *wanted + len;
                if read <= BLOB_CHUNK as u64 && 2 * (read - want) <= want {
                    s.range.end = w.range.end;
                    *wanted = want;
                    s.waiters.push((w.range, w.tx));
                    continue;
                }
            }
        }
        let range = w.range.clone();
        out.push((
            ReadSpan {
                path: w.path,
                range,
                waiters: vec![(w.range, w.tx)],
            },
            len,
        ));
    }
    out.into_iter().map(|(s, _)| s).collect()
}

fn clone_store_err(e: &Error) -> Error {
    match e {
        Error::NotFound(m) => Error::NotFound(m.clone()),
        Error::Transient { status, message } => Error::Transient {
            status: *status,
            message: message.clone(),
        },
        Error::BlobGone { ids } => Error::BlobGone { ids: ids.clone() },
        other => Error::Storage(other.to_string()),
    }
}

/// Runs of one pack ≤ `BLOB_CHUNK`: neighbours share a read while the gap bytes are at most
/// half the blob bytes (a larger blob is read alone; kept from today's `spans`).
fn spans(mut blobs: Vec<(ObjectPath, Range<u64>, Key)>) -> Vec<Span> {
    blobs.sort_by(|a, b| (&a.0, a.1.start).cmp(&(&b.0, b.1.start)));
    let mut out: Vec<(Span, u64)> = Vec::new();
    for (path, at, key) in blobs {
        let len = at.end - at.start;
        if let Some((s, wanted)) = out.last_mut()
            && s.path == path
            && at.start >= s.range.end
        {
            let (read, w) = (at.end - s.range.start, *wanted + len);
            if read <= BLOB_CHUNK as u64 && 2 * (read - w) <= w {
                s.range.end = at.end;
                *wanted = w;
                s.parts.push((key, at));
                continue;
            }
        }
        out.push((
            Span {
                path,
                range: at.clone(),
                parts: vec![(key, at)],
            },
            len,
        ));
    }
    out.into_iter().map(|(s, _)| s).collect()
}

fn rows(pack: &str, blobs: &[(Key, u64, u64)], written: i64) -> Result<RecordBatch> {
    let hash =
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(blobs.iter().map(|b| Some(b.0.0)), 32)
            .map_err(Error::storage)?;
    let n = blobs.len();
    RecordBatch::try_new(
        blobs_schema(),
        vec![
            Arc::new(hash),
            Arc::new(StringArray::from(vec![pack; n])),
            Arc::new(UInt64Array::from_iter_values(blobs.iter().map(|b| b.1))),
            Arc::new(UInt64Array::from_iter_values(blobs.iter().map(|b| b.2))),
            Arc::new(Int64Array::from(vec![written; n])),
        ],
    )
    .map_err(Error::storage)
}

fn loc_columns(b: &RecordBatch) -> Result<(&StringArray, &UInt64Array, &UInt64Array)> {
    let col = |n: &str| {
        b.column_by_name(n)
            .ok_or_else(|| Error::Storage(format!("blobs.lance rows without {n}")))
    };
    let packs = col(PACK)?
        .as_string_opt::<i32>()
        .ok_or_else(|| Error::Storage("blobs.lance pack is not utf8".into()))?;
    let offs = col(OFFSET)?
        .as_primitive_opt::<UInt64Type>()
        .ok_or_else(|| Error::Storage("blobs.lance offset is not u64".into()))?;
    let lens = col(LEN)?
        .as_primitive_opt::<UInt64Type>()
        .ok_or_else(|| Error::Storage("blobs.lance len is not u64".into()))?;
    Ok((packs, offs, lens))
}

fn remember(cache: &mut HashMap<Key, BlobLoc>, k: Key, loc: BlobLoc) {
    if cache.len() >= LOCATIONS_CAP {
        cache.clear();
    }
    cache.insert(k, loc);
}

async fn flush(
    to: &Blobs,
    keys: &mut Vec<Key>,
    values: &mut Vec<Bytes>,
) -> Result<Option<RecordBatch>> {
    if keys.is_empty() {
        return Ok(None);
    }
    let hashes =
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(keys.iter().map(|k| Some(k.0)), 32)
            .map_err(Error::storage)?;
    let blobs = LargeBinaryArray::from_iter_values(values.iter().map(|b| b.as_ref()));
    let (_, batch) = to.put_pack(&hashes, &blobs).await?;
    keys.clear();
    values.clear();
    Ok(Some(batch))
}

/// Columns of `schema` that hold blob references (directly or nested inside Struct/List).
pub(crate) fn blob_columns(schema: &Schema) -> Vec<String> {
    schema
        .fields()
        .iter()
        .filter(|f| !crate::tables::columns::is_internal(f.name()) && crate::refs::has_blob_fields(f))
        .map(|f| f.name().clone())
        .collect()
}

/// Scans only the blob-bearing columns of `fragments` in `ds` and pushes every referenced blob
/// hash into `out`. Tables without blob columns or with no fragments cost zero scans.
pub(crate) async fn blobs_of_fragments(
    ds: &Dataset,
    fragments: Vec<lance_table::format::Fragment>,
    out: &mut KeySet,
) -> Result<()> {
    if fragments.is_empty() {
        return Ok(());
    }
    let schema = Schema::from(ds.schema());
    let cols = blob_columns(&schema);
    if cols.is_empty() {
        return Ok(());
    }
    let mut scan = ds.scan();
    scan.with_fragments(fragments);
    scan.project(&cols).map_err(lance_err)?;
    let mut stream = scan.try_into_stream().await.map_err(lance_err)?;
    let mut batch_keys = Vec::new();
    while let Some(b) = stream.try_next().await.map_err(lance_err)? {
        batch_keys.clear();
        crate::refs::batch_blobs(&b, &mut batch_keys);
        for k in &batch_keys {
            out.push(*k)?;
        }
    }
    Ok(())
}

/// Scans only the blob-bearing columns of `ds` and pushes every referenced blob hash into `out`.
/// Tables without blob columns cost zero scans.
pub(crate) async fn blobs_of_dataset(ds: &Dataset, out: &mut KeySet) -> Result<()> {
    blobs_of_fragments(ds, ds.fragments().as_ref().clone(), out).await
}

fn empty_pack() -> PackFile {
    PackFile {
        name: String::new(),
        path: String::new(),
        hashes: Vec::new(),
        bytes: 0,
    }
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}
