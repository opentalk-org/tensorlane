//! Op caches and `blobs.lance` as indexed key tables (spec 5.31, 5.32, 5.38, dedup D21), and
//! the one index probe every keyed read uses (dedup D18).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StringArray, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use fg_core::{Error, Result, StoredKey};
use fg_protocol::{Body, BodyIdx, CacheHead, IndexPages};
use futures::{StreamExt, TryStreamExt};
use lance::Dataset;
use lance::deps::datafusion::common::ScalarValue;
use lance::index::DatasetIndexExt;
use lance_index::IndexType;
use lance_index::scalar::ScalarIndexParams;
use object_store::GetOptions;

use crate::commit::{CommitBatch, IndexDelta, Maintenance};
use crate::disk::IdPages;
use crate::lance_err;
use crate::layout::Store;
use crate::tables::columns::{key_at, key_type};
use crate::tables::indexes::{DELTA_ROWS, HashFilter, MAX_SEGMENTS};

pub const CACHE_KEY: &str = "__fg_key";
pub const CACHE_INDEX: &str = "__fg_key_idx";
pub(crate) const ENTRY_TABLE: &str = "__fg_table";
pub(crate) const ENTRY_COLUMN: &str = "__fg_column";
pub(crate) const ENTRY_ROW: &str = "_id";
pub(crate) const ENTRY_JOB: &str = "_job";
pub(crate) const ENTRY_INDEX: &str = "__fg_index";
/// Keys per page of the key index: a page is ~10 KB, one round trip.
pub const KEYS_PER_PAGE: u64 = 512;

const CACHE_VALUES: &[&str] = &[CACHE_KEY, "value", ENTRY_INDEX];
const BLOB_VALUES: &[&str] = &["pack", "offset", "len"];
const UNINDEXED_SCAN_CONCURRENCY: usize = 16;
/// Max in-memory bytes for cached `blobs.lance` per-segment `HashFilter`s (256 MiB ≈ 134M blobs).
const HASH_FILTER_MEM_CAP: usize = 256 << 20;
/// Max concurrent one-time `hash` column scans when building `HashFilter`s for legacy segments.
const HASH_FILTER_BUILD_CONCURRENCY: usize = 4;

/// Incremental per-fragment cache of 32-byte unindexed keys for `blobs.lance`, shared across
/// `blobs.set_head()` version bumps so adding one fragment never re-scans all up-to-64
/// unindexed fragments.
#[derive(Default)]
pub(crate) struct UnindexedFragCache {
    /// fragment_id -> (deletion_file_read_version, keys + rowaddrs of that fragment)
    frags: parking_lot::Mutex<HashMap<u64, (Option<u64>, Vec<([u8; 32], u64)>)>>,
}

impl UnindexedFragCache {
    #[cfg(test)]
    pub(crate) fn cached_fragments(&self) -> usize {
        self.frags.lock().len()
    }
}

#[derive(Default)]
struct HashFilterLru {
    next_seq: u64,
    bytes: usize,
    by_seq: BTreeMap<u64, String>,
    entries: HashMap<String, (Arc<HashFilter>, u64)>,
}

impl HashFilterLru {
    fn get(&mut self, seg: &str) -> Option<Arc<HashFilter>> {
        let (f, seq) = self.entries.get_mut(seg)?;
        let old = *seq;
        let next = self.next_seq;
        self.next_seq += 1;
        *seq = next;
        let out = Arc::clone(f);
        self.by_seq.remove(&old);
        self.by_seq.insert(next, seg.to_string());
        Some(out)
    }

    fn insert(&mut self, seg: String, filter: Arc<HashFilter>) {
        let len = filter.byte_len();
        if let Some((old_f, old_seq)) = self.entries.remove(&seg) {
            self.bytes = self.bytes.saturating_sub(old_f.byte_len());
            self.by_seq.remove(&old_seq);
        }
        while self.bytes.saturating_add(len) > HASH_FILTER_MEM_CAP && !self.by_seq.is_empty() {
            if let Some((&oldest_seq, oldest_seg)) = self.by_seq.iter().next() {
                let oldest_seg = oldest_seg.clone();
                self.by_seq.remove(&oldest_seq);
                if let Some((evicted, _)) = self.entries.remove(&oldest_seg) {
                    self.bytes = self.bytes.saturating_sub(evicted.byte_len());
                }
            }
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        self.bytes = self.bytes.saturating_add(len);
        self.by_seq.insert(seq, seg.clone());
        self.entries.insert(seg, (filter, seq));
    }
}

/// Bounded in-memory + disk cache of per-segment `HashFilter`s for `blobs.lance` `hash_idx`.
/// Loads `_fg/hashbloom/<seg>.bin` on first probe; for legacy segments lacking a sidecar,
/// builds the filter once in the background from the segment's `hash` column and persists it
/// under `<cache_root>/hashbloom/<seg>.bin`.
pub(crate) struct HashFilterCache {
    store: Arc<Store>,
    lru: parking_lot::Mutex<HashFilterLru>,
    loading: parking_lot::Mutex<HashSet<String>>,
    build_slots: Arc<tokio::sync::Semaphore>,
    done: tokio::sync::Notify,
}

impl HashFilterCache {
    pub(crate) fn new(store: Arc<Store>) -> Arc<Self> {
        Arc::new(HashFilterCache {
            store,
            lru: parking_lot::Mutex::default(),
            loading: parking_lot::Mutex::default(),
            build_slots: Arc::new(tokio::sync::Semaphore::new(HASH_FILTER_BUILD_CONCURRENCY)),
            done: tokio::sync::Notify::new(),
        })
    }

    fn dir(&self) -> PathBuf {
        let idpages = self.store.cache.dir("idpages");
        idpages
            .parent()
            .map(|p| p.join("hashbloom"))
            .unwrap_or_else(|| idpages.join("hashbloom"))
    }

    /// Returns the cached filter if ready in RAM, otherwise kicks off a single-flight background
    /// load/build for `meta` and returns `None` immediately so probes never stall on startup.
    pub(crate) fn get_or_spawn(
        self: &Arc<Self>,
        ds: &Dataset,
        meta: &lance_table::format::IndexMetadata,
    ) -> Option<Arc<HashFilter>> {
        let seg = meta.uuid.to_string();
        if let Some(f) = self.lru.lock().get(&seg) {
            return Some(f);
        }
        {
            let mut loading = self.loading.lock();
            if !loading.insert(seg.clone()) {
                return None;
            }
        }
        let me = Arc::clone(self);
        let ds = ds.clone();
        let fragments: Option<Vec<u64>> = meta
            .fragment_bitmap
            .as_ref()
            .map(|bm| bm.iter().map(u64::from).collect());
        tokio::spawn(async move {
            struct Clear<'a>(&'a HashFilterCache, String);
            impl Drop for Clear<'_> {
                fn drop(&mut self) {
                    self.0.loading.lock().remove(&self.1);
                    self.0.done.notify_waiters();
                }
            }
            let _clear = Clear(&me, seg.clone());
            if let Some(filter) = me.load_or_build(&ds, &seg, fragments.as_deref()).await {
                me.lru.lock().insert(seg, Arc::new(filter));
            }
        });
        None
    }

    async fn load_or_build(
        &self,
        ds: &Dataset,
        seg: &str,
        fragments: Option<&[u64]>,
    ) -> Option<HashFilter> {
        let local_path = self.dir().join(format!("{seg}.bin"));
        if let Ok(bytes) = tokio::fs::read(&local_path).await
            && let Ok(f) = HashFilter::from_bytes(seg, Bytes::from(bytes))
        {
            return Some(f);
        }
        let obj_path = self
            .store
            .path(&format!("blobs.lance/_fg/hashbloom/{seg}.bin"));
        match self
            .store
            .object_store
            .get_opts(&obj_path, GetOptions::default())
            .await
        {
            Ok(resp) => {
                if let Ok(bytes) = resp.bytes().await
                    && let Ok(f) = HashFilter::from_bytes(seg, bytes.clone())
                {
                    let _ = persist_filter_file(&local_path, &bytes).await;
                    return Some(f);
                }
            }
            Err(object_store::Error::NotFound { .. }) => {
                // Legacy segment built before hashbloom existed: scan its `hash` column once.
                let frags = fragments?;
                let _permit = self.build_slots.clone().acquire_owned().await.ok()?;
                match crate::tables::indexes::read_hashes(ds, frags).await {
                    Ok(hashes) => {
                        let f = HashFilter::build(seg, &hashes);
                        let _ = persist_filter_file(&local_path, &f.to_bytes()).await;
                        return Some(f);
                    }
                    Err(e) => {
                        tracing::debug!(segment = %seg, "building blobs hash filter: {e}");
                    }
                }
            }
            Err(e) => {
                tracing::debug!(segment = %seg, "loading blobs hash filter: {e}");
            }
        }
        None
    }

    #[cfg(test)]
    pub(crate) async fn wait_idle(&self) {
        loop {
            let notified = self.done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.loading.lock().is_empty() {
                return;
            }
            notified.await;
        }
    }
}

async fn persist_filter_file(dest: &PathBuf, bytes: &[u8]) -> std::io::Result<()> {
    if let Some(dir) = dest.parent() {
        tokio::fs::create_dir_all(dir).await?;
        let tmp = dir.join(format!(".{}.tmp", crate::new_uuid()));
        tokio::fs::write(&tmp, bytes).await?;
        if tokio::fs::rename(&tmp, dest).await.is_err() {
            let _ = tokio::fs::remove_file(&tmp).await;
        }
    }
    Ok(())
}

/// Compact in-memory lookup table for a cache's immutable `head.unindexed` fragments so
/// repeated batch probes scan unindexed fragments once per lease instead of once per batch.
enum UnindexedKeys {
    Fixed16(Vec<([u8; 16], u64)>),
    Fixed32(Vec<([u8; 32], u64)>),
    Var(Vec<(Vec<u8>, u64)>),
}

impl UnindexedKeys {
    async fn load(
        ds: &Dataset,
        column: &str,
        frag_ids: &[u64],
        frag_cache: Option<&UnindexedFragCache>,
    ) -> Result<Self> {
        let want: HashSet<u64> = frag_ids.iter().copied().collect();
        let frags: Vec<_> = ds
            .manifest()
            .fragments
            .iter()
            .filter(|f| want.contains(&f.id))
            .cloned()
            .collect();
        let dt = ds
            .schema()
            .field(column)
            .map(|f| f.data_type())
            .ok_or_else(|| Error::Storage(format!("no column {column} to probe")))?;
        let est: usize = frags
            .iter()
            .map(|f| f.physical_rows.unwrap_or(0))
            .sum();
        if frags.is_empty() {
            if let Some(c) = frag_cache {
                c.frags.lock().clear();
            }
            return Ok(match dt {
                DataType::FixedSizeBinary(16) => UnindexedKeys::Fixed16(Vec::new()),
                DataType::FixedSizeBinary(32) => UnindexedKeys::Fixed32(Vec::new()),
                _ => UnindexedKeys::Var(Vec::new()),
            });
        }
        match dt {
            DataType::FixedSizeBinary(16) => {
                let parts: Vec<Vec<([u8; 16], u64)>> = futures::stream::iter(frags)
                    .map(|frag| async move {
                        let mut sc = ds.scan();
                        sc.with_fragments(vec![frag]);
                        sc.project(&[column]).map_err(lance_err)?;
                        sc.with_row_address();
                        let mut stream = sc.try_into_stream().await.map_err(lance_err)?;
                        let mut out = Vec::new();
                        while let Some(b) = stream.try_next().await.map_err(lance_err)? {
                            let col = b
                                .column_by_name(column)
                                .ok_or_else(|| Error::Storage(format!("scan of {column}")))?
                                .as_fixed_size_binary();
                            let addrs = b
                                .column_by_name("_rowaddr")
                                .ok_or_else(|| Error::Storage("scan without row addresses".into()))?
                                .as_primitive::<arrow::datatypes::UInt64Type>();
                            for i in 0..b.num_rows() {
                                if !col.is_null(i)
                                    && let Ok(k) = <[u8; 16]>::try_from(col.value(i))
                                {
                                    out.push((k, addrs.value(i)));
                                }
                            }
                        }
                        Ok::<_, Error>(out)
                    })
                    .buffer_unordered(UNINDEXED_SCAN_CONCURRENCY)
                    .try_collect()
                    .await?;
                let mut rows = Vec::with_capacity(est);
                for part in parts {
                    rows.extend(part);
                }
                rows.sort_unstable_by_key(|(k, _)| *k);
                Ok(UnindexedKeys::Fixed16(rows))
            }
            DataType::FixedSizeBinary(32) => {
                let mut rows = Vec::with_capacity(est);
                let mut to_scan = Vec::new();
                if let Some(c) = frag_cache {
                    let mut map = c.frags.lock();
                    map.retain(|id, _| want.contains(id));
                    for frag in frags {
                        let del_ver = frag.deletion_file.as_ref().map(|d| d.read_version);
                        if let Some((cached_del, cached_rows)) = map.get(&frag.id)
                            && *cached_del == del_ver
                        {
                            rows.extend_from_slice(cached_rows);
                        } else {
                            to_scan.push((frag, del_ver));
                        }
                    }
                } else {
                    for frag in frags {
                        let del_ver = frag.deletion_file.as_ref().map(|d| d.read_version);
                        to_scan.push((frag, del_ver));
                    }
                }
                if !to_scan.is_empty() {
                    let parts: Vec<(u64, Option<u64>, Vec<([u8; 32], u64)>)> =
                        futures::stream::iter(to_scan)
                            .map(|(frag, del_ver)| async move {
                                let fid = frag.id;
                                let mut sc = ds.scan();
                                sc.with_fragments(vec![frag]);
                                sc.project(&[column]).map_err(lance_err)?;
                                sc.with_row_address();
                                let mut stream = sc.try_into_stream().await.map_err(lance_err)?;
                                let mut out = Vec::new();
                                while let Some(b) = stream.try_next().await.map_err(lance_err)? {
                                    let col = b
                                        .column_by_name(column)
                                        .ok_or_else(|| Error::Storage(format!("scan of {column}")))?
                                        .as_fixed_size_binary();
                                    let addrs = b
                                        .column_by_name("_rowaddr")
                                        .ok_or_else(|| {
                                            Error::Storage("scan without row addresses".into())
                                        })?
                                        .as_primitive::<arrow::datatypes::UInt64Type>();
                                    for i in 0..b.num_rows() {
                                        if !col.is_null(i)
                                            && let Ok(k) = <[u8; 32]>::try_from(col.value(i))
                                        {
                                            out.push((k, addrs.value(i)));
                                        }
                                    }
                                }
                                Ok::<_, Error>((fid, del_ver, out))
                            })
                            .buffer_unordered(UNINDEXED_SCAN_CONCURRENCY)
                            .try_collect()
                            .await?;
                    if let Some(c) = frag_cache {
                        let mut map = c.frags.lock();
                        for (fid, del_ver, part) in parts {
                            rows.extend_from_slice(&part);
                            map.insert(fid, (del_ver, part));
                        }
                    } else {
                        for (_, _, part) in parts {
                            rows.extend(part);
                        }
                    }
                }
                rows.sort_unstable_by_key(|(k, _)| *k);
                Ok(UnindexedKeys::Fixed32(rows))
            }
            _ => {
                let parts: Vec<Vec<(Vec<u8>, u64)>> = futures::stream::iter(frags)
                    .map(|frag| async move {
                        let mut sc = ds.scan();
                        sc.with_fragments(vec![frag]);
                        sc.project(&[column]).map_err(lance_err)?;
                        sc.with_row_address();
                        let mut stream = sc.try_into_stream().await.map_err(lance_err)?;
                        let mut out = Vec::new();
                        while let Some(b) = stream.try_next().await.map_err(lance_err)? {
                            let col = b
                                .column_by_name(column)
                                .ok_or_else(|| Error::Storage(format!("scan of {column}")))?;
                            let addrs = b
                                .column_by_name("_rowaddr")
                                .ok_or_else(|| Error::Storage("scan without row addresses".into()))?
                                .as_primitive::<arrow::datatypes::UInt64Type>();
                            for i in 0..b.num_rows() {
                                if let Some(k) = key_bytes(col.as_ref(), i) {
                                    out.push((k, addrs.value(i)));
                                }
                            }
                        }
                        Ok::<_, Error>(out)
                    })
                    .buffer_unordered(UNINDEXED_SCAN_CONCURRENCY)
                    .try_collect()
                    .await?;
                let mut rows = Vec::with_capacity(est);
                for part in parts {
                    rows.extend(part);
                }
                rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                Ok(UnindexedKeys::Var(rows))
            }
        }
    }

    fn lookup_into(&self, keys: &[&[u8]], allowed_frags: &HashSet<u64>, out: &mut [Vec<u64>]) {
        match self {
            UnindexedKeys::Fixed16(rows) => {
                for (i, k) in keys.iter().enumerate() {
                    let Ok(key) = <[u8; 16]>::try_from(*k) else {
                        continue;
                    };
                    let mut p = rows.partition_point(|(rk, _)| *rk < key);
                    while p < rows.len() && rows[p].0 == key {
                        let a = rows[p].1;
                        if allowed_frags.contains(&(a >> 32)) {
                            out[i].push(a);
                        }
                        p += 1;
                    }
                }
            }
            UnindexedKeys::Fixed32(rows) => {
                for (i, k) in keys.iter().enumerate() {
                    let Ok(key) = <[u8; 32]>::try_from(*k) else {
                        continue;
                    };
                    let mut p = rows.partition_point(|(rk, _)| *rk < key);
                    while p < rows.len() && rows[p].0 == key {
                        let a = rows[p].1;
                        if allowed_frags.contains(&(a >> 32)) {
                            out[i].push(a);
                        }
                        p += 1;
                    }
                }
            }
            UnindexedKeys::Var(rows) => {
                for (i, k) in keys.iter().enumerate() {
                    let mut p = rows.partition_point(|(rk, _)| rk.as_slice() < *k);
                    while p < rows.len() && rows[p].0.as_slice() == *k {
                        let a = rows[p].1;
                        if allowed_frags.contains(&(a >> 32)) {
                            out[i].push(a);
                        }
                        p += 1;
                    }
                }
            }
        }
    }
}

/// An indexed key table at one version: an op cache (`cache:<op>`, index `__fg_key_idx` on
/// `__fg_key`, values `value`, `__fg_index`) or `blobs.lance` (index `hash_idx` on `hash`,
/// values `pack`, `offset`, `len`).
pub struct OpCache {
    name: String,
    uri: String,
    index: &'static str,
    key_column: &'static str,
    values: &'static [&'static str],
    head: CacheHead,
    /// keys of the unindexed tail the lease sent (`CacheHead.tail`), decoded
    tail: HashSet<Vec<u8>>,
    store: Arc<Store>,
    ds: tokio::sync::OnceCell<Dataset>,
    unindexed_keys: tokio::sync::OnceCell<UnindexedKeys>,
    /// Shared per-fragment cache for `blobs.lance` unindexed fragments across head bumps.
    unindexed_cache: Option<Arc<UnindexedFragCache>>,
    /// Shared per-segment `HashFilter` cache for `blobs.lance` `hash_idx` pruning.
    hash_filters: Option<Arc<HashFilterCache>>,
    /// plan gap: "no delta of this cache in flight" (spec 5.31) needs a flag; kept here.
    delta_running: AtomicBool,
}

pub struct Probe {
    /// row → index in values
    pub hits: Vec<Option<u32>>,
    pub values: RecordBatch,
    /// `probe_all` only (else empty): row → every index in values of its key.
    pub all: Vec<Vec<u32>>,
}

impl OpCache {
    /// `name` picks index, key column and value columns as above.
    pub fn open(store: &Arc<Store>, name: &str, head: &CacheHead, body: &Body) -> Result<Self> {
        Self::open_with_shared(store, name, head, body, None, None, None)
    }

    pub(crate) fn open_with_shared(
        store: &Arc<Store>,
        name: &str,
        head: &CacheHead,
        body: &Body,
        preopened: Option<Dataset>,
        unindexed_cache: Option<Arc<UnindexedFragCache>>,
        hash_filters: Option<Arc<HashFilterCache>>,
    ) -> Result<Self> {
        let (uri, index, key_column, values, key_len) = if name == "blobs.lance" {
            (store.blobs_uri(), "hash_idx", "hash", BLOB_VALUES, 32)
        } else if let Some(op) = name.strip_prefix("cache:") {
            (
                store.cache_uri(op),
                CACHE_INDEX,
                CACHE_KEY,
                CACHE_VALUES,
                16,
            )
        } else {
            return Err(Error::Storage(format!(
                "{name} is not an op cache or blobs.lance"
            )));
        };
        if let Some(idx) = head.manifest
            && head.version > 0
            && store.local.is_none()
        {
            let bytes = body.get(idx)?;
            if !bytes.is_empty() {
                let rel = uri
                    .strip_prefix(store.root.as_str())
                    .unwrap_or(&uri)
                    .trim_start_matches('/');
                let base = store.path(rel);
                let mpath = lance_table::io::commit::ManifestNamingScheme::V2
                    .manifest_path(&base, head.version);
                store.cache.know_size(mpath.as_ref(), bytes.len() as u64);
                let _ = store.cache.put_range(mpath.as_ref(), 0, bytes);
            }
        }
        let mut tail = HashSet::new();
        for t in &head.tail {
            let raw = zstd::decode_all(body.get(t.keys)?)
                .map_err(|e| Error::Storage(format!("tail keys of {name}: {e}")))?;
            if raw.len() % key_len != 0 {
                return Err(Error::Storage(format!(
                    "tail keys of {name}: {} bytes",
                    raw.len()
                )));
            }
            tail.extend(raw.chunks(key_len).map(<[u8]>::to_vec));
        }
        let ds = match preopened {
            Some(d) => tokio::sync::OnceCell::from(d),
            None => tokio::sync::OnceCell::new(),
        };
        Ok(OpCache {
            name: name.to_string(),
            uri,
            index,
            key_column,
            values,
            head: head.clone(),
            tail,
            store: store.clone(),
            ds,
            unindexed_keys: tokio::sync::OnceCell::new(),
            unindexed_cache,
            hash_filters,
            delta_running: AtomicBool::new(false),
        })
    }

    pub fn op_name(&self) -> &str {
        self.name.strip_prefix("cache:").unwrap_or(&self.name)
    }

    /// Index page (disk cache) + unindexed tail (spec 5.32).
    pub async fn probe(&self, keys: &[StoredKey]) -> Result<Probe> {
        let raw: Vec<&[u8]> = keys.iter().map(|k| &k.0[..]).collect();
        self.probe_rows(&raw, false).await
    }

    /// `probe` that also gives every entry row of each key (`Probe::all`): a 1→N parent's
    /// key holds one entry per child (`__fg_index`, spec 5.31).
    pub async fn probe_all(&self, keys: &[StoredKey]) -> Result<Probe> {
        let raw: Vec<&[u8]> = keys.iter().map(|k| &k.0[..]).collect();
        self.probe_rows(&raw, true).await
    }

    /// Matching row addresses for `keys` without taking value columns yet.
    /// Allows 1→N callers to chunk value materialization by child row count so a single Arrow
    /// `RecordBatch` never overflows 32-bit offsets.
    pub async fn probe_addrs(&self, keys: &[StoredKey], all: bool) -> Result<Vec<Vec<u64>>> {
        let raw: Vec<&[u8]> = keys.iter().map(|k| &k.0[..]).collect();
        self.probe_addrs_raw(&raw, all).await
    }

    /// Reads `columns` (filtered to those present in the dataset) at `rows` as bounded batches
    /// without concatenating them into one `RecordBatch`.
    pub async fn take_row_batches(&self, rows: &[u64], columns: &[&str]) -> Result<Vec<RecordBatch>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let ds = self.dataset().await?;
        let cols: Vec<&str> = columns
            .iter()
            .copied()
            .filter(|c| ds.schema().field(c).is_some())
            .collect();
        let proj = ds.schema().project(&cols).map_err(lance_err)?;
        crate::tables::read::take_rows_batches(ds, rows, &proj).await
    }

    /// `probe` over raw keys (32 B blob hashes for `blobs.lance`).
    pub(crate) async fn probe_raw(&self, keys: &[&[u8]]) -> Result<Probe> {
        self.probe_rows(keys, false).await
    }

    /// Existence-only probe over raw keys (skips `take_values` completely).
    pub(crate) async fn probe_exists_raw(&self, keys: &[&[u8]]) -> Result<Vec<bool>> {
        let addrs = self.probe_addrs_raw(keys, false).await?;
        Ok(addrs.into_iter().map(|a| !a.is_empty()).collect())
    }

    async fn probe_addrs_raw(&self, keys: &[&[u8]], all: bool) -> Result<Vec<Vec<u64>>> {
        let ds = self.dataset().await?;
        let tail_frags: HashSet<u64> = self.head.tail.iter().map(|t| t.fragment).collect();
        let tail_hit = keys.iter().any(|k| self.tail.contains(*k));
        // Fragments with sent tail keys are read only on a tail hit; other unindexed ones
        // always (their keys did not travel with the lease).
        let unindexed: Vec<u64> = self
            .head
            .unindexed
            .iter()
            .copied()
            .filter(|f| tail_hit || !tail_frags.contains(f))
            .collect();
        tracing::debug!(cache = %self.name, keys = keys.len(), whole = whole_segment(keys.len(), 1), "probe");
        let mut found = probe_index_all_with(
            ds,
            self.index,
            self.key_column,
            keys,
            &[],
            None,
            self.hash_filters.as_ref(),
        )
        .await?;
        if !unindexed.is_empty() {
            let mem = self
                .unindexed_keys
                .get_or_try_init(|| {
                    UnindexedKeys::load(
                        ds,
                        self.key_column,
                        &self.head.unindexed,
                        self.unindexed_cache.as_deref(),
                    )
                })
                .await?;
            let allowed: HashSet<u64> = unindexed.into_iter().collect();
            mem.lookup_into(keys, &allowed, &mut found);
            for rows in &mut found {
                if rows.len() > 1 {
                    let mut seen = HashSet::with_capacity(rows.len());
                    rows.retain(|a| seen.insert(*a));
                }
            }
        }
        Ok(found
            .into_iter()
            .map(|mut a| {
                a.truncate(if all { usize::MAX } else { 1 });
                a
            })
            .collect())
    }

    async fn probe_rows(&self, keys: &[&[u8]], all: bool) -> Result<Probe> {
        let ds = self.dataset().await?;
        let addrs = self.probe_addrs_raw(keys, all).await?;
        let mut rows: Vec<u64> = addrs.iter().flatten().copied().collect();
        rows.sort_unstable();
        rows.dedup();
        let values = take_values(ds, &rows, self.values).await?;
        let at: HashMap<u64, u32> = rows
            .iter()
            .enumerate()
            .map(|(i, a)| (*a, i as u32))
            .collect();
        let hits = addrs
            .iter()
            .map(|a| a.first().and_then(|a| at.get(a).copied()))
            .collect();
        let all = match all {
            true => addrs
                .iter()
                .map(|a| a.iter().filter_map(|a| at.get(a).copied()).collect())
                .collect(),
            false => Vec::new(),
        };
        Ok(Probe { hits, values, all })
    }

    /// One Append part's rows (`__fg_key`, `__fg_table`, `__fg_column`, `_id`, `_job`,
    /// `value`, `__fg_index`), preserving `value_field`'s `fg.*` metadata.
    #[allow(clippy::too_many_arguments)]
    pub fn entries(
        op: &str,
        table: &str,
        column: &str,
        keys: &[StoredKey],
        ids: &StringArray,
        job: &str,
        value_field: &Field,
        values: ArrayRef,
        index: Option<&UInt32Array>,
    ) -> Result<RecordBatch> {
        let n = keys.len();
        if ids.len() != n || values.len() != n || index.is_some_and(|i| i.len() != n) {
            return Err(Error::Storage(format!(
                "entries of {op}: {n} keys, {} ids, {} values",
                ids.len(),
                values.len()
            )));
        }
        let value_field = Field::new("value", values.data_type().clone(), true)
            .with_metadata(value_field.metadata().clone());
        let schema = cache_schema(&value_field);
        let index: ArrayRef = match index {
            Some(i) => Arc::new(i.clone()),
            None => arrow::array::new_null_array(&DataType::UInt32, n),
        };
        let columns: Vec<ArrayRef> = vec![
            crate::tables::columns::key_array_values(keys),
            repeat_string(table, n),
            repeat_string(column, n),
            Arc::new(ids.clone()),
            repeat_string(job, n),
            values,
            index,
        ];
        RecordBatch::try_new(schema, columns).map_err(Error::storage)
    }

    /// Coordinator: a delta segment when ≥ 65,536 entries are unindexed and no delta of
    /// this cache is in flight; past `MAX_SEGMENTS` segments the index is rebuilt whole
    /// (risks-lance R14). No membership filter.
    /// plan gap: `IndexPages.lookup` is a row of a control body this function has none of:
    /// it returns `BodyIdx(0)`; the caller pushes the segment's `page_lookup.lance` bytes
    /// (`Store::page_lookup_path`) as row 0 of the body it sends.
    pub async fn index_delta(&self) -> Result<Option<(CommitBatch, IndexPages)>> {
        let ds = self.dataset().await?;
        let manifest = ds.manifest();
        let unindexed_rows: u64 = manifest
            .fragments
            .iter()
            .filter(|f| self.head.unindexed.contains(&f.id))
            .map(|f| f.physical_rows.unwrap_or(0) as u64)
            .sum();
        if unindexed_rows < DELTA_ROWS {
            return Ok(None);
        }
        if self.delta_running.swap(true, Ordering::AcqRel) {
            return Ok(None);
        }
        let r = self.build_delta(ds).await;
        self.delta_running.store(false, Ordering::Release);
        let delta = r?;
        let pages = IndexPages {
            segment: delta.segment.clone(),
            lookup: BodyIdx(0),
        };
        Ok(Some((
            CommitBatch::maintenance(&self.name, Maintenance::CreateIndex(delta)),
            pages,
        )))
    }

    async fn build_delta(&self, ds: &Dataset) -> Result<IndexDelta> {
        let indices = ds.load_indices().await.map_err(lance_err)?;
        let old: Vec<String> = indices
            .iter()
            .filter(|i| i.name == self.index)
            .map(|i| i.uuid.to_string())
            .collect();
        let segments = old.len();
        let params = ScalarIndexParams {
            index_type: "btree".to_string(),
            params: Some(format!(r#"{{"zone_size":{KEYS_PER_PAGE}}}"#)),
        };
        let mut build = ds.clone();
        let mut b = lance::index::CreateIndexBuilder::new(
            &mut build,
            &[self.key_column],
            IndexType::BTree,
            &params,
        )
        .name(self.index.to_string())
        .replace(true);
        // A delta over the unindexed fragments (`OptimizeOptions::append()` in effect); a
        // full rebuild once the tiers pass `MAX_SEGMENTS`, or for the first segment.
        let delta = segments > 0 && segments < MAX_SEGMENTS;
        if delta {
            b = b.fragments(self.head.unindexed.iter().map(|f| *f as u32).collect());
        }
        let meta = b.execute_uncommitted().await.map_err(lance_err)?;
        Ok(IndexDelta {
            removed: if delta { Vec::new() } else { old },
            meta: meta.clone(),
            index: self.index.to_string(),
            segment: meta.uuid.to_string(),
            files: meta
                .files
                .as_ref()
                .map(|f| f.iter().map(|f| f.path.clone()).collect())
                .unwrap_or_default(),
            fragments: meta
                .fragment_bitmap
                .as_ref()
                .map(|b| b.iter().map(u64::from).collect())
                .unwrap_or_default(),
        })
    }

    /// Pre-opens the dataset manifest and warms small unindexed fragments into `BlockCache`.
    pub async fn warmup(&self) {
        let Ok(ds) = self.dataset().await else {
            return;
        };
        if self.head.unindexed.is_empty() || self.head.unindexed.len() > 32 {
            return;
        }
        let rel = self
            .uri
            .strip_prefix(self.store.root.as_str())
            .unwrap_or(&self.uri)
            .trim_start_matches('/');
        let unindexed: HashSet<u64> = self.head.unindexed.iter().copied().collect();
        let paths: Vec<_> = ds
            .manifest()
            .fragments
            .iter()
            .filter(|f| unindexed.contains(&f.id))
            .flat_map(|f| f.files.iter())
            .map(|df| self.store.path(&format!("{rel}/data/{}", df.path)))
            .collect();
        futures::future::join_all(paths.into_iter().map(|p| {
            let store = self.store.clone();
            async move {
                let key = p.as_ref();
                if store.cache.has_range(key, &(0..1)) {
                    return;
                }
                if let Ok(Some(bytes)) = crate::tables::open::get_whole(&store, &p).await {
                    store.cache.know_size(key, bytes.len() as u64);
                    let _ = store.cache.put_range(key, 0, &bytes);
                }
            }
        }))
        .await;
    }

    /// The version the lease named, opened with its manifest size known: no GET for the
    /// manifest (spec 3.31 `CacheHead`).
    async fn dataset(&self) -> Result<&Dataset> {
        self.ds
            .get_or_try_init(|| {
                open_version(
                    &self.store,
                    &self.uri,
                    self.head.version,
                    self.head.manifest_size,
                )
            })
            .await
    }
}

fn repeat_string(s: &str, n: usize) -> ArrayRef {
    let mut b = arrow::array::StringBuilder::with_capacity(n, n * s.len());
    for _ in 0..n {
        b.append_value(s);
    }
    Arc::new(b.finish())
}

/// plan gap: `Tables::at` needs a `Tables`; an `OpCache` holds only its `Store`, so it opens
/// the version itself the same way (`know_size`, then Lance's builder with the store's
/// session, params and commit handler).
async fn open_version(
    store: &Store,
    uri: &str,
    version: u64,
    manifest_size: u64,
) -> Result<Dataset> {
    let rel = uri
        .strip_prefix(store.root.as_str())
        .unwrap_or(uri)
        .trim_start_matches('/');
    let base = store.path(rel);
    let manifest = lance_table::io::commit::ManifestNamingScheme::V2.manifest_path(&base, version);
    if manifest_size > 0 {
        store.cache.know_size(manifest.as_ref(), manifest_size);
    }
    let mut b = lance::dataset::builder::DatasetBuilder::from_uri(uri)
        .with_version(version)
        .with_session(store.lance.session())
        .with_store_params(store.object_params().await?);
    if let Some(h) = store.lance.commit_handler() {
        b = b.with_commit_handler(h);
    }
    let ds = b.load().await.map_err(lance_err)?;
    if store.local.is_none() {
        for frag in ds.manifest().fragments.iter() {
            for df in &frag.files {
                if let Some(sz) = df.file_size_bytes.get() {
                    let p = store.path(&format!("{rel}/data/{}", df.path));
                    store.cache.know_size(p.as_ref(), u64::from(sz));
                }
            }
        }
    }
    Ok(ds)
}

/// The one index probe (dedup D18): per key the row address of a live hit (fragment in the
/// dataset's manifest, spec 5.26), through the index segments (searched in parallel) and
/// the given unindexed fragments (scanned). Deletion vectors are read only for fragments
/// with a hit.
/// plan gap: `pages` (the coordinator's pinned `__fg_id_idx` pages, spec 5.29) are block
/// cache entries read through `Cached`, so Lance's own segment reads hit them; the probe
/// does not read `IdPages` directly.
pub(crate) async fn probe_index(
    ds: &Dataset,
    index: &str,
    column: &str,
    keys: &[&[u8]],
    unindexed: &[u64],
    pages: Option<&IdPages>,
) -> Result<Vec<Option<u64>>> {
    let all = probe_index_all(ds, index, column, keys, unindexed, pages).await?;
    Ok(all.into_iter().map(|a| a.first().copied()).collect())
}

/// `probe_index` with every live row address of each key: indexed segments' rows first (in
/// address order), then the unindexed fragments' (in scan order).
/// When `pages` (`IdPages`) is supplied for `_id` lookups, per-segment Bloom filters prune
/// segments that cannot contain any requested key before opening any index files.
pub(crate) async fn probe_index_all(
    ds: &Dataset,
    index: &str,
    column: &str,
    keys: &[&[u8]],
    unindexed: &[u64],
    pages: Option<&IdPages>,
) -> Result<Vec<Vec<u64>>> {
    probe_index_all_with(ds, index, column, keys, unindexed, pages, None).await
}

async fn probe_index_all_with(
    ds: &Dataset,
    index: &str,
    column: &str,
    keys: &[&[u8]],
    unindexed: &[u64],
    pages: Option<&IdPages>,
    hash_filters: Option<&Arc<HashFilterCache>>,
) -> Result<Vec<Vec<u64>>> {
    use lance::index::scalar::open_scalar_index;
    use lance_index::metrics::NoOpMetricsCollector;
    use lance_index::scalar::{SargableQuery, SearchResult};
    let mut out: Vec<Vec<u64>> = vec![Vec::new(); keys.len()];
    if keys.is_empty() {
        return Ok(out);
    }
    let want: HashMap<&[u8], Vec<usize>> =
        keys.iter()
            .enumerate()
            .fold(HashMap::new(), |mut m, (i, k)| {
                m.entry(*k).or_default().push(i);
                m
            });
    let dt = ds
        .schema()
        .field(column)
        .map(|f| f.data_type())
        .ok_or_else(|| Error::Storage(format!("no column {column} to probe")))?;
    let scalar = |k: &[u8]| match &dt {
        DataType::Utf8 => ScalarValue::Utf8(Some(String::from_utf8_lossy(k).into_owned())),
        DataType::LargeUtf8 => {
            ScalarValue::LargeUtf8(Some(String::from_utf8_lossy(k).into_owned()))
        }
        DataType::FixedSizeBinary(n) => ScalarValue::FixedSizeBinary(*n, Some(k.to_vec())),
        _ => ScalarValue::Binary(Some(k.to_vec())),
    };
    let live: HashSet<u64> = ds.manifest().fragments.iter().map(|f| f.id).collect();
    let page_filters: HashMap<String, Arc<crate::tables::indexes::IdFilter>> = pages
        .filter(|_| column == "_id")
        .map(|p| {
            let uri = ds.uri().trim_end_matches('/');
            let last = uri.rsplit('/').next().unwrap_or(uri);
            let table = last.strip_suffix(".lance").unwrap_or(last);
            p.segments(table).into_iter().collect()
        })
        .unwrap_or_default();
    let use_hash_filters = hash_filters.filter(|_| column == "hash");

    // Index segments, in parallel; segments ruled out by `IdPages` or `HashFilter` Bloom
    // filters are skipped without opening any BTree index files.
    let indices = ds.load_indices().await.map_err(lance_err)?;
    let segments: Vec<_> = indices.iter().filter(|i| i.name == index).collect();
    let mut found: Vec<u64> = Vec::new();
    let mut fallback_frags: HashSet<u64> = HashSet::new();
    if !segments.is_empty() {
        let mut tasks = Vec::with_capacity(segments.len());
        for meta in &segments {
            let seg_id = meta.uuid.to_string();
            let seg_keys: Vec<ScalarValue> = match page_filters.get(&seg_id) {
                Some(filter) => want
                    .keys()
                    .filter(|k| std::str::from_utf8(k).is_ok_and(|s| filter.may_contain(s)))
                    .map(|k| scalar(k))
                    .collect(),
                None => match use_hash_filters.and_then(|hf| hf.get_or_spawn(ds, meta)) {
                    Some(filter) => want
                        .keys()
                        .filter(|k| {
                            <[u8; 32]>::try_from(**k)
                                .map_or(true, |arr| filter.may_contain(&arr))
                        })
                        .map(|k| scalar(k))
                        .collect(),
                    None => want.keys().map(|k| scalar(k)).collect(),
                },
            };
            if seg_keys.is_empty() {
                continue;
            }
            let query = SargableQuery::IsIn(seg_keys);
            tasks.push(async move {
                let idx = open_scalar_index(ds, column, meta, &NoOpMetricsCollector).await?;
                let res = idx.search(&query, &NoOpMetricsCollector).await?;
                Ok::<_, lance::Error>((meta, res))
            });
        }
        let results = futures::future::try_join_all(tasks)
            .await
            .map_err(lance_err)?;
        for (meta, r) in results {
            match r {
                SearchResult::Exact(s) | SearchResult::AtMost(s) => {
                    found.extend(
                        s.true_rows()
                            .into_addr_iter()
                            .filter(|a| live.contains(&(a >> 32))),
                    );
                }
                SearchResult::AtLeast(s) => {
                    found.extend(
                        s.true_rows()
                            .into_addr_iter()
                            .filter(|a| live.contains(&(a >> 32))),
                    );
                    if let Some(bm) = &meta.fragment_bitmap {
                        fallback_frags.extend(
                            bm.iter().map(u64::from).filter(|id| live.contains(id)),
                        );
                    } else {
                        fallback_frags.extend(live.iter().copied());
                    }
                }
            }
        }
    }
    found.sort_unstable();
    found.dedup();
    // Drop rows deleted since the segment was built: only fragments with a hit.
    if !found.is_empty() {
        let mut hit_frags: Vec<u64> = found.iter().map(|a| a >> 32).collect();
        hit_frags.dedup();
        let mut deleted = HashMap::new();
        for f in hit_frags {
            if let Some(frag) = ds.get_fragment(f as usize) {
                deleted.insert(f, frag.get_deletion_vector().await.map_err(lance_err)?);
            }
        }
        found.retain(|a| match deleted.get(&(a >> 32)) {
            Some(Some(dv)) => !dv.contains(*a as u32),
            _ => true,
        });
    }
    // The index may hold other keys at those rows (AtMost results): read the key column in
    // bounded chunks so large index hits never overflow Arrow's 32-bit offset limit.
    if !found.is_empty() {
        let proj = ds.schema().project(&[column]).map_err(lance_err)?;
        let batches = crate::tables::read::take_rows_batches(ds, &found, &proj).await?;
        let mut off = 0usize;
        for b in batches {
            let col = b
                .column_by_name(column)
                .ok_or_else(|| Error::Storage(format!("take of {column}")))?;
            let n = b.num_rows();
            let slice = &found[off..(off + n).min(found.len())];
            for (i, addr) in slice.iter().enumerate() {
                if let Some(k) = key_bytes(col.as_ref(), i)
                    && let Some(slots) = want.get(k.as_slice())
                {
                    for s in slots {
                        out[*s].push(*addr);
                    }
                }
            }
            off += slice.len();
        }
    }
    // Unindexed fragments plus any AtLeast fallback fragments: one scan of the key column.
    let mut scan_ids: HashSet<u64> = unindexed.iter().copied().collect();
    scan_ids.extend(fallback_frags);
    let frags: Vec<_> = ds
        .manifest()
        .fragments
        .iter()
        .filter(|f| scan_ids.contains(&f.id))
        .cloned()
        .collect();
    if !frags.is_empty() {
        let mut sc = ds.scan();
        sc.with_fragments(frags);
        sc.project(&[column]).map_err(lance_err)?;
        sc.with_row_address();
        let mut stream = sc.try_into_stream().await.map_err(lance_err)?;
        while let Some(b) = stream.try_next().await.map_err(lance_err)? {
            let col = b
                .column_by_name(column)
                .ok_or_else(|| Error::Storage(format!("scan of {column}")))?;
            let addrs = b
                .column_by_name("_rowaddr")
                .ok_or_else(|| Error::Storage("scan without row addresses".into()))?
                .as_primitive::<arrow::datatypes::UInt64Type>();
            for i in 0..b.num_rows() {
                if let Some(k) = key_bytes(col.as_ref(), i)
                    && let Some(slots) = want.get(k.as_slice())
                {
                    for s in slots {
                        out[*s].push(addrs.value(i));
                    }
                }
            }
        }
    }
    for rows in &mut out {
        let mut seen = HashSet::new();
        rows.retain(|a| seen.insert(*a));
    }
    Ok(out)
}

/// The bytes of row `i` of a key column (Utf8, FixedSizeBinary, Binary).
fn key_bytes(a: &dyn Array, i: usize) -> Option<Vec<u8>> {
    if a.is_null(i) {
        return None;
    }
    Some(match a.data_type() {
        DataType::Utf8 => a.as_string::<i32>().value(i).as_bytes().to_vec(),
        DataType::LargeUtf8 => a.as_string::<i64>().value(i).as_bytes().to_vec(),
        DataType::FixedSizeBinary(_) => a.as_fixed_size_binary().value(i).to_vec(),
        DataType::Binary => a.as_binary::<i32>().value(i).to_vec(),
        _ => return None,
    })
}

/// The `__fg_key` column of a cache batch.
pub fn entry_keys(batch: &RecordBatch) -> Vec<Option<StoredKey>> {
    match batch.column_by_name(CACHE_KEY) {
        Some(col) => (0..col.len()).map(|i| key_at(col.as_ref(), i)).collect(),
        None => vec![None; batch.num_rows()],
    }
}

/// The cache's schema (spec 5.31 columns).
pub fn cache_schema(value: &Field) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(CACHE_KEY, key_type(), false),
        Field::new(ENTRY_TABLE, DataType::Utf8, true),
        Field::new(ENTRY_COLUMN, DataType::Utf8, true),
        Field::new(ENTRY_ROW, DataType::Utf8, true),
        Field::new(ENTRY_JOB, DataType::Utf8, true),
        Field::new("value", value.data_type().clone(), true)
            .with_metadata(value.metadata().clone()),
        Field::new(ENTRY_INDEX, DataType::UInt32, true),
    ]))
}

/// The value columns of the hit rows (those the dataset has), in `rows` order.
/// plan gap: takes the column list (the signature has none; `OpCache.values` gives it).
async fn take_values(ds: &Dataset, rows: &[u64], columns: &[&str]) -> Result<RecordBatch> {
    let cols: Vec<&str> = columns
        .iter()
        .copied()
        .filter(|c| ds.schema().field(c).is_some())
        .collect();
    let proj = ds.schema().project(&cols).map_err(lance_err)?;
    let schema = Arc::new(Schema::from(&proj));
    if rows.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    let mut parts = crate::tables::read::take_rows_batches(ds, rows, &proj).await?;
    match parts.len() {
        0 => Ok(RecordBatch::new_empty(schema)),
        1 => Ok(parts.pop().expect("one")),
        _ => arrow::compute::concat_batches(&schema, &parts).map_err(Error::storage),
    }
}

/// A whole segment is read when probes exceed its pages / 8 (spec 5.32).
fn whole_segment(probes: usize, pages: usize) -> bool {
    probes > pages / 8
}
