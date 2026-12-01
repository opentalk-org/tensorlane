//! A node's disk under the store: `DiskCache`, a plain-file LRU of byte ranges and whole files
//! within the `FG_DISK_CACHE` budget, and `Local`, the `ObjectStore` layer that keeps each upload
//! of a `disk_cache=` table whole in it and serves later reads of that file from disk.

use crate::Ctx;
use async_trait::async_trait;
use bytes::Bytes;
use fg_model::Result;
use fg_model::ids::TableId;
use futures::stream::{BoxStream, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
};
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, RwLock};

/// The project store under a node's disk (module doc).
#[derive(Clone, Debug)]
pub(crate) struct Local {
    remote: Arc<dyn ObjectStore>,
    cache: Arc<OnceLock<DiskCache>>,
    /// The tables whose uploads stay on disk.
    kept: Arc<RwLock<HashSet<u64>>>,
}

impl Local {
    pub(crate) fn new(remote: Arc<dyn ObjectStore>) -> Local {
        Local { remote, cache: Arc::default(), kept: Arc::default() }
    }

    pub(crate) fn set_cache(&self, cache: DiskCache) {
        let _ = self.cache.set(cache);
    }

    /// Whether uploads of table `t` stay on disk from now on.
    pub(crate) fn keep(&self, t: TableId, on: bool) {
        let mut kept = self.kept.write().unwrap();
        match on {
            true => kept.insert(t.0),
            false => kept.remove(&t.0),
        };
    }

    /// The disk cache when `at` belongs to a kept table.
    fn kept(&self, at: &Path) -> Option<&DiskCache> {
        let mut parts = at.parts();
        let t = match (parts.next(), parts.next()) {
            (Some(a), Some(b)) if a.as_ref() == "tables" => b.as_ref().parse::<u64>().ok()?,
            _ => return None,
        };
        let cache = self.cache.get()?;
        self.kept.read().unwrap().contains(&t).then_some(cache)
    }

    /// The disk cache and size of `at` when the whole file is on disk.
    fn held(&self, at: &Path) -> Option<(&DiskCache, u64)> {
        let cache = self.cache.get()?;
        Some((cache, cache.len(&whole(at))?))
    }
}

/// The disk cache key of the whole file at `path`.
pub(crate) fn whole(path: &Path) -> String {
    format!("{path}@file")
}

/// An upload of a kept table's file: each part also goes to disk, held once the upload completes.
#[derive(Debug)]
struct Tee {
    remote: Box<dyn MultipartUpload>,
    cache: DiskCache,
    partial: Option<Partial>,
}

#[async_trait]
impl MultipartUpload for Tee {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        if let Some(p) = &mut self.partial
            && !data.iter().all(|b| p.write(b))
        {
            self.partial = None;
        }
        self.remote.put_part(data)
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let done = self.remote.complete().await?;
        if let Some(p) = self.partial.take() {
            self.cache.commit(p);
        }
        Ok(done)
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.partial = None;
        self.remote.abort().await
    }
}

impl std::fmt::Display for Local {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Local({})", self.remote)
    }
}

#[async_trait]
impl ObjectStore for Local {
    async fn put_opts(
        &self,
        at: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let keep = self.kept(at).map(|c| (c, payload.clone()));
        let done = self.remote.put_opts(at, payload, opts).await?;
        if let Some((cache, payload)) = keep
            && let Some(mut p) = cache.begin(&whole(at))
            && payload.iter().all(|b| p.write(b))
        {
            cache.commit(p);
        }
        Ok(done)
    }

    async fn put_multipart_opts(
        &self,
        at: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let remote = self.remote.put_multipart_opts(at, opts).await?;
        Ok(match self.kept(at) {
            Some(cache) => Box::new(Tee { remote, cache: cache.clone(), partial: cache.begin(&whole(at)) }),
            None => remote,
        })
    }

    async fn get_opts(&self, at: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        let o = &options;
        let conditional = o.if_match.is_some() || o.if_none_match.is_some() || o.version.is_some();
        let conditional = conditional || o.if_modified_since.is_some() || o.if_unmodified_since.is_some();
        if let (false, Some((cache, size))) = (conditional, self.held(at)) {
            let range = match &o.range {
                Some(r) => r
                    .as_range(size)
                    .map_err(|e| object_store::Error::Generic { store: "Local", source: Box::new(e) })?,
                None => 0..size,
            };
            let bytes = match o.head {
                true => Some(Bytes::new()),
                false => cache.read(&whole(at), range.clone()),
            };
            if let Some(bytes) = bytes {
                let meta = ObjectMeta {
                    location: at.clone(),
                    last_modified: Default::default(),
                    size,
                    e_tag: None,
                    version: None,
                };
                let payload =
                    GetResultPayload::Stream(futures::stream::once(async move { Ok(bytes) }).boxed());
                let (attributes, extensions) = Default::default();
                return Ok(GetResult { payload, meta, range, attributes, extensions });
            }
        }
        self.remote.get_opts(at, options).await
    }

    async fn get_ranges(&self, at: &Path, ranges: &[Range<u64>]) -> object_store::Result<Vec<Bytes>> {
        if let Some((cache, _)) = self.held(at) {
            let got: Option<Vec<Bytes>> = ranges.iter().map(|r| cache.read(&whole(at), r.clone())).collect();
            if let Some(got) = got {
                return Ok(got);
            }
        }
        self.remote.get_ranges(at, ranges).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let cache = self.cache.get().cloned();
        let dropped = paths.inspect_ok(move |p| {
            if let Some(c) = &cache {
                c.remove(&whole(p));
            }
        });
        self.remote.delete_stream(dropped.boxed())
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.remote.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.remote.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        self.remote.copy_opts(from, to, options).await
    }
}

/// A plain-file LRU cache of byte ranges within a byte budget (`FG_DISK_CACHE`). Recency is each
/// file's modification time, so a restart keeps it.
#[derive(Clone, Debug)]
pub struct DiskCache {
    pub(crate) dir: PathBuf,
    budget: u64,
    /// File name → (recency, bytes).
    index: Arc<Mutex<HashMap<String, (u64, u64)>>>,
    /// The next recency.
    clock: Arc<std::sync::atomic::AtomicU64>,
}

impl DiskCache {
    pub fn open(dir: &std::path::Path, budget: u64) -> Result<DiskCache> {
        std::fs::create_dir_all(dir).ctx("disk cache")?;
        let mut files = vec![];
        for entry in std::fs::read_dir(dir).ctx("disk cache")? {
            let meta = entry.as_ref().ok().and_then(|e| e.metadata().ok());
            let (Ok(entry), Some(meta)) = (entry, meta) else {
                continue;
            };
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.ends_with(".part") {
                let _ = std::fs::remove_file(entry.path()); // an upload cut short
                continue;
            }
            files.push((meta.modified().ctx("disk cache")?, name, meta.len()));
        }
        files.sort();
        let index = files.into_iter().zip(0..).map(|((_, name, len), n)| (name, (n, len)));
        let (index, clock): (HashMap<_, _>, Arc<std::sync::atomic::AtomicU64>) =
            (index.collect(), Arc::default());
        clock.store(index.len() as u64, std::sync::atomic::Ordering::Relaxed);
        let cache = DiskCache { dir: dir.to_owned(), budget, index: Arc::new(Mutex::new(index)), clock };
        cache.evict(0);
        Ok(cache)
    }

    fn name(key: &str) -> String {
        blake3::hash(key.as_bytes()).to_hex()[..32].to_owned()
    }

    fn touch(&self, name: &str) {
        let next = self.clock.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Some(e) = self.index.lock().unwrap().get_mut(name) {
            e.0 = next;
        }
    }

    /// Marks entry `name` most recent, here and in its file's modification time.
    fn used(&self, name: &str) {
        self.touch(name);
        let now = std::time::SystemTime::now();
        let _ =
            std::fs::File::options().write(true).open(self.dir.join(name)).and_then(|f| f.set_modified(now));
    }

    pub fn get(&self, key: &str) -> Option<Bytes> {
        let name = Self::name(key);
        self.index.lock().unwrap().get(&name)?;
        let bytes = std::fs::read(self.dir.join(&name)).ok()?;
        self.used(&name);
        Some(Bytes::from(bytes))
    }

    /// The size of the entry under `key`.
    pub(crate) fn len(&self, key: &str) -> Option<u64> {
        self.index.lock().unwrap().get(&Self::name(key)).map(|e| e.1)
    }

    /// The bytes `r` of the entry under `key`, read without the rest of it.
    pub(crate) fn read(&self, key: &str, r: Range<u64>) -> Option<Bytes> {
        use std::os::unix::fs::FileExt;
        let name = Self::name(key);
        let len = self.index.lock().unwrap().get(&name)?.1;
        if r.start > r.end || r.end > len {
            return None;
        }
        let mut buf = vec![0; (r.end - r.start) as usize];
        std::fs::File::open(self.dir.join(&name)).ok()?.read_exact_at(&mut buf, r.start).ok()?;
        self.touch(&name); // on disk, its recency stays its write: Lance reads a file in many ranges
        Some(Bytes::from(buf))
    }

    pub(crate) fn remove(&self, key: &str) {
        let name = Self::name(key);
        if self.index.lock().unwrap().remove(&name).is_some() {
            let _ = std::fs::remove_file(self.dir.join(name));
        }
    }

    /// An entry under `key` written piece by piece, held once `commit` takes it.
    fn begin(&self, key: &str) -> Option<Partial> {
        let name = Self::name(key);
        let part = self.dir.join(format!("{name}.part"));
        let file = std::fs::File::create(&part).ok()?;
        Some(Partial { file, part, name, len: 0, budget: self.budget })
    }

    /// Holds `p`, evicting the least recent entries to stay within the budget.
    fn commit(&self, p: Partial) {
        self.evict(p.len);
        if std::fs::rename(&p.part, self.dir.join(&p.name)).is_ok() {
            self.index.lock().unwrap().insert(p.name.clone(), (0, p.len));
            self.touch(&p.name);
        }
    }

    /// Stores `bytes` under `key`, evicting the least recent entries to stay within the budget.
    pub fn put(&self, key: &str, bytes: &[u8]) {
        let len = bytes.len() as u64;
        if len > self.budget {
            return;
        }
        self.evict(len);
        let name = Self::name(key);
        if std::fs::write(self.dir.join(&name), bytes).is_ok() {
            self.index.lock().unwrap().insert(name.clone(), (0, len));
            self.touch(&name);
        }
    }

    /// Removes least recent entries until `room` more bytes fit.
    fn evict(&self, room: u64) {
        let mut index = self.index.lock().unwrap();
        let mut used: u64 = index.values().map(|e| e.1).sum();
        while used + room > self.budget {
            let Some(oldest) = index.iter().min_by_key(|e| e.1.0).map(|e| e.0.clone()) else {
                return;
            };
            let (_, len) = index.remove(&oldest).unwrap();
            let _ = std::fs::remove_file(self.dir.join(oldest));
            used -= len;
        }
    }
}

/// A disk cache entry being written; dropped before `commit`, it leaves nothing.
#[derive(Debug)]
struct Partial {
    file: std::fs::File,
    part: PathBuf,
    name: String,
    len: u64,
    budget: u64,
}

impl Partial {
    /// Appends `bytes`; false once the entry fails or outgrows the budget.
    fn write(&mut self, bytes: &[u8]) -> bool {
        use std::io::Write;
        self.len += bytes.len() as u64;
        self.len <= self.budget && self.file.write_all(bytes).is_ok()
    }
}

impl Drop for Partial {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.part); // gone already once committed
    }
}

#[cfg(test)]
#[path = "tests/local.rs"]
mod tests;
