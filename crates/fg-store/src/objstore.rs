//! The object store under one root, shared by nodes and the coordinator.
//!
//! - Puts: one PUT up to 32 MiB, 16 MiB multipart parts above that, inside an upload window of at
//!   least 128 MiB.
//! - Ranged gets go through the plain-file LRU disk cache when one is set.
//! - Transient errors retry on the one backoff schedule of `fg-model`.
//! - Lance sees the same store, rooted at `tables/<id>`.

use crate::Ctx;
use crate::{cellrun_io::MEMO, cellrun_io::Memo, lancefile::Decoded};
use bytes::Bytes;
use fg_model::config::Backoff;
use fg_model::formats::{CellRun, Footer};
use fg_model::ids::TableId;
use fg_model::{Error, Result};
use futures::StreamExt;
use futures::future::try_join_all;
use lance::table::format::Manifest;
use lance::{Dataset, session::Session};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use std::collections::HashMap;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::sync::Semaphore;
use url::Url;

pub const SINGLE_PUT: usize = 32 << 20;
pub const PART: usize = 16 << 20;
pub const WINDOW_FLOOR: u64 = 128 << 20;

/// The upload window for a configured size.
pub fn window(configured: u64) -> u64 {
    configured.max(WINDOW_FLOOR)
}

/// The byte ranges uploaded as one PUT each, or as the parts of one multipart upload.
pub fn pieces(len: usize) -> Vec<Range<usize>> {
    match len <= SINGLE_PUT {
        true => std::iter::once(0..len).collect(),
        false => (0..len).step_by(PART).map(|s| s..(s + PART).min(len)).collect(),
    }
}

pub(crate) fn store_error(e: object_store::Error) -> Error {
    match e {
        object_store::Error::NotFound { path, .. } => Error::NotFound(path),
        object_store::Error::Generic { .. } => Error::Transient(e.to_string()),
        e => Error::Failed(e.to_string()),
    }
}

/// Runs `f` until it succeeds, fails for good, or the schedule's deadline passes.
pub async fn retry<T, F: Future<Output = Result<T>>>(b: &Backoff, mut f: impl FnMut() -> F) -> Result<T> {
    let start = tokio::time::Instant::now();
    let mut n = 0;
    loop {
        match f().await {
            Err(Error::Transient(e)) => match b.wait(n, start.elapsed()) {
                Some(wait) => tokio::time::sleep(wait).await,
                None => return Err(Error::Transient(e)),
            },
            done => return done,
        }
        n += 1;
    }
}

/// A table's head manifest and the one before it.
type Heads = [Option<Arc<Manifest>>; 2];

#[derive(Clone)]
pub struct Store {
    /// Key-map footers of the runs probed so far, by path: the fence keys stay in memory.
    pub(crate) footers: Arc<Mutex<HashMap<String, Arc<Footer>>>>,
    /// Each table's head manifest as last committed here and the one before it, so a commit builds
    /// on the head and a lease planned just before it reads its version, neither read back.
    heads: Arc<Mutex<HashMap<TableId, Heads>>>,
    /// Committed cell runs and manifests read here, decoded: neither ever changes.
    pub(crate) runs: Arc<Memo<Decoded>>,
    pub(crate) inner: Arc<dyn ObjectStore>,
    /// `inner` with per-table stores over their tables' prefixes (`placement`).
    pub(crate) router: crate::placement::Router,
    url: Url,
    lance: Arc<lance::io::ObjectStore>,
    session: Arc<Session>,
    window: Arc<Semaphore>,
    cache: Option<DiskCache>,
}

impl Store {
    /// The store at `url` (`file://`, `s3://`, `gs://`, ...), configured from the environment
    /// (`AWS_*`, `GOOGLE_*`, `AZURE_*`, as `object_store` names them) and then `options`, such as
    /// `aws_endpoint`. A path after the bucket is the store's root.
    pub fn connect(url: &str, options: &[(&str, &str)]) -> Result<Store> {
        // reqwest is built without a TLS crypto provider; the process needs one (an error means one is set).
        let _ = rustls::crypto::ring::default_provider().install_default();
        let parsed = Url::parse(url).map_err(|e| Error::Invalid(format!("store url {url:?}: {e}")))?;
        let cloud = |k: &String| ["AWS_", "GOOGLE_", "AZURE_"].iter().any(|p| k.starts_with(p));
        let env = std::env::vars().filter(|(k, _)| cloud(k)).map(|(k, v)| (k.to_lowercase(), v));
        let options = env.chain(options.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        let (inner, prefix) = object_store::parse_url_opts(&parsed, options).map_err(store_error)?;
        let inner: Arc<dyn ObjectStore> = match prefix.as_ref().is_empty() {
            true => inner.into(),
            false => Arc::new(object_store::prefix::PrefixStore::new(inner, prefix)),
        };
        Store::new(inner, url)
    }

    /// `inner` is rooted at `url`, the store's location.
    pub fn new(inner: Arc<dyn ObjectStore>, url: &str) -> Result<Store> {
        let url = Url::parse(url).map_err(|e| Error::Invalid(format!("store url {url:?}: {e}")))?;
        let router = crate::placement::Router::new(inner);
        let inner: Arc<dyn ObjectStore> = Arc::new(router.clone());
        let lance =
            lance::io::ObjectStore::new(inner.clone(), url.clone(), None, None, false, true, 64, 3, None);
        Ok(Store {
            inner,
            router,
            url,
            lance: Arc::new(lance),
            session: Arc::default(),
            window: Arc::new(Semaphore::new(WINDOW_FLOOR as usize)),
            cache: None,
            footers: Arc::default(),
            heads: Arc::default(),
            runs: Arc::new(Memo { budget: MEMO, held: Mutex::default() }),
        })
    }

    /// Ranged reads go through `cache`.
    pub fn with_disk_cache(mut self, cache: DiskCache) -> Store {
        self.cache = Some(cache);
        self
    }

    pub fn table_path(&self, t: TableId) -> String {
        format!("tables/{}", t.0)
    }

    pub(crate) fn lance(&self) -> &Arc<lance::io::ObjectStore> {
        &self.lance
    }

    /// Table `t` at `version`, opened through this store and its shared metadata cache; a head
    /// manifest held here costs no request.
    pub(crate) async fn dataset(&self, t: TableId, version: u64) -> Result<Dataset> {
        let mut url = self.url.clone();
        url.set_path(&self.table_path(t));
        crate::lancefile::dataset(self, url, &self.session, version, self.known(t, version)).await
    }

    fn known(&self, t: TableId, version: u64) -> Option<Arc<Manifest>> {
        let heads = self.heads.lock().unwrap();
        heads.get(&t)?.iter().flatten().find(|m| m.version == version).cloned()
    }

    /// The manifest of `t` at `version`: the one this store last committed, or read once.
    pub(crate) async fn manifest(&self, t: TableId, version: u64) -> Result<Arc<Manifest>> {
        match self.known(t, version) {
            Some(m) => Ok(m),
            None => Ok(self.dataset(t, version).await?.manifest.clone()),
        }
    }

    /// `m` is the head of `t` now.
    pub(crate) fn committed(&self, t: TableId, m: Arc<Manifest>) {
        let mut heads = self.heads.lock().unwrap();
        let [head, before] = heads.entry(t).or_default();
        *before = head.replace(m);
    }

    pub async fn put(&self, path: &Path, bytes: Bytes) -> Result<()> {
        let held = (bytes.len() as u64).min(WINDOW_FLOOR) as u32;
        let _permit = self.window.acquire_many(held).await.expect("window never closes");
        let b = Backoff::default();
        match &pieces(bytes.len())[..] {
            [_] => retry(&b, || async {
                self.inner.put(path, PutPayload::from(bytes.clone())).await.map_err(store_error)
            })
            .await
            .map(drop),
            parts => {
                let mut upload = self.inner.put_multipart(path).await.map_err(store_error)?;
                let sent = parts.iter().map(|r| upload.put_part(PutPayload::from(bytes.slice(r.clone()))));
                let sent = try_join_all(sent).await.map_err(store_error);
                match sent {
                    Ok(_) => upload.complete().await.map(drop).map_err(store_error),
                    Err(e) => {
                        let _ = upload.abort().await;
                        Err(e)
                    }
                }
            }
        }
    }

    /// A streaming upload to `path`: one PUT if it ends within 32 MiB, else 16 MiB parts sent as
    /// they fill.
    pub fn sink(&self, path: Path) -> Sink {
        Sink { store: self.clone(), path, buf: vec![], upload: None, parts: vec![], len: 0 }
    }

    /// The bytes `r` of `path`; a cached range costs no request. Callers fetch in parallel.
    pub async fn get(&self, path: &Path, r: Range<u64>) -> Result<Bytes> {
        if let Some(hit) = self.cached(path, r.clone()) {
            return Ok(hit);
        }
        let bytes = self.fetch(path, r.clone()).await?;
        self.cache(path, r, &bytes);
        Ok(bytes)
    }

    /// The bytes `r` of `path` from the store, bypassing the disk cache.
    pub(crate) async fn fetch(&self, path: &Path, r: Range<u64>) -> Result<Bytes> {
        self.inner.get_range(path, r).await.map_err(store_error)
    }

    pub(crate) fn cached(&self, path: &Path, r: Range<u64>) -> Option<Bytes> {
        self.cache.as_ref()?.get(&format!("{path}@{}-{}", r.start, r.end))
    }

    /// Keeps `bytes`, the range `r` of `path` read as part of a larger read, in the disk cache.
    pub(crate) fn cache(&self, path: &Path, r: Range<u64>, bytes: &[u8]) {
        if let Some(c) = &self.cache {
            c.put(&format!("{path}@{}-{}", r.start, r.end), bytes);
        }
    }

    /// Deletes `paths` with DeleteObjects calls of up to 1,000 keys; a missing object is no error.
    pub async fn delete(&self, paths: Vec<Path>) -> Result<()> {
        let paths = futures::stream::iter(paths.into_iter().map(Ok)).boxed();
        let gone: Vec<_> = self.inner.delete_stream(paths).collect().await;
        let failed = gone.into_iter().filter_map(|r| r.err().map(store_error));
        failed.filter(|e| !matches!(e, Error::NotFound(_))).map(Err).next().unwrap_or(Ok(()))
    }

    /// An object's size, or `None` when it does not exist.
    pub async fn head(&self, path: &Path) -> Result<Option<u64>> {
        match self.inner.head(path).await.map_err(store_error) {
            Ok(meta) => Ok(Some(meta.size)),
            Err(Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }
}

/// A part in flight: spawned, so it uploads while the writer goes on, and holds its share of the
/// upload window until it lands.
type Part = tokio::task::JoinHandle<object_store::Result<()>>;

pub struct Sink {
    store: Store,
    path: Path,
    buf: Vec<u8>,
    upload: Option<Box<dyn object_store::MultipartUpload>>,
    parts: Vec<Part>,
    len: u64,
}

impl Sink {
    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub async fn write(&mut self, b: &[u8]) -> Result<()> {
        self.buf.extend_from_slice(b);
        self.len += b.len() as u64;
        if self.buf.len() <= SINGLE_PUT && (self.upload.is_none() || self.buf.len() <= PART) {
            return Ok(());
        }
        let upload = match &mut self.upload {
            Some(u) => u,
            None => {
                self.upload.insert(self.store.inner.put_multipart(&self.path).await.map_err(store_error)?)
            }
        };
        while self.buf.len() > PART {
            let rest = self.buf.split_off(PART);
            let window = self.store.window.clone().acquire_many_owned(PART as u32).await;
            let part = upload.put_part(PutPayload::from(std::mem::replace(&mut self.buf, rest)));
            self.parts.push(tokio::spawn(async move { (part.await, drop(window)).0 }));
        }
        Ok(())
    }

    pub async fn finish(mut self) -> Result<u64> {
        let Some(mut upload) = self.upload.take() else {
            self.store.put(&self.path, Bytes::from(std::mem::take(&mut self.buf))).await?;
            return Ok(self.len);
        };
        let last = upload.put_part(PutPayload::from(std::mem::take(&mut self.buf)));
        self.parts.push(tokio::spawn(last));
        let sent = try_join_all(std::mem::take(&mut self.parts)).await;
        let sent =
            sent.expect("upload parts do not panic").into_iter().collect::<object_store::Result<Vec<_>>>();
        match sent {
            Ok(_) => upload.complete().await.map_err(store_error)?,
            Err(e) => {
                let _ = upload.abort().await;
                return Err(store_error(e));
            }
        };
        Ok(self.len)
    }
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Store({})", self.url)
    }
}

/// A plain-file LRU cache of byte ranges within a byte budget (`FG_DISK_CACHE`). Recency is each
/// file's modification time, so a restart keeps it.
#[derive(Clone)]
pub struct DiskCache {
    pub(crate) dir: PathBuf,
    budget: u64,
    /// File name → (recency, bytes).
    index: Arc<Mutex<HashMap<String, (u64, u64)>>>,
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
            files.push((meta.modified().ctx("disk cache")?, name, meta.len()));
        }
        files.sort();
        let index = files.into_iter().zip(0..).map(|((_, name, len), n)| (name, (n, len)));
        let cache = DiskCache { dir: dir.to_owned(), budget, index: Arc::new(Mutex::new(index.collect())) };
        cache.evict(0);
        Ok(cache)
    }

    fn name(key: &str) -> String {
        blake3::hash(key.as_bytes()).to_hex()[..32].to_owned()
    }

    fn touch(&self, name: &str) {
        let mut index = self.index.lock().unwrap();
        let next = index.values().map(|e| e.0 + 1).max().unwrap_or(0);
        if let Some(e) = index.get_mut(name) {
            e.0 = next;
        }
    }

    pub fn get(&self, key: &str) -> Option<Bytes> {
        let name = Self::name(key);
        self.index.lock().unwrap().get(&name)?;
        let path = self.dir.join(&name);
        let bytes = std::fs::read(&path).ok()?;
        self.touch(&name);
        let now = std::time::SystemTime::now();
        let _ = std::fs::File::options().write(true).open(&path).and_then(|f| f.set_modified(now));
        Some(Bytes::from(bytes))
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

#[cfg(test)]
#[path = "tests/objstore.rs"]
mod tests;
