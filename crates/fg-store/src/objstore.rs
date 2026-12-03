//! Object store under one root: PUT/multipart within a 128 MiB window, LRU disk cache, outage retries, and Lance tables.

use crate::{diskcache::MEMO, diskcache::Memo, lancefile::Decoded};
use bytes::Bytes;
use fg_model::formats::Footer;
use fg_model::ids::TableId;
use fg_model::{Error, Result};
use futures::{StreamExt, future::try_join_all};
use lance::table::format::Manifest;
use lance::{Dataset, session::Session};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use tokio::sync::Semaphore;
use url::Url;

pub use crate::local::{DiskCache, prefetch};
pub use crate::stage::{deferring, landed};

pub const SINGLE_PUT: usize = 32 << 20;
pub const PART: usize = 16 << 20;
pub const WINDOW_FLOOR: u64 = 128 << 20;

pub fn window(configured: u64) -> u64 {
    configured.max(WINDOW_FLOOR)
}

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

type Heads = [Option<Arc<Manifest>>; 2];
type IdRuns = HashMap<TableId, (u64, Arc<Vec<crate::keymap::Run>>)>;
type Pinned = (HashMap<(TableId, u64), usize>, HashMap<TableId, [u64; 2]>);

/// A live lease's pinned Lance versions (`Store::pin_manifests`), released on drop.
pub struct Pins(Arc<Mutex<Pinned>>, Vec<(TableId, u64)>);

impl Drop for Pins {
    fn drop(&mut self) {
        let mut pinned = self.0.lock().unwrap();
        for v in &self.1 {
            let n = pinned.0.get_mut(v).expect("a pin is counted");
            *n -= 1;
            if *n == 0 {
                pinned.0.remove(v);
            }
        }
    }
}

#[derive(Clone)]
pub struct Store {
    pub(crate) footers: Arc<Mutex<HashMap<String, Arc<Footer>>>>,
    pub(crate) blooms: Arc<Mutex<crate::keymap::Blooms>>,
    heads: Arc<Mutex<HashMap<TableId, Heads>>>,
    pub(crate) id_runs: Arc<Mutex<IdRuns>>,
    pub(crate) runs: Arc<Memo<Decoded>>,
    pinned: Arc<Mutex<Pinned>>,
    pub(crate) claimed: Arc<std::sync::OnceLock<String>>,
    pub(crate) inner: Arc<dyn ObjectStore>,
    pub(crate) router: crate::placement::Router,
    url: Url,
    lance: Arc<lance::io::ObjectStore>,
    session: Arc<Session>,
    window: Arc<Semaphore>,
    cache: Option<DiskCache>,
    pub(crate) local: crate::local::Local,
    pub(crate) lost: Arc<std::sync::atomic::AtomicBool>,
}

const LANCE_METADATA: usize = 64 << 20;

impl Store {
    pub fn connect(url: &str, options: &[(&str, &str)]) -> Result<Store> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let parsed = Url::parse(url).map_err(|e| Error::Invalid(format!("store url {url:?}: {e}")))?;
        let cloud = |k: &String| ["AWS_", "GOOGLE_", "AZURE_"].iter().any(|p| k.starts_with(p));
        let env = std::env::vars().filter(|(k, _)| cloud(k)).map(|(k, v)| (k.to_lowercase(), v));
        let options = env.chain(options.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        use object_store::ObjectStoreScheme as Scheme;
        let (inner, prefix) = match Scheme::parse(&parsed).map_err(|e| store_error(e.into()))? {
            (Scheme::AmazonS3, prefix) => (crate::stage::s3(&parsed, options)?, prefix),
            _ => object_store::parse_url_opts(&parsed, options).map_err(store_error)?,
        };
        let inner: Arc<dyn ObjectStore> = match prefix.as_ref().is_empty() {
            true => inner.into(),
            false => Arc::new(object_store::prefix::PrefixStore::new(inner, prefix)),
        };
        Store::new(inner, url)
    }

    pub fn new(inner: Arc<dyn ObjectStore>, url: &str) -> Result<Store> {
        let url = Url::parse(url).map_err(|e| Error::Invalid(format!("store url {url:?}: {e}")))?;
        let router = crate::placement::Router::new(inner);
        let local = crate::local::Local::new(Arc::new(router.clone()));
        let inner: Arc<dyn ObjectStore> = Arc::new(local.clone());
        let lance =
            lance::io::ObjectStore::new(inner.clone(), url.clone(), None, None, false, true, 64, 3, None);
        Ok(Store {
            inner,
            router,
            url,
            lance: Arc::new(lance),
            session: Arc::new(Session::new(0, LANCE_METADATA, Arc::default())),
            window: Arc::new(Semaphore::new(WINDOW_FLOOR as usize)),
            cache: None,
            local,
            footers: Arc::default(),
            blooms: Arc::default(),
            heads: Arc::default(),
            id_runs: Arc::default(),
            runs: Arc::new(Memo { budget: MEMO, held: Mutex::default() }),
            pinned: Arc::default(),
            claimed: Arc::default(),
            lost: Arc::default(),
        })
    }

    pub fn with_disk_cache(mut self, cache: DiskCache) -> Store {
        self.local.set_cache(cache.clone());
        self.cache = Some(cache);
        self
    }

    pub fn keep_local(&self, t: TableId, on: bool) {
        self.local.keep(t, on);
    }

    pub fn table_path(&self, t: TableId) -> String {
        format!("tables/{}", t.0)
    }

    pub(crate) fn local_root(&self) -> Option<std::path::PathBuf> {
        self.url.to_file_path().ok()
    }

    pub fn local_packs(&self) -> Option<std::path::PathBuf> {
        self.local_root().map(|p| p.join("blobs"))
    }

    pub(crate) fn lance(&self) -> &Arc<lance::io::ObjectStore> {
        &self.lance
    }

    pub(crate) async fn dataset(&self, t: TableId, version: u64) -> Result<Dataset> {
        let mut url = self.url.clone();
        url.set_path(&self.table_path(t));
        crate::lancefile::dataset(self, url, &self.session, version, self.known(t, version)).await
    }

    fn known(&self, t: TableId, version: u64) -> Option<Arc<Manifest>> {
        let heads = self.heads.lock().unwrap();
        heads.get(&t)?.iter().flatten().find(|m| m.version == version).cloned()
    }

    pub(crate) fn cached_manifest(&self, t: TableId, version: u64) -> Option<Arc<Manifest>> {
        self.known(t, version).or_else(|| {
            let p = lance_table::io::commit::ManifestNamingScheme::V2
                .manifest_path(&Path::from(self.table_path(t)), version);
            match self.runs.get(p.as_ref()) {
                Some(Decoded::Manifest(m)) => Some(m),
                _ => None,
            }
        })
    }

    pub async fn manifest(&self, t: TableId, version: u64) -> Result<Arc<Manifest>> {
        match self.known(t, version) {
            Some(m) => Ok(m),
            None => crate::lancefile::read_manifest(self, &Path::from(self.table_path(t)), version).await,
        }
    }

    pub fn pin_manifests(&self, lance: &[(TableId, u64)]) -> Pins {
        let mut pinned = self.pinned.lock().unwrap();
        lance.iter().for_each(|v| *pinned.0.entry(*v).or_default() += 1);
        Pins(self.pinned.clone(), lance.to_vec())
    }

    /// Evicts decoded manifests of `t` older than the two newest notified, except live pins.
    pub fn release_manifests(&self, t: TableId, v: u64) {
        let (below, pinned): (u64, Vec<u64>) = {
            let (pins, newest) = &mut *self.pinned.lock().unwrap();
            let n = newest.entry(t).or_default();
            *n = if v > n[0] { [v, n[0]] } else { *n };
            (n[1], pins.keys().filter(|p| p.0 == t).map(|p| p.1).collect())
        };
        let prefix = format!("{}/_versions/", self.table_path(t));
        let ver = |k: &str| {
            Some(u64::MAX - k.strip_prefix(&prefix)?.strip_suffix(".manifest")?.parse::<u64>().ok()?)
        };
        let (order, map, used) = &mut *self.runs.held.lock().unwrap();
        order.retain(|(k, n)| {
            let gone = ver(k).is_some_and(|v| v < below && !pinned.contains(&v));
            if gone {
                map.remove(k);
                *used -= n;
            }
            !gone
        });
    }

    pub(crate) fn committed(&self, t: TableId, m: Arc<Manifest>) {
        let mut heads = self.heads.lock().unwrap();
        let [head, before] = heads.entry(t).or_default();
        *before = head.replace(m);
    }

    pub async fn put(&self, path: &Path, bytes: Bytes) -> Result<()> {
        let held = (bytes.len() as u64).min(WINDOW_FLOOR) as u32;
        let _permit = self.window.acquire_many(held).await.expect("window never closes");
        match &pieces(bytes.len())[..] {
            [_] => self
                .outage(|| async {
                    self.inner.put(path, PutPayload::from(bytes.clone())).await.map_err(store_error)
                })
                .await
                .map(drop),
            parts => {
                let mut upload = self.inner.put_multipart(path).await.map_err(store_error)?;
                let sent = parts.iter().map(|r| upload.put_part(PutPayload::from(bytes.slice(r.clone()))));
                match try_join_all(sent).await.map_err(store_error) {
                    Ok(_) => upload.complete().await.map(drop).map_err(store_error),
                    Err(e) => {
                        let _ = upload.abort().await;
                        Err(e)
                    }
                }
            }
        }
    }

    pub fn sink(&self, path: Path) -> Sink {
        Sink { store: self.clone(), path, buf: vec![], upload: None, parts: vec![], len: 0 }
    }

    pub async fn get(&self, path: &Path, r: Range<u64>) -> Result<Bytes> {
        if let Some(hit) = self.cached(path, r.clone()) {
            return Ok(hit);
        }
        let bytes = self.fetch(path, r.clone()).await?;
        self.cache(path, r, &bytes);
        Ok(bytes)
    }

    pub(crate) async fn fetch(&self, path: &Path, r: Range<u64>) -> Result<Bytes> {
        self.inner.get_range(path, r).await.map_err(store_error)
    }

    pub(crate) fn cached(&self, path: &Path, r: Range<u64>) -> Option<Bytes> {
        self.cache.as_ref()?.get(&format!("{path}@{}-{}", r.start, r.end))
    }

    pub(crate) fn cache(&self, path: &Path, r: Range<u64>, bytes: &[u8]) {
        if let Some(c) = &self.cache
            && c.len(&crate::local::whole(path)).is_none()
        {
            c.put(&format!("{path}@{}-{}", r.start, r.end), bytes);
        }
    }

    pub async fn delete(&self, paths: Vec<Path>) -> Result<()> {
        let paths = futures::stream::iter(paths.into_iter().map(Ok)).boxed();
        let gone: Vec<_> = self.inner.delete_stream(paths).collect().await;
        let failed = gone.into_iter().filter_map(|r| r.err().map(store_error));
        failed.filter(|e| !matches!(e, Error::NotFound(_))).map(Err).next().unwrap_or(Ok(()))
    }

    pub async fn head(&self, path: &Path) -> Result<Option<u64>> {
        match self.inner.head(path).await.map_err(store_error) {
            Ok(meta) => Ok(Some(meta.size)),
            Err(Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }
}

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
        self.flush(None).await
    }

    /// Appends owned `b`, sending a `PART`-sized chunk directly without copying when buffer is empty.
    pub async fn write_bytes(&mut self, b: Bytes) -> Result<()> {
        self.len += b.len() as u64;
        if self.upload.is_none() && self.buf.len() + b.len() <= SINGLE_PUT {
            self.buf.extend_from_slice(&b);
            return Ok(());
        }
        self.flush(Some(b)).await
    }

    async fn flush(&mut self, extra: Option<Bytes>) -> Result<()> {
        let total = self.buf.len() + extra.as_ref().map_or(0, Bytes::len);
        if total <= SINGLE_PUT && (self.upload.is_none() || total < PART) {
            if let Some(b) = extra {
                self.buf.extend_from_slice(&b);
            }
            return Ok(());
        }
        let upload = match &mut self.upload {
            Some(u) => u,
            None => {
                self.upload.insert(self.store.inner.put_multipart(&self.path).await.map_err(store_error)?)
            }
        };
        if let Some(b) = extra {
            if self.buf.is_empty() && b.len() == PART {
                let w = self.store.window.clone().acquire_many_owned(PART as u32).await;
                let p = upload.put_part(PutPayload::from(b));
                self.parts.push(tokio::spawn(async move { (p.await, drop(w)).0 }));
                return Ok(());
            }
            self.buf.extend_from_slice(&b);
        }
        while self.buf.len() >= PART {
            let rest = self.buf.split_off(PART);
            let w = self.store.window.clone().acquire_many_owned(PART as u32).await;
            let p = upload.put_part(PutPayload::from(std::mem::replace(&mut self.buf, rest)));
            self.parts.push(tokio::spawn(async move { (p.await, drop(w)).0 }));
        }
        Ok(())
    }

    pub async fn finish(mut self) -> Result<u64> {
        let Some(mut upload) = self.upload.take() else {
            let bytes = Bytes::from(std::mem::take(&mut self.buf));
            if !crate::stage::defer(&self.store, &self.path, &bytes).await? {
                self.store.put(&self.path, bytes).await?;
            }
            return Ok(self.len);
        };
        if !self.buf.is_empty() {
            self.parts.push(tokio::spawn(upload.put_part(PutPayload::from(std::mem::take(&mut self.buf)))));
        }
        let sent = try_join_all(std::mem::take(&mut self.parts)).await.expect("upload parts do not panic");
        match sent.into_iter().collect::<object_store::Result<Vec<_>>>() {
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

#[cfg(test)]
#[path = "tests/objstore.rs"]
mod tests;
