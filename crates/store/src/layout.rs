use std::path::{Path, PathBuf};
use std::sync::Arc;

use fg_core::{Error, Result};
use object_store::local::LocalFileSystem;
use object_store::{ObjectStore, ObjectStoreExt};

use crate::credentials::{Credentials, S3Credentials, StoreOptions};
use crate::disk::{BlockCache, BlockWrap, DiskCache};
use crate::{BlobStore, LanceSession};

/// Version of the reading contract written to `store/_fieldgraph.json`.
pub const CONTRACT_VERSION: u32 = 3;
/// Lance file format of every dataset Fieldgraph creates, named in `store/_fieldgraph.json`.
pub const LANCE_FORMAT: &str = "2.2";

/// Bytes of committed blobs a disk cache keeps unless `FG_DISK_CACHE` says otherwise.
const DISK_CACHE: u64 = 64 << 30;

/// Where a project's data lives. Paths follow the reading contract and never change.
#[derive(Clone)]
pub struct Store {
    uri: String,
    local: Option<PathBuf>,
    objects: Arc<dyn ObjectStore>,
    prefix: object_store::path::Path,
    blobs: BlobStore,
    lance: Arc<LanceSession>,
    disk: Arc<DiskCache>,
    /// Lance files of `disk_cache=True` outputs in the disk cache (stores in a bucket only:
    /// Lance reads a local directory directly).
    blocks: Option<Arc<BlockCache>>,
    /// The wrapper Lance builds this store's object store with: one allocation, since
    /// Lance's registry keys object stores by it.
    wrapper: Option<Arc<dyn lance::io::WrappingObjectStore>>,
    /// Set for a store opened with credentials that are not the process environment's.
    credentials: Option<Arc<Credentials>>,
}

/// Options of an S3 store that are settings, not credentials.
const LOCATION_OPTIONS: [&str; 3] = ["aws_endpoint", "aws_region", "allow_http"];

impl Store {
    /// Open (and initialise) a store at a local directory or an object-store URL.
    /// `cache_dir` holds downloaded blobs for remote stores.
    pub async fn open(uri: &str, cache_dir: &Path) -> Result<Store> {
        Store::open_with(uri, cache_dir, None).await
    }

    /// Open an `s3://` store with `credentials` instead of the process environment's.
    pub async fn open_with(
        uri: &str,
        cache_dir: &Path,
        credentials: Option<Arc<Credentials>>,
    ) -> Result<Store> {
        let (objects, prefix, local): (Arc<dyn ObjectStore>, _, _) = if let Some(c) = &credentials {
            let url = url::Url::parse(uri).map_err(Error::storage)?;
            if url.scheme() != "s3" {
                return Err(Error::Storage(format!(
                    "{uri}: stores with their own credentials are s3:// buckets"
                )));
            }
            let first = c.options().await?;
            let mut b = object_store::aws::AmazonS3Builder::new().with_url(uri);
            for k in LOCATION_OPTIONS {
                if let Some(v) = first.get(k) {
                    b = b.with_config(k.parse().map_err(Error::storage)?, v);
                }
            }
            let s3 = b
                .with_credentials(Arc::new(S3Credentials(c.clone())))
                .build()
                .map_err(Error::storage)?;
            let prefix =
                object_store::path::Path::from_url_path(url.path()).map_err(Error::storage)?;
            (Arc::new(s3), prefix, None)
        } else if uri.contains("://") {
            let url = url::Url::parse(uri).map_err(Error::storage)?;
            let path =
                object_store::path::Path::from_url_path(url.path()).map_err(Error::storage)?;
            // Buckets take this process's credentials and endpoint from its environment
            // (AWS_*, GOOGLE_*), as the SDKs do.
            let store: Arc<dyn ObjectStore> = match url.scheme() {
                "s3" | "s3a" => Arc::new(
                    object_store::aws::AmazonS3Builder::from_env()
                        .with_url(uri)
                        .build()
                        .map_err(Error::storage)?,
                ),
                "gs" => Arc::new(
                    object_store::gcp::GoogleCloudStorageBuilder::from_env()
                        .with_url(uri)
                        .build()
                        .map_err(Error::storage)?,
                ),
                _ => Arc::from(object_store::parse_url(&url).map_err(Error::storage)?.0),
            };
            (store, path, None)
        } else {
            let dir = PathBuf::from(uri);
            std::fs::create_dir_all(&dir)?;
            let dir = dir.canonicalize()?;
            (
                Arc::new(LocalFileSystem::new()),
                object_store::path::Path::from_filesystem_path(&dir).map_err(Error::storage)?,
                Some(dir),
            )
        };
        let uri = match &local {
            Some(dir) => dir.to_string_lossy().into_owned(),
            None => uri.trim_end_matches('/').to_string(),
        };
        let cache_limit = match std::env::var("FG_DISK_CACHE") {
            Ok(v) => fg_core::parse_size(&v)?,
            Err(_) => DISK_CACHE,
        };
        let lance = Arc::new(LanceSession::default());
        let disk = Arc::new(DiskCache::new(cache_dir.to_path_buf(), cache_limit));
        let blobs = BlobStore::new(
            format!("{uri}/blobs.lance"),
            disk.clone(),
            credentials.clone(),
            lance.clone(),
        );
        let blocks = local
            .is_none()
            .then(|| Arc::new(BlockCache::new(disk.clone(), prefix.to_string())));
        let store = Store {
            uri,
            local,
            objects,
            prefix,
            blobs,
            lance,
            disk,
            wrapper: blocks
                .clone()
                .map(|b| Arc::new(BlockWrap(b)) as Arc<dyn lance::io::WrappingObjectStore>),
            blocks,
            credentials,
        };
        store.write_contract().await?;
        Ok(store)
    }

    pub fn uri(&self) -> &str {
        &self.uri
    }

    /// The local directory of a test-mode / single-machine store.
    pub fn local_dir(&self) -> Option<&Path> {
        self.local.as_deref()
    }

    /// Options for Lance to open this store's datasets with, when the store has its own
    /// credentials (they are refreshed before they expire).
    pub async fn dataset_options(&self) -> Result<Option<StoreOptions>> {
        match &self.credentials {
            Some(c) => Ok(Some(c.options().await?)),
            None => Ok(None),
        }
    }

    /// Parameters for Lance to open and write this store's datasets with: its own
    /// credentials, if it has them, and the disk cache of Lance files.
    pub async fn object_params(&self) -> Result<lance::io::ObjectStoreParams> {
        let mut params = lance::io::ObjectStoreParams {
            object_store_wrapper: self.wrapper.clone(),
            ..Default::default()
        };
        if let Some(o) = self.dataset_options().await? {
            params.storage_options_accessor = Some(Arc::new(
                lance::io::StorageOptionsAccessor::with_static_options(o.into_iter().collect()),
            ));
        }
        Ok(params)
    }

    /// Cache the Lance files this machine writes in these datasets (`disk_cache=True`
    /// outputs; URIs from `table_uri` and `cache_uri`).
    pub fn disk_cache_datasets<'a>(&self, uris: impl IntoIterator<Item = &'a str>) {
        if let Some(b) = &self.blocks {
            b.datasets(
                uris.into_iter()
                    .filter_map(|u| self.rel(u).map(str::to_string)),
            );
        }
    }

    /// Keep these Lance data files (URIs) in the disk cache: cached when read or written.
    pub fn keep_data_files<I: IntoIterator<Item = String>>(&self, uris: I) {
        if let Some(b) = &self.blocks {
            b.keep(
                uris.into_iter()
                    .filter_map(|u| self.rel(&u).map(str::to_string)),
            );
        }
    }

    /// Drop what the disk cache holds of outputs that are not `disk_cache=True` (once
    /// uploaded), and forget which are: a node calls it when no job of the project runs.
    pub fn release_disk_cache(&self) -> Result<()> {
        self.blobs.clear_keep();
        if let Some(b) = &self.blocks {
            b.clear();
        }
        self.disk.release()
    }

    fn rel<'a>(&self, uri: &'a str) -> Option<&'a str> {
        uri.strip_prefix(self.uri.as_str())?.strip_prefix('/')
    }

    /// The Lance session to open and write this store's datasets with.
    pub fn lance(&self) -> &LanceSession {
        &self.lance
    }

    pub fn blobs(&self) -> &BlobStore {
        &self.blobs
    }

    /// `store/tables/<table>.lance`
    pub fn table_uri(&self, table: &str) -> String {
        format!("{}/tables/{table}.lance", self.uri)
    }

    /// `store/cache/<op>.lance`: an op's cache entries.
    pub fn cache_uri(&self, op: &str) -> String {
        format!("{}/cache/{op}.lance", self.uri)
    }

    /// `store/system/<name>.lance`: `fg.calls`, `fg.logs`, `fg.errors`.
    pub fn system_uri(&self, name: &str) -> String {
        format!("{}/system/{name}.lance", self.uri)
    }

    /// Write an object at `rel` (a path under the store root) in one PUT.
    pub async fn put_object(&self, rel: &str, bytes: Vec<u8>) -> Result<()> {
        let path = self.object_path(rel)?;
        self.objects
            .put(&path, bytes.into())
            .await
            .map_err(Error::storage)?;
        Ok(())
    }

    /// The bytes `range` of the object at `rel` (one ranged GET).
    pub async fn get_range(&self, rel: &str, range: std::ops::Range<u64>) -> Result<bytes::Bytes> {
        let path = self.object_path(rel)?;
        self.objects
            .get_range(&path, range)
            .await
            .map_err(Error::storage)
    }

    /// The size of the object at `rel`.
    pub async fn object_size(&self, rel: &str) -> Result<u64> {
        let path = self.object_path(rel)?;
        Ok(self.objects.head(&path).await.map_err(Error::storage)?.size)
    }

    /// Paths (relative to the store root) of the objects under `rel`, sorted.
    pub async fn list_objects(&self, rel: &str) -> Result<Vec<String>> {
        use futures::TryStreamExt;
        let prefix = self.object_path(rel)?;
        let listed = self.objects.list(Some(&prefix));
        let out = listed.map_ok(|m| m.location.to_string()).try_collect();
        Ok(self.relative(out.await.map_err(Error::storage)?))
    }

    /// Paths of the objects under `rel` that sort after `after` (a path under `rel`),
    /// sorted: one listing from there, however many objects come before it.
    pub async fn list_objects_after(&self, rel: &str, after: &str) -> Result<Vec<String>> {
        use futures::TryStreamExt;
        let prefix = self.object_path(rel)?;
        let offset = self.object_path(after)?;
        let listed = self.objects.list_with_offset(Some(&prefix), &offset);
        let out = listed.map_ok(|m| m.location.to_string()).try_collect();
        Ok(self.relative(out.await.map_err(Error::storage)?))
    }

    /// The directories right under `rel`, as paths relative to the store root, sorted.
    pub async fn list_dirs(&self, rel: &str) -> Result<Vec<String>> {
        let prefix = self.object_path(rel)?;
        let listed = self
            .objects
            .list_with_delimiter(Some(&prefix))
            .await
            .map_err(Error::storage)?;
        Ok(self.relative(
            listed
                .common_prefixes
                .iter()
                .map(|p| p.to_string())
                .collect(),
        ))
    }

    /// Store paths relative to the store root, sorted.
    fn relative(&self, mut paths: Vec<String>) -> Vec<String> {
        let root = format!("{}/", self.prefix);
        for p in &mut paths {
            if let Some(r) = p.strip_prefix(&root) {
                *p = r.to_string();
            }
        }
        paths.sort();
        paths
    }

    fn object_path(&self, rel: &str) -> Result<object_store::path::Path> {
        let mut path = self.prefix.clone();
        for part in rel.split('/').filter(|p| !p.is_empty()) {
            if part == ".." {
                return Err(Error::PermissionDenied(format!("bad store path {rel:?}")));
            }
            path = path.join(part);
        }
        Ok(path)
    }

    async fn write_contract(&self) -> Result<()> {
        let path = self.prefix.clone().join("_fieldgraph.json");
        if self.objects.head(&path).await.is_ok() {
            return Ok(());
        }
        let body = serde_json::json!({
            "contract": CONTRACT_VERSION,
            "lance_format": LANCE_FORMAT,
            "tables": "tables/<table>.lance",
            "blobs": {
                "dataset": "blobs.lance",
                "columns": {"hash": "fixed_size_binary(32), BLAKE3",
                            "bytes": "large_binary, Lance blob encoding (take_blobs)",
                            "written": "int64, microseconds since the epoch"}
            },
            "system_columns": {
                "_id": "utf8", "_pos": "list<int64>", "_job": "utf8",
                "_parent": "utf8", "_call": "utf8",
                "_cursor": "list<struct<param: utf8, table: utf8, version: int64, pass: int64, offset: int64>>"
            },
            "internal_columns": "__fg_*",
            "versions": "each commit is a Lance version; job and call ids are Lance tags"
        });
        let bytes = serde_json::to_vec_pretty(&body).map_err(Error::storage)?;
        self.objects
            .put(&path, bytes.into())
            .await
            .map_err(Error::storage)?;
        Ok(())
    }
}
