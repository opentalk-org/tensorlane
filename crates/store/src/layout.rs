use std::path::{Path, PathBuf};
use std::sync::Arc;

use fg_core::{Error, Result};
use object_store::local::LocalFileSystem;
use object_store::{ObjectStore, ObjectStoreExt};

use crate::credentials::{Credentials, S3Credentials, StoreOptions};
use crate::disk::{BlockCache, BlockWrap, DiskCache};
use crate::{BlobStore, LanceSession};

/// Version of the reading contract written to `store/_fieldgraph.json`.
pub const CONTRACT_VERSION: u32 = 4;
/// Lance file format of every dataset Fieldgraph creates, named in `store/_fieldgraph.json`.
pub const LANCE_FORMAT: &str = "2.2";

/// The file at a store root that describes it (and names it: `store_id`).
const CONTRACT_FILE: &str = "_fieldgraph.json";

/// Written by a cluster coordinator, which then commits every version of the root's tables
/// from heads it holds in memory: a process writing the root directly would make them stale.
const COMMITTER_FILE: &str = "_coordinator.json";

/// Bytes of committed blobs a disk cache keeps unless `FG_DISK_CACHE` says otherwise.
const DISK_CACHE: u64 = 64 << 30;

/// Where a project's data lives. Paths follow the reading contract and never change.
#[derive(Clone)]
pub struct Store {
    uri: String,
    /// The root's `store_id` (`_fieldgraph.json`).
    id: String,
    /// Device and inode of a local root's `_fieldgraph.json` when opened (`verify`).
    marker: Option<(u64, u64)>,
    local: Option<PathBuf>,
    objects: Arc<dyn ObjectStore>,
    prefix: object_store::path::Path,
    blobs: BlobStore,
    lance: Arc<LanceSession>,
    disk: Arc<DiskCache>,
    /// Lance files of `disk_cache=True` tables in the disk cache (stores in a bucket only:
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

/// Why a process does not see a store root at a URI (`Store::see`, `Store::probe`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unseen {
    /// No store there: the path does not exist or holds no `_fieldgraph.json`.
    Missing,
    /// `_fieldgraph.json` there names another store (another disk at the same path).
    OtherStore(String),
    /// The store is there, but a probe write failed.
    NotWritable(String),
    /// The object store did not answer (credentials, network).
    Unreachable(String),
}

impl std::fmt::Display for Unseen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Unseen::Missing => write!(f, "missing path"),
            Unseen::OtherStore(id) => write!(f, "different store_id ({id})"),
            Unseen::NotWritable(e) => write!(f, "no write permission ({e})"),
            Unseen::Unreachable(e) => write!(f, "unreachable ({e})"),
        }
    }
}

/// What `_fieldgraph.json` at a root says about its identity.
enum Contract {
    Absent,
    /// Written before stores had ids.
    NoId,
    Id(String),
}

/// An object store and the root prefix of a store in it; `local` for a directory.
type Located = (
    Arc<dyn ObjectStore>,
    object_store::path::Path,
    Option<PathBuf>,
);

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
        let cache_limit = match std::env::var("FG_DISK_CACHE") {
            Ok(v) => fg_core::parse_size(&v)?,
            Err(_) => DISK_CACHE,
        };
        let disk = Arc::new(DiskCache::new(cache_dir.to_path_buf(), cache_limit));
        let located = locate(uri, credentials.as_ref(), true).await?;
        let mut store = Store::assemble(uri, located, disk, credentials);
        store.id = store.write_contract(None).await?;
        store.marker = store.mark();
        Ok(store)
    }

    /// Another store root of `project`, whose store this is (`p.table(store=)`), sharing
    /// its disk cache. `expected`: the store_id the catalog has for it; `None` creates the
    /// root if needed (definition time), and fails unless this process can write it. A root
    /// holds the tables of one project: one another project created fails.
    pub async fn open_other(
        &self,
        uri: &str,
        expected: Option<&str>,
        project: &str,
    ) -> Result<Store> {
        let fail = |why: Unseen| Error::Storage(format!("store {uri}: {why}"));
        let located = locate(uri, None, expected.is_none())
            .await
            .map_err(|e| match expected {
                Some(_) => fail(Unseen::Missing),
                None => Error::Storage(format!("store {uri}: cannot create it ({e})")),
            })?;
        let mut store = Store::assemble(uri, located, self.disk.clone(), None);
        store.id = match expected {
            None => store
                .write_contract(Some(project))
                .await
                .map_err(|e| fail(Unseen::NotWritable(e.to_string())))?,
            Some(id) => match store
                .contract()
                .await
                .map_err(|e| fail(Unseen::Unreachable(e.to_string())))?
            {
                Contract::Id(found) if found == id => found,
                Contract::Id(found) => return Err(fail(Unseen::OtherStore(found))),
                Contract::Absent | Contract::NoId => return Err(fail(Unseen::Missing)),
            },
        };
        if store.uri != self.uri {
            let owner = store.owner().await?;
            if owner.as_deref() != Some(project) {
                return Err(Error::Definition(format!(
                    "store {uri} holds the tables of {}; a store root holds the tables of one \
                     project, so project {project:?} needs a root of its own",
                    match owner {
                        Some(o) => format!("project {o:?}"),
                        None => "a project as its own store".to_string(),
                    }
                )));
            }
        }
        store.probe_write().await.map_err(fail)?;
        store.marker = store.mark();
        Ok(store)
    }

    /// The store_id of the store at `uri` as this process sees it, after a probe write;
    /// never creates anything (a node runtime reports what it sees, design §7).
    pub async fn see(uri: &str) -> std::result::Result<String, Unseen> {
        let located = locate(uri, None, false)
            .await
            .map_err(|_| Unseen::Missing)?;
        let disk = Arc::new(DiskCache::new(std::env::temp_dir(), 0));
        let store = Store::assemble(uri, located, disk, None);
        let id = match store.contract().await {
            Ok(Contract::Id(id)) => id,
            Ok(_) => return Err(Unseen::Missing),
            Err(e) => return Err(Unseen::Unreachable(e.to_string())),
        };
        store.probe_write().await?;
        Ok(id)
    }

    fn assemble(
        uri: &str,
        (objects, prefix, local): Located,
        disk: Arc<DiskCache>,
        credentials: Option<Arc<Credentials>>,
    ) -> Store {
        let uri = match &local {
            Some(dir) => dir.to_string_lossy().into_owned(),
            None => uri.trim_end_matches('/').to_string(),
        };
        let lance = Arc::new(LanceSession::default());
        let blobs = BlobStore::new(
            format!("{uri}/blobs.lance"),
            disk.clone(),
            credentials.clone(),
            lance.clone(),
        );
        let blocks = local
            .is_none()
            .then(|| Arc::new(BlockCache::new(disk.clone(), prefix.to_string())));
        Store {
            uri,
            id: String::new(),
            marker: None,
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
        }
    }

    /// This root's identity, from its `_fieldgraph.json`.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Fail unless the directory this local store was opened at is still the same one:
    /// a vanished mount fails here instead of a write creating an empty store in its
    /// place. One `stat`; stores in a bucket pass.
    pub fn verify(&self) -> Result<()> {
        let (Some(dir), Some(marker)) = (&self.local, self.marker) else {
            return Ok(());
        };
        match file_identity(&dir.join(CONTRACT_FILE)) {
            Some(m) if m == marker => Ok(()),
            _ => Err(Error::Storage(format!(
                "store {} (store_id {}) is gone: {} no longer holds it",
                self.uri,
                self.id,
                dir.display()
            ))),
        }
    }

    /// Whether this process still sees this store: its `_fieldgraph.json` names it, and a
    /// probe write succeeds.
    pub async fn probe(&self) -> std::result::Result<(), Unseen> {
        if self.local.as_ref().is_some_and(|d| !d.is_dir()) {
            return Err(Unseen::Missing);
        }
        match self.contract().await {
            Ok(Contract::Id(id)) if id == self.id => {}
            Ok(Contract::Id(id)) => return Err(Unseen::OtherStore(id)),
            Ok(_) => return Err(Unseen::Missing),
            Err(e) => return Err(Unseen::Unreachable(e.to_string())),
        }
        self.probe_write().await
    }

    async fn probe_write(&self) -> std::result::Result<(), Unseen> {
        let path = self
            .prefix
            .clone()
            .join("_probe")
            .join(fg_core::new_call_id());
        self.objects
            .put(&path, b"probe".to_vec().into())
            .await
            .map_err(|e| Unseen::NotWritable(e.to_string()))?;
        self.objects
            .delete(&path)
            .await
            .map_err(|e| Unseen::NotWritable(e.to_string()))
    }

    fn mark(&self) -> Option<(u64, u64)> {
        file_identity(&self.local.as_ref()?.join(CONTRACT_FILE))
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

    /// Files this process holds in memory (`disk::BlockCache::held_files`), by path under
    /// the store: what a job's plan carries to its nodes.
    pub fn held_files(
        &self,
        names: &[String],
        dirs: &[String],
        budget: usize,
    ) -> Vec<(String, bytes::Bytes)> {
        match &self.blocks {
            Some(b) => b.held_files(names, dirs, budget),
            None => Vec::new(),
        }
    }

    /// The files of these dataset versions (URI, version) a node opens first and this
    /// process holds: each version's manifest and the dataset's index files.
    pub fn version_files(
        &self,
        datasets: &[(String, u64)],
        budget: usize,
    ) -> Vec<(String, bytes::Bytes)> {
        let mut names = Vec::new();
        let mut dirs = Vec::new();
        for (uri, v) in datasets {
            if let Some(dir) = self.rel(uri) {
                names.push(format!("{dir}/_versions/{:020}.manifest", u64::MAX - v));
                dirs.push(format!("{dir}/_indices"));
            }
        }
        self.held_files(&names, &dirs, budget)
    }

    /// Hold files a job's plan carried: reading them makes no request.
    pub fn hold_files<'a>(&self, files: impl IntoIterator<Item = (&'a String, &'a Vec<u8>)>) {
        if let Some(b) = &self.blocks {
            b.hold_files(
                files
                    .into_iter()
                    .map(|(k, v)| (k.clone(), bytes::Bytes::from(v.clone()))),
            );
        }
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

    /// Whether this machine caches the Lance files it writes in this dataset (a URI from
    /// `table_uri` or `cache_uri`).
    pub fn caches_writes(&self, uri: &str) -> bool {
        match (&self.blocks, self.rel(uri)) {
            (Some(b), Some(dir)) => b.caches(dir),
            _ => false,
        }
    }

    /// Read these Lance data files (URIs) of datasets whose written files this machine
    /// caches into the disk cache, as if it had written them: files the coordinator wrote
    /// from this machine's commit log.
    pub async fn cache_written(&self, uris: impl IntoIterator<Item = String>) -> Result<()> {
        let Some(b) = &self.blocks else {
            return Ok(());
        };
        let cached = crate::disk::Cached::new(self.objects.clone(), b.clone());
        for uri in uris {
            if let Some(rel) = self.rel(&uri) {
                cached
                    .fill(&self.object_path(rel)?)
                    .await
                    .map_err(Error::storage)?;
            }
        }
        Ok(())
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

    /// Drop what the disk cache holds of tables that are not `disk_cache=True` (once
    /// uploaded), and forget which are: a node calls it when no job of the project runs.
    pub fn release_disk_cache(&self) -> Result<()> {
        self.blobs.clear_keep();
        if let Some(b) = &self.blocks {
            b.clear();
        }
        self.disk.release()
    }

    /// The disk cache for a node's one budget over its caches: its directory, the files
    /// eviction must not take (blobs waiting for their commit) and the transient ones
    /// (the others are kept for `disk_cache=True` tables and call values).
    pub fn disk_cache_state(
        &self,
    ) -> (
        PathBuf,
        std::collections::HashSet<PathBuf>,
        std::collections::HashSet<PathBuf>,
    ) {
        self.disk.state()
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
        table_uri(&self.uri, table)
    }

    /// `store/cache/<op>.lance`: an op's cache entries.
    pub fn cache_uri(&self, op: &str) -> String {
        cache_uri(&self.uri, op)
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

    /// Write the object at `rel` unless one is there already (then nothing is written).
    pub async fn put_new_object(&self, rel: &str, bytes: Vec<u8>) -> Result<()> {
        let path = self.object_path(rel)?;
        let opts = object_store::PutOptions {
            mode: object_store::PutMode::Create,
            ..Default::default()
        };
        match self.objects.put_opts(&path, bytes.into(), opts).await {
            Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => Ok(()),
            Err(e) => Err(Error::storage(e)),
        }
    }

    /// The object at `rel` (one GET).
    pub async fn get_object(&self, rel: &str) -> Result<bytes::Bytes> {
        let path = self.object_path(rel)?;
        let got = self.objects.get(&path).await.map_err(Error::storage)?;
        got.bytes().await.map_err(Error::storage)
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

    /// Copy every object under `rel` to the same paths in `to`, after removing what `to`
    /// held there. Returns the bytes copied.
    pub async fn copy_tree(&self, rel: &str, to: &Store) -> Result<u64> {
        to.delete_tree(rel).await?;
        let mut bytes = 0;
        for p in self.list_objects(rel).await? {
            let body = self
                .objects
                .get(&self.object_path(&p)?)
                .await
                .map_err(Error::storage)?
                .bytes()
                .await
                .map_err(Error::storage)?;
            bytes += body.len() as u64;
            to.objects
                .put(&to.object_path(&p)?, body.into())
                .await
                .map_err(Error::storage)?;
        }
        Ok(bytes)
    }

    /// Remove every object under `rel`, and in a local dir the directory too.
    pub async fn delete_tree(&self, rel: &str) -> Result<()> {
        self.lance().forget_heads(rel);
        if let Some(dir) = self.local_dir() {
            return match tokio::fs::remove_dir_all(dir.join(rel)).await {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(Error::storage(e)),
                _ => Ok(()),
            };
        }
        for p in self.list_objects(rel).await? {
            self.objects
                .delete(&self.object_path(&p)?)
                .await
                .map_err(Error::storage)?;
        }
        Ok(())
    }

    /// The bytes of every object under `rel`: one listing.
    pub async fn bytes_under(&self, rel: &str) -> Result<u64> {
        use futures::TryStreamExt;
        let prefix = self.object_path(rel)?;
        self.objects
            .list(Some(&prefix))
            .try_fold(0, |n, m| async move { Ok(n + m.size) })
            .await
            .map_err(Error::storage)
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

    /// Record that a cluster coordinator commits this root's tables (`COMMITTER_FILE`).
    pub async fn claim_commits(&self) -> Result<()> {
        let path = self.prefix.clone().join(COMMITTER_FILE);
        self.objects
            .put(&path, b"{}".to_vec().into())
            .await
            .map_err(Error::storage)?;
        Ok(())
    }

    /// Refuse a direct write of this root while a cluster coordinator commits it.
    pub async fn check_not_claimed(&self) -> Result<()> {
        let path = self.prefix.clone().join(COMMITTER_FILE);
        match self.objects.get(&path).await {
            Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(Error::storage(e)),
            Ok(_) => Err(Error::Definition(format!(
                "a cluster coordinator commits this store: run this with \
                     FG_CLUSTER=<its address>; if no coordinator uses the store any more, \
                     delete {}/{COMMITTER_FILE}",
                self.uri
            ))),
        }
    }

    async fn contract(&self) -> Result<Contract> {
        let path = self.prefix.clone().join(CONTRACT_FILE);
        let bytes = match self.objects.get(&path).await {
            Ok(r) => r.bytes().await.map_err(Error::storage)?,
            Err(object_store::Error::NotFound { .. }) => return Ok(Contract::Absent),
            Err(e) => return Err(Error::storage(e)),
        };
        let v: serde_json::Value = serde_json::from_slice(&bytes).map_err(Error::storage)?;
        Ok(match v["store_id"].as_str() {
            Some(id) => Contract::Id(id.to_string()),
            None => Contract::NoId,
        })
    }

    /// The project whose tables this root holds (`project` in `_fieldgraph.json`), written
    /// when another root is created; `None` for a project's own store.
    async fn owner(&self) -> Result<Option<String>> {
        let path = self.prefix.clone().join(CONTRACT_FILE);
        let r = self.objects.get(&path).await.map_err(Error::storage)?;
        let bytes = r.bytes().await.map_err(Error::storage)?;
        let v: serde_json::Value = serde_json::from_slice(&bytes).map_err(Error::storage)?;
        Ok(v["project"].as_str().map(str::to_string))
    }

    /// Write `_fieldgraph.json` unless it names this root already; returns its store_id.
    /// `project`: the project another root holds the tables of. Two processes creating one
    /// root at once agree: the first write wins.
    async fn write_contract(&self, project: Option<&str>) -> Result<String> {
        let path = self.prefix.clone().join(CONTRACT_FILE);
        let mode = match self.contract().await? {
            Contract::Id(id) => return Ok(id),
            Contract::Absent => object_store::PutMode::Create,
            Contract::NoId => object_store::PutMode::Overwrite,
        };
        let id = fg_core::new_store_id();
        let mut body = serde_json::json!({
            "contract": CONTRACT_VERSION,
            "store_id": id,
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
                "_parent": "utf8", "_call": "utf8", "_source": "utf8",
                "_cursor": "list<struct<param: utf8, table: utf8, version: int64, pass: int64, offset: int64>>"
            },
            "internal_columns": "__fg_*",
            "versions": "each commit is a Lance version; job and call ids are Lance tags"
        });
        if let Some(p) = project {
            body["project"] = p.into();
        }
        let bytes = serde_json::to_vec_pretty(&body).map_err(Error::storage)?;
        let opts = object_store::PutOptions {
            mode,
            ..Default::default()
        };
        match self.objects.put_opts(&path, bytes.into(), opts).await {
            Ok(_) => Ok(id),
            Err(object_store::Error::AlreadyExists { .. }) => match self.contract().await? {
                Contract::Id(id) => Ok(id),
                _ => Err(Error::Storage(format!(
                    "{}: {CONTRACT_FILE} has no store_id",
                    self.uri
                ))),
            },
            Err(e) => Err(Error::storage(e)),
        }
    }
}

/// Where the store at `uri` is, creating a local directory when `create`.
async fn locate(
    uri: &str,
    credentials: Option<&Arc<Credentials>>,
    create: bool,
) -> Result<Located> {
    if let Some(c) = credentials {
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
        let prefix = object_store::path::Path::from_url_path(url.path()).map_err(Error::storage)?;
        return Ok((Arc::new(s3), prefix, None));
    }
    if uri.contains("://") && !uri.starts_with("file://") {
        let url = url::Url::parse(uri).map_err(Error::storage)?;
        let path = object_store::path::Path::from_url_path(url.path()).map_err(Error::storage)?;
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
        return Ok((store, path, None));
    }
    let dir = PathBuf::from(uri.strip_prefix("file://").unwrap_or(uri));
    if create {
        std::fs::create_dir_all(&dir)?;
    }
    let dir = dir.canonicalize()?;
    if !dir.is_dir() {
        return Err(Error::Storage(format!(
            "{}: not a directory",
            dir.display()
        )));
    }
    Ok((
        Arc::new(LocalFileSystem::new()),
        object_store::path::Path::from_filesystem_path(&dir).map_err(Error::storage)?,
        Some(dir),
    ))
}

/// `<root>/tables/<table>.lance` (the reading contract).
pub fn table_uri(root: &str, table: &str) -> String {
    format!("{root}/tables/{table}.lance")
}

/// `<root>/cache/<op>.lance`.
pub fn cache_uri(root: &str, op: &str) -> String {
    format!("{root}/cache/{op}.lance")
}

/// Device and inode of a file.
fn file_identity(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::metadata(path).ok()?;
    Some((m.dev(), m.ino()))
}
