//! The Lance session every dataset of a store opens and writes with. Building an object
//! store is costly next to an open (an S3 client loads the CA bundle, reads the cgroup CPU
//! quota and resolves the endpoint), and Lance's registry keeps a store only while some
//! dataset uses it. All opens of a store share one registry, and the store holds the last
//! object store it was given, so one client serves the process. They share one session too:
//! its caches of manifests, file footers, deletion vectors and index pages (all immutable
//! files) save a store round trip per cached object on every later read, within fixed
//! bounds.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use futures::StreamExt;
use futures::stream::BoxStream;
use lance::Dataset;
use lance::io::{ObjectStore, ObjectStoreRegistry};
use lance::session::Session;
use lance_core::Result as LanceResult;
use lance_table::format::{IndexMetadata, Manifest, Transaction};
use lance_table::io::commit::{
    CommitError, CommitHandler, ConditionalPutCommitHandler, ManifestLocation,
    ManifestNamingScheme, ManifestWriter,
};
use object_store::path::Path;

/// Bytes of index pages the session caches.
const INDEX_CACHE: usize = 64 << 20;
/// Bytes of manifests, file metadata and deletion vectors the session caches. It keeps
/// the manifest of every version it saw, each as large as the table's fragment list: at
/// 256 MB a job yielding 5M rows into one table held 1.5 GB (`benches/README.md`).
const METADATA_CACHE: usize = 64 << 20;

pub struct LanceSession {
    registry: Arc<ObjectStoreRegistry>,
    held: Mutex<Option<Arc<ObjectStore>>>,
    session: Arc<Session>,
    /// Set in the coordinator, the only process that commits the store's tables: answers
    /// "which version is latest" from the commits it made or saw, with no listing.
    heads: OnceLock<Arc<HeadsHandler>>,
}

impl Default for LanceSession {
    fn default() -> Self {
        let registry = Arc::new(ObjectStoreRegistry::default());
        LanceSession {
            session: Arc::new(Session::new(INDEX_CACHE, METADATA_CACHE, registry.clone())),
            registry,
            held: Mutex::default(),
            heads: OnceLock::new(),
        }
    }
}

impl LanceSession {
    /// The session every open and write of the store shares.
    pub fn session(&self) -> Arc<Session> {
        self.session.clone()
    }

    /// Keep the object store `ds` uses alive for the next opens.
    pub async fn hold(&self, ds: &Dataset) {
        if let Ok(store) = ds.object_store(None).await {
            let mut held = self.held.lock().unwrap();
            if !held.as_ref().is_some_and(|h| Arc::ptr_eq(h, &store)) {
                *held = Some(store);
            }
        }
    }

    /// This process commits every version of the store's tables (design step 4 §4.2): opens
    /// and commits from now on take the latest version from memory.
    pub fn trust_heads(&self) {
        self.heads.get_or_init(|| {
            Arc::new(HeadsHandler {
                inner: Arc::new(ConditionalPutCommitHandler),
                heads: Mutex::default(),
            })
        });
    }

    /// The commit handler opens and creates of the store use; `None`: Lance's default.
    pub fn commit_handler(&self) -> Option<Arc<dyn CommitHandler>> {
        self.heads
            .get()
            .map(|h| h.clone() as Arc<dyn CommitHandler>)
    }

    /// Forget the heads of tables under `rel` (their files were deleted).
    pub fn forget_heads(&self, rel: &str) {
        if let Some(h) = self.heads.get() {
            let rel = rel.trim_matches('/');
            let tail = format!("/{rel}");
            h.heads.lock().unwrap().retain(|k, _| {
                !(k == rel || k.ends_with(&tail) || k.contains(&format!("{tail}/")))
            });
        }
    }

    /// Object stores built so far (the test of this module counts them).
    pub fn stores_built(&self) -> u64 {
        self.registry.stats().misses
    }
}

/// Lance's conditional-put commits, with each table's latest manifest kept in memory: the
/// version a commit wrote, or the one a listing found. A writer that bypasses this process
/// shows as a conflict on the next commit (put-if-absent), which drops the head so the retry
/// lists again.
#[derive(Debug)]
pub struct HeadsHandler {
    inner: Arc<dyn CommitHandler>,
    heads: Mutex<HashMap<String, ManifestLocation>>,
}

impl HeadsHandler {
    fn head(&self, base: &Path) -> Option<ManifestLocation> {
        self.heads.lock().unwrap().get(base.as_ref()).cloned()
    }

    fn saw(&self, base: &Path, loc: &ManifestLocation) {
        let mut heads = self.heads.lock().unwrap();
        let e = heads.entry(base.to_string()).or_insert_with(|| loc.clone());
        if e.version <= loc.version {
            *e = loc.clone();
        }
    }

    fn forget(&self, base: &Path) {
        self.heads.lock().unwrap().remove(base.as_ref());
    }
}

#[async_trait::async_trait]
impl CommitHandler for HeadsHandler {
    fn is_version_not_found_definitive(&self) -> bool {
        self.inner.is_version_not_found_definitive()
    }

    fn propagate_commit_error_after_success(&self) -> bool {
        self.inner.propagate_commit_error_after_success()
    }

    async fn resolve_latest_location(
        &self,
        base_path: &Path,
        object_store: &ObjectStore,
    ) -> LanceResult<ManifestLocation> {
        if let Some(l) = self.head(base_path) {
            return Ok(l);
        }
        let l = self
            .inner
            .resolve_latest_location(base_path, object_store)
            .await?;
        self.saw(base_path, &l);
        Ok(l)
    }

    async fn resolve_version_location(
        &self,
        base_path: &Path,
        version: u64,
        object_store: &dyn object_store::ObjectStore,
    ) -> LanceResult<ManifestLocation> {
        match self.head(base_path) {
            Some(l) if l.version == version => Ok(l),
            _ => {
                self.inner
                    .resolve_version_location(base_path, version, object_store)
                    .await
            }
        }
    }

    async fn version_exists(
        &self,
        base_path: &Path,
        version: u64,
        object_store: &dyn object_store::ObjectStore,
        naming_scheme: ManifestNamingScheme,
    ) -> LanceResult<bool> {
        match self.head(base_path) {
            Some(l) if l.version == version => Ok(true),
            _ => {
                self.inner
                    .version_exists(base_path, version, object_store, naming_scheme)
                    .await
            }
        }
    }

    fn list_detached_manifest_locations<'a>(
        &self,
        base_path: &Path,
        object_store: &'a ObjectStore,
    ) -> BoxStream<'a, LanceResult<ManifestLocation>> {
        self.inner
            .list_detached_manifest_locations(base_path, object_store)
    }

    fn list_manifest_locations<'a>(
        &self,
        base_path: &Path,
        object_store: &'a ObjectStore,
        sorted_descending: bool,
    ) -> BoxStream<'a, LanceResult<ManifestLocation>> {
        self.inner
            .list_manifest_locations(base_path, object_store, sorted_descending)
    }

    fn list_manifest_locations_since<'a>(
        &self,
        base_path: &Path,
        object_store: &'a ObjectStore,
        since_version: u64,
    ) -> BoxStream<'a, LanceResult<ManifestLocation>> {
        match self.head(base_path) {
            // Nothing newer than the head this process holds.
            Some(l) if l.version == since_version => futures::stream::empty().boxed(),
            _ => self
                .inner
                .list_manifest_locations_since(base_path, object_store, since_version),
        }
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &Path,
        object_store: &ObjectStore,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<Transaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        let r = self
            .inner
            .commit(
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
            )
            .await;
        match &r {
            Ok(l) => self.saw(base_path, l),
            Err(_) => self.forget(base_path),
        }
        r
    }

    async fn delete(&self, base_path: &Path) -> LanceResult<()> {
        self.forget(base_path);
        self.inner.delete(base_path).await
    }
}
