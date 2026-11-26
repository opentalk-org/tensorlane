//! Lance tables (spec §5): the heads the coordinator commits on, table kinds, tags and
//! placement in other store roots.

pub mod columns;
pub mod compact;
pub mod indexes;
pub mod open;
pub mod read;
pub mod refs;
pub mod schema;
pub mod sizes;
pub mod write;

pub use open::VersionInfo;

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use arrow::datatypes::SchemaRef;
use bytes::Bytes;
use fg_core::{Error, Result};
use futures::stream::BoxStream;
use lance::{
    Dataset,
    dataset::{
        CommitBuilder,
        builder::DatasetBuilder,
        refs::TagContents,
        transaction::{Operation, Transaction},
    },
    io::ObjectStore as LanceObjectStore,
};
use lance_core::{Result as LanceResult, datatypes::Schema as LanceSchema};
use lance_table::{
    format::{Fragment, IndexMetadata, Manifest},
    io::commit::{
        CommitError, CommitHandler, ConditionalPutCommitHandler, ManifestLocation,
        ManifestNamingScheme, ManifestWriter,
    },
};
use object_store::{PutMode, path::Path as ObjectPath};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};

use crate::{catalog::db::Catalog, lance_err, layout::Store};

/// `heads`: coordinator only, the head it commits on (empty on nodes). `kinds`: table →
/// kind, from the catalog `tables.kind` at open and `declare`. `placed`: tables and
/// `cache:<op>` placed in another store root (`store=`, catalog `locations`), or why that
/// root is unreachable.
pub struct Tables {
    store: Arc<Store>,
    heads: Mutex<HashMap<String, Head>>,
    kinds: Mutex<HashMap<String, TableKind>>,
    placed: RwLock<HashMap<String, Placed>>,
    resolver: RwLock<Option<Arc<dyn crate::credentials::StoreResolver>>>,
    declare_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

pub enum Placed {
    In(Arc<Store>),
    Lost { uri: String, why: String },
}

/// The head the coordinator commits on (spec §5 `Head`). `dataset` is reused for the next
/// commit; `dataset.manifest()` is the decoded manifest; `manifest` holds the manifest
/// file's bytes; `schema` carries Lance field ids (`lance:field_id` metadata at every
/// depth); `rows` the live row count.
#[derive(Clone)]
pub struct Head {
    pub version: u64,
    pub manifest: Bytes,
    pub schema: SchemaRef,
    pub schema_version: u64,
    pub dataset: Dataset,
    pub rows: u64,
}

/// Catalog `tables.kind` (spec §5 `TableKind`); serialized as its `as_str` text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TableKind {
    Editable,
    #[serde(rename = "op_output")]
    Output,
    View,
    Of,
    Actor,
    Cache,
    System,
    Blobs,
    External,
}

/// Each kind with its catalog text.
const KINDS: [(TableKind, &str); 9] = [
    (TableKind::Editable, "editable"),
    (TableKind::Output, "op_output"),
    (TableKind::View, "view"),
    (TableKind::Of, "of"),
    (TableKind::Actor, "actor"),
    (TableKind::Cache, "cache"),
    (TableKind::System, "system"),
    (TableKind::Blobs, "blobs"),
    (TableKind::External, "external"),
];

impl TableKind {
    pub fn as_str(self) -> &'static str {
        KINDS
            .iter()
            .find(|(k, _)| *k == self)
            .map_or("", |(_, s)| s)
    }

    pub fn parse(s: &str) -> Option<TableKind> {
        KINDS.iter().find(|(_, t)| *t == s).map(|(k, _)| *k)
    }

    /// Kinds read in `_pos` order, whose compaction runs must be adjacent in `_pos` order
    /// (spec 5.23). Cache and Blobs are read by key; External is never compacted.
    pub fn ordered(self) -> bool {
        !matches!(
            self,
            TableKind::Cache | TableKind::Blobs | TableKind::External
        )
    }
}

impl Tables {
    pub fn new(store: Arc<Store>) -> Self {
        Tables {
            store,
            heads: Mutex::default(),
            kinds: Mutex::default(),
            placed: RwLock::default(),
            resolver: RwLock::default(),
            declare_locks: Mutex::default(),
        }
    }

    pub fn set_resolver(&self, resolver: Arc<dyn crate::credentials::StoreResolver>) {
        *self.resolver.write() = Some(resolver);
    }

    /// Drops cached `Placed` handles whose URI matches `prefix` so rotated credentials take effect.
    pub fn evict_store_prefix(&self, prefix: &str) {
        let p = prefix.trim_end_matches('/');
        let matches = |u: &str| {
            let u = u.trim_end_matches('/');
            u == p || u.strip_prefix(p).is_some_and(|r| r.starts_with('/'))
        };
        let evicted: Vec<String> = {
            let mut placed = self.placed.write();
            let keys: Vec<String> = placed
                .iter()
                .filter_map(|(k, v)| match v {
                    Placed::In(s) if matches(&s.root) => Some(k.clone()),
                    Placed::Lost { uri, .. } if matches(uri) => Some(k.clone()),
                    _ => None,
                })
                .collect();
            for k in &keys {
                placed.remove(k);
            }
            keys
        };
        let mut heads = self.heads.lock();
        for k in evicted {
            heads.remove(&k);
        }
    }

    /// The table's head: memory, else the latest opened through the default listing once.
    pub async fn head(&self, table: &str) -> Result<Head> {
        if let Some(h) = self.held(table) {
            return Ok(h);
        }
        let store = self.store_for(table)?;
        let ds = self
            .open_builder(&store, table)
            .await?
            .load()
            .await
            .map_err(|e| match e {
                lance::Error::DatasetNotFound { .. } | lance::Error::NotFound { .. } => {
                    Error::NotFound(format!("table {table}"))
                }
                e => lance_err(e),
            })?;
        store.lance.hold(&ds).await;
        Ok(self.keep(table, head_of(&store, ds).await?))
    }

    /// The head held in memory, no request.
    pub fn held(&self, table: &str) -> Option<Head> {
        self.heads.lock().get(table).cloned()
    }

    /// Creates the table (an empty dataset with `schema`, `kind`) if absent, else returns its
    /// head; `TypeConflict` when the stored schema refuses `schema`.
    pub async fn declare(&self, table: &str, schema: SchemaRef, kind: TableKind) -> Result<Head> {
        self.kinds.lock().insert(table.to_string(), kind);
        let check = |h: Head| -> Result<Head> {
            let Some((c, a, b)) = schema::type_conflict(&h.schema, &schema) else {
                return Ok(h);
            };
            let detail = format!("column {c} of {table} has type {b} but the table stores {a}");
            Err(Error::TypeConflict {
                table: table.to_string(),
                column: c,
                detail,
            })
        };
        if let Some(h) = self.held(table) {
            return check(h);
        }
        let lock = self
            .declare_locks
            .lock()
            .entry(table.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;
        match self.head(table).await {
            Err(Error::NotFound(_)) => {}
            r => return check(r?),
        }
        let store = self.store_for(table)?;
        let lance_schema = LanceSchema::try_from(schema.as_ref()).map_err(lance_err)?;
        match self
            .create_dataset_raw(&store, table, lance_schema, Vec::new(), None)
            .await?
        {
            Ok(ds) => {
                store.lance.hold(&ds).await;
                Ok(self.keep(table, head_of(&store, ds).await?))
            }
            Err(e) if is_create_conflict(&e) => check(self.head(table).await?),
            Err(e) => Err(lance_err(e)),
        }
    }

    /// Opens `table` if it exists (no `TypeConflict` check), else creates an empty dataset with
    /// `schema()` using one listing and one manifest PUT.
    pub async fn ensure(
        &self,
        table: &str,
        kind: TableKind,
        schema: impl FnOnce() -> SchemaRef,
    ) -> Result<Head> {
        self.kinds.lock().insert(table.to_string(), kind);
        if let Some(h) = self.held(table) {
            return Ok(h);
        }
        let lock = self
            .declare_locks
            .lock()
            .entry(table.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;
        match self.head(table).await {
            Ok(h) => return Ok(h),
            Err(Error::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
        let store = self.store_for(table)?;
        let arrow_schema = schema();
        let lance_schema = LanceSchema::try_from(arrow_schema.as_ref()).map_err(lance_err)?;
        match self
            .create_dataset_raw(&store, table, lance_schema, Vec::new(), None)
            .await?
        {
            Ok(ds) => {
                store.lance.hold(&ds).await;
                Ok(self.keep(table, head_of(&store, ds).await?))
            }
            Err(e) if is_create_conflict(&e) => self.head(table).await,
            Err(e) => Err(lance_err(e)),
        }
    }

    /// Records `kind` in memory for a table created via `CommitBatch::create_schema`.
    pub fn set_kind(&self, table: &str, kind: TableKind) {
        self.kinds.lock().insert(table.to_string(), kind);
    }

    /// Direct v1 `Operation::Overwrite` through `CreateOnlyCommitHandler` (0 LISTs, 1 PUT).
    pub(crate) async fn create_dataset_raw(
        &self,
        store: &Store,
        table: &str,
        schema: LanceSchema,
        fragments: Vec<Fragment>,
        properties: Option<HashMap<String, String>>,
    ) -> Result<std::result::Result<Dataset, lance::Error>> {
        let uri = self.uri(table)?;
        let store_params = store.object_params().await?;
        let base_handler = store
            .lance
            .commit_handler()
            .unwrap_or_else(|| Arc::new(ConditionalPutCommitHandler));
        let mut builder = CommitBuilder::new(uri.as_str())
            .with_session(store.lance.session())
            .with_store_params(store_params)
            .with_commit_handler(CreateOnlyCommitHandler::wrap(base_handler))
            .with_skip_auto_cleanup(true)
            .with_max_retries(0);
        if let Ok(fmt) = crate::layout::LANCE_FORMAT.parse::<lance_file::version::LanceFileVersion>()
        {
            builder = builder.with_storage_format(fmt);
        }
        let txn = Transaction {
            read_version: 0,
            uuid: crate::new_uuid(),
            operation: Operation::Overwrite {
                fragments,
                schema,
                config_upsert_values: None,
                initial_bases: None,
            },
            tag: None,
            transaction_properties: properties.map(Arc::new),
        };
        Ok(builder.execute(txn).await)
    }

    /// Job tags: one put-if-absent of `_refs/tags/<tag>.json` holding Lance's `TagContents`,
    /// beside the manifest, no HEAD; present is success (spec 5.44).
    pub async fn tag_put(
        &self,
        table: &str,
        tag: &str,
        version: u64,
        manifest_size: u64,
    ) -> Result<()> {
        self.write_tag(table, tag, version, manifest_size, PutMode::Create)
            .await
    }

    /// Deletes `_refs/tags/<tag>.json`; absent is Ok.
    pub async fn tag_delete(&self, table: &str, tag: &str) -> Result<()> {
        let store = self.store_for(table)?;
        let r = store
            .delete(vec![store.path(&self.tag_rel(table, tag))])
            .await;
        r.or_else(|e| {
            if matches!(e, Error::NotFound(_)) {
                Ok(())
            } else {
                Err(e)
            }
        })
    }

    /// Overwrites the tag to `version` (`fgref.*`, `literal-*`, an output tag after a
    /// conflict moved its cycle's version); the manifest size from the held head, else the
    /// version listing.
    pub async fn tag_move(&self, table: &str, tag: &str, version: u64) -> Result<()> {
        let held = self
            .held(table)
            .filter(|h| h.version == version && !h.manifest.is_empty());
        let size = match held {
            Some(h) => h.manifest.len() as u64,
            None => self
                .versions(table)
                .await?
                .into_iter()
                .find(|v| v.version == version)
                .map(|v| v.manifest_size)
                .ok_or_else(|| Error::VersionGone(format!("{table} version {version}")))?,
        };
        self.write_tag(table, tag, version, size, PutMode::Overwrite)
            .await
    }

    async fn write_tag(
        &self,
        table: &str,
        tag: &str,
        version: u64,
        size: u64,
        mode: PutMode,
    ) -> Result<()> {
        let store = self.store_for(table)?;
        let contents = TagContents {
            branch: None,
            version,
            created_at: None,
            updated_at: None,
            manifest_size: size as usize,
            metadata: Default::default(),
        };
        let bytes = serde_json::to_vec(&contents).map_err(Error::storage)?;
        store
            .put(
                &store.path(&self.tag_rel(table, tag)),
                Bytes::from(bytes),
                mode,
            )
            .await
            .map(drop)
    }

    /// `store=` move (spec 5.66): copies the table's prefix to `dest` (data before
    /// `_versions/`, so the copy is whole when its manifests appear), then opens it there.
    pub async fn copy_to(&self, table: &str, dest: &Store) -> Result<()> {
        let from = self.store_for(table)?;
        let rel = self.rel(table);
        let prefix = from.path(&rel);
        let mut objects = from.list(&prefix).await?;
        objects.sort_by_key(|o| o.location.as_ref().contains("/_versions/"));
        for o in objects {
            let tail = o
                .location
                .as_ref()
                .strip_prefix(prefix.as_ref())
                .unwrap_or("")
                .trim_start_matches('/');
            let bytes = from.get_range(&o.location, 0..o.size).await?;
            // plan gap: `dest` is `&Store`, so larger objects go as one Whole PUT, not
            // `disk::put_object` (which takes `&Arc<Store>`).
            dest.put(
                &dest.path(&format!("{rel}/{tail}")),
                bytes,
                PutMode::Overwrite,
            )
            .await?;
        }
        let uri = format!("{}/{rel}", dest.root.trim_end_matches('/'));
        let b = DatasetBuilder::from_uri(&uri).with_session(dest.lance.session());
        b.with_store_params(dest.object_params().await?)
            .load()
            .await
            .map_err(lance_err)
            .map(drop)
    }

    /// Renames a table's Lance dataset from `old` to `new` within its store root.
    /// Local stores use an atomic directory rename; object stores copy then delete.
    pub async fn rename_dataset(&self, old: &str, new: &str) -> Result<()> {
        let store = self.store_for(old)?;
        let old_rel = self.rel(old);
        let new_rel = self.rel(new);
        if let Some(local) = &store.local {
            let src = local.join(&old_rel);
            let dst = local.join(&new_rel);
            if src.exists() {
                if dst.exists() {
                    std::fs::remove_dir_all(&dst)?;
                }
                if let Some(parent) = dst.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                std::fs::rename(&src, &dst)?;
            }
        } else {
            let old_prefix = store.path(&old_rel);
            let mut objects = store.list(&old_prefix).await?;
            if !objects.is_empty() {
                let new_prefix = store.path(&new_rel);
                let old_dst: Vec<_> = store
                    .list(&new_prefix)
                    .await?
                    .into_iter()
                    .map(|o| o.location)
                    .collect();
                if !old_dst.is_empty() {
                    let _ = store.delete(old_dst).await;
                }
                objects.sort_by_key(|o| o.location.as_ref().contains("/_versions/"));
                for o in &objects {
                    let tail = o
                        .location
                        .as_ref()
                        .strip_prefix(old_prefix.as_ref())
                        .unwrap_or("")
                        .trim_start_matches('/');
                    let bytes = store.get_range(&o.location, 0..o.size).await?;
                    store
                        .put(
                            &store.path(&format!("{new_rel}/{tail}")),
                            bytes,
                            PutMode::Overwrite,
                        )
                        .await?;
                }
                let _ = store
                    .delete(objects.into_iter().map(|o| o.location).collect())
                    .await;
            }
        }
        {
            let mut heads = self.heads.lock();
            heads.remove(old);
            heads.remove(new);
        }
        {
            let mut kinds = self.kinds.lock();
            if let Some(k) = kinds.remove(old) {
                kinds.insert(new.to_string(), k);
            }
        }
        {
            let mut placed = self.placed.write();
            if let Some(p) = placed.remove(old) {
                placed.insert(new.to_string(), p);
            }
        }
        Ok(())
    }

    /// The store these tables live in.
    pub fn store(&self) -> &Arc<Store> {
        &self.store
    }

    /// Replaces the placement map with `layout::open_placed` (project open, after a Move).
    pub async fn load_placement(&self, catalog: &Catalog, project: &str) -> Result<()> {
        self.load_placement_with(catalog, project, self.store.credentials())
            .await
    }

    /// Replaces the placement map using explicit credentials for placed roots.
    pub async fn load_placement_with(
        &self,
        catalog: &Catalog,
        project: &str,
        creds: Option<&crate::credentials::Credentials>,
    ) -> Result<()> {
        let resolver = self.resolver.read().clone();
        *self.placed.write() = crate::layout::open_placed_with_resolver(
            catalog,
            project,
            &self.store.cache,
            creds,
            resolver.as_deref(),
        )
        .await?;
        Ok(())
    }

    /// Registers extra store roots for datasets (node runtimes receive these in `LeaseSpec.plan.stores` / `sql_meta`).
    pub async fn place_uris(&self, locations: &[(String, String)]) -> Result<()> {
        if locations.is_empty() {
            return Ok(());
        }
        let resolver = self.resolver.read().clone();
        let mut by_uri: HashMap<String, Arc<Store>> = HashMap::new();
        for (name, uri) in locations {
            if crate::system::system_table(name).is_some() || uri == &self.store.root {
                continue;
            }
            let existing = self.placed.read().get(name).and_then(|p| match p {
                Placed::In(s) if s.root == *uri => Some(s.clone()),
                _ => None,
            });
            if existing.is_some() {
                continue;
            }
            let store = match by_uri.get(uri) {
                Some(s) => s.clone(),
                None => {
                    let per_uri = match &resolver {
                        Some(r) => r.credentials_for(uri).await?,
                        None => None,
                    };
                    let creds = per_uri.as_ref().or_else(|| self.store.credentials());
                    let s = Arc::new(Store::open(uri, creds, self.store.cache.clone()).await?);
                    by_uri.insert(uri.clone(), s.clone());
                    s
                }
            };
            self.placed.write().insert(name.clone(), Placed::In(store));
        }
        Ok(())
    }

    /// The root holding `name` when not the project's store (None); system tables are always
    /// in the project's store. `Storage(why)` for a lost root.
    pub fn store_of(&self, name: &str) -> Result<Option<Arc<Store>>> {
        match self
            .placed
            .read()
            .get(name)
            .filter(|_| crate::system::system_table(name).is_none())
        {
            None => Ok(None),
            Some(Placed::In(s)) => Ok(Some(s.clone())),
            Some(Placed::Lost { uri, why }) => {
                Err(Error::Storage(format!("{name} is in store {uri}: {why}")))
            }
        }
    }

    /// The URI of a table name under `store_of(name)`, else the project's store
    /// (`Store::table_uri`, `cache_uri`, `system_uri`, `blobs_uri`).
    pub fn uri(&self, table: &str) -> Result<String> {
        Ok(format!(
            "{}/{}",
            self.store_for(table)?.root,
            self.rel(table)
        ))
    }

    pub fn kind(&self, table: &str) -> Option<TableKind> {
        self.kinds.lock().get(table).copied()
    }

    /// Committer only, after `Ok` of a commit: the head from the manifest Lance returned.
    pub fn set_head(&self, table: &str, head: Head) {
        self.heads.lock().insert(table.to_string(), head);
    }

    /// Committer only, after a failed commit: the next `head` opens it through the listing.
    pub fn forget_head(&self, table: &str) {
        self.heads.lock().remove(table);
        let store = self.store_for(table).unwrap_or_else(|_| self.store.clone());
        store.lance.forget_heads(&self.rel(table));
    }

    /// The version a tag names, or None: one GET of `_refs/tags/<tag>.json`.
    pub async fn tag_version(&self, table: &str, tag: &str) -> Result<Option<u64>> {
        let store = self.store_for(table)?;
        let bytes = open::get_whole(&store, &store.path(&self.tag_rel(table, tag))).await?;
        bytes
            .map(|b| serde_json::from_slice::<TagContents>(&b).map(|t| t.version))
            .transpose()
            .map_err(Error::storage)
    }

    // ---- private helpers (no plan row)

    /// `set_head`, returning the head.
    fn keep(&self, table: &str, head: Head) -> Head {
        self.set_head(table, head.clone());
        head
    }

    /// The store holding `table`: `store_of`, else the project's.
    pub(crate) fn store_for(&self, table: &str) -> Result<Arc<Store>> {
        Ok(self.store_of(table)?.unwrap_or_else(|| self.store.clone()))
    }

    /// The table's directory relative to its store root (the inverse of the URI rules).
    pub(crate) fn rel(&self, table: &str) -> String {
        match (
            table.strip_prefix("cache:"),
            crate::system::system_table(table),
        ) {
            _ if table == "blobs.lance" => table.to_string(),
            (Some(op), _) => format!("cache/{op}.lance"),
            (_, Some(n)) => format!("system/{n}.lance"),
            _ => format!("tables/{table}.lance"),
        }
    }

    fn tag_rel(&self, table: &str, tag: &str) -> String {
        format!("{}/_refs/tags/{tag}.json", self.rel(table))
    }

    /// A builder at the table's URI with the store's session, params and commit handler.
    pub(crate) async fn open_builder(&self, store: &Store, table: &str) -> Result<DatasetBuilder> {
        builder_at(store, &self.uri(table)?).await
    }
}

/// A builder at `uri` with the store's session, params and commit handler.
pub(crate) async fn builder_at(store: &Store, uri: &str) -> Result<DatasetBuilder> {
    let b = DatasetBuilder::from_uri(uri)
        .with_session(store.lance.session())
        .with_store_params(store.object_params().await?);
    Ok(match store.lance.commit_handler() {
        Some(h) => b.with_commit_handler(h),
        None => b,
    })
}

/// A `Head` of a dataset just opened or created: the manifest file read whole (1 GET, a
/// block-cache hit when Lance just read it through `Cached`).
pub(crate) async fn head_of(store: &Store, ds: Dataset) -> Result<Head> {
    let loc = ds.manifest_location().clone();
    let manifest = match loc.size {
        Some(size) => store.get_range(&loc.path, 0..size).await?,
        None => Bytes::new(),
    };
    // plan gap: the version of the schema's last change is not in the manifest; a head
    // opened from storage takes its own version (parts at older versions are cast at take,
    // spec 5.15).
    let (version, rows) = (ds.manifest().version, open::live_rows(ds.manifest()));
    Ok(Head {
        version,
        manifest,
        schema: open::arrow_schema(ds.schema()),
        schema_version: version,
        rows,
        dataset: ds,
    })
}

pub(crate) fn is_create_conflict(e: &lance::Error) -> bool {
    matches!(
        e,
        lance::Error::CommitConflict { .. }
            | lance::Error::RetryableCommitConflict { .. }
            | lance::Error::DatasetAlreadyExists { .. }
    ) || {
        let s = e.to_string();
        s.contains("already exists") || s.contains("preempted") || s.contains("412")
    }
}

/// Skips `CommitBuilder::new(uri)`'s redundant existence LIST once; delegates everything else
/// (including `commit` and any later reads on the returned `Dataset`) to `inner`.
#[derive(Debug)]
struct CreateOnlyCommitHandler {
    inner: Arc<dyn CommitHandler>,
    creating: AtomicBool,
}

impl CreateOnlyCommitHandler {
    fn wrap(inner: Arc<dyn CommitHandler>) -> Arc<dyn CommitHandler> {
        Arc::new(CreateOnlyCommitHandler {
            inner,
            creating: AtomicBool::new(true),
        })
    }
}

#[async_trait::async_trait]
impl CommitHandler for CreateOnlyCommitHandler {
    fn is_version_not_found_definitive(&self) -> bool {
        self.inner.is_version_not_found_definitive()
    }

    fn propagate_commit_error_after_success(&self) -> bool {
        self.inner.propagate_commit_error_after_success()
    }

    async fn resolve_latest_location(
        &self,
        base_path: &ObjectPath,
        object_store: &LanceObjectStore,
    ) -> LanceResult<ManifestLocation> {
        if self.creating.swap(false, Ordering::AcqRel) {
            return Err(lance_core::Error::dataset_not_found(
                base_path.to_string(),
                "creating new dataset".into(),
            ));
        }
        self.inner
            .resolve_latest_location(base_path, object_store)
            .await
    }

    async fn resolve_version_location(
        &self,
        base_path: &ObjectPath,
        version: u64,
        object_store: &dyn object_store::ObjectStore,
    ) -> LanceResult<ManifestLocation> {
        self.inner
            .resolve_version_location(base_path, version, object_store)
            .await
    }

    async fn version_exists(
        &self,
        base_path: &ObjectPath,
        version: u64,
        object_store: &dyn object_store::ObjectStore,
        naming_scheme: ManifestNamingScheme,
    ) -> LanceResult<bool> {
        self.inner
            .version_exists(base_path, version, object_store, naming_scheme)
            .await
    }

    fn list_detached_manifest_locations<'a>(
        &self,
        base_path: &ObjectPath,
        object_store: &'a LanceObjectStore,
    ) -> BoxStream<'a, LanceResult<ManifestLocation>> {
        self.inner
            .list_detached_manifest_locations(base_path, object_store)
    }

    fn list_manifest_locations<'a>(
        &self,
        base_path: &ObjectPath,
        object_store: &'a LanceObjectStore,
        sorted_descending: bool,
    ) -> BoxStream<'a, LanceResult<ManifestLocation>> {
        self.inner
            .list_manifest_locations(base_path, object_store, sorted_descending)
    }

    fn list_manifest_locations_since<'a>(
        &self,
        base_path: &ObjectPath,
        object_store: &'a LanceObjectStore,
        since_version: u64,
    ) -> BoxStream<'a, LanceResult<ManifestLocation>> {
        self.inner
            .list_manifest_locations_since(base_path, object_store, since_version)
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &ObjectPath,
        object_store: &LanceObjectStore,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<lance_table::format::Transaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        self.inner
            .commit(
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
            )
            .await
    }

    async fn delete(&self, base_path: &ObjectPath) -> LanceResult<()> {
        self.inner.delete(base_path).await
    }
}
