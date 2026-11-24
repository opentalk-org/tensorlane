use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};

use crate::{BlobStore, Store};
use arrow::array::{
    Array, ArrayRef, AsArray, RecordBatch, RecordBatchIterator, UInt32Array, UInt64Array,
};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use fg_core::{Error, Result};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use lance::Dataset;
use lance::dataset::NewColumnTransform;
use lance::dataset::refs::Ref;
use lance::dataset::scanner::MaterializationStyle;
use lance::dataset::{
    MergeInsertBuilder, ProjectionRequest, WhenMatched, WhenNotMatched, WriteMode, WriteParams,
};
use lance::deps::datafusion::common::ScalarValue;
use lance::deps::datafusion::error::DataFusionError;
use lance::deps::datafusion::execution::SendableRecordBatchStream;
use lance::deps::datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use lance::index::DatasetIndexExt;

use crate::tables::columns::ROWADDR_COLUMN;
use crate::tables::columns::null_column;
use crate::tables::indexes::ID_INDEX;
use crate::tables::schema::{
    NO_VALUES, adopt, align_to_schema, cast_unified, kind_of, unify, unify_schemas, widened,
};

/// Versions `Tables::latest` steps through before it lists them instead.
const STEPS: usize = 8;
/// A local store's file that changes before GC removes versions (`Tables::removing_versions`).
const GC_MARKER: &str = "_gc";
/// How `Tables::write_rows` relates rows to the table's.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Rows {
    /// Replace rows with the same `_id`.
    Merge,
    /// Append, unchecked (cache entries, system records).
    Append,
    /// Append, failing on a row of the same job with the same `_id` at another position.
    New,
}

/// Rows per fragment. A computed column's commit rewrites that column in each fragment it
/// touches, so fragments are kept small enough for that to cost about the cells written
/// (retention compacts to the same size).
pub const FRAGMENT_ROWS: usize = 65_536;
/// Commits of rows to a table between two compactions of it (`Tables::appended`).
pub const COMPACT_AFTER: u32 = 64;
/// Plans of one compaction (`Tables::compact`) before it gives up to the next one.
const COMPACT_TRIES: u32 = 3;
/// Lance's row address column (`lance_core::ROW_ADDR`).
const ROW_ADDR: &str = "_rowaddr";
/// Ids per `DELETE ... IN (...)` of replaced rows.
const DELETE_CHUNK: usize = 8192;

/// What a compaction rewrites.
#[derive(Clone, Copy, Debug)]
pub enum Compaction {
    /// Small fragments, and fragments with many deleted rows.
    Merge,
    /// Also every fragment with any deleted row, so deleted values leave the store
    /// (retention).
    Purge,
}

/// Where a dataset outside the project's store is.
#[derive(Clone)]
enum Placed {
    In(Arc<Store>),
    /// Its root is not seen here: every use fails with why.
    Lost {
        uri: String,
        why: String,
    },
}

impl Placed {
    fn uri(&self) -> &str {
        match self {
            Placed::In(s) => s.uri(),
            Placed::Lost { uri, .. } => uri,
        }
    }
}

/// New values of one computed column: a batch of `_id`, the column, and its internal
/// `__fg_key_<c>` / `__fg_recipe_<c>` columns.
pub struct CellWrite {
    pub batch: RecordBatch,
}

/// Lance datasets of one project. Writes to one table are serialized here (one writer per
/// table per process); reads never block writes.
pub struct Tables {
    store: Store,
    /// Datasets kept in another store root of the project (`p.table(store=)`), by table
    /// name or `cache:<op>`; every other dataset is in `store`.
    placed: std::sync::RwLock<HashMap<String, Placed>>,
    /// The other store roots this process opened, by URI.
    others: tokio::sync::Mutex<HashMap<String, Arc<Store>>>,
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Per table, held by a compaction from its plan to its commit and by index maintenance:
    /// an index commit in between would preempt the compaction. Commits that change
    /// fragments already written wait for it (`after_compaction`).
    maintaining: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    pub(crate) changes: crate::tables::changes::ChangeLog,
    /// The latest version of each table opened or committed so far, with the GC marker of a
    /// local store read before it was found (`latest`).
    opened: Mutex<HashMap<String, (Dataset, String)>>,
    /// The `index=` columns of each table a job of this process defined (`set_index`).
    pub(crate) index_columns: Mutex<HashMap<String, Vec<String>>>,
    /// Per table: commits of rows since its last compaction, and whether one runs.
    compactions: Mutex<HashMap<String, (u32, bool)>>,
    /// `sizes` of each dataset, kept while its version stays the same.
    pub(crate) sizes: Mutex<HashMap<String, (u64, serde_json::Value)>>,
    /// `sample` of each table and columns asked, kept while its version stays the same.
    pub(crate) samples: Mutex<HashMap<String, (u64, serde_json::Value)>>,
}

pub(crate) fn lerr(e: lance::Error) -> Error {
    Error::storage(e)
}

impl Tables {
    pub fn new(store: Store) -> Tables {
        Tables {
            store,
            placed: Default::default(),
            others: Default::default(),
            locks: Mutex::new(HashMap::new()),
            maintaining: Mutex::default(),
            changes: Default::default(),
            opened: Mutex::default(),
            index_columns: Mutex::default(),
            compactions: Mutex::default(),
            sizes: Mutex::default(),
            samples: Mutex::default(),
        }
    }

    /// The latest version of an editable table, updated on every edit made through this
    /// process (`append`, `update`, `delete`).
    pub fn subscribe(&self, table: &str) -> tokio::sync::watch::Receiver<u64> {
        self.changes.subscribe(table)
    }

    /// Record an edit another process made (a node runtime learns the coordinator's edits).
    pub fn record_edit(
        &self,
        table: &str,
        version: u64,
        written: Vec<String>,
        deleted: Vec<String>,
    ) {
        self.changes.record(table, version, written, deleted);
    }

    /// An edit another process made, too large to record by `_id`: readers of an earlier
    /// version read the table again.
    pub fn record_reset(&self, table: &str, version: u64) {
        self.changes.reset(table, version);
    }

    /// Edits of an editable table after `version`; `None` when they are not known by `_id`
    /// (too far back, or before a reset): the reader reads the table again.
    pub fn changes_since(
        &self,
        table: &str,
        version: u64,
    ) -> Option<crate::tables::changes::Changes> {
        self.changes.since(table, version)
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Wait for the hash index updates of the blob packs committed in each store root.
    pub async fn blobs_indexed(&self) {
        let mut stores = vec![self.store.blobs().clone()];
        stores.extend(
            self.placed
                .read()
                .unwrap()
                .values()
                .filter_map(|p| match p {
                    Placed::In(s) => Some(s.blobs().clone()),
                    Placed::Lost { .. } => None,
                }),
        );
        futures::future::join_all(stores.iter().map(BlobStore::indexed)).await;
    }

    /// Read from the catalog which datasets live in other store roots, and open those
    /// roots, each checked against its store_id and never created here. A root this
    /// process does not see fails each use of its datasets, with the reason.
    /// Whether any dataset is placed in a store root other than the project's.
    pub fn has_placement(&self) -> bool {
        !self.placed.read().unwrap().is_empty()
    }

    pub async fn load_placement(&self, catalog: &crate::catalog::Catalog) -> Result<()> {
        let ids: HashMap<String, String> = catalog.stores().await?.into_iter().collect();
        let mut placed = HashMap::new();
        for (name, uri) in catalog.locations().await? {
            let at = match ids.get(&uri) {
                Some(id) => match self.attach(&uri, Some(id), catalog.project()).await {
                    Ok(s) => Placed::In(s),
                    Err(e) => Placed::Lost {
                        uri,
                        why: e.to_string(),
                    },
                },
                None => Placed::Lost {
                    why: format!("store {uri} is not in the catalog"),
                    uri,
                },
            };
            placed.insert(name, at);
        }
        let mut old = self.placed.write().unwrap();
        let mut opened = self.opened.lock().unwrap();
        for name in old.keys().chain(placed.keys()) {
            if old.get(name).map(Placed::uri) != placed.get(name).map(Placed::uri) {
                opened.remove(name);
            }
        }
        *old = placed;
        Ok(())
    }

    /// The store root at `uri` of `project`, opened once per process. `id`: its store_id
    /// from the catalog; `None` creates the root if needed (when a definition names it).
    pub async fn attach(&self, uri: &str, id: Option<&str>, project: &str) -> Result<Arc<Store>> {
        let mut others = self.others.lock().await;
        if let Some(s) = others.get(uri)
            && id.is_none_or(|id| id == s.id())
            && s.verify().is_ok()
        {
            return Ok(s.clone());
        }
        let s = Arc::new(self.store.open_other(uri, id, project).await?);
        others.insert(uri.to_string(), s.clone());
        others.insert(s.uri().to_string(), s.clone());
        Ok(s)
    }

    /// The store root holding `name` (a table or `cache:<op>`) when it is not the
    /// project's store; system tables are always there.
    pub fn store_of(&self, name: &str) -> Result<Option<Arc<Store>>> {
        match self.placed.read().unwrap().get(name) {
            None => Ok(None),
            Some(Placed::In(s)) => {
                s.verify()?;
                Ok(Some(s.clone()))
            }
            Some(Placed::Lost { why, .. }) => Err(Error::Storage(why.clone())),
        }
    }

    /// Before a commit of `batches` to `name`: every blob they name is durable in the store
    /// holding `name` (design §8). Blobs waiting for other commits keep waiting: their
    /// commits decide where they go.
    pub async fn settle_blobs(&self, name: &str, batches: &[&RecordBatch]) -> Result<()> {
        self.settle_blobs_of(&[(name, batches)]).await
    }

    /// `settle_blobs` for the writes of several tables at once: one pack per store root.
    pub async fn settle_blobs_of(&self, writes: &[(&str, &[&RecordBatch])]) -> Result<()> {
        let mut roots: Vec<(Option<Arc<Store>>, Vec<fg_core::Key>)> = Vec::new();
        for (name, batches) in writes {
            let root = self.store_of(name)?;
            let at = match roots
                .iter()
                .position(|(r, _)| r.as_ref().map(|s| s.uri()) == root.as_ref().map(|s| s.uri()))
            {
                Some(i) => i,
                None => {
                    roots.push((root, Vec::new()));
                    roots.len() - 1
                }
            };
            for b in *batches {
                crate::batch_blobs(b, &mut roots[at].1);
            }
        }
        for (root, named) in roots {
            let hashes: Vec<String> = named.iter().map(fg_core::Key::to_hex).collect();
            match root {
                Some(s) => self.store.blobs().settle_into(s.blobs(), &hashes).await?,
                None => self.store.blobs().settle_these(&hashes).await?,
            }
        }
        Ok(())
    }

    /// A local path holding the blob, from whichever of the project's store roots has it
    /// (a hash names no table, so the project's store is asked first).
    pub async fn blob_path(&self, hash: &str) -> Result<std::path::PathBuf> {
        let first = self.store.blobs().path(hash).await;
        if first.is_ok() {
            return first;
        }
        for s in self.other_stores() {
            if let Ok(p) = s.blobs().path(hash).await {
                return Ok(p);
            }
        }
        first
    }

    /// Whether any of the project's store roots holds the blob (or has it waiting).
    pub async fn blob_exists(&self, hash: &str) -> Result<bool> {
        if self.store.blobs().exists(hash).await? {
            return Ok(true);
        }
        for s in self.other_stores() {
            if s.blobs().exists(hash).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// `tables/<t>.lance` or `cache/<op>.lance`: where `name` is under its store root.
    fn dataset_rel(name: &str) -> String {
        match name.strip_prefix("cache:") {
            Some(op) => format!("cache/{op}.lance"),
            None => format!("tables/{name}.lance"),
        }
    }

    /// Keep `name` (a table or `cache:<op>`) in `to` from now on (`None`: the project's
    /// store). What it holds moves along: its files, so every version and tag, and the
    /// blobs its latest and tagged versions name. The old copy stays where it was until
    /// `fg gc`. Returns the bytes of files copied.
    pub async fn relocate(&self, name: &str, to: Option<Arc<Store>>) -> Result<u64> {
        let lock = self.lock(name);
        let _one = lock.lock().await;
        let from = self.store_of(name)?;
        let from_store = from.as_deref().unwrap_or(&self.store);
        let to_store = to.as_deref().unwrap_or(&self.store);
        let rel = Tables::dataset_rel(name);
        let mut copied = 0;
        if from_store.uri() != to_store.uri()
            && let Some(ds) = self.latest(name).await?
        {
            let mut versions = vec![ds.clone()];
            for (_, t) in ds.tags().list().await.map_err(lerr)? {
                if t.version != ds.version().version
                    && let Ok(v) = ds.checkout_version(t.version).await
                {
                    versions.push(v);
                }
            }
            for v in &versions {
                let cols: Vec<String> = Schema::from(v.schema())
                    .fields()
                    .iter()
                    .filter(|f| crate::has_blob_fields(f))
                    .map(|f| f.name().clone())
                    .collect();
                if cols.is_empty() {
                    continue;
                }
                let mut stream = self.scan_stream(v, Some(&cols), None, 8192).await?;
                while let Some(b) = stream.try_next().await? {
                    let mut named = Vec::new();
                    crate::batch_blobs(&b, &mut named);
                    let hashes: Vec<String> = named.iter().map(fg_core::Key::to_hex).collect();
                    from_store
                        .blobs()
                        .settle_into(to_store.blobs(), &hashes)
                        .await?;
                }
            }
            copied = from_store.copy_tree(&rel, to_store).await?;
        }
        let mut placed = self.placed.write().unwrap();
        match to {
            Some(s) if s.uri() != self.store.uri() => {
                placed.insert(name.to_string(), Placed::In(s))
            }
            _ => placed.remove(name),
        };
        self.opened.lock().unwrap().remove(name);
        Ok(copied)
    }

    /// Delete the copy of `name` that `root` keeps although `name` lives in another root:
    /// what a move left behind. Returns whether there was one.
    pub async fn remove_moved_copy(&self, name: &str, root: &Store) -> Result<bool> {
        let lock = self.lock(name);
        let _one = lock.lock().await;
        let here = self.store_of(name)?;
        if here.as_deref().unwrap_or(&self.store).uri() == root.uri() {
            return Ok(false);
        }
        let rel = Tables::dataset_rel(name);
        if root.list_objects(&rel).await?.is_empty() {
            return Ok(false);
        }
        root.delete_tree(&rel).await?;
        Ok(true)
    }

    /// The project's other store roots in use, each once.
    pub fn other_stores(&self) -> Vec<Arc<Store>> {
        let mut out: Vec<Arc<Store>> = Vec::new();
        for p in self.placed.read().unwrap().values() {
            if let Placed::In(s) = p
                && !out.iter().any(|o| o.uri() == s.uri())
            {
                out.push(s.clone());
            }
        }
        out
    }

    /// Run `f` with the store holding `name`, failing if its root is not seen here.
    pub(crate) fn with_store<T>(&self, name: &str, f: impl FnOnce(&Store) -> T) -> Result<T> {
        Ok(match self.store_of(name)? {
            Some(s) => f(&s),
            None => f(&self.store),
        })
    }

    /// Parameters for creating a dataset of `table`: with its store's object-store
    /// parameters (writes to an opened dataset use the store it was opened with).
    pub(crate) async fn create_params(&self, table: &str) -> Result<WriteParams> {
        let store = self.store_of(table)?;
        let store = store.as_deref().unwrap_or(&self.store);
        let mut params = write_params();
        params.session = Some(store.lance().session());
        params.store_params = Some(store.object_params().await?);
        Ok(params)
    }

    /// The tables and caches kept in another store root.
    pub(crate) fn placed_names(&self) -> Vec<String> {
        self.placed.read().unwrap().keys().cloned().collect()
    }

    pub fn uri(&self, table: &str) -> String {
        if let Some(sys) = table.strip_prefix("fg.") {
            return self.store.system_uri(sys);
        }
        let placed = self.placed.read().unwrap();
        let root = placed.get(table).map_or(self.store.uri(), Placed::uri);
        match table.strip_prefix("cache:") {
            Some(op) => crate::cache_uri(root, op),
            None => crate::table_uri(root, table),
        }
    }

    pub(crate) fn maintenance(&self, table: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.maintaining
            .lock()
            .unwrap()
            .entry(table.to_string())
            .or_default()
            .clone()
    }

    /// Wait for a running compaction of `table` to commit. A commit that changes fragments it
    /// rewrites (cells, deletes, replaced rows) would preempt it, and a table whose cells a
    /// job writes all along would keep every small fragment. Appends need not wait.
    async fn after_compaction(&self, table: &str) {
        drop(self.maintenance(table).lock().await);
    }

    pub(crate) fn lock(&self, table: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.locks
            .lock()
            .unwrap()
            .entry(table.to_string())
            .or_default()
            .clone()
    }

    /// The latest version of `table`, or `None` if it has never been written. A table opened
    /// or committed before steps from the version it had then. On an object store that is
    /// one listing of its versions, and the manifest is read only when another process
    /// committed since. In a local directory listing reads every version, so it probes for a
    /// newer manifest instead, and reads one manifest per version committed since. Versions
    /// above it are contiguous unless GC removed some since, which changes the store's GC
    /// marker first (`removing_versions`); then the versions are listed.
    pub async fn latest(&self, table: &str) -> Result<Option<Dataset>> {
        let dir = self.with_store(table, |s| s.local_dir().map(Path::to_path_buf))?;
        let opened = self.opened.lock().unwrap().get(table).cloned();
        if let Some((mut ds, marker)) = opened {
            let fresh = match dir.as_deref() {
                Some(dir) => step_to_latest(ds)
                    .await
                    .filter(|_| gc_marker(dir) == marker),
                None => ds.checkout_latest().await.is_ok().then_some(ds),
            };
            if let Some(ds) = fresh {
                self.hold(table, &ds, marker);
                return Ok(Some(ds));
            }
        }
        let marker = dir.as_deref().map(gc_marker).unwrap_or_default();
        let ds = self.open_latest(table).await?;
        match &ds {
            Some(ds) => self.hold(table, ds, marker),
            None => {
                self.opened.lock().unwrap().remove(table);
            }
        }
        Ok(ds)
    }

    /// Keep `ds` as the latest version of `table` known here, unless a later one is.
    fn hold(&self, table: &str, ds: &Dataset, marker: String) {
        let mut opened = self.opened.lock().unwrap();
        if opened
            .get(table)
            .is_none_or(|(held, _)| held.version().version <= ds.version().version)
        {
            opened.insert(table.to_string(), (ds.clone(), marker));
        }
    }

    /// [`Tables::hold`] for a version this process just committed.
    pub(crate) fn committed(&self, table: &str, ds: &Dataset) {
        let marker = self
            .with_store(table, |s| s.local_dir().map(gc_marker))
            .ok()
            .flatten()
            .unwrap_or_default();
        self.hold(table, ds, marker);
    }

    /// Change the store's GC marker: called before versions of a table are removed, so no
    /// process steps over the gap they leave (`latest`).
    pub fn removing_versions(&self, table: &str) -> Result<()> {
        let Some(dir) = self.with_store(table, |s| s.local_dir().map(Path::to_path_buf))? else {
            return Ok(());
        };
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let marker = format!("{nanos}.{}", std::process::id());
        let tmp = dir.join(format!("{GC_MARKER}.{marker}"));
        std::fs::write(&tmp, marker)?;
        std::fs::rename(tmp, dir.join(GC_MARKER))?;
        Ok(())
    }

    async fn open_latest(&self, table: &str) -> Result<Option<Dataset>> {
        let placed = self.store_of(table)?;
        let store = placed.as_deref().unwrap_or(&self.store);
        let open = lance::dataset::builder::DatasetBuilder::from_uri(self.uri(table))
            .with_session(store.lance().session())
            .with_store_params(store.object_params().await?);
        match open.load().await {
            Ok(ds) => {
                store.lance().hold(&ds).await;
                Ok(Some(ds))
            }
            Err(lance::Error::DatasetNotFound { .. }) | Err(lance::Error::NotFound { .. }) => {
                Ok(None)
            }
            Err(e) => {
                let s = e.to_string();
                if s.contains("not found") || s.contains("NotFound") || s.contains("does not exist")
                {
                    Ok(None)
                } else {
                    Err(lerr(e))
                }
            }
        }
    }

    /// URIs of the data files of `ds` (table `table`) holding any of `columns`, or `_id`
    /// (every reader of a row reads it); `None`: all of them.
    pub fn data_files(&self, table: &str, ds: &Dataset, columns: Option<&[&str]>) -> Vec<String> {
        let mut wanted: HashSet<i32> = HashSet::new();
        fn ids(f: &lance::datatypes::Field, out: &mut HashSet<i32>) {
            out.insert(f.id);
            for c in &f.children {
                ids(c, out);
            }
        }
        for f in &ds.schema().fields {
            if columns.is_none_or(|cs| f.name == "_id" || cs.contains(&f.name.as_str())) {
                ids(f, &mut wanted);
            }
        }
        let dir = self.uri(table);
        ds.get_fragments()
            .iter()
            .flat_map(|f| f.metadata().files.iter())
            .filter(|df| df.fields.iter().any(|i| wanted.contains(i)))
            .map(|df| format!("{dir}/data/{}", df.path))
            .collect()
    }

    pub async fn latest_version(&self, table: &str) -> Result<Option<u64>> {
        Ok(self.latest(table).await?.map(|d| d.version().version))
    }

    /// A past version. A version removed by GC is `VersionGone`, never another version.
    /// Reached from the version held here when there is one: a fixed version needs no
    /// listing of the latest.
    pub async fn at(&self, table: &str, version: u64) -> Result<Dataset> {
        let ds = self
            .handle(table)
            .await?
            .ok_or_else(|| Error::NotFound(format!("table {table}")))?;
        ds.checkout_version(version)
            .await
            .map_err(|e| Error::VersionGone(format!("{table} version {version}: {e}")))
    }

    /// The version tagged with a job or call id.
    pub async fn at_tag(&self, table: &str, tag: &str) -> Result<Dataset> {
        let ds = self
            .handle(table)
            .await?
            .ok_or_else(|| Error::NotFound(format!("table {table}")))?;
        ds.checkout_version(Ref::Tag(tag.to_string()))
            .await
            .map_err(|e| Error::VersionGone(format!("{table} at {tag}: {e}")))
    }

    pub async fn tag_version(&self, table: &str, tag: &str) -> Result<Option<u64>> {
        let Some(ds) = self.handle(table).await? else {
            return Ok(None);
        };
        Ok(ds.tags().get_version(tag).await.ok())
    }

    /// Every version of `table` with the tags (job and call ids) on it, oldest first.
    pub async fn history(&self, table: &str) -> Result<Vec<(u64, Vec<String>)>> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(Vec::new());
        };
        let mut tags: HashMap<u64, Vec<String>> = HashMap::new();
        for (name, t) in ds.tags().list().await.map_err(lerr)? {
            tags.entry(t.version).or_default().push(name);
        }
        let mut out: Vec<(u64, Vec<String>)> = ds
            .versions()
            .await
            .map_err(lerr)?
            .into_iter()
            .map(|v| (v.version, tags.remove(&v.version).unwrap_or_default()))
            .collect();
        out.sort_by_key(|(v, _)| *v);
        Ok(out)
    }

    /// Tag `version` with a job or call id (the reading contract: `lance.dataset(path,
    /// version="<job id>")`). Re-tagging the same id moves it, also when another tagger
    /// creates it between this one's update and create.
    pub async fn tag(&self, table: &str, tag: &str, version: u64) -> Result<()> {
        let Some(ds) = self.handle(table).await? else {
            return Ok(());
        };
        let tags = ds.tags();
        match tags.update(tag, version).await {
            Err(lance::Error::RefNotFound { .. }) => match tags.create(tag, version).await {
                Err(lance::Error::RefConflict { .. }) => {
                    tags.update(tag, version).await.map_err(lerr)
                }
                r => r.map_err(lerr),
            },
            r => r.map_err(lerr),
        }
    }

    /// A version of `table` to reach its tags through: the one held here, else the latest.
    /// Tags are files beside the versions, so any version reads and writes the current ones.
    async fn handle(&self, table: &str) -> Result<Option<Dataset>> {
        let held = self
            .opened
            .lock()
            .unwrap()
            .get(table)
            .map(|(ds, _)| ds.clone());
        match held {
            Some(ds) => Ok(Some(ds)),
            None => self.latest(table).await,
        }
    }

    /// Insert rows (system columns first), idempotent by `_id`: a row whose `_id` exists
    /// replaces it. Returns the new Lance version.
    pub async fn upsert_rows(&self, table: &str, batches: Vec<RecordBatch>) -> Result<Option<u64>> {
        self.write_rows(table, batches, Rows::Merge, None).await
    }

    /// Append rows known to be new (no `_id` check). Returns the new Lance version.
    pub async fn append_rows(&self, table: &str, batches: Vec<RecordBatch>) -> Result<Option<u64>> {
        self.write_rows(table, batches, Rows::Append, None).await
    }

    /// Append rows of a job none of which can be in `table` yet: a row of the same job with
    /// the same `_id` at another position fails the commit (`duplicate _id`), and nothing
    /// is written. Returns the new Lance version.
    pub async fn append_new_rows(
        &self,
        table: &str,
        batches: Vec<RecordBatch>,
    ) -> Result<Option<u64>> {
        self.write_rows(table, batches, Rows::New, None).await
    }

    /// [`Tables::append_rows`] with `properties` in the commit's transaction
    /// ([`Tables::properties_back`] reads them).
    pub async fn append_rows_with(
        &self,
        table: &str,
        batches: Vec<RecordBatch>,
        properties: HashMap<String, String>,
    ) -> Result<Option<u64>> {
        self.write_rows(table, batches, Rows::Append, Some(Arc::new(properties)))
            .await
    }

    /// The versions of `table` after `after` up to `upto` whose commit changed its rows or
    /// cells: all but compactions, index builds and configuration changes. A version whose
    /// transaction is gone counts as a change.
    pub async fn data_versions(&self, table: &str, after: u64, upto: u64) -> Result<Vec<u64>> {
        use lance::dataset::transaction::Operation;
        let Some(ds) = self.latest(table).await? else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for v in after + 1..=upto {
            let tx = ds.read_transaction_by_version(v).await.ok().flatten();
            let keeps = tx.is_some_and(|t| {
                matches!(
                    t.operation,
                    Operation::Rewrite { .. }
                        | Operation::CreateIndex { .. }
                        | Operation::ReserveFragments { .. }
                        | Operation::UpdateConfig { .. }
                )
            });
            if !keeps {
                out.push(v);
            }
        }
        Ok(out)
    }

    /// The transaction properties of `table`'s versions, newest first, passed to `each`
    /// until it returns `false` or the versions end (the first, or one GC removed).
    pub async fn properties_back(
        &self,
        table: &str,
        mut each: impl FnMut(u64, &HashMap<String, String>) -> bool,
    ) -> Result<()> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(());
        };
        let none = HashMap::new();
        for v in (1..=ds.version().version).rev() {
            let Ok(tx) = ds.read_transaction_by_version(v).await else {
                return Ok(());
            };
            let props = tx
                .as_ref()
                .and_then(|t| t.transaction_properties.as_deref());
            if !each(v, props.unwrap_or(&none)) {
                return Ok(());
            }
        }
        Ok(())
    }

    async fn write_rows(
        &self,
        table: &str,
        batches: Vec<RecordBatch>,
        rows: Rows,
        properties: Option<Arc<HashMap<String, String>>>,
    ) -> Result<Option<u64>> {
        let batches: Vec<_> = batches.into_iter().filter(|b| b.num_rows() > 0).collect();
        if batches.is_empty() {
            return Ok(None);
        }
        if rows == Rows::Merge {
            self.after_compaction(table).await;
        }
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        match self.latest(table).await? {
            None => {
                let schemas: Vec<SchemaRef> = batches
                    .iter()
                    .map(|b| drop_null_columns(b).schema())
                    .collect();
                let schema = unify_schemas(&schemas)?;
                let aligned = batches
                    .iter()
                    .map(|b| align_to_schema(&drop_null_columns(b), &schema))
                    .collect::<Result<Vec<_>>>()?;
                let mut all = concat_batches(&schema, &aligned).map_err(Error::storage)?;
                if rows != Rows::Append {
                    all = dedupe_rows(table, &all)?;
                }
                let aligned = vec![crate::tables::order::sort_by_pos(all)?];
                let reader = RecordBatchIterator::new(aligned.into_iter().map(Ok), schema);
                let params = WriteParams {
                    mode: WriteMode::Create,
                    transaction_properties: properties.clone(),
                    ..self.create_params(table).await?
                };
                match Dataset::write(reader, self.uri(table).as_str(), Some(params)).await {
                    Ok(ds) => {
                        let version = ds.version().version;
                        Box::pin(self.maintain_indexes_at(table, ds)).await?;
                        Ok(Some(version))
                    }
                    // Another process (a node runtime) created it first: write into it.
                    Err(e) if e.to_string().contains("already exists") => {
                        drop(_guard);
                        Box::pin(self.write_rows(table, batches, rows, properties)).await
                    }
                    Err(e) => Err(lerr(e)),
                }
            }
            Some(mut ds) if rows != Rows::Merge => {
                let mut batch = Self::aligned_to(&mut ds, &batches).await?;
                if rows == Rows::New {
                    batch = dedupe_rows(table, &batch)?;
                    check_duplicates(table, &batch, &existing_rows(&ds, &batch).await?)?;
                }
                let batch = crate::tables::order::sort_by_pos(batch)?;
                let reader = RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
                let params = WriteParams {
                    transaction_properties: properties,
                    ..write_params()
                };
                ds.append(reader, Some(params)).await.map_err(lerr)?;
                let version = ds.version().version;
                // An op cache is probed by key, never by a column.
                if !table.starts_with("cache:") {
                    Box::pin(self.maintain_indexes_at(table, ds)).await?;
                }
                Ok(Some(version))
            }
            Some(mut ds) => {
                let absent = absent_columns(&ds, batches.iter().map(|b| b.schema()));
                let batch = Self::aligned_to(&mut ds, &batches).await?;
                let ds = Box::pin(self.merge_rows(table, ds, batch, &absent)).await?;
                let version = ds.version().version;
                Box::pin(self.maintain_indexes_at(table, ds)).await?;
                Ok(Some(version))
            }
        }
    }

    /// Write `batches` as new fragments of `table` without committing them (the first phase
    /// of a commit): their files are in the store, and nothing references them until
    /// [`Tables::commit_prepared`]. `None` when the table does not exist yet or the rows add
    /// columns to it; those append as rows.
    pub async fn prepare_append(
        &self,
        table: &str,
        batches: &[RecordBatch],
    ) -> Result<Option<Prepared>> {
        let batches: Vec<RecordBatch> = batches
            .iter()
            .filter(|b| b.num_rows() > 0)
            .map(drop_null_columns)
            .collect();
        if batches.is_empty() {
            return Ok(None);
        }
        let Some(ds) = self.latest(table).await? else {
            return Ok(None);
        };
        self.prepare_append_at(table, ds, &batches).await
    }

    async fn prepare_append_at(
        &self,
        table: &str,
        ds: Dataset,
        batches: &[RecordBatch],
    ) -> Result<Option<Prepared>> {
        let schema: SchemaRef = Arc::new(Schema::from(ds.schema()));
        let fits = batches.iter().all(|b| {
            b.schema().fields().iter().all(|f| {
                schema
                    .field_with_name(f.name())
                    .is_ok_and(|s| s.data_type() == f.data_type() && kind_of(s) == kind_of(f))
            })
        });
        if !fits {
            return Ok(None);
        }
        let aligned = batches
            .iter()
            .map(|b| align_to_schema(b, &schema))
            .collect::<Result<Vec<_>>>()?;
        let batch = crate::tables::order::sort_by_pos(
            concat_batches(&schema, &aligned).map_err(Error::storage)?,
        )?;
        let rows = batch.num_rows() as u64;
        let params = WriteParams {
            mode: WriteMode::Append,
            session: Some(ds.session()),
            ..self.create_params(table).await?
        };
        let tx = lance::dataset::InsertBuilder::new(Arc::new(ds))
            .with_params(&params)
            .execute_uncommitted(vec![batch])
            .await
            .map_err(lerr)?;
        Ok(Some(Prepared {
            tx,
            rows,
            cells: None,
        }))
    }

    /// Rows with system columns written as files for an upsert by `_id`, uncommitted (as
    /// [`Tables::prepare_append`]): new fragments, and in the same commit the deletion of the
    /// rows they replace (found through the `_id` index). For a table that does not exist
    /// yet, the commit creates it. `None` when the rows add or widen columns; those are
    /// written as rows (`upsert_rows`).
    pub async fn prepare_upsert(
        &self,
        table: &str,
        batch: &RecordBatch,
    ) -> Result<Option<Prepared>> {
        let batch =
            crate::tables::order::sort_by_pos(dedupe_rows(table, &drop_null_columns(batch))?)?;
        let rows = batch.num_rows() as u64;
        let Some(ds) = self.latest(table).await? else {
            let params = WriteParams {
                mode: WriteMode::Create,
                ..self.create_params(table).await?
            };
            let uri = self.uri(table);
            let tx = lance::dataset::InsertBuilder::new(uri.as_str())
                .with_params(&params)
                .execute_uncommitted(vec![batch])
                .await
                .map_err(lerr)?;
            return Ok(Some(Prepared {
                tx,
                rows,
                cells: None,
            }));
        };
        let existing = existing_rows(&ds, &batch).await?;
        check_duplicates(table, &batch, &existing)?;
        let absent = absent_columns(&ds, [batch.schema()]);
        let batch = carry_cells(&ds, batch, &existing, &absent).await?;
        let Some(append) = self
            .prepare_append_at(table, ds.clone(), std::slice::from_ref(&batch))
            .await?
        else {
            return Ok(None);
        };
        if existing.is_empty() {
            return Ok(Some(append));
        }
        let lance::dataset::transaction::Operation::Append { fragments } = append.tx.operation
        else {
            return Err(Error::Storage(
                "an append prepared as another operation".into(),
            ));
        };
        let ids: Vec<&str> = existing.keys().map(String::as_str).collect();
        Ok(Some(Prepared {
            tx: replacing(&ds, fragments, &ids).await?,
            rows,
            cells: None,
        }))
    }

    /// The deletion of the rows matching `predicate`, uncommitted; `None`: the table does
    /// not exist.
    pub async fn prepare_delete(&self, table: &str, predicate: &str) -> Result<Option<Prepared>> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(None);
        };
        let delete = lance::dataset::DeleteBuilder::new(Arc::new(ds), predicate)
            .execute_uncommitted()
            .await
            .map_err(lerr)?;
        Ok(Some(Prepared {
            tx: delete.transaction,
            rows: 0,
            cells: None,
        }))
    }

    /// Commit a prepared write onto the latest version of `table` (the second phase: one
    /// manifest commit, no row work), or create the table with it, and maintain its
    /// indexes. Returns the new version.
    pub async fn commit_prepared(&self, table: &str, prepared: Prepared) -> Result<u64> {
        use lance::dataset::transaction::Operation;
        if !matches!(prepared.tx.operation, Operation::Append { .. }) {
            self.after_compaction(table).await;
        }
        let lock = self.lock(table);
        let guard = lock.lock().await;
        let creates = matches!(prepared.tx.operation, Operation::Overwrite { .. })
            && prepared.tx.read_version == 0;
        let uri = self.uri(table);
        // The commit lists the versions since the one it was prepared on itself.
        let ds = match self.handle(table).await? {
            // Another commit created it since: prepared again, the rows upsert.
            Some(_) if creates => {
                return Err(Error::Storage(format!(
                    "commit conflict: {table} was created since its rows were prepared"
                )));
            }
            Some(ds) => lance::dataset::CommitBuilder::new(Arc::new(ds)),
            None if creates => {
                let params = self.create_params(table).await?;
                lance::dataset::CommitBuilder::new(uri.as_str())
                    .with_store_params(params.store_params.unwrap_or_default())
                    .with_session(params.session.expect("create_params sets a session"))
            }
            None => return Err(Error::NotFound(format!("table {table}"))),
        };
        let ds = ds.execute(prepared.tx).await.map_err(lerr)?;
        drop(guard);
        let version = ds.version().version;
        Box::pin(self.maintain_indexes_at(table, ds)).await?;
        Ok(version)
    }

    /// Upsert by `_id`: rows the table lacks are appended, rows it holds are replaced, in one
    /// commit. Which is which comes from one probe of the `_id` index per commit; Lance's
    /// merge would build a hash table of the whole table's ids instead.
    /// `absent`: the table's columns none of the written batches had, null in `batch`.
    async fn merge_rows(
        &self,
        table: &str,
        ds: Dataset,
        batch: RecordBatch,
        absent: &[String],
    ) -> Result<Dataset> {
        let batch = dedupe_rows(table, &batch)?;
        let existing = existing_rows(&ds, &batch).await?;
        check_duplicates(table, &batch, &existing)?;
        let batch = carry_cells(&ds, batch, &existing, absent).await?;
        let replaced: Vec<&str> = existing.keys().map(String::as_str).collect();
        let batch = crate::tables::order::sort_by_pos(batch)?;
        let append = lance::dataset::InsertBuilder::new(Arc::new(ds.clone()))
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                session: Some(ds.session()),
                ..write_params()
            })
            .execute_uncommitted(vec![batch])
            .await
            .map_err(lerr)?;
        let lance::dataset::transaction::Operation::Append { fragments } = append.operation else {
            return Err(Error::Storage(
                "an append prepared as another operation".into(),
            ));
        };
        let tx = replacing(&ds, fragments, &replaced).await?;
        lance::dataset::CommitBuilder::new(Arc::new(ds))
            .execute(tx)
            .await
            .map_err(lerr)
    }

    /// Rewrite `table`'s small fragments into large ones, so its manifest, which every
    /// commit reads and writes, stays small. Indexes follow the rows. The files are rewritten
    /// beside this process's commits and committed between them. A commit that rewrote one
    /// of the fragments or an index since (another process's index fold) makes it plan
    /// again, up to `COMPACT_TRIES` times; a prepared write against one of the fragments is
    /// refused as stale (`is_stale`) and prepared again. Returns the version it compacted and
    /// the version it made, if it committed.
    pub async fn compact(&self, table: &str, how: Compaction) -> Result<Option<(u64, u64)>> {
        use lance::dataset::optimize::{CompactionOptions, commit_compaction, plan_compaction};
        let mut options = CompactionOptions {
            target_rows_per_fragment: FRAGMENT_ROWS,
            ..CompactionOptions::default()
        };
        if let Compaction::Purge = how {
            options.materialize_deletions_threshold = 0.0;
        }
        let maintenance = self.maintenance(table);
        let _maintaining = maintenance.lock().await;
        let mut folded = false;
        for _ in 0..COMPACT_TRIES {
            let Some(mut ds) = self.latest(table).await? else {
                return Ok(None);
            };
            let read_version = ds.version().version;
            let spans = crate::tables::order::spans(&ds, ds.fragments()).await?;
            let merges = match &spans {
                Some(spans) => {
                    let indices = ds.load_indices().await.map_err(lerr)?;
                    let covering: Vec<_> = indices
                        .iter()
                        .filter(|i| crate::tables::indexes::ours(&i.name))
                        .collect();
                    let merges = crate::tables::order::merges(spans.clone(), |f| {
                        (0..covering.len())
                            .filter(|i| {
                                covering[*i]
                                    .fragment_bitmap
                                    .as_ref()
                                    .is_some_and(|b| b.contains(f.id as u32))
                            })
                            .collect()
                    });
                    // Overlapping fragments that index segments split apart are merged once
                    // one segment covers them all.
                    if merges.classes > 1
                        && merges.chains > crate::tables::order::MAX_CHAINS
                        && !folded
                    {
                        folded = true;
                        self.fold_indexes(table, ds).await?;
                        continue;
                    }
                    merges.groups
                }
                None => Vec::new(),
            };
            let mut plan = plan_compaction(&ds, &options).await.map_err(lerr)?;
            if let Some(spans) = &spans {
                let merged: HashSet<u64> = merges.iter().flatten().map(|f| f.id).collect();
                plan.tasks = in_order_runs(std::mem::take(&mut plan.tasks), spans, &merged);
            }
            let read = &ds;
            let mut rewritten: Vec<_> = futures::future::try_join_all(
                plan.compaction_tasks()
                    .map(|t| async move { t.execute(read).await }),
            )
            .await
            .map_err(lerr)?;
            let params = WriteParams {
                mode: WriteMode::Append,
                session: Some(ds.session()),
                ..self.create_params(table).await?
            };
            let mut perms = Vec::with_capacity(merges.len());
            for group in merges {
                let (result, perm) = crate::tables::order::rewrite(&ds, group, &params).await?;
                rewritten.push(result);
                perms.push(perm);
            }
            let lock = self.lock(table);
            let _guard = lock.lock().await;
            let remap = Arc::new(crate::tables::order::Permuted::new(perms));
            match commit_compaction(&mut ds, rewritten, remap, &options)
                .await
                .map_err(lerr)
            {
                Err(e) if is_commit_conflict(&e) => continue,
                Err(e) => return Err(e),
                Ok(_) => {
                    self.committed(table, &ds);
                    let version = ds.version().version;
                    // Maintenance skipped while this compaction ran.
                    match Box::pin(self.maintain_indexes_now(table, ds)).await {
                        Err(e) if !is_commit_conflict(&e) => return Err(e),
                        _ => {}
                    }
                    return Ok(Some((read_version, version)));
                }
            }
        }
        Ok(None)
    }

    /// Note a commit of rows to `table`: every `COMPACT_AFTER` of them, `table` is compacted
    /// in the background, one compaction at a time per table.
    pub fn appended(self: &Arc<Self>, table: &str) {
        {
            let mut c = self.compactions.lock().unwrap();
            let (commits, running) = c.entry(table.to_string()).or_default();
            *commits += 1;
            if *running || *commits < COMPACT_AFTER {
                return;
            }
            *commits = 0;
            *running = true;
        }
        let (this, table) = (self.clone(), table.to_string());
        tokio::spawn(async move {
            if let Err(e) = this.compact(&table, Compaction::Merge).await {
                tracing::warn!(%table, "compacting failed: {e}");
            }
            if let Some(c) = this.compactions.lock().unwrap().get_mut(&table) {
                c.1 = false;
            }
        });
    }

    /// `batches` as one batch of `ds`'s schema, after adding the columns they bring to `ds`.
    async fn aligned_to(ds: &mut Dataset, batches: &[RecordBatch]) -> Result<RecordBatch> {
        for b in batches {
            Box::pin(add_missing_columns(ds, &drop_null_columns(b))).await?;
        }
        let schema: SchemaRef = Arc::new(Schema::from(ds.schema()));
        let aligned = batches
            .iter()
            .map(|b| align_to_schema(&drop_null_columns(b), &schema))
            .collect::<Result<Vec<_>>>()?;
        concat_batches(&schema, &aligned).map_err(Error::storage)
    }

    /// Create `table` with no rows and `schema` (system columns first), unless it exists.
    pub async fn create_empty(&self, table: &str, schema: SchemaRef) -> Result<()> {
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        if self.latest(table).await?.is_some() {
            return Ok(());
        }
        let reader = RecordBatchIterator::new(std::iter::empty(), schema);
        let params = WriteParams {
            mode: WriteMode::Create,
            ..self.create_params(table).await?
        };
        match Dataset::write(reader, self.uri(table).as_str(), Some(params)).await {
            Err(e) if !e.to_string().contains("already exists") => Err(lerr(e)),
            _ => Ok(()),
        }
    }

    /// Write computed cells of existing rows (a partial-schema update by `_id`, or by the
    /// row's address when the batch carries [`ROWADDR_COLUMN`]; rows that do not exist are
    /// ignored). Returns the new Lance version.
    pub async fn write_cells(&self, table: &str, writes: Vec<CellWrite>) -> Result<Option<u64>> {
        let writes: Vec<_> = writes
            .into_iter()
            .filter(|w| w.batch.num_rows() > 0)
            .collect();
        if writes.is_empty() {
            return Ok(None);
        }
        self.after_compaction(table).await;
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        let mut ds = self
            .latest(table)
            .await?
            .ok_or_else(|| Error::NotFound(format!("table {table}")))?;
        let writes = match only_new_columns(&ds, &writes) {
            true => vec![CellWrite {
                batch: join_cells(&writes)?,
            }],
            false => writes,
        };
        let mut version = None;
        for w in writes {
            if let Some((p, _)) = self.prepare_cells_at(table, &ds, &w.batch).await? {
                ds = lance::dataset::CommitBuilder::new(Arc::new(ds))
                    .execute(p.tx)
                    .await
                    .map_err(lerr)?;
                version = Some(ds.version().version);
                continue;
            }
            // A widened type: widen the column first, then write the cells.
            let (batch, addrs) = split_addresses(last_per_id(&w.batch)?)?;
            let batch = drop_null_columns(&batch);
            if batch.num_columns() <= 1 {
                continue;
            }
            Box::pin(retype_for_recipe(&mut ds, &batch)).await?;
            Box::pin(add_missing_columns(&mut ds, &batch)).await?;
            let full = Schema::from(ds.schema());
            let fields: Vec<Field> = batch
                .schema()
                .fields()
                .iter()
                .map(|f| {
                    full.field_with_name(f.name())
                        .cloned()
                        .map_err(Error::storage)
                })
                .collect::<Result<_>>()?;
            let schema = Arc::new(Schema::new(fields));
            let aligned = align_to_schema(&batch, &schema)?;
            let params = self.create_params(table).await?;
            if let (Some(tx), _) = Box::pin(prepare_columns(&ds, aligned, addrs, params)).await? {
                ds = lance::dataset::CommitBuilder::new(Arc::new(ds))
                    .execute(tx)
                    .await
                    .map_err(lerr)?;
                version = Some(ds.version().version);
            }
        }
        if version.is_some() {
            Box::pin(self.maintain_indexes_at(table, ds)).await?;
        }
        Ok(version)
    }

    /// Write computed cells of existing rows as column files without committing them (the
    /// first phase of [`Tables::write_cells`]), against the latest version, with the cells of
    /// rows the version does not hold (rows written in the same commit log), to write as
    /// cells after those rows. `None` when the table does not exist, the cells widen a
    /// column's type, or none of their rows exist: those are written as cells. The commit is
    /// refused as stale if another commit rewrote one of the fragments' columns since
    /// (`is_commit_conflict`); prepare it again then.
    pub async fn prepare_cells(
        &self,
        table: &str,
        cells: &RecordBatch,
    ) -> Result<Option<(Prepared, Option<RecordBatch>)>> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(None);
        };
        self.prepare_cells_at(table, &ds, cells).await
    }

    async fn prepare_cells_at(
        &self,
        table: &str,
        ds: &Dataset,
        cells: &RecordBatch,
    ) -> Result<Option<(Prepared, Option<RecordBatch>)>> {
        let (batch, addrs) = split_addresses(last_per_id(cells)?)?;
        let batch = drop_null_columns(&batch);
        let full = Schema::from(ds.schema());
        let cells_schema = batch.schema();
        let values: Vec<&FieldRef> = cells_schema
            .fields()
            .iter()
            .filter(|f| f.name() != "_id")
            .collect();
        let stored: Vec<Option<&Field>> = values
            .iter()
            .map(|f| full.field_with_name(f.name()).ok())
            .collect();
        // All of the cells' columns are stored with these types, or none of them is (the
        // commit adds them); anything else (a widened or retyped column) is written as cells.
        let all_stored = stored.iter().zip(&values).all(|(s, f)| {
            s.is_some_and(|s| s.data_type() == f.data_type() && kind_of(s) == kind_of(f))
        });
        if values.is_empty() || !(all_stored || stored.iter().all(Option::is_none)) {
            return Ok(None);
        }
        let rows = batch.num_rows() as u64;
        let aligned = if all_stored {
            let mut fields = vec![full.field_with_name("_id").map_err(Error::storage)?.clone()];
            fields.extend(stored.into_iter().flatten().cloned());
            align_to_schema(&batch, &Arc::new(Schema::new(fields)))?
        } else {
            batch.clone()
        };
        let params = self.create_params(table).await?;
        let cells = values
            .iter()
            .map(|f| f.name().clone())
            .filter(|n| !n.starts_with('_'))
            .collect();
        let (tx, missing) = Box::pin(prepare_columns(ds, aligned, addrs, params)).await?;
        let Some(tx) = tx else {
            return Ok(None);
        };
        let rest = match missing.is_empty() {
            true => None,
            false => Some(take_rows(&batch, &missing)?),
        };
        let prepared = Prepared {
            tx,
            rows: rows - missing.len() as u64,
            cells: Some(cells),
        };
        Ok(Some((prepared, rest)))
    }

    /// The cells of `column` in `ds` (a version of a table), for the rows whose `_id` is in
    /// `ids`: a batch of `_id`, the cells' keys (`__fg_key_<column>`) and `column`. `None`
    /// when that version has no such column.
    pub async fn cells(ds: &Dataset, column: &str, ids: &[&str]) -> Result<Option<RecordBatch>> {
        let key = crate::tables::columns::internal_key_column(column);
        if ds.schema().field(column).is_none() || ds.schema().field(&key).is_none() {
            return Ok(None);
        }
        let mut addrs: Vec<u64> = id_addresses(ds, ids).await?.into_values().collect();
        addrs.sort_unstable();
        let projection =
            ProjectionRequest::from_columns(["_id", key.as_str(), column], ds.schema());
        let b = ds.take_rows(&addrs, projection).await.map_err(lerr)?;
        Ok(Some(b))
    }

    /// Rows as they come, written to a new dataset at `uri` outside the store: a result
    /// staged to be checked before it is committed. `None` when no row comes.
    pub async fn stage(
        uri: String,
        rows: impl futures::Stream<Item = RecordBatch> + Send + Unpin + 'static,
    ) -> Result<Option<Dataset>> {
        let mut rows = rows.filter(|b| futures::future::ready(b.num_rows() > 0));
        let Some(first) = rows.next().await else {
            return Ok(None);
        };
        let first = drop_null_columns(&first);
        let schema = first.schema();
        let target = schema.clone();
        let rest = rows.map(move |b| {
            align_to_schema(&drop_null_columns(&b), &target)
                .map_err(|e| DataFusionError::External(Box::new(e)))
        });
        let stream = futures::stream::once(async { Ok(first) }).chain(rest);
        let source: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, stream));
        let params = WriteParams {
            mode: WriteMode::Create,
            ..write_params()
        };
        let ds = lance::dataset::InsertBuilder::new(uri.as_str())
            .with_params(&params)
            .execute_stream(source)
            .await
            .map_err(lerr)?;
        Ok(Some(ds))
    }

    /// The rows of `staged`, in `_pos` order, as the whole contents of `table`, written as
    /// files and uncommitted: rows whose `__fg_hash` the table holds stay as they are (they keep
    /// their `_job` and `_pos`), other rows replace or add, and the table's other rows are
    /// deleted. A table that does not exist, holds references or lacks a column of the
    /// rows (or holds it with another type) is overwritten.
    pub async fn prepare_replace(&self, table: &str, staged: &Dataset) -> Result<Prepared> {
        let rows = staged.count_rows(None).await.map_err(lerr)? as u64;
        let scan = |target: SchemaRef| async move {
            let s = staged.scan().try_into_stream().await.map_err(lerr)?;
            let to = target.clone();
            let aligned = s.map(move |b| {
                b.map_err(lerr)
                    .and_then(|b| align_to_schema(&b, &to))
                    .map_err(|e| DataFusionError::External(Box::new(e)))
            });
            let source: SendableRecordBatchStream =
                Box::pin(RecordBatchStreamAdapter::new(target, aligned));
            Ok::<_, Error>(source)
        };
        let rows_schema: SchemaRef = Arc::new(Schema::from(staged.schema()));
        let prepared = |tx| Prepared {
            tx,
            rows,
            cells: None,
        };
        let ds = match self.latest(table).await? {
            None => {
                let params = WriteParams {
                    mode: WriteMode::Create,
                    ..self.create_params(table).await?
                };
                let tx = lance::dataset::InsertBuilder::new(self.uri(table).as_str())
                    .with_params(&params)
                    .execute_uncommitted_stream(scan(rows_schema).await?)
                    .await
                    .map_err(lerr)?;
                return Ok(prepared(tx));
            }
            Some(ds) => ds,
        };
        let schema: SchemaRef = Arc::new(Schema::from(ds.schema()));
        let fits = crate::tables::RefTarget::of(&ds).is_none()
            && rows_schema.fields().iter().all(|f| {
                schema.field_with_name(f.name()).is_ok_and(|s| {
                    s.data_type() == f.data_type() || f.metadata().contains_key(NO_VALUES)
                })
            });
        if !fits {
            let params = WriteParams {
                mode: WriteMode::Overwrite,
                session: Some(ds.session()),
                ..self.create_params(table).await?
            };
            let tx = lance::dataset::InsertBuilder::new(Arc::new(ds))
                .with_params(&params)
                .execute_uncommitted_stream(scan(rows_schema).await?)
                .await
                .map_err(lerr)?;
            return Ok(prepared(tx));
        }
        let changed = if schema.field_with_name(crate::tables::HASH_COLUMN).is_ok() {
            WhenMatched::UpdateIf(format!(
                "source.{0} != target.{0}",
                crate::tables::HASH_COLUMN
            ))
        } else {
            WhenMatched::UpdateAll
        };
        let mut builder =
            MergeInsertBuilder::try_new(Arc::new(ds), vec!["_id".to_string()]).map_err(lerr)?;
        builder
            .when_matched(changed)
            .when_not_matched(WhenNotMatched::InsertAll)
            .when_not_matched_by_source(lance::dataset::WhenNotMatchedBySource::Delete);
        let merged = builder
            .try_build()
            .map_err(lerr)?
            .execute_uncommitted(scan(schema).await?)
            .await
            .map_err(lerr)?;
        Ok(prepared(merged.transaction))
    }

    /// Insert new rows and replace rows whose `__fg_hash` differs; identical rows are left
    /// alone (they keep their `_job` and `_pos`). Returns the new version, if any.
    pub async fn sync_rows(&self, table: &str, batches: Vec<RecordBatch>) -> Result<Option<u64>> {
        let batches: Vec<_> = batches.into_iter().filter(|b| b.num_rows() > 0).collect();
        if batches.is_empty() {
            return Ok(None);
        }
        match self.latest(table).await? {
            None => {
                let schemas: Vec<SchemaRef> = batches
                    .iter()
                    .map(|b| drop_null_columns(b).schema())
                    .collect();
                self.create_empty(table, unify_schemas(&schemas)?).await?;
            }
            // Rows replacing a view's references: a new version with the rows' schema.
            Some(ds) if crate::tables::RefTarget::of(&ds).is_some() => {
                let schema = batches[0].schema();
                return Ok(Some(self.overwrite(table, batches, schema).await?));
            }
            Some(_) => {}
        }
        self.after_compaction(table).await;
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        let mut ds = self.latest(table).await?.unwrap();
        for b in &batches {
            Box::pin(add_missing_columns(&mut ds, &drop_null_columns(b))).await?;
        }
        let schema: SchemaRef = Arc::new(Schema::from(ds.schema()));
        let aligned = batches
            .iter()
            .map(|b| align_to_schema(&drop_null_columns(b), &schema))
            .collect::<Result<Vec<_>>>()?;
        // Writes joined into one call replace each other as separate commits would.
        let batch = last_per_id(&concat_batches(&schema, &aligned).map_err(Error::storage)?)?;
        let ids = batch
            .column_by_name("_id")
            .unwrap()
            .as_string::<i32>()
            .clone();
        let wanted: Vec<&str> = ids.iter().flatten().collect();
        let held = self
            .lookup_ids(
                &ds,
                &wanted,
                &["_id".to_string(), crate::tables::HASH_COLUMN.to_string()],
            )
            .await?;
        let (rows, replaced) = changed_rows(batch, held.as_ref())?;
        let replaced: Vec<&str> = replaced.iter().map(String::as_str).collect();
        if rows.num_rows() == 0 {
            return Ok(None);
        }
        // A table with sources keeps each source's rows of a commit in a fragment of their
        // own: a source that grows after a later one then adds a fragment that sorts
        // between theirs, instead of one spanning both.
        let rows = crate::tables::order::sort_by_pos(rows)?;
        let parts = match schema.field_with_name("_source") {
            Ok(_) => per_rank(&rows),
            Err(_) => vec![rows],
        };
        let mut fragments = Vec::new();
        for part in parts {
            let tx = lance::dataset::InsertBuilder::new(Arc::new(ds.clone()))
                .with_params(&WriteParams {
                    mode: WriteMode::Append,
                    session: Some(ds.session()),
                    ..write_params()
                })
                .execute_uncommitted(vec![part])
                .await
                .map_err(lerr)?;
            let lance::dataset::transaction::Operation::Append { fragments: f } = tx.operation
            else {
                return Err(Error::Storage(
                    "an append prepared as another operation".into(),
                ));
            };
            fragments.extend(f);
        }
        let tx = replacing(&ds, fragments, &replaced).await?;
        let ds = lance::dataset::CommitBuilder::new(Arc::new(ds))
            .execute(tx)
            .await
            .map_err(lerr)?;
        self.committed(table, &ds);
        let version = ds.version().version;
        Box::pin(self.maintain_indexes_at(table, ds)).await?;
        Ok(Some(version))
    }

    /// The `_id`s of the latest version for which `pred` holds, read as a stream.
    pub async fn ids_where(&self, table: &str, pred: impl Fn(&str) -> bool) -> Result<Vec<String>> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(Vec::new());
        };
        let mut stream = self
            .scan_stream(&ds, Some(&["_id".to_string()]), None, 65_536)
            .await?;
        let mut out = Vec::new();
        while let Some(b) = stream.try_next().await? {
            let ids = b.column(0).as_string::<i32>();
            out.extend(
                (0..ids.len())
                    .map(|i| ids.value(i))
                    .filter(|id| pred(id))
                    .map(String::from),
            );
        }
        Ok(out)
    }

    /// Delete rows by `_id`. Returns the new version if any row went.
    pub async fn delete_ids(&self, table: &str, ids: &[String]) -> Result<Option<u64>> {
        let mut version = None;
        for chunk in ids.chunks(DELETE_CHUNK) {
            let list = chunk
                .iter()
                .map(|id| format!("'{}'", id.replace('\'', "''")))
                .collect::<Vec<_>>()
                .join(",");
            if let Some(v) = self.delete(table, &format!("_id IN ({list})")).await? {
                version = Some(v);
            }
        }
        Ok(version)
    }

    /// Delete rows matching a Lance SQL predicate. Returns the new version if any row went.
    pub async fn delete(&self, table: &str, predicate: &str) -> Result<Option<u64>> {
        self.after_compaction(table).await;
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        let Some(mut ds) = self.latest(table).await? else {
            return Ok(None);
        };
        // Lance commits a version even when no row matches: a remote store pays for it.
        if ds
            .count_rows(Some(predicate.to_string()))
            .await
            .map_err(lerr)?
            == 0
        {
            return Ok(None);
        }
        let before = ds.version().version;
        ds.delete(predicate).await.map_err(lerr)?;
        let after = ds.version().version;
        Ok((after != before).then_some(after))
    }

    /// Delete rows by their address in the latest version (`_rowaddr`).
    pub async fn delete_rows(&self, table: &str, rows: &[u64]) -> Result<()> {
        self.after_compaction(table).await;
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        let Some(mut ds) = self.latest(table).await? else {
            return Ok(());
        };
        for chunk in rows.chunks(DELETE_CHUNK) {
            let list: Vec<String> = chunk.iter().map(u64::to_string).collect();
            ds.delete(&format!("{ROW_ADDR} IN ({})", list.join(", ")))
                .await
                .map_err(lerr)?;
        }
        Ok(())
    }

    /// The rows of `ds` whose `_id` is in `ids`, with `columns` (which hold `_id`): found
    /// through the `_id` index and taken by row address in one take (no scan of indexed
    /// fragments).
    pub async fn lookup_ids(
        &self,
        ds: &Dataset,
        ids: &[&str],
        columns: &[String],
    ) -> Result<Option<RecordBatch>> {
        let want: HashSet<&str> = ids.iter().copied().collect();
        let (mut rows, unindexed) = id_candidates(ds, &want).await?;
        rows.extend(unindexed.into_values());
        if rows.is_empty() {
            return Ok(None);
        }
        rows.sort_unstable();
        let cols: Vec<&str> = columns.iter().map(String::as_str).collect();
        let projection = ds.schema().project(&cols).map_err(lerr)?;
        let b = ds.take_rows(&rows, projection).await.map_err(lerr)?;
        let got = b.column_by_name("_id").unwrap().as_string::<i32>();
        let keep: arrow::array::BooleanArray = got
            .iter()
            .map(|id| Some(id.is_some_and(|id| want.contains(id))))
            .collect();
        if keep.true_count() == 0 {
            return Ok(None);
        }
        if keep.true_count() == b.num_rows() {
            return Ok(Some(b));
        }
        Ok(Some(
            arrow::compute::filter_record_batch(&b, &keep).map_err(Error::storage)?,
        ))
    }

    /// Read a version with optional projection and filter, in table order.
    pub async fn scan(
        &self,
        ds: &Dataset,
        columns: Option<&[String]>,
        filter: Option<&str>,
        batch_rows: usize,
    ) -> Result<Vec<RecordBatch>> {
        let read = Read {
            columns,
            filter,
            ..Read::new(batch_rows)
        };
        read.stream(ds, None).await?.try_collect().await
    }

    /// Scan every column in table order, each row with its address in
    /// [`ROWADDR_COLUMN`]: cells computed for these rows are then written without looking
    /// their rows up (see [`Tables::write_cells`]). `fragments`: only those.
    pub async fn scan_addressed(
        &self,
        ds: &Dataset,
        fragments: Option<Vec<lance::table::format::Fragment>>,
        batch_rows: usize,
    ) -> Result<impl futures::Stream<Item = Result<RecordBatch>> + use<>> {
        self.scan_addressed_columns(ds, fragments, None, batch_rows)
            .await
    }

    /// [`Tables::scan_addressed`] of `columns` only (`None`: every column).
    pub async fn scan_addressed_columns(
        &self,
        ds: &Dataset,
        fragments: Option<Vec<lance::table::format::Fragment>>,
        columns: Option<&[String]>,
        batch_rows: usize,
    ) -> Result<impl futures::Stream<Item = Result<RecordBatch>> + use<>> {
        let read = Read {
            columns,
            addressed: true,
            ..Read::new(batch_rows)
        };
        let stream = read.stream(ds, fragments.as_deref()).await?;
        Ok(stream.map(|b| {
            let b = b?;
            let schema = b.schema();
            let fields: Vec<Field> = schema
                .fields()
                .iter()
                .map(|f| match f.name().as_str() {
                    ROW_ADDR => Field::new(ROWADDR_COLUMN, DataType::UInt64, true),
                    _ => f.as_ref().clone(),
                })
                .collect();
            RecordBatch::try_new(
                Arc::new(Schema::new(fields).with_metadata(schema.metadata().clone())),
                b.columns().to_vec(),
            )
            .map_err(Error::storage)
        }))
    }

    /// [`Tables::scan`] as a stream, for readers that must not hold a whole table.
    pub async fn scan_stream(
        &self,
        ds: &Dataset,
        columns: Option<&[String]>,
        filter: Option<&str>,
        batch_rows: usize,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let read = Read {
            columns,
            filter,
            ..Read::new(batch_rows)
        };
        read.stream(ds, None).await
    }
}

/// A read of a version in table order (`crate::tables::order`).
pub(crate) struct Read<'a> {
    pub columns: Option<&'a [String]>,
    pub filter: Option<&'a str>,
    pub addressed: bool,
    pub batch_rows: usize,
}

impl<'a> Read<'a> {
    pub fn new(batch_rows: usize) -> Read<'a> {
        Read {
            columns: None,
            filter: None,
            addressed: false,
            batch_rows,
        }
    }

    /// The rows of `fragments` of `ds` (`None`: all of them). Fragments whose `_pos` ranges
    /// overlap are merged by `_pos`, as is a filtered read of fragments out of the
    /// manifest's order: Lance gives a filtered read in its own order.
    pub async fn stream(
        &self,
        ds: &Dataset,
        fragments: Option<&[lance::table::format::Fragment]>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let chains = match crate::tables::order::layout(ds, fragments).await? {
            crate::tables::order::Layout::AsGiven => {
                return self.scanner(ds, fragments.map(<[_]>::to_vec), false).await;
            }
            crate::tables::order::Layout::Chains(chains) => chains,
        };
        if let [chain] = &chains[..]
            && self.filter.is_none()
        {
            return self.scanner(ds, Some(chain.clone()), false).await;
        }
        let added = self.columns.is_some_and(|c| !c.iter().any(|c| c == "_pos"));
        let mut streams = Vec::with_capacity(chains.len());
        for chain in chains {
            streams.push(self.scanner(ds, Some(chain), added).await?);
        }
        let merged = crate::tables::order::merge(streams, self.batch_rows);
        if !added {
            return Ok(merged);
        }
        Ok(merged
            .map(|b| {
                let b = b?;
                let keep: Vec<usize> = (0..b.num_columns())
                    .filter(|i| b.schema().field(*i).name() != "_pos")
                    .collect();
                b.project(&keep).map_err(Error::storage)
            })
            .boxed())
    }

    async fn scanner(
        &self,
        ds: &Dataset,
        fragments: Option<Vec<lance::table::format::Fragment>>,
        with_pos: bool,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let mut sc = ds.scan();
        if let Some(cols) = self.columns {
            let mut cols: Vec<&str> = cols
                .iter()
                .map(String::as_str)
                .filter(|c| ds.schema().field(c).is_some())
                .collect();
            if with_pos {
                cols.push("_pos");
            }
            sc.project(&cols).map_err(lerr)?;
        }
        if let Some(f) = self.filter {
            sc.filter(f).map_err(lerr)?;
            // Lance's default mixes early and late columns, which loses nested field
            // metadata of added columns and fails the scan.
            sc.materialization_style(MaterializationStyle::AllLate);
        }
        if let Some(f) = fragments {
            sc.with_fragments(f);
        }
        if self.addressed {
            sc.with_row_address();
        }
        sc.batch_size(self.batch_rows);
        let stream = sc.try_into_stream().await.map_err(lerr)?;
        Ok(stream.map_err(lerr).boxed())
    }
}

/// The transaction adding `fragments` to `ds` and deleting the rows with the `_id`s
/// `replaced` (found through the `_id` index), in one commit.
async fn replacing(
    ds: &Dataset,
    fragments: Vec<lance::table::format::Fragment>,
    replaced: &[&str],
) -> Result<lance::dataset::transaction::Transaction> {
    use lance::dataset::transaction::{Operation, TransactionBuilder, UpdateMode};
    let version = ds.version().version;
    if replaced.is_empty() {
        return Ok(TransactionBuilder::new(version, Operation::Append { fragments }).build());
    }
    let list = replaced
        .iter()
        .map(|id| format!("'{}'", id.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(",");
    let delete =
        lance::dataset::DeleteBuilder::new(Arc::new(ds.clone()), format!("_id IN ({list})"))
            .execute_uncommitted()
            .await
            .map_err(lerr)?;
    let Operation::Delete {
        updated_fragments,
        deleted_fragment_ids,
        ..
    } = delete.transaction.operation
    else {
        return Err(Error::Storage(
            "a delete prepared as another operation".into(),
        ));
    };
    let operation = Operation::Update {
        removed_fragment_ids: deleted_fragment_ids,
        updated_fragments,
        new_fragments: fragments,
        fields_modified: vec![],
        compacted_sstables: vec![],
        fields_for_preserving_frag_bitmap: vec![],
        update_mode: Some(UpdateMode::RewriteRows),
        inserted_rows_filter: None,
        updated_fragment_offsets: None,
    };
    Ok(TransactionBuilder::new(version, operation).build())
}

/// The rows of `batch` that `ds` lacks or holds with another `__fg_hash`, and the `_id`s
/// of the held ones. A row whose hash is NULL on either side stays as it is.
fn changed_rows(
    batch: RecordBatch,
    held: Option<&RecordBatch>,
) -> Result<(RecordBatch, Vec<String>)> {
    let Some(held) = held else {
        return Ok((batch, Vec::new()));
    };
    let hash_of = |b: &RecordBatch| -> Result<Vec<Option<Vec<u8>>>> {
        let c = b
            .column_by_name(crate::tables::HASH_COLUMN)
            .ok_or_else(|| {
                Error::Storage(format!(
                    "rows to sync have no {}",
                    crate::tables::HASH_COLUMN
                ))
            })?;
        let c = arrow::compute::cast(c, &DataType::Binary).map_err(Error::storage)?;
        Ok(c.as_binary::<i32>()
            .iter()
            .map(|h| h.map(<[u8]>::to_vec))
            .collect())
    };
    let held_ids = held.column_by_name("_id").unwrap().as_string::<i32>();
    let held: HashMap<&str, Option<Vec<u8>>> =
        held_ids.iter().flatten().zip(hash_of(held)?).collect();
    let ids = batch.column_by_name("_id").unwrap().as_string::<i32>();
    let hashes = hash_of(&batch)?;
    let mut replaced = Vec::new();
    let keep: arrow::array::BooleanArray = (0..batch.num_rows())
        .map(|i| {
            let Some(old) = held.get(ids.value(i)) else {
                return Some(true);
            };
            let differs = matches!((old, &hashes[i]), (Some(a), Some(b)) if a != b);
            if differs {
                replaced.push(ids.value(i).to_string());
            }
            Some(differs)
        })
        .collect();
    let rows = arrow::compute::filter_record_batch(&batch, &keep).map_err(Error::storage)?;
    Ok((rows, replaced))
}

/// Sorted rows split where the first element of `_pos` (a source's rank) changes.
fn per_rank(rows: &RecordBatch) -> Vec<RecordBatch> {
    let l = rows.column_by_name("_pos").unwrap().as_list::<i32>();
    let values = l.values().as_primitive::<arrow::datatypes::Int64Type>();
    let rank = |i: usize| values.values()[l.value_offsets()[i] as usize];
    let mut out = Vec::new();
    let mut start = 0;
    for i in 1..=rows.num_rows() {
        if i == rows.num_rows() || rank(i) != rank(start) {
            out.push(rows.slice(start, i - start));
            start = i;
        }
    }
    out
}

/// `tasks` cut where their fragments stop following each other in table order (`spans`)
/// and leave out the fragments of `merged`: a rewritten fragment takes the place of a run of
/// fragments next to each other in id and table order that do not overlap, so it holds
/// its rows in table order and sorts where they were. A run of one fragment is kept only to
/// drop its deleted rows.
fn in_order_runs(
    tasks: Vec<lance::dataset::optimize::TaskData>,
    spans: &[(lance::table::format::Fragment, crate::tables::order::Span)],
    merged: &HashSet<u64>,
) -> Vec<lance::dataset::optimize::TaskData> {
    use lance::dataset::optimize::TaskData;
    let mut sorted: Vec<_> = spans.iter().collect();
    sorted.sort_by(|a, b| a.1.first.cmp(&b.1.first).then(a.0.id.cmp(&b.0.id)));
    let order: HashMap<u64, (usize, &crate::tables::order::Span)> = sorted
        .iter()
        .enumerate()
        .map(|(i, (f, s))| (f.id, (i, s)))
        .collect();
    let mut out = Vec::new();
    for t in tasks {
        let mut run: Vec<lance::table::format::Fragment> = Vec::new();
        for f in t.fragments {
            let follows = !merged.contains(&f.id)
                && run.last().is_some_and(|p| {
                    matches!((order.get(&p.id), order.get(&f.id)),
                        (Some((i, a)), Some((j, b))) if p.id < f.id && *j == i + 1 && a.last < b.first)
                });
            if !follows && !run.is_empty() {
                out.push(TaskData {
                    fragments: std::mem::take(&mut run),
                });
            }
            if !merged.contains(&f.id) {
                run.push(f);
            }
        }
        out.push(TaskData { fragments: run });
    }
    out.retain(|t| match &t.fragments[..] {
        [] => false,
        [f] => f.deletion_file.is_some(),
        _ => true,
    });
    out
}

/// A Lance transaction whose files are written and which nothing references yet. In a commit
/// log it travels as the transaction's protobuf: file references and metadata, no rows.
#[derive(Clone, Debug)]
pub struct Prepared {
    tx: lance::dataset::transaction::Transaction,
    rows: u64,
    /// Cells: the columns written (the table's other columns keep their identity).
    /// `None`: rows.
    cells: Option<Vec<String>>,
}

impl Prepared {
    pub fn rows(&self) -> u64 {
        self.rows
    }

    pub fn cells(&self) -> Option<&[String]> {
        self.cells.as_deref()
    }

    /// Properties for the commit's transaction ([`Tables::properties_back`] reads them).
    pub fn set_properties(&mut self, properties: HashMap<String, String>) {
        self.tx.transaction_properties = Some(Arc::new(properties));
    }

    /// The row count and cell columns as a JSON line, then the transaction's protobuf.
    pub fn encode(&self) -> Vec<u8> {
        use prost::Message;
        let mut out = serde_json::to_vec(&(self.rows, &self.cells)).expect("plain values");
        out.push(b'\n');
        lance::table::format::pb::Transaction::from(&self.tx)
            .encode(&mut out)
            .expect("a Vec grows");
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Prepared> {
        use prost::Message;
        let at = bytes
            .iter()
            .position(|b| *b == b'\n')
            .ok_or_else(|| Error::Storage("a prepared write without its header".into()))?;
        let (rows, cells) = serde_json::from_slice(&bytes[..at]).map_err(Error::storage)?;
        let pb = lance::table::format::pb::Transaction::decode(&bytes[at + 1..])
            .map_err(Error::storage)?;
        Ok(Prepared {
            tx: pb.try_into().map_err(lerr)?,
            rows,
            cells,
        })
    }
}

/// Write `cells` (`_id` plus columns) into the fragments holding their rows: each fragment
/// touched gets one new data file for these columns (design §8), written whole in row order
/// from the new cells, the values it held for the rows without one, and NULL for deleted
/// rows, and swapped in by one `DataReplacement`. Rows never move, a table read with its
/// computed columns stays a sequential scan, and nothing is joined. Rows come from the
/// addresses they were read at (`addrs`), else through the `_id` index. Cells of rows the
/// table lacks are dropped. `params` carry the store's credentials for the new files.
/// Columns the table does not have yet are added by the same commit (a Lance `Merge`
/// carrying the new schema). Returns the transaction, uncommitted (`None`: no row exists),
/// and the indices of the cells whose row `ds` does not hold.
async fn prepare_columns(
    ds: &Dataset,
    cells: RecordBatch,
    addrs: Option<UInt64Array>,
    params: WriteParams,
) -> Result<(Option<lance::dataset::transaction::Transaction>, Vec<u32>)> {
    use lance::dataset::fragment::write::FragmentCreateBuilder;
    use lance::dataset::transaction::{DataReplacementGroup, Operation};

    let ids = cells.column_by_name("_id").unwrap().as_string::<i32>();
    let all: Vec<&str> = (0..ids.len()).map(|i| ids.value(i)).collect();
    let mut at = live_addresses(ds, addrs.as_ref(), all.len()).await?;
    let unknown: Vec<&str> = (0..all.len())
        .filter(|i| at[*i].is_none())
        .map(|i| all[i])
        .collect();
    if !unknown.is_empty() {
        let found = id_addresses(ds, &unknown).await?;
        for (i, id) in all.iter().enumerate() {
            if at[i].is_none() {
                at[i] = found.get(*id).copied();
            }
        }
    }
    // Rows per fragment, each with its address.
    let mut by_fragment: std::collections::BTreeMap<u64, Vec<(u32, u64)>> = Default::default();
    let mut missing = Vec::new();
    for (i, a) in at.iter().enumerate() {
        match a {
            Some(a) => by_fragment.entry(a >> 32).or_default().push((i as u32, *a)),
            None => missing.push(i as u32),
        }
    }
    if by_fragment.is_empty() {
        return Ok((None, missing));
    }
    let cells_schema = cells.schema();
    let names: Vec<&str> = cells_schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|n| *n != "_id")
        .collect();
    let new: Vec<Field> = cells_schema
        .fields()
        .iter()
        .filter(|f| f.name() != "_id" && ds.schema().field(f.name()).is_none())
        .map(|f| f.as_ref().clone().with_nullable(true))
        .collect();
    let table_schema = if new.is_empty() {
        ds.schema().clone()
    } else {
        let mut merged = ds.schema().merge(&Schema::new(new.clone())).map_err(lerr)?;
        merged.set_field_id(ds.manifest().max_field_id().into());
        merged
    };
    let target = table_schema.project(&names).map_err(lerr)?;
    let schema = Arc::new(Schema::from(&target));
    let values: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .map(|f| cells.column_by_name(f.name()).unwrap().clone())
        .collect();
    let field_ids: HashSet<i32> = target.field_ids().into_iter().collect();
    let params = WriteParams {
        data_storage_version: Some(
            ds.manifest()
                .data_storage_format
                .lance_file_format()
                .to_selector(),
        ),
        session: Some(ds.session()),
        ..params
    };
    let mut replacements = Vec::new();
    for (fid, rows) in by_fragment {
        let fragment = ds
            .get_fragment(fid as usize)
            .ok_or_else(|| Error::Storage(format!("fragment {fid} is gone")))?;
        let n = fragment.physical_rows().await.map_err(lerr)?;
        let mut slot: Vec<Option<u32>> = vec![None; n];
        for (row, addr) in rows {
            slot[(addr & 0xffff_ffff) as usize] = Some(row);
        }
        let stored = fragment
            .metadata()
            .files
            .iter()
            .any(|f| f.fields.iter().any(|id| field_ids.contains(id)));
        let slot = Arc::new(slot);
        let source: SendableRecordBatchStream = if stored && slot.iter().any(Option::is_none) {
            merged_with_old(
                ds,
                fragment.metadata(),
                &names,
                schema.clone(),
                values.clone(),
                slot,
            )
            .await?
        } else {
            let columns = values
                .iter()
                .map(|v| fragment_column(v, None, &slot, 0..slot.len()))
                .collect::<Result<Vec<_>>>()?;
            let batch = RecordBatch::try_new(schema.clone(), columns).map_err(Error::storage)?;
            Box::pin(RecordBatchStreamAdapter::new(
                schema.clone(),
                futures::stream::iter([Ok(batch)]),
            ))
        };
        let written = FragmentCreateBuilder::new(ds.uri())
            .schema(&target)
            .write_params(&params)
            .write(source, Some(fid))
            .await
            .map_err(lerr)?;
        replacements.push(DataReplacementGroup(fid, written.files[0].clone()));
    }
    let operation = if new.is_empty() {
        Operation::DataReplacement { replacements }
    } else {
        let mut fragments = ds.manifest().fragments.as_ref().clone();
        for DataReplacementGroup(fid, file) in replacements {
            if let Some(f) = fragments.iter_mut().find(|f| f.id == fid) {
                f.files.push(file);
            }
        }
        Operation::Merge {
            fragments,
            schema: table_schema,
            preserves_nullability: true,
        }
    };
    let tx = lance::dataset::transaction::TransactionBuilder::new(ds.version().version, operation)
        .build();
    Ok((Some(tx), missing))
}

/// A fragment's new column file as a stream, in row order: the fragment's stored values of
/// `names` are read batch by batch, each row taking its new cell from `values` (per `slot`)
/// or else its stored value; deleted rows are NULL. Memory stays one read batch.
async fn merged_with_old(
    ds: &Dataset,
    fragment: &lance::table::format::Fragment,
    names: &[&str],
    schema: SchemaRef,
    values: Vec<ArrayRef>,
    slot: Arc<Vec<Option<u32>>>,
) -> Result<SendableRecordBatchStream> {
    let mut sc = ds.scan();
    sc.with_fragments(vec![fragment.clone()])
        .project(names)
        .map_err(lerr)?
        .with_row_address();
    let stored = sc.try_into_stream().await.map_err(lerr)?;
    let next = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let chunk = {
        let (schema, values, slot, next) =
            (schema.clone(), values.clone(), slot.clone(), next.clone());
        move |old: Option<RecordBatch>| -> Result<RecordBatch> {
            let from = next.load(std::sync::atomic::Ordering::Relaxed);
            let (to, at) = match &old {
                Some(b) => {
                    let addrs = b
                        .column_by_name(ROW_ADDR)
                        .ok_or_else(|| Error::Storage("a scan without row addresses".into()))?
                        .as_primitive::<arrow::datatypes::UInt64Type>();
                    let mut at = vec![None; slot.len()];
                    for (i, a) in addrs.values().iter().enumerate() {
                        at[(a & 0xffff_ffff) as usize] = Some(i);
                    }
                    let last = addrs
                        .values()
                        .last()
                        .map_or(from, |a| (a & 0xffff_ffff) as usize + 1);
                    (last, at)
                }
                None => (slot.len(), vec![None; slot.len()]),
            };
            next.store(to, std::sync::atomic::Ordering::Relaxed);
            let columns = schema
                .fields()
                .iter()
                .zip(&values)
                .map(|(f, v)| {
                    let o = old
                        .as_ref()
                        .map(|b| (b.column_by_name(f.name()).unwrap(), &at));
                    fragment_column(v, o, &slot, from..to)
                })
                .collect::<Result<Vec<_>>>()?;
            RecordBatch::try_new(schema.clone(), columns).map_err(Error::storage)
        }
    };
    let tail = chunk.clone();
    let stream = stored
        .map(move |b| {
            b.map_err(lerr)
                .and_then(|b| chunk(Some(b)))
                .map_err(|e| DataFusionError::External(Box::new(e)))
        })
        .chain(futures::stream::once(async move {
            tail(None).map_err(|e| DataFusionError::External(Box::new(e)))
        }))
        .filter(|b| futures::future::ready(!matches!(b, Ok(b) if b.num_rows() == 0)));
    Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
}

/// Rows `rows` of a fragment's column: the new cell where `slot` names one, else the stored
/// value of that row (`old`: the values and each row's index in them), else NULL. A whole
/// fragment of new cells in order is `new` itself (no copy).
fn fragment_column(
    new: &ArrayRef,
    old: Option<(&ArrayRef, &Vec<Option<usize>>)>,
    slot: &[Option<u32>],
    rows: std::ops::Range<usize>,
) -> Result<ArrayRef> {
    if rows.len() == new.len()
        && slot[rows.clone()]
            .iter()
            .enumerate()
            .all(|(i, r)| *r == Some(i as u32))
    {
        return Ok(new.clone());
    }
    let null = arrow::array::new_null_array(new.data_type(), 1);
    let mut sources: Vec<&dyn Array> = vec![new.as_ref(), null.as_ref()];
    if let Some((o, _)) = old {
        sources.push(o.as_ref());
    }
    let picks: Vec<(usize, usize)> = rows
        .map(|i| match (slot[i], old.and_then(|(_, at)| at[i])) {
            (Some(r), _) => (0, r as usize),
            (None, Some(j)) => (2, j),
            (None, None) => (1, 0),
        })
        .collect();
    arrow::compute::interleave(&sources, &picks).map_err(Error::storage)
}

/// The GC marker of the local store at `dir` (empty before the first GC).
fn gc_marker(dir: &std::path::Path) -> String {
    std::fs::read_to_string(dir.join(GC_MARKER)).unwrap_or_default()
}

/// `ds` moved to the version with no next one; `None` after `STEPS` versions or an error.
async fn step_to_latest(mut ds: Dataset) -> Option<Dataset> {
    for _ in 0..STEPS {
        if !ds.has_successor_version().await.ok()? {
            return Some(ds);
        }
        ds = ds.checkout_version(ds.version().version + 1).await.ok()?;
    }
    None
}

fn write_params() -> WriteParams {
    WriteParams {
        data_storage_version: Some(
            crate::LANCE_FORMAT
                .parse()
                .expect("LANCE_FORMAT is a Lance file version"),
        ),
        max_rows_per_file: FRAGMENT_ROWS,
        max_rows_per_group: FRAGMENT_ROWS.min(WriteParams::default().max_rows_per_group),
        ..Default::default()
    }
}

fn take_rows(b: &RecordBatch, rows: &[u32]) -> Result<RecordBatch> {
    arrow::compute::take_record_batch(b, &UInt32Array::from(rows.to_vec())).map_err(Error::storage)
}

/// `_pos` of a row as a list of positions.
fn pos_of(b: &RecordBatch, i: usize) -> Option<Vec<u64>> {
    let p = b.column_by_name("_pos")?.as_list::<i32>();
    Some(crate::tables::columns::pos_values(p.value(i).as_ref()))
}

fn job_of(b: &RecordBatch, i: usize) -> Option<String> {
    let j = b.column_by_name("_job")?.as_string::<i32>();
    (!j.is_null(i)).then(|| j.value(i).to_string())
}

fn parent_of(b: &RecordBatch, i: usize) -> Option<String> {
    let p = b.column_by_name("_parent")?.as_string::<i32>();
    (!p.is_null(i)).then(|| p.value(i).to_string())
}

/// `_pos`, `_job` and `_parent` of a row: what tells a second row with its `_id` from
/// the same row written again.
type Origin = (Option<Vec<u64>>, Option<String>, Option<String>);

fn origin_of(b: &RecordBatch, i: usize) -> Origin {
    (pos_of(b, i), job_of(b, i), parent_of(b, i))
}

/// Two rows with one `_id` are two rows (design §3.3: a duplicate `_id` is an error) when
/// one job wrote them at different `_pos`, or two 1→N parents yielded them. The same
/// `_pos` of one job is a retry, and the same parent of another job a rerun: the later row
/// replaces the earlier one.
fn duplicate(table: &str, id: &str, a: &Origin, b: &Origin) -> Result<()> {
    let (pos_a, job_a, parent_a) = a;
    let (pos_b, job_b, parent_b) = b;
    let same_job = job_a.is_some() && job_a == job_b;
    let other_parent = parent_a.is_some() && parent_b.is_some() && parent_a != parent_b;
    if (same_job && pos_a != pos_b) || other_parent {
        return Err(Error::Definition(format!(
            "duplicate _id {id:?} in {table}"
        )));
    }
    Ok(())
}

/// The columns of `ds` that none of `schemas` has.
fn absent_columns(ds: &Dataset, schemas: impl IntoIterator<Item = SchemaRef>) -> Vec<String> {
    let schemas: Vec<SchemaRef> = schemas.into_iter().collect();
    ds.schema()
        .fields
        .iter()
        .map(|f| f.name.clone())
        .filter(|n| schemas.iter().all(|s| s.field_with_name(n).is_err()))
        .collect()
}

/// A row written again unchanged by its job at its `_pos` (a retry) keeps the cells the
/// table's row holds in the `absent` columns: cells computed into it since its first write.
/// Other rows replacing a row (new values, an edit, a rerun) leave those columns null.
async fn carry_cells(
    ds: &Dataset,
    batch: RecordBatch,
    existing: &HashMap<String, Origin>,
    absent: &[String],
) -> Result<RecordBatch> {
    if absent.is_empty() || existing.is_empty() {
        return Ok(batch);
    }
    let ids = batch.column_by_name("_id").unwrap().as_string::<i32>();
    let retried: Vec<usize> = (0..batch.num_rows())
        .filter(|&i| {
            let origin = origin_of(&batch, i);
            origin.1.is_some() && existing.get(ids.value(i)) == Some(&origin)
        })
        .collect();
    if retried.is_empty() {
        return Ok(batch);
    }
    let written: Vec<&str> = batch
        .schema_ref()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|n| !absent.iter().any(|a| a == n))
        .collect();
    if written.iter().any(|n| ds.schema().field(n).is_none()) {
        return Ok(batch);
    }
    let want: Vec<&str> = retried.iter().map(|&i| ids.value(i)).collect();
    let addrs: Vec<u64> = id_addresses(ds, &want).await?.into_values().collect();
    let mut columns: Vec<&str> = absent.iter().map(String::as_str).collect();
    columns.extend(&written);
    let old = ds
        .take_rows(
            &addrs,
            ProjectionRequest::from_columns(columns, ds.schema()),
        )
        .await
        .map_err(lerr)?;
    let old_ids = old.column_by_name("_id").unwrap().as_string::<i32>();
    let at: HashMap<&str, u32> = (0..old.num_rows())
        .map(|r| (old_ids.value(r), r as u32))
        .collect();
    let same = |i: usize, r: u32| {
        written.iter().all(|n| {
            let (a, b) = (batch.column_by_name(n), old.column_by_name(n));
            a.zip(b)
                .is_some_and(|(a, b)| a.slice(i, 1).to_data() == b.slice(r as usize, 1).to_data())
        })
    };
    let mut from = vec![None; batch.num_rows()];
    for i in retried {
        from[i] = at.get(ids.value(i)).copied().filter(|&r| same(i, r));
    }
    let from = UInt32Array::from(from);
    let mut fields: Vec<FieldRef> = batch.schema().fields().iter().cloned().collect();
    let mut cols = batch.columns().to_vec();
    for name in absent {
        let (Ok(f), Some(c)) = (
            old.schema().field_with_name(name).cloned(),
            old.column_by_name(name),
        ) else {
            continue;
        };
        let carried = arrow::compute::take(c, &from, None).map_err(Error::storage)?;
        match fields.iter().position(|x| x.name() == name) {
            Some(k) => cols[k] = carried,
            None => {
                fields.push(Arc::new(f));
                cols.push(carried);
            }
        }
    }
    RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(
            fields,
            batch.schema().metadata().clone(),
        )),
        cols,
    )
    .map_err(Error::storage)
}

/// One row per `_id` in a write, the later one of a retry or rerun (see [`duplicate`]).
fn dedupe_rows(table: &str, b: &RecordBatch) -> Result<RecordBatch> {
    let ids = b.column_by_name("_id").unwrap().as_string::<i32>();
    let mut last: HashMap<&str, u32> = HashMap::with_capacity(ids.len());
    for i in 0..ids.len() {
        if let Some(prev) = last.insert(ids.value(i), i as u32) {
            duplicate(
                table,
                ids.value(i),
                &origin_of(b, prev as usize),
                &origin_of(b, i),
            )?;
        }
    }
    if last.len() == ids.len() {
        return Ok(b.clone());
    }
    let mut keep: Vec<u32> = last.into_values().collect();
    keep.sort_unstable();
    take_rows(b, &keep)
}

/// Take the row addresses of a cells batch out of it.
fn split_addresses(b: RecordBatch) -> Result<(RecordBatch, Option<UInt64Array>)> {
    let Ok(i) = b.schema().index_of(ROWADDR_COLUMN) else {
        return Ok((b, None));
    };
    let addrs = b
        .column(i)
        .as_primitive::<arrow::datatypes::UInt64Type>()
        .clone();
    let keep: Vec<usize> = (0..b.num_columns()).filter(|c| *c != i).collect();
    Ok((b.project(&keep).map_err(Error::storage)?, Some(addrs)))
}

/// The addresses in `addrs` that still hold the row they were read from. Rows never move
/// within a fragment, so an address read at any earlier version is that row's while its
/// fragment exists and the row is not deleted (a replaced row is a deletion plus a new row).
async fn live_addresses(
    ds: &Dataset,
    addrs: Option<&UInt64Array>,
    n: usize,
) -> Result<Vec<Option<u64>>> {
    let mut out: Vec<Option<u64>> = vec![None; n];
    let Some(addrs) = addrs else {
        return Ok(out);
    };
    let mut fragments = HashMap::new();
    for (i, slot) in out.iter_mut().enumerate() {
        if addrs.is_null(i) {
            continue;
        }
        let a = addrs.value(i);
        let fid = a >> 32;
        let state = match fragments.entry(fid) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let state = match ds.get_fragment(fid as usize) {
                    Some(f) => Some(f.get_deletion_vector().await.map_err(lerr)?),
                    None => None,
                };
                e.insert(state)
            }
        };
        *slot = match state {
            Some(Some(dv)) if dv.contains(a as u32) => None,
            Some(_) => Some(a),
            None => None,
        };
    }
    Ok(out)
}

/// Rows of `ds` whose `_id` is in `batch`, by `_id`.
async fn existing_rows(ds: &Dataset, batch: &RecordBatch) -> Result<HashMap<String, Origin>> {
    let ids = batch.column_by_name("_id").unwrap().as_string::<i32>();
    let all: Vec<&str> = (0..ids.len()).map(|i| ids.value(i)).collect();
    let at = id_addresses(ds, &all).await?;
    let mut out = HashMap::with_capacity(at.len());
    if at.is_empty() {
        return Ok(out);
    }
    let addrs: Vec<u64> = at.values().copied().collect();
    let cols: Vec<&str> = ["_id", "_pos", "_job", "_parent"]
        .into_iter()
        .filter(|c| ds.schema().field(c).is_some())
        .collect();
    let b = ds
        .take_rows(&addrs, ProjectionRequest::from_columns(cols, ds.schema()))
        .await
        .map_err(lerr)?;
    let fid = b.column_by_name("_id").unwrap().as_string::<i32>();
    for i in 0..b.num_rows() {
        out.insert(fid.value(i).to_string(), origin_of(&b, i));
    }
    Ok(out)
}

/// Row addresses of the rows of `ds` whose `_id` is in `ids`. Fragments the `_id` index
/// covers are searched through its segments: an `IN` filter of a whole commit's ids costs
/// more in expression planning than the lookup. Fragments appended since the index was
/// last folded, or all of a table too small to be indexed, are scanned.
async fn id_addresses(ds: &Dataset, ids: &[&str]) -> Result<HashMap<String, u64>> {
    let want: HashSet<&str> = ids.iter().copied().collect();
    let (indexed, mut out) = id_candidates(ds, &want).await?;
    if !indexed.is_empty() {
        let b = ds
            .take_rows(
                &indexed,
                ProjectionRequest::from_columns(["_id"], ds.schema()),
            )
            .await
            .map_err(lerr)?;
        let got = b.column_by_name("_id").unwrap().as_string::<i32>();
        for (i, a) in indexed.iter().enumerate() {
            if want.contains(got.value(i)) {
                out.insert(got.value(i).to_string(), *a);
            }
        }
    }
    Ok(out)
}

/// The addresses the `_id` index gives for `want`, which may hold rows of other ids, and
/// the rows of `want` in the fragments it does not cover.
async fn id_candidates(
    ds: &Dataset,
    want: &HashSet<&str>,
) -> Result<(Vec<u64>, HashMap<String, u64>)> {
    let mut out: HashMap<String, u64> = HashMap::new();
    if want.is_empty() {
        return Ok((Vec::new(), out));
    }
    let values = want
        .iter()
        .map(|s| ScalarValue::Utf8(Some(s.to_string())))
        .collect();
    let (indexed, unindexed) = index_search(ds, ID_INDEX, "_id", values).await?;
    if !unindexed.is_empty() {
        let mut sc = ds.scan();
        sc.with_fragments(unindexed);
        sc.project(&["_id"]).map_err(lerr)?;
        sc.with_row_address();
        let mut stream = sc.try_into_stream().await.map_err(lerr)?;
        while let Some(b) = stream.try_next().await.map_err(lerr)? {
            let fid = b.column_by_name("_id").unwrap().as_string::<i32>();
            let addr = b
                .column_by_name(ROW_ADDR)
                .unwrap()
                .as_primitive::<arrow::datatypes::UInt64Type>();
            for i in 0..b.num_rows() {
                if want.contains(fid.value(i)) {
                    out.insert(fid.value(i).to_string(), addr.value(i));
                }
            }
        }
    }
    Ok((indexed, out))
}

/// The row addresses the BTREE `index` over `column` gives for `values`, without the rows
/// deleted since it was built (they may hold other values: callers check), and the
/// fragments it does not cover, which callers scan. One search per index segment: an `IN`
/// filter of thousands of values costs more in expression planning and refining than the
/// search.
pub async fn index_search(
    ds: &Dataset,
    index: &str,
    column: &str,
    values: Vec<ScalarValue>,
) -> Result<(Vec<u64>, Vec<lance::table::format::Fragment>)> {
    use lance::index::scalar::open_scalar_index;
    use lance_index::metrics::NoOpMetricsCollector;
    use lance_index::scalar::{SargableQuery, SearchResult};

    let indices = ds.load_indices().await.map_err(lerr)?;
    let segments: Vec<_> = indices.iter().filter(|i| i.name == index).collect();
    let mut covered = segments
        .iter()
        .find_map(|s| s.fragment_bitmap.clone())
        .unwrap_or_default();
    for b in segments.iter().filter_map(|s| s.fragment_bitmap.as_ref()) {
        covered |= b;
    }
    let fragments = ds.get_fragments();
    let unindexed: Vec<_> = fragments
        .iter()
        .filter(|f| !covered.contains(f.id() as u32))
        .map(|f| f.metadata().clone())
        .collect();
    if segments.is_empty() {
        return Ok((Vec::new(), unindexed));
    }
    let query = SargableQuery::IsIn(values);
    let mut found = Vec::new();
    for meta in &segments {
        let idx = open_scalar_index(ds, column, meta, &NoOpMetricsCollector)
            .await
            .map_err(lerr)?;
        match idx
            .search(&query, &NoOpMetricsCollector)
            .await
            .map_err(lerr)?
        {
            SearchResult::Exact(s) | SearchResult::AtMost(s) | SearchResult::AtLeast(s) => {
                found.extend(s.true_rows().into_addr_iter())
            }
        }
    }
    // The index may still list rows deleted since it was built.
    let mut deleted = HashMap::new();
    for f in &fragments {
        if covered.contains(f.id() as u32) {
            deleted.insert(f.id() as u64, f.get_deletion_vector().await.map_err(lerr)?);
        }
    }
    let indexed = found
        .into_iter()
        .filter(|a| match deleted.get(&(a >> 32)) {
            Some(Some(dv)) => !dv.contains(*a as u32),
            Some(None) => true,
            None => false,
        })
        .collect();
    Ok((indexed, unindexed))
}

/// A written row whose `_id` a committed row holds is a second row with it, or replaces
/// it (see [`duplicate`]).
fn check_duplicates(
    table: &str,
    batch: &RecordBatch,
    existing: &HashMap<String, Origin>,
) -> Result<()> {
    let ids = batch.column_by_name("_id").unwrap().as_string::<i32>();
    for i in 0..batch.num_rows() {
        if let Some(old) = existing.get(ids.value(i)) {
            duplicate(table, ids.value(i), old, &origin_of(batch, i))?;
        }
    }
    Ok(())
}

/// Keep the last row of each `_id` (a retried batch may write the same cell twice in one
/// commit; the later value wins).
fn last_per_id(b: &RecordBatch) -> Result<RecordBatch> {
    let Some(ids) = b.column_by_name("_id") else {
        return Ok(b.clone());
    };
    let ids = ids.as_string::<i32>();
    let mut last: HashMap<&str, u32> = HashMap::with_capacity(ids.len());
    for i in 0..ids.len() {
        last.insert(ids.value(i), i as u32);
    }
    if last.len() == ids.len() {
        return Ok(b.clone());
    }
    let mut keep: Vec<u32> = last.into_values().collect();
    keep.sort_unstable();
    take_rows(b, &keep)
}

/// Whether several writes of cells each add columns `ds` lacks, none of them the same:
/// `join_cells` makes them one commit.
fn only_new_columns(ds: &Dataset, writes: &[CellWrite]) -> bool {
    let mut seen: HashSet<&str> = HashSet::new();
    writes.len() > 1
        && writes.iter().all(|w| {
            w.batch.column_by_name("_id").is_some()
                && w.batch.schema_ref().fields().iter().all(|f| {
                    let name = f.name().as_str();
                    name == "_id"
                        || name == ROWADDR_COLUMN
                        || (ds.schema().field(name).is_none() && seen.insert(name))
                })
        })
}

/// Cells of disjoint new columns (`only_new_columns`) as one batch: a row per `_id`, NULL
/// in a column with no cell for it, as the column added without one reads; its address
/// from the first write that has one.
fn join_cells(writes: &[CellWrite]) -> Result<RecordBatch> {
    let batches: Vec<RecordBatch> = writes
        .iter()
        .map(|w| last_per_id(&w.batch))
        .collect::<Result<_>>()?;
    let id_cols: Vec<_> = batches
        .iter()
        .map(|b| b.column_by_name("_id").unwrap().as_string::<i32>())
        .collect();
    let mut ids: Vec<&str> = Vec::new();
    let mut row: HashMap<&str, usize> = HashMap::new();
    for c in &id_cols {
        for id in c.iter().flatten() {
            row.entry(id).or_insert_with(|| {
                ids.push(id);
                ids.len() - 1
            });
        }
    }
    let mut fields = vec![Field::new("_id", DataType::Utf8, false)];
    let mut columns: Vec<ArrayRef> = vec![Arc::new(arrow::array::StringArray::from(ids.clone()))];
    let mut addrs: Option<Vec<Option<u64>>> = None;
    for (b, c) in batches.iter().zip(&id_cols) {
        let mut at: Vec<Option<u32>> = vec![None; ids.len()];
        for (i, id) in c.iter().enumerate() {
            if let Some(id) = id {
                at[row[id]] = Some(i as u32);
            }
        }
        let take = UInt32Array::from(at);
        for (f, a) in b.schema_ref().fields().iter().zip(b.columns()) {
            if f.name() == "_id" {
                continue;
            }
            let taken = arrow::compute::take(a, &take, None).map_err(Error::storage)?;
            if f.name() == ROWADDR_COLUMN {
                let taken = taken.as_primitive::<arrow::datatypes::UInt64Type>();
                let addrs = addrs.get_or_insert_with(|| vec![None; ids.len()]);
                for (slot, a) in addrs.iter_mut().zip(taken.iter()) {
                    *slot = slot.or(a);
                }
                continue;
            }
            fields.push(f.as_ref().clone().with_nullable(true));
            columns.push(taken);
        }
    }
    if let Some(addrs) = addrs {
        fields.push(Field::new(ROWADDR_COLUMN, DataType::UInt64, true));
        columns.push(Arc::new(UInt64Array::from(addrs)));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(Error::storage)
}

/// Lance cannot store the type Null. A column None in every row so far is stored as a
/// NULL Utf8 column, so readers find it; struct fields of type Null are left out (a reader
/// sees them as NULL); lists of Null (only empty or null lists so far) become lists of
/// Utf8, so an empty list stays empty. A later commit with values of another type turns
/// those NULL-only parts into its type (`schema::adopt`).
fn drop_null_columns(b: &RecordBatch) -> RecordBatch {
    let schema = b.schema();
    let mut fields = Vec::new();
    let mut cols = Vec::new();
    for (f, a) in schema.fields().iter().zip(b.columns()) {
        if f.data_type() == &DataType::Null {
            let marked = [(NO_VALUES.to_string(), "1".to_string())].into();
            fields.push(Field::new(f.name(), DataType::Utf8, true).with_metadata(marked));
            cols.push(null_column(&DataType::Utf8, a.len()));
        } else if let Some((nf, na)) = without_nulls(f, a) {
            fields.push(nf);
            cols.push(na);
        }
    }
    if fields.len() == b.num_columns()
        && fields
            .iter()
            .zip(schema.fields())
            .all(|(a, b)| a == b.as_ref())
    {
        return b.clone();
    }
    let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    RecordBatch::try_new_with_options(
        schema,
        cols,
        &arrow::array::RecordBatchOptions::new().with_row_count(Some(b.num_rows())),
    )
    .expect("same columns without their Null parts")
}

fn without_nulls(f: &Field, a: &ArrayRef) -> Option<(Field, ArrayRef)> {
    match f.data_type() {
        DataType::Null => None,
        DataType::Struct(_) => {
            let s = a.as_any().downcast_ref::<arrow::array::StructArray>()?;
            let (fs, cs, nulls) = s.clone().into_parts();
            let kept: Vec<(Field, ArrayRef)> = fs
                .iter()
                .zip(cs.iter())
                .filter_map(|(cf, ca)| without_nulls(cf, ca))
                .collect();
            if kept.is_empty() {
                return None;
            }
            let (nfs, ncs): (Vec<Field>, Vec<ArrayRef>) = kept.into_iter().unzip();
            let arr = arrow::array::StructArray::try_new(nfs.clone().into(), ncs, nulls).ok()?;
            Some((
                f.clone().with_data_type(DataType::Struct(nfs.into())),
                Arc::new(arr) as ArrayRef,
            ))
        }
        DataType::List(inner) => {
            let l = a.as_any().downcast_ref::<arrow::array::ListArray>()?;
            let target = match inner.data_type() {
                DataType::Null => Some(inner.as_ref().clone().with_data_type(DataType::Utf8)),
                DataType::Struct(_) | DataType::List(_) => {
                    without_nulls(inner, l.values()).map(|(nf, _)| nf)
                }
                _ => return Some((f.clone(), a.clone())),
            };
            let target = target?;
            if &target == inner.as_ref() {
                return Some((f.clone(), a.clone()));
            }
            let values = match inner.data_type() {
                DataType::Null => arrow::compute::cast(l.values(), &DataType::Utf8).ok()?,
                _ => without_nulls(inner, l.values())?.1,
            };
            let arr = arrow::array::ListArray::try_new(
                Arc::new(target.clone()),
                l.offsets().clone(),
                values,
                l.nulls().cloned(),
            )
            .ok()?;
            Some((
                f.clone().with_data_type(DataType::List(Arc::new(target))),
                Arc::new(arr) as ArrayRef,
            ))
        }
        _ => Some((f.clone(), a.clone())),
    }
}

/// Cells of a recipe the stored column holds no cell of, of a type the stored one does not
/// hold (an op whose output type changed): the column is dropped, and `add_missing_columns`
/// adds it back with their type and metadata, its other cells NULL (they are stale, design
/// §3.3). The type unification rule holds within one recipe only. Should the process stop
/// in between, the next write adds the column back the same way.
async fn retype_for_recipe(ds: &mut Dataset, batch: &RecordBatch) -> Result<()> {
    use arrow::array::FixedSizeBinaryArray;
    let schema = batch.schema();
    for f in schema.fields() {
        let name = f.name();
        if name.starts_with('_') || f.data_type() == &DataType::Null {
            continue;
        }
        let rc = crate::tables::columns::internal_recipe_column(name);
        let (Some(stored), Some(recipes)) =
            (ds.schema().field(name).cloned(), batch.column_by_name(&rc))
        else {
            continue;
        };
        let stored_arrow = Field::from(&stored);
        // Cells that fit the stored type (struct fields None in the whole batch, left out by
        // `drop_null_columns`) are cast to it: not a type change.
        if kind_of(&stored_arrow) == kind_of(f)
            && unify(stored_arrow.data_type(), f.data_type()).as_ref()
                == Some(stored_arrow.data_type())
        {
            continue;
        }
        let Some(recipes) = recipes.as_any().downcast_ref::<FixedSizeBinaryArray>() else {
            continue;
        };
        let incoming: HashSet<&[u8]> = recipes.iter().flatten().collect();
        if incoming.is_empty() || ds.schema().field(&rc).is_none() {
            continue;
        }
        if holds_recipe(ds, &rc, &incoming).await? {
            continue;
        }
        let old_id = stored.id;
        let stale: Vec<String> = ds
            .load_indices()
            .await
            .map_err(lerr)?
            .iter()
            .filter(|i| i.fields.contains(&old_id))
            .map(|i| i.name.clone())
            .collect();
        for i in stale {
            ds.drop_index(&i).await.map_err(lerr)?;
        }
        // Its key and recipe columns share its data files and describe the same stale cells:
        // all three go, and come back as a new column's.
        let key = crate::tables::columns::internal_key_column(name);
        let gone: Vec<&str> = [name.as_str(), key.as_str(), rc.as_str()]
            .into_iter()
            .filter(|c| ds.schema().field(c).is_some())
            .collect();
        ds.drop_columns(&gone).await.map_err(lerr)?;
    }
    Ok(())
}

/// Whether a cell of `ds` has one of `recipes` in recipe column `rc`, read batch by batch
/// up to the first one.
async fn holds_recipe(ds: &Dataset, rc: &str, recipes: &HashSet<&[u8]>) -> Result<bool> {
    let mut held = ds
        .scan()
        .project(&[rc])
        .map_err(lerr)?
        .try_into_stream()
        .await
        .map_err(lerr)?;
    while let Some(b) = held.try_next().await.map_err(lerr)? {
        let Some(r) = b
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
        else {
            return Ok(true);
        };
        if r.iter().flatten().any(|k| recipes.contains(k)) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Make the dataset able to store `batch`: columns it lacks are added (all NULL), and a
/// column whose stored type is narrower than the unified type (design's unification rule,
/// `schema::unify`) is rewritten at that type. Where the types do not unify, NULL-only
/// parts take the other side's type (`schema::adopt`): a batch's, or the stored column's,
/// rewritten at the type of the batch. Anything else is an error.
async fn add_missing_columns(ds: &mut Dataset, batch: &RecordBatch) -> Result<()> {
    let schema = batch.schema();
    let existing = Schema::from(ds.schema());
    for (f, col) in schema.fields().iter().zip(batch.columns()) {
        let Ok(stored) = existing.field_with_name(f.name()) else {
            continue;
        };
        // A column None in every row so far takes the batch's type and metadata (a blob, a
        // dataclass, a pickle).
        if stored.metadata().contains_key(NO_VALUES) && !f.metadata().contains_key(NO_VALUES) {
            if f.data_type() != stored.data_type() {
                Box::pin(widen_column(ds, stored, f.data_type().clone())).await?;
            }
            set_metadata(ds, f.name(), f.metadata().clone()).await?;
            continue;
        }
        let t = match unify(stored.data_type(), f.data_type()) {
            Some(t) => t,
            None if adopt(col, stored.data_type()).is_some() => continue,
            None => widened(stored.data_type(), f.data_type()),
        };
        if &t != stored.data_type() {
            Box::pin(widen_column(ds, stored, t)).await.map_err(|e| {
                Error::Storage(format!(
                    "column {} has type {} but the table stores {} ({e})",
                    f.name(),
                    f.data_type(),
                    stored.data_type()
                ))
            })?;
        }
    }
    let existing = Schema::from(ds.schema());
    let new: Vec<Field> = schema
        .fields()
        .iter()
        .filter(|f| f.data_type() != &DataType::Null && existing.field_with_name(f.name()).is_err())
        .map(|f| f.as_ref().clone().with_nullable(true))
        .collect();
    if new.is_empty() {
        return Ok(());
    }
    let with_meta: Vec<(String, std::collections::HashMap<String, String>)> = new
        .iter()
        .filter(|f| !f.metadata().is_empty())
        .map(|f| (f.name().clone(), f.metadata().clone()))
        .collect();
    ds.add_columns(
        NewColumnTransform::AllNulls(Arc::new(Schema::new(new))),
        None,
        None,
    )
    .await
    .map_err(lerr)?;
    // Adding columns keeps types but not field metadata; the metadata tells readers how to
    // rebuild values (dataclass, blob, pickle), so it is set explicitly.
    for (name, meta) in with_meta {
        set_metadata(ds, &name, meta).await?;
    }
    Ok(())
}

async fn set_metadata(
    ds: &mut Dataset,
    name: &str,
    meta: std::collections::HashMap<String, String>,
) -> Result<()> {
    ds.update_field_metadata()
        .replace(name, meta.into_iter().collect::<Vec<_>>())
        .map_err(lerr)?
        .await
        .map_err(lerr)?;
    Ok(())
}

/// Rewrite one column at a wider type: the values cast into a new column (data files in
/// the same fragments), the old column dropped, the new one renamed to its name.
async fn widen_column(ds: &mut Dataset, stored: &Field, to: DataType) -> Result<()> {
    const TMP: &str = "__fg_widen";
    let name = stored.name().clone();
    // Left by a widening that stopped before its drop.
    if ds.schema().field(TMP).is_some() {
        ds.drop_columns(&[TMP]).await.map_err(lerr)?;
    }
    let out = Arc::new(Schema::new(vec![Field::new(TMP, to.clone(), true)]));
    let mapper = {
        let (name, out, to) = (name.clone(), out.clone(), to.clone());
        move |b: &RecordBatch| -> lance::Result<RecordBatch> {
            let col = b.column_by_name(&name).expect("read column");
            let cast = match unify(col.data_type(), &to) {
                Some(t) if t == to => cast_unified(col, &to)
                    .map_err(|e| lance::Error::invalid_input(e.to_string()))?,
                _ => adopt(col, &to).ok_or_else(|| {
                    lance::Error::invalid_input(format!("{name} holds values of another type"))
                })?,
            };
            RecordBatch::try_new(out.clone(), vec![cast])
                .map_err(|e| lance::Error::invalid_input(e.to_string()))
        }
    };
    ds.add_columns(
        NewColumnTransform::BatchUDF(lance::dataset::BatchUDF {
            mapper: Box::new(mapper),
            output_schema: out,
            result_checkpoint: None,
        }),
        Some(vec![name.clone()]),
        None,
    )
    .await
    .map_err(lerr)?;
    ds.drop_columns(&[name.as_str()]).await.map_err(lerr)?;
    ds.alter_columns(&[lance::dataset::ColumnAlteration::new(TMP.into()).rename(name.clone())])
        .await
        .map_err(lerr)?;
    if !stored.metadata().is_empty() {
        set_metadata(ds, &name, stored.metadata().clone()).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, Int64Array, StringArray};

    use super::*;
    use crate::tables::columns::{SystemColumns, with_system_columns};

    fn rows(ids: &[&str], vals: &[i64], start: u64) -> RecordBatch {
        let user = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from(vals.to_vec())) as arrow::array::ArrayRef,
        )])
        .unwrap();
        with_system_columns(
            SystemColumns {
                ids: ids.iter().map(|s| s.to_string()).collect(),
                positions: (0..ids.len() as u64).map(|i| vec![start + i]).collect(),
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn the_latest_version_follows_commits_of_other_processes() {
        let tmp = fg_testing::TempStore::new();
        let (root, cache) = (tmp.store().to_str().unwrap().to_string(), tmp.cache());
        let (mine, theirs) = (
            Tables::new(Store::open(&root, &cache).await.unwrap()),
            Tables::new(Store::open(&root, &cache).await.unwrap()),
        );
        let row = |x: i64| {
            RecordBatch::try_from_iter([(
                "x",
                Arc::new(arrow::array::Int64Array::from(vec![x])) as ArrayRef,
            )])
            .unwrap()
        };
        mine.append_rows("t", vec![row(0)]).await.unwrap();
        assert_eq!(mine.latest_version("t").await.unwrap(), Some(1));
        for commits in [1, STEPS + 3] {
            let mut last = 0;
            for i in 0..commits {
                last = theirs
                    .append_rows("t", vec![row(i as i64)])
                    .await
                    .unwrap()
                    .unwrap();
            }
            assert_eq!(mine.latest_version("t").await.unwrap(), Some(last));
        }
        // GC removes the versions above a tagged one this process saw last.
        let seen = mine.latest_version("t").await.unwrap().unwrap();
        theirs.tag("t", "kept", seen).await.unwrap();
        for i in 0..3 {
            theirs.append_rows("t", vec![row(i)]).await.unwrap();
        }
        let ds = theirs.latest("t").await.unwrap().unwrap();
        let policy = lance::dataset::cleanup::CleanupPolicyBuilder::default()
            .before_timestamp(ds.version().timestamp)
            .error_if_tagged_old_versions(false)
            .build();
        theirs.removing_versions("t").unwrap();
        let removed = ds.cleanup_with_policy(policy).await.unwrap().old_versions;
        assert!(removed >= 2, "{removed}");
        assert_eq!(
            mine.latest_version("t").await.unwrap(),
            Some(ds.version().version)
        );
    }

    #[tokio::test]
    async fn null_fields_inside_structs_and_lists_are_stored() {
        use arrow::array::{ListArray, NullArray, StructArray};
        use arrow::buffer::{NullBuffer, OffsetBuffer};
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        // A yield table mixing two types: the struct is NULL in one row, and one of its
        // fields is None in every row (type Null).
        let fields = vec![
            Field::new("step", DataType::Int64, true),
            Field::new("state", DataType::Null, true),
        ];
        let model = StructArray::try_new(
            fields.into(),
            vec![
                Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef,
                Arc::new(NullArray::new(2)),
            ],
            Some(NullBuffer::from(vec![true, false])),
        )
        .unwrap();
        let empty = ListArray::try_new(
            Arc::new(Field::new("item", DataType::Null, true)),
            OffsetBuffer::new(vec![0, 0, 0].into()),
            Arc::new(NullArray::new(0)),
            None,
        )
        .unwrap();
        let user = RecordBatch::try_from_iter([
            ("model", Arc::new(model) as ArrayRef),
            ("words", Arc::new(empty) as ArrayRef),
        ])
        .unwrap();
        let b = with_system_columns(
            SystemColumns {
                ids: vec!["a".into(), "b".into()],
                positions: vec![vec![0], vec![1]],
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap();
        t.upsert_rows("y", vec![b]).await.unwrap().unwrap();
        let ds = t.latest("y").await.unwrap().unwrap();
        let schema = Schema::from(ds.schema());
        assert_eq!(
            schema.field_with_name("model").unwrap().data_type(),
            &DataType::Struct(vec![Field::new("step", DataType::Int64, true)].into())
        );
        let words = t
            .scan(&ds, Some(&["words".to_string()]), None, 64)
            .await
            .unwrap();
        let l = words[0]
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!((l.len(), l.value_length(0), l.null_count()), (2, 0, 0));
    }

    #[tokio::test]
    async fn a_struct_gains_fields_between_commits() {
        use arrow::array::StructArray;
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let batch = |id: &str, key: &str| {
            let extra = StructArray::try_new(
                vec![Field::new(key, DataType::Utf8, true)].into(),
                vec![Arc::new(StringArray::from(vec![key])) as ArrayRef],
                None,
            )
            .unwrap();
            let user =
                RecordBatch::try_from_iter([("extra", Arc::new(extra) as ArrayRef)]).unwrap();
            with_system_columns(
                SystemColumns {
                    ids: vec![id.into()],
                    positions: vec![vec![0]],
                    job: Some("job-1".into()),
                    parents: None,
                    call: None,
                },
                &user,
            )
            .unwrap()
        };
        t.upsert_rows("s", vec![batch("a", "x")]).await.unwrap();
        t.upsert_rows("s", vec![batch("b", "y")]).await.unwrap();
        let ds = t.latest("s").await.unwrap().unwrap();
        let DataType::Struct(fs) = Schema::from(ds.schema())
            .field_with_name("extra")
            .unwrap()
            .data_type()
            .clone()
        else {
            panic!("extra is a struct")
        };
        let names: Vec<&str> = fs.iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["x", "y"]);
        assert_eq!(ds.count_rows(None).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn opens_of_a_store_share_one_object_store() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        shares_one_object_store(store).await;
        // A bucket's store has the disk cache's wrapper: it must not make each open new.
        let store = Store::open("memory:///bucket/root", &tmp.cache())
            .await
            .unwrap();
        shares_one_object_store(store).await;
    }

    async fn shares_one_object_store(store: Store) {
        let t = Tables::new(store);
        t.upsert_rows("t", vec![rows(&["a"], &[1], 0)])
            .await
            .unwrap();
        t.upsert_rows("u", vec![rows(&["a"], &[1], 0)])
            .await
            .unwrap();
        t.latest("t").await.unwrap().unwrap();
        let built = t.store().lance().stores_built();
        for table in ["t", "u", "t", "u", "t"] {
            t.latest(table).await.unwrap().unwrap();
            t.upsert_rows(table, vec![rows(&["b"], &[2], 1)])
                .await
                .unwrap();
        }
        assert_eq!(
            t.store().lance().stores_built(),
            built,
            "no open or write built a store"
        );
        assert!(built <= 2, "{built} stores for one store's datasets");
    }

    #[tokio::test]
    async fn columns_none_so_far_take_the_type_of_later_values() {
        use arrow::array::{ListArray, NullArray};
        use arrow::buffer::OffsetBuffer;
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let batch = |id: &str, seg: ArrayRef, gaps: ArrayRef| {
            let user = RecordBatch::try_from_iter([("seg", seg), ("gaps", gaps)]).unwrap();
            with_system_columns(
                SystemColumns {
                    ids: vec![id.into()],
                    positions: vec![vec![0]],
                    job: Some("job-1".into()),
                    parents: None,
                    call: None,
                },
                &user,
            )
            .unwrap()
        };
        let empty = ListArray::try_new(
            Arc::new(Field::new("item", DataType::Null, true)),
            OffsetBuffer::new(vec![0, 0].into()),
            Arc::new(NullArray::new(0)),
            None,
        )
        .unwrap();
        t.upsert_rows(
            "y",
            vec![batch("a", Arc::new(NullArray::new(1)), Arc::new(empty))],
        )
        .await
        .unwrap();
        let ds = t.latest("y").await.unwrap().unwrap();
        assert!(
            Schema::from(ds.schema()).field_with_name("seg").is_ok(),
            "a None column is kept"
        );
        let gaps =
            ListArray::from_iter_primitive::<arrow::datatypes::Int64Type, _, _>(vec![Some(vec![
                Some(3),
                Some(4),
            ])]);
        t.upsert_rows(
            "y",
            vec![batch(
                "b",
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(gaps),
            )],
        )
        .await
        .unwrap();
        let ds = t.latest("y").await.unwrap().unwrap();
        let schema = Schema::from(ds.schema());
        assert_eq!(
            schema.field_with_name("seg").unwrap().data_type(),
            &DataType::Int64
        );
        assert_eq!(
            schema.field_with_name("gaps").unwrap().data_type(),
            &DataType::List(Arc::new(Field::new("item", DataType::Int64, true)))
        );
        assert_eq!(ds.count_rows(None).await.unwrap(), 2);
        // Values of another type than the stored ones still do not unify.
        let words = Arc::new(StringArray::from(vec!["x"])) as ArrayRef;
        let gaps =
            ListArray::from_iter_primitive::<arrow::datatypes::Int64Type, _, _>(vec![Some(vec![
                Some(1),
            ])]);
        let err = t
            .upsert_rows("y", vec![batch("c", words, Arc::new(gaps))])
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("column seg has type Utf8"),
            "{err}"
        );
    }

    /// A job's outputs are tagged by every finish that records them: taggers racing on one
    /// new tag all succeed, and a later tag moves it.
    #[tokio::test]
    async fn tagging_twice_or_at_once_succeeds() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let v1 = t
            .upsert_rows("t", vec![rows(&["a"], &[1], 0)])
            .await
            .unwrap()
            .unwrap();
        let racing: Vec<_> = (0..8).map(|_| t.tag("t", "job-twice", v1)).collect();
        for r in futures::future::join_all(racing).await {
            r.unwrap();
        }
        t.tag("t", "job-twice", v1).await.unwrap();
        assert_eq!(t.tag_version("t", "job-twice").await.unwrap(), Some(v1));
        let v2 = t
            .upsert_rows("t", vec![rows(&["b"], &[2], 1)])
            .await
            .unwrap()
            .unwrap();
        t.tag("t", "job-twice", v2).await.unwrap();
        assert_eq!(t.tag_version("t", "job-twice").await.unwrap(), Some(v2));
    }

    #[tokio::test]
    async fn upsert_cells_tags_versions() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let v1 = t
            .upsert_rows("t", vec![rows(&["a", "b"], &[1, 2], 0)])
            .await
            .unwrap()
            .unwrap();
        t.tag("t", "job-aaa", v1).await.unwrap();
        let v2 = t
            .upsert_rows("t", vec![rows(&["b", "c"], &[20, 3], 1)])
            .await
            .unwrap()
            .unwrap();
        assert!(v2 > v1);
        let ds = t.latest("t").await.unwrap().unwrap();
        assert_eq!(
            ds.count_rows(None).await.unwrap(),
            3,
            "upsert is idempotent by _id"
        );

        let cells = RecordBatch::try_from_iter([
            (
                "_id",
                Arc::new(StringArray::from(vec!["a", "c"])) as arrow::array::ArrayRef,
            ),
            (
                "y",
                Arc::new(StringArray::from(vec!["A", "C"])) as arrow::array::ArrayRef,
            ),
        ])
        .unwrap();
        t.write_cells("t", vec![CellWrite { batch: cells }])
            .await
            .unwrap();
        let ds = t.latest("t").await.unwrap().unwrap();
        let out = t
            .scan(
                &ds,
                Some(&["_id".into(), "y".into()]),
                Some("y IS NOT NULL"),
                100,
            )
            .await
            .unwrap();
        let n: usize = out.iter().map(|b| b.num_rows()).sum();
        assert_eq!(n, 2);

        let old = t.at_tag("t", "job-aaa").await.unwrap();
        assert_eq!(old.count_rows(None).await.unwrap(), 2);
        let b = &t
            .scan(&old, Some(&["x".into()]), Some("_id = 'b'"), 10)
            .await
            .unwrap()[0];
        assert_eq!(
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            2
        );
        assert!(t.at("t", 999).await.is_err());
        assert!(t.delete("t", "_id = 'a'").await.unwrap().is_some());
        assert_eq!(
            t.latest("t")
                .await
                .unwrap()
                .unwrap()
                .count_rows(None)
                .await
                .unwrap(),
            2
        );
        let _ = b.column(0).len();
    }

    /// A row its job writes again unchanged at its `_pos` (a retried commit) keeps the cells
    /// computed into it since, through both upsert paths; a row written by another job, or
    /// with new values, does not.
    #[tokio::test]
    async fn a_retried_upsert_keeps_the_rows_computed_cells() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        t.upsert_rows("t", vec![rows(&["a", "b", "c", "d"], &[1, 2, 3, 4], 0)])
            .await
            .unwrap();
        let cells = RecordBatch::try_from_iter([
            (
                "_id",
                Arc::new(StringArray::from(vec!["a", "b", "c", "d"])) as ArrayRef,
            ),
            (
                "y",
                Arc::new(StringArray::from(vec!["A", "B", "C", "D"])) as ArrayRef,
            ),
        ])
        .unwrap();
        t.write_cells("t", vec![CellWrite { batch: cells }])
            .await
            .unwrap();
        t.upsert_rows("t", vec![rows(&["a"], &[1], 0)])
            .await
            .unwrap();
        let again = rows(&["b"], &[2], 1);
        let prepared = t.prepare_upsert("t", &again).await.unwrap().unwrap();
        t.commit_prepared("t", prepared).await.unwrap();
        let mut rerun = rows(&["c"], &[3], 2);
        let k = rerun.schema().index_of("_job").unwrap();
        let mut cols = rerun.columns().to_vec();
        cols[k] = Arc::new(StringArray::from(vec!["job-2"]));
        rerun = RecordBatch::try_new(rerun.schema(), cols).unwrap();
        t.upsert_rows("t", vec![rerun]).await.unwrap();
        t.upsert_rows("t", vec![rows(&["d"], &[40], 3)])
            .await
            .unwrap();
        let ds = t.latest("t").await.unwrap().unwrap();
        let out = t
            .scan(&ds, Some(&["_id".into(), "y".into()]), None, 100)
            .await
            .unwrap();
        let mut got: Vec<(String, Option<String>)> = Vec::new();
        for b in &out {
            let (ids, ys) = (
                b.column(0).as_string::<i32>(),
                b.column(1).as_string::<i32>(),
            );
            for i in 0..b.num_rows() {
                got.push((
                    ids.value(i).into(),
                    ys.is_valid(i).then(|| ys.value(i).into()),
                ));
            }
        }
        got.sort();
        assert_eq!(
            got,
            vec![
                ("a".into(), Some("A".into())),
                ("b".into(), Some("B".into())),
                ("c".into(), None),
                ("d".into(), None),
            ]
        );
    }

    /// An upsert replacing a row commits its delete and its append together: no version
    /// lacks the row.
    #[tokio::test]
    async fn every_version_of_an_upsert_holds_the_rows_it_replaces() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        t.upsert_rows("t", vec![rows(&["a", "b"], &[1, 2], 0)])
            .await
            .unwrap();
        let before = t.latest_version("t").await.unwrap().unwrap();
        let after = t
            .upsert_rows("t", vec![rows(&["a"], &[10], 0), rows(&["c"], &[3], 2)])
            .await
            .unwrap()
            .unwrap();
        for v in before + 1..=after {
            let n = t
                .at("t", v)
                .await
                .unwrap()
                .count_rows(Some("_id = 'a'".into()))
                .await
                .unwrap();
            assert_eq!(n, 1, "version {v}");
        }
    }
}

#[cfg(test)]
mod replace_tests {
    use arrow::array::{Array, ArrayRef, Int64Array, StringArray};

    use super::*;
    use crate::tables::columns::{SystemColumns, with_system_columns};

    fn rows(ids: &[&str], vals: &[i64]) -> RecordBatch {
        let user = RecordBatch::try_from_iter([
            ("x", Arc::new(Int64Array::from(vals.to_vec())) as ArrayRef),
            (
                crate::tables::HASH_COLUMN,
                Arc::new(StringArray::from(
                    vals.iter().map(|v| v.to_string()).collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
        ])
        .unwrap();
        with_system_columns(
            SystemColumns {
                ids: ids.iter().map(|s| s.to_string()).collect(),
                positions: (0..ids.len() as u64).map(|i| vec![i]).collect(),
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    }

    /// Rows of sources: `(rank, index)` pairs, with `_source`.
    fn sourced(rows_of: &[(u64, u64)]) -> RecordBatch {
        let user = RecordBatch::try_from_iter([
            (
                "_source",
                Arc::new(StringArray::from(
                    rows_of
                        .iter()
                        .map(|(r, _)| format!("s{r}"))
                        .collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
            (
                crate::tables::HASH_COLUMN,
                Arc::new(StringArray::from(
                    rows_of
                        .iter()
                        .map(|(r, i)| format!("{r}:{i}"))
                        .collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
        ])
        .unwrap();
        with_system_columns(
            SystemColumns {
                ids: rows_of.iter().map(|(r, i)| format!("s{r}:{i}")).collect(),
                positions: rows_of.iter().map(|(r, i)| vec![*r, *i]).collect(),
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn a_source_that_grows_after_a_later_one_is_read_in_table_order() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        t.sync_rows("s", vec![sourced(&[(2, 0), (1, 0), (2, 1), (1, 1)])])
            .await
            .unwrap();
        t.sync_rows("s", vec![sourced(&[(1, 0), (1, 1), (2, 1)])])
            .await
            .unwrap();
        let v = t
            .sync_rows("s", vec![sourced(&[(2, 2), (1, 2), (1, 3)])])
            .await
            .unwrap();
        assert!(v.is_some());
        let ds = t.latest("s").await.unwrap().unwrap();
        // One fragment per source and commit: the first commit's two, then the second's.
        assert_eq!(ds.fragments().len(), 4);
        let read: Vec<RecordBatch> = t
            .scan_addressed(&ds, None, 100)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let ids: Vec<String> = read
            .iter()
            .flat_map(|b| {
                let c = b.column_by_name("_id").unwrap().as_string::<i32>().clone();
                (0..c.len()).map(move |i| c.value(i).to_string())
            })
            .collect();
        assert_eq!(
            ids,
            ["s1:0", "s1:1", "s1:2", "s1:3", "s2:0", "s2:1", "s2:2"]
        );
    }

    /// Rows `r<i>` at `_pos` `[i]` for each `i` of `at`, with `x` and a hash of `x + v`.
    fn placed(at: &[u64], v: i64) -> RecordBatch {
        let xs: Vec<i64> = at.iter().map(|i| *i as i64).collect();
        let user = RecordBatch::try_from_iter([
            ("x", Arc::new(Int64Array::from(xs.clone())) as ArrayRef),
            (
                crate::tables::HASH_COLUMN,
                Arc::new(StringArray::from(
                    xs.iter().map(|x| (x + v).to_string()).collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
        ])
        .unwrap();
        with_system_columns(
            SystemColumns {
                ids: at.iter().map(|i| format!("r{i}")).collect(),
                positions: at.iter().map(|i| vec![*i]).collect(),
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn replaced_rows_are_read_in_table_order() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let staging = tmp.store().join("staging");
        // Below and above the rows from which `_id` is indexed: Lance's merge joins
        // differently.
        for n in [3000, crate::tables::indexes::ID_INDEX_MIN_ROWS + 10_000] {
            let table = format!("v{n}");
            let replace = async |name: &str, b: RecordBatch| {
                let uri = staging.join(format!("{table}-{name}"));
                let staged = Tables::stage(
                    uri.to_string_lossy().into_owned(),
                    futures::stream::iter([b]),
                )
                .await
                .unwrap()
                .unwrap();
                let p = t.prepare_replace(&table, &staged).await.unwrap();
                t.commit_prepared(&table, p).await.unwrap();
                t.maintain_indexes(&table).await.unwrap();
            };
            // A view stages its rows in `_pos` order (`Stager`).
            let at: Vec<u64> = (0..n).collect();
            replace("1", placed(&at, 0)).await;
            // Every third row changes, and rows are added after them.
            let at: Vec<u64> = (0..n).chain(n + 2000..n + 2100).collect();
            let mut b = placed(&at, 0);
            let changed: Vec<String> = at
                .iter()
                .map(|i| {
                    if i % 3 == 0 {
                        format!("{}", *i as i64 + 7)
                    } else {
                        format!("{i}")
                    }
                })
                .collect();
            let h = b.schema().index_of(crate::tables::HASH_COLUMN).unwrap();
            let mut columns = b.columns().to_vec();
            columns[h] = Arc::new(StringArray::from(changed));
            b = RecordBatch::try_new(b.schema(), columns).unwrap();
            replace("2", b).await;
            let ds = t.latest(&table).await.unwrap().unwrap();
            if n > crate::tables::indexes::ID_INDEX_MIN_ROWS {
                let indexes = ds.load_indices().await.unwrap();
                assert!(
                    indexes
                        .iter()
                        .any(|i| i.name == crate::tables::indexes::ID_INDEX)
                );
            }
            for f in ds.get_fragments() {
                let mut sc = ds.scan();
                sc.with_fragments(vec![f.metadata().clone()]);
                sc.project(&["_pos"]).unwrap();
                let b: Vec<RecordBatch> = sc
                    .try_into_stream()
                    .await
                    .unwrap()
                    .try_collect()
                    .await
                    .unwrap();
                for b in &b {
                    assert!(
                        crate::tables::order::sorted_by_pos(b),
                        "{table}: fragment {} out of order",
                        f.id()
                    );
                }
            }
            let read = t.scan(&ds, Some(&["x".into()]), None, 512).await.unwrap();
            let xs: Vec<i64> = read
                .iter()
                .flat_map(|b| {
                    b.column(0)
                        .as_primitive::<arrow::datatypes::Int64Type>()
                        .values()
                        .to_vec()
                })
                .collect();
            let want: Vec<i64> = (0..n as i64)
                .chain(n as i64 + 2000..n as i64 + 2100)
                .collect();
            assert_eq!(xs, want);
        }
    }

    #[tokio::test]
    async fn replace_and_sync_rows() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let staging = tmp.store().join("staging");
        let replace = async |name: &str, b: RecordBatch| {
            let uri = staging.join(name).to_string_lossy().into_owned();
            let staged = Tables::stage(uri, futures::stream::iter([b]))
                .await
                .unwrap()
                .unwrap();
            let p = t.prepare_replace("v", &staged).await.unwrap();
            t.commit_prepared("v", p).await.unwrap();
        };
        replace("1", rows(&["a", "b", "c"], &[1, 2, 3])).await;
        replace("2", rows(&["b", "d"], &[2, 4])).await;
        let ds = t.latest("v").await.unwrap().unwrap();
        let mut ids: Vec<String> = t
            .scan(&ds, Some(&["_id".into()]), None, 100)
            .await
            .unwrap()
            .iter()
            .flat_map(|b| {
                let s = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                (0..s.len())
                    .map(|i| s.value(i).to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        ids.sort();
        assert_eq!(ids, vec!["b", "d"]);
        let b = t
            .scan(
                &ds,
                Some(&["_id".into(), "_pos".into()]),
                Some("_id = 'b'"),
                100,
            )
            .await
            .unwrap();
        let pos = b[0]
            .column_by_name("_pos")
            .unwrap()
            .as_list::<i32>()
            .value(0);
        assert_eq!(
            pos.as_primitive::<arrow::datatypes::Int64Type>().values(),
            &[1],
            "the unchanged row b is left alone"
        );
        // A column with no values this time keeps its stored type.
        let b = rows(&["b", "d"], &[2, 4]);
        let x = b.schema().index_of("x").unwrap();
        let mut fields = b.schema().fields().to_vec();
        fields[x] = Arc::new(Field::new("x", DataType::Null, true));
        let mut columns = b.columns().to_vec();
        columns[x] = arrow::array::new_null_array(&DataType::Null, 2);
        replace(
            "3",
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap(),
        )
        .await;
        let ds = t.latest("v").await.unwrap().unwrap();
        assert_eq!(ds.schema().field("x").unwrap().data_type(), DataType::Int64);
        t.delete("v", "true").await.unwrap();
        let ds = t.latest("v").await.unwrap().unwrap();
        assert_eq!(ds.count_rows(None).await.unwrap(), 0);
        t.sync_rows("v", vec![rows(&["a"], &[1])]).await.unwrap();
        assert_eq!(
            t.sync_rows("v", vec![rows(&["a"], &[1])]).await.unwrap(),
            None,
            "an unchanged row is not rewritten"
        );
        assert!(
            t.sync_rows("v", vec![rows(&["a"], &[2])])
                .await
                .unwrap()
                .is_some()
        );
        // Writes of the same `_id` joined into one call: the last one is the row.
        t.sync_rows("v", vec![rows(&["a", "b"], &[3, 4]), rows(&["a"], &[5])])
            .await
            .unwrap();
        let ds = t.latest("v").await.unwrap().unwrap();
        assert_eq!(ds.count_rows(None).await.unwrap(), 2);
        let a = t
            .scan(&ds, Some(&["x".into()]), Some("_id = 'a'"), 100)
            .await
            .unwrap();
        assert_eq!(
            a[0].column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values(),
            &[5]
        );
    }
}

#[cfg(test)]
mod layout_tests {
    use arrow::array::{ArrayRef, AsArray, Int64Array, StringArray};
    use arrow::compute::concat_batches;

    use super::*;
    use crate::tables::columns::{SystemColumns, with_system_columns};

    fn rows(ids: std::ops::Range<u64>) -> RecordBatch {
        let n = (ids.end - ids.start) as usize;
        let user = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from_iter_values(ids.clone().map(|i| i as i64))) as ArrayRef,
        )])
        .unwrap();
        with_system_columns(
            SystemColumns {
                ids: ids.clone().map(|i| format!("r{i}")).collect(),
                positions: ids.map(|i| vec![i]).collect(),
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .inspect(|b| assert_eq!(b.num_rows(), n))
        .unwrap()
    }

    fn cells(ids: &[&str]) -> CellWrite {
        let batch = RecordBatch::try_from_iter([
            ("_id", Arc::new(StringArray::from(ids.to_vec())) as ArrayRef),
            (
                "y",
                Arc::new(StringArray::from(
                    ids.iter().map(|i| format!("Y{i}")).collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
        ])
        .unwrap();
        CellWrite { batch }
    }

    /// A fragment's id, row count and data files (path, field ids).
    type FragmentLayout = (u64, usize, Vec<(String, Vec<i32>)>);

    fn layout(ds: &Dataset) -> Vec<FragmentLayout> {
        ds.get_fragments()
            .iter()
            .map(|f| {
                let m = f.metadata();
                (
                    m.id,
                    m.physical_rows.unwrap_or(0),
                    m.files
                        .iter()
                        .map(|d| (d.path.to_string(), d.fields.to_vec()))
                        .collect(),
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn cells_are_data_files_in_their_rows_fragments() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        for k in 0..3u64 {
            t.append_rows("t", vec![rows(k * 10..k * 10 + 10)])
                .await
                .unwrap();
        }
        let before = layout(&t.latest("t").await.unwrap().unwrap());
        assert_eq!(before.len(), 3);

        // A computed column over every row: one new data file per fragment, no new fragment.
        let all: Vec<String> = (0..30).map(|i| format!("r{i}")).collect();
        let all: Vec<&str> = all.iter().map(String::as_str).collect();
        t.write_cells("t", vec![cells(&all)]).await.unwrap();
        let after = layout(&t.latest("t").await.unwrap().unwrap());
        assert_eq!(
            after.iter().map(|f| (f.0, f.1)).collect::<Vec<_>>(),
            before.iter().map(|f| (f.0, f.1)).collect::<Vec<_>>(),
            "rows stay in their fragments"
        );
        for (b, a) in before.iter().zip(&after) {
            assert_eq!(a.2.len(), b.2.len() + 1, "the column is one more data file");
        }

        // Recomputing one cell rewrites the column in that row's fragment only.
        t.write_cells("t", vec![cells(&["r12"])]).await.unwrap();
        let again = layout(&t.latest("t").await.unwrap().unwrap());
        assert_eq!(again[0].2, after[0].2);
        assert_eq!(again[2].2, after[2].2);
        assert_ne!(again[1].2, after[1].2);

        // A scan returns the rows in append order with their cells.
        let ds = t.latest("t").await.unwrap().unwrap();
        let out = t
            .scan(&ds, Some(&["_id".into(), "y".into()]), None, 100)
            .await
            .unwrap();
        let b = concat_batches(&out[0].schema(), &out).unwrap();
        let ids = b.column(0).as_string::<i32>();
        let ys = b.column(1).as_string::<i32>();
        assert_eq!(ids.value(12), "r12");
        assert_eq!(ys.value(12), "Yr12");
        assert_eq!(ys.value(29), "Yr29");
    }

    #[tokio::test]
    async fn cells_of_several_new_columns_are_one_commit() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let v0 = t.append_rows("t", vec![rows(0..4)]).await.unwrap().unwrap();
        let column = |name: &str, ids: &[&str]| CellWrite {
            batch: RecordBatch::try_from_iter([
                ("_id", Arc::new(StringArray::from(ids.to_vec())) as ArrayRef),
                (
                    name,
                    Arc::new(Int64Array::from_iter_values(
                        ids.iter().map(|i| i[1..].parse::<i64>().unwrap()),
                    )) as ArrayRef,
                ),
            ])
            .unwrap(),
        };
        let writes = vec![column("y", &["r0", "r1", "r2"]), column("z", &["r3", "r1"])];
        let v = t.write_cells("t", writes).await.unwrap().unwrap();
        assert_eq!(v, v0 + 1, "one commit");
        let ds = t.latest("t").await.unwrap().unwrap();
        let out = t
            .scan(&ds, Some(&["y".into(), "z".into()]), None, 100)
            .await
            .unwrap();
        let b = concat_batches(&out[0].schema(), &out).unwrap();
        let col = |i: usize| {
            let a = b.column(i).as_primitive::<arrow::datatypes::Int64Type>();
            (0..a.len())
                .map(|r| a.is_valid(r).then(|| a.value(r)))
                .collect::<Vec<_>>()
        };
        assert_eq!(col(0), [Some(0), Some(1), Some(2), None]);
        assert_eq!(col(1), [None, Some(1), None, Some(3)]);
    }

    async fn ys(t: &Tables) -> Vec<Option<String>> {
        let ds = t.latest("t").await.unwrap().unwrap();
        let out = t
            .scan(&ds, Some(&["_id".into(), "y".into()]), None, 100)
            .await
            .unwrap();
        let b = concat_batches(&out[0].schema(), &out).unwrap();
        let ys = b.column(1).as_string::<i32>();
        (0..b.num_rows())
            .map(|i| ys.is_valid(i).then(|| ys.value(i).to_string()))
            .collect()
    }

    #[tokio::test]
    async fn prepared_appends_are_invisible_until_committed() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        assert!(
            t.prepare_append("t", &[rows(0..2)])
                .await
                .unwrap()
                .is_none(),
            "no table yet"
        );
        t.append_rows("t", vec![rows(0..2)]).await.unwrap();
        async fn count(t: &Tables) -> usize {
            let ds = t.latest("t").await.unwrap().unwrap();
            ds.count_rows(None).await.unwrap()
        }

        let kept = t.prepare_append("t", &[rows(2..5)]).await.unwrap().unwrap();
        let fenced = t.prepare_append("t", &[rows(5..9)]).await.unwrap().unwrap();
        assert_eq!(count(&t).await, 2, "written, not committed");
        // A prepared write crosses processes as bytes: a commit log entry.
        let kept = Prepared::decode(&kept.encode()).unwrap();
        assert_eq!(kept.rows(), 3);
        t.commit_prepared("t", kept).await.unwrap();
        assert_eq!(count(&t).await, 5);
        // The other one is never committed (its lease moved): no version references it.
        drop(fenced);
        let ds = t.latest("t").await.unwrap().unwrap();
        let referenced: usize = ds
            .get_fragments()
            .iter()
            .map(|f| f.metadata().files.len())
            .sum();
        let on_disk = std::fs::read_dir(tmp.store().join("tables/t.lance/data"))
            .unwrap()
            .count();
        assert_eq!(
            (referenced, on_disk),
            (2, 3),
            "one written file is referenced by no version"
        );

        // Rows adding a column append as rows.
        let wider = rows(9..10);
        let wider = RecordBatch::try_from_iter(
            wider
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .zip(wider.columns().iter().cloned())
                .chain([(
                    "w".to_string(),
                    Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                )]),
        )
        .unwrap();
        assert!(t.prepare_append("t", &[wider]).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn cells_of_rows_not_stored_yet_come_back_as_cells() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        t.append_rows("t", vec![rows(0..6)]).await.unwrap();
        t.write_cells("t", vec![cells(&["r0"])]).await.unwrap();
        // r9 is a row of the same commit log, not in the table yet.
        let (p, rest) = t
            .prepare_cells("t", &cells(&["r1", "r9"]).batch)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(p.rows(), 1);
        let rest = rest.unwrap();
        let ids = rest.column_by_name("_id").unwrap().as_string::<i32>();
        assert_eq!(ids.iter().collect::<Vec<_>>(), [Some("r9")]);
        assert!(rest.column_by_name("y").is_some());
    }

    #[tokio::test]
    async fn cells_prepared_or_addressed_before_a_compaction_still_land_on_their_rows() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        for i in 0..3 {
            t.append_rows("t", vec![rows(i * 2..i * 2 + 2)])
                .await
                .unwrap();
        }
        t.write_cells("t", vec![cells(&["r0"])]).await.unwrap();
        let before = t.latest("t").await.unwrap().unwrap();
        let prepared = t
            .prepare_cells("t", &cells(&["r1"]).batch)
            .await
            .unwrap()
            .unwrap()
            .0;
        // r3's cell carries the address it was read at.
        let read: Vec<RecordBatch> = t
            .scan_addressed(&before, None, 100)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let read = concat_batches(&read[0].schema(), &read).unwrap();
        let ids = read.column_by_name("_id").unwrap().as_string::<i32>();
        let r3 = (0..read.num_rows())
            .find(|i| ids.value(*i) == "r3")
            .unwrap();
        let addr = read.column_by_name(ROWADDR_COLUMN).unwrap().slice(r3, 1);
        let mut addressed = cells(&["r3"]);
        addressed.batch = RecordBatch::try_from_iter(
            addressed
                .batch
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .zip(addressed.batch.columns().iter().cloned())
                .chain([(ROWADDR_COLUMN.to_string(), addr)]),
        )
        .unwrap();

        t.compact("t", Compaction::Merge).await.unwrap();
        assert_eq!(
            t.latest("t").await.unwrap().unwrap().get_fragments().len(),
            1
        );
        let stale = t.commit_prepared("t", prepared).await;
        assert!(stale.as_ref().is_err_and(is_stale), "{stale:?}");
        let prepared = t
            .prepare_cells("t", &cells(&["r1"]).batch)
            .await
            .unwrap()
            .unwrap()
            .0;
        t.commit_prepared("t", prepared).await.unwrap();
        t.write_cells("t", vec![addressed]).await.unwrap();
        let y = |i: usize| Some(format!("Yr{i}"));
        assert_eq!(ys(&t).await, vec![y(0), y(1), None, y(3), None, None]);
    }

    #[tokio::test]
    async fn a_new_column_prepared_before_a_compaction_is_prepared_again() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        for i in 0..3 {
            t.append_rows("t", vec![rows(i * 2..i * 2 + 2)])
                .await
                .unwrap();
        }
        let z = RecordBatch::try_from_iter([
            ("_id", Arc::new(StringArray::from(vec!["r1"])) as ArrayRef),
            ("z", Arc::new(StringArray::from(vec!["Zr1"])) as ArrayRef),
        ])
        .unwrap();
        let prepared = t.prepare_cells("t", &z).await.unwrap().unwrap().0;
        t.compact("t", Compaction::Merge).await.unwrap();
        let stale = t.commit_prepared("t", prepared).await;
        assert!(stale.as_ref().is_err_and(is_stale), "{stale:?}");
        let prepared = t.prepare_cells("t", &z).await.unwrap().unwrap().0;
        t.commit_prepared("t", prepared).await.unwrap();
        let ds = t.latest("t").await.unwrap().unwrap();
        let out = t.scan(&ds, Some(&["z".into()]), None, 100).await.unwrap();
        let b = concat_batches(&out[0].schema(), &out).unwrap();
        let zs = b.column(0).as_string::<i32>();
        assert_eq!(
            (0..6).map(|i| zs.is_valid(i)).collect::<Vec<_>>(),
            [false, true, false, false, false, false]
        );
    }

    async fn positions(t: &Tables) -> Vec<u64> {
        let ds = t.latest("t").await.unwrap().unwrap();
        let read: Vec<RecordBatch> = t
            .scan_addressed(&ds, None, 100)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        read.iter()
            .flat_map(|b| {
                let l = b.column_by_name("_pos").unwrap().as_list::<i32>().clone();
                (0..l.len()).map(move |i| crate::tables::pos_values(l.value(i).as_ref())[0])
            })
            .collect()
    }

    #[tokio::test]
    async fn a_compaction_never_changes_read_order() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        // Eight fragments get the `_id` index; the ninth, appended after, has none, so
        // Lance's plan rewrites the first eight into one fragment with an id above it.
        for i in 0..9 {
            t.append_rows("t", vec![rows(i * 2..i * 2 + 2)])
                .await
                .unwrap();
        }
        let before = layout(&t.latest("t").await.unwrap().unwrap());
        t.compact("t", Compaction::Merge).await.unwrap();
        let after = layout(&t.latest("t").await.unwrap().unwrap());
        assert_eq!(after.len(), 2);
        assert_eq!(
            after[0], before[8],
            "the fragment the plan left is not rewritten"
        );
        assert_eq!(positions(&t).await, (0..18).collect::<Vec<_>>());

        // Lance's next plan joins every fragment in id order: the one holding rows 16..18
        // first. It is cut where table order breaks, so no fragment holds rows out of order.
        for i in 9..12 {
            t.append_rows("t", vec![rows(i * 2..i * 2 + 2)])
                .await
                .unwrap();
        }
        t.compact("t", Compaction::Merge).await.unwrap();
        assert_eq!(positions(&t).await, (0..24).collect::<Vec<_>>());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_compaction_commits_while_cells_are_written_all_along() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Arc::new(Tables::new(store));
        for i in 0..40 {
            t.append_rows("t", vec![rows(i * 4..i * 4 + 4)])
                .await
                .unwrap();
        }
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let (stop, written) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicUsize::new(0)),
        );
        let writer = tokio::spawn({
            let (t, stop, written) = (t.clone(), stop.clone(), written.clone());
            async move {
                while !stop.load(Ordering::Relaxed) {
                    let id = format!("r{}", written.load(Ordering::Relaxed) % 160);
                    t.write_cells("t", vec![cells(&[&id])]).await.unwrap();
                    written.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
        while written.load(Ordering::Relaxed) < 2 {
            tokio::task::yield_now().await;
        }
        let compacted = t.compact("t", Compaction::Merge).await.unwrap();
        stop.store(true, Ordering::Relaxed);
        writer.await.unwrap();
        assert!(compacted.is_some(), "preempted by the cells' commits");
        assert_eq!(positions(&t).await, (0..160).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn rows_written_out_of_order_are_stored_in_table_order() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let take = |b: &RecordBatch, idx: Vec<u32>| {
            arrow::compute::take_record_batch(b, &UInt32Array::from(idx)).unwrap()
        };
        t.append_rows("t", vec![take(&rows(0..4), vec![2, 0, 3, 1])])
            .await
            .unwrap();
        t.upsert_rows("t", vec![take(&rows(4..8), vec![3, 1, 2, 0])])
            .await
            .unwrap();
        assert_eq!(positions(&t).await, (0..8).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn cell_writes_prepared_from_one_version_conflict() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        t.append_rows("t", vec![rows(0..6)]).await.unwrap();
        t.write_cells("t", vec![cells(&["r0"])]).await.unwrap();
        // Two node runtimes prepare cells of other rows of one fragment on the same version.
        let a = t
            .prepare_cells("t", &cells(&["r1"]).batch)
            .await
            .unwrap()
            .unwrap()
            .0;
        let b = t
            .prepare_cells("t", &cells(&["r2"]).batch)
            .await
            .unwrap()
            .unwrap()
            .0;
        // Across a commit log, it still names the columns it writes (`Applied::columns`).
        let a = Prepared::decode(&a.encode()).unwrap();
        assert_eq!(a.cells(), Some(&["y".to_string()][..]));
        t.commit_prepared("t", a).await.unwrap();
        // Committed, the second would drop the first's cell: it is refused as stale.
        let stale = t.commit_prepared("t", b).await;
        assert!(stale.as_ref().is_err_and(is_commit_conflict), "{stale:?}");
        let y = |i: usize| Some(format!("Yr{i}"));
        assert_eq!(ys(&t).await, vec![y(0), y(1), None, None, None, None]);
        // Prepared again on the latest version, it keeps both.
        let b = t
            .prepare_cells("t", &cells(&["r2"]).batch)
            .await
            .unwrap()
            .unwrap()
            .0;
        t.commit_prepared("t", b).await.unwrap();
        assert_eq!(ys(&t).await, vec![y(0), y(1), y(2), None, None, None]);
        // Cells of a new column add it in the same commit. Two node runtimes adding it at
        // once: the second is stale, and prepared again it writes into the added column.
        let z = |id: &str| {
            RecordBatch::try_from_iter([
                ("_id", Arc::new(StringArray::from(vec![id])) as ArrayRef),
                (
                    "z",
                    Arc::new(StringArray::from(vec![format!("Z{id}")])) as ArrayRef,
                ),
            ])
            .unwrap()
        };
        let a = t.prepare_cells("t", &z("r3")).await.unwrap().unwrap().0;
        let b = t.prepare_cells("t", &z("r4")).await.unwrap().unwrap().0;
        t.commit_prepared("t", a).await.unwrap();
        let stale = t.commit_prepared("t", b).await;
        assert!(stale.as_ref().is_err_and(is_commit_conflict), "{stale:?}");
        let b = t.prepare_cells("t", &z("r4")).await.unwrap().unwrap().0;
        t.commit_prepared("t", b).await.unwrap();
        // Two different new columns prepared on one version: the second is stale too.
        let col = |name: &str| {
            RecordBatch::try_from_iter([
                ("_id", Arc::new(StringArray::from(vec!["r5"])) as ArrayRef),
                (
                    name,
                    Arc::new(StringArray::from(vec![name.to_string()])) as ArrayRef,
                ),
            ])
            .unwrap()
        };
        let u = t.prepare_cells("t", &col("u")).await.unwrap().unwrap().0;
        let v = t.prepare_cells("t", &col("v")).await.unwrap().unwrap().0;
        t.commit_prepared("t", u).await.unwrap();
        let stale = t.commit_prepared("t", v).await;
        assert!(stale.as_ref().is_err_and(is_stale), "{stale:?}");
        let v = t.prepare_cells("t", &col("v")).await.unwrap().unwrap().0;
        t.commit_prepared("t", v).await.unwrap();
        let ds = t.latest("t").await.unwrap().unwrap();
        assert!(ds.schema().field("u").is_some() && ds.schema().field("v").is_some());
        let out = t.scan(&ds, Some(&["z".into()]), None, 100).await.unwrap();
        let b = concat_batches(&out[0].schema(), &out).unwrap();
        let zs = b.column(0).as_string::<i32>();
        let got: Vec<Option<&str>> = (0..6)
            .map(|i| zs.is_valid(i).then(|| zs.value(i)))
            .collect();
        assert_eq!(got, vec![None, None, None, Some("Zr3"), Some("Zr4"), None]);
        // A new column prepared before rows were appended in a new fragment: stale too.
        let w = t.prepare_cells("t", &col("w")).await.unwrap().unwrap().0;
        t.append_rows("t", vec![rows(6..8)]).await.unwrap();
        let stale = t.commit_prepared("t", w).await;
        assert!(stale.as_ref().is_err_and(is_stale), "{stale:?}");
        let w = t.prepare_cells("t", &col("w")).await.unwrap().unwrap().0;
        t.commit_prepared("t", w).await.unwrap();
        assert_eq!(
            t.latest("t")
                .await
                .unwrap()
                .unwrap()
                .count_rows(None)
                .await
                .unwrap(),
            8
        );
    }

    #[tokio::test]
    async fn partial_cell_writes_keep_the_other_rows_values() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        t.append_rows("t", vec![rows(0..6)]).await.unwrap();
        let y = |i: usize| Some(format!("Yr{i}"));

        // The column's first cells: rows without one read NULL.
        t.write_cells("t", vec![cells(&["r1", "r3"])])
            .await
            .unwrap();
        assert_eq!(ys(&t).await, vec![None, y(1), None, y(3), None, None]);
        // Later cells of other rows keep the earlier ones, out of order too.
        t.write_cells("t", vec![cells(&["r4", "r0"])])
            .await
            .unwrap();
        assert_eq!(ys(&t).await, vec![y(0), y(1), None, y(3), y(4), None]);
        // A deleted row keeps its slot in the fragment.
        t.delete_ids("t", &["r2".into()]).await.unwrap();
        t.write_cells("t", vec![cells(&["r5"])]).await.unwrap();
        assert_eq!(ys(&t).await, vec![y(0), y(1), y(3), y(4), y(5)]);
        let ds = t.latest("t").await.unwrap().unwrap();
        let l = layout(&ds);
        assert_eq!((l.len(), l[0].1), (1, 6), "one fragment of 6 physical rows");
        assert_eq!(
            l[0].2.len(),
            2,
            "the rows' file and one file for the column"
        );
    }

    /// Rows of a `by=` output's commit: `per` rows of each of `buckets` buckets from index
    /// `from` on, positions `[bucket, index]`, `x` = bucket * 100 000 + index.
    fn bucket_rows(buckets: u64, from: u64, per: u64) -> RecordBatch {
        let mut ids = Vec::new();
        let mut positions = Vec::new();
        let mut xs = Vec::new();
        for b in 0..buckets {
            for i in from..from + per {
                ids.push(format!("b{b}-{i}"));
                positions.push(vec![b, i]);
                xs.push((b * 100_000 + i) as i64);
            }
        }
        let user = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from(xs)) as arrow::array::ArrayRef,
        )])
        .unwrap();
        with_system_columns(
            SystemColumns {
                ids,
                positions,
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    }

    fn xs(batches: &[RecordBatch]) -> Vec<i64> {
        batches
            .iter()
            .flat_map(|b| {
                b.column_by_name("x")
                    .unwrap()
                    .as_primitive::<arrow::datatypes::Int64Type>()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    /// Each fragment's rows are in `_pos` order, and how many chains the version has.
    async fn chains_of(ds: &Dataset) -> usize {
        let spans = crate::tables::order::spans(ds, ds.fragments())
            .await
            .unwrap()
            .unwrap();
        for f in ds.get_fragments() {
            let mut sc = ds.scan();
            sc.with_fragments(vec![f.metadata().clone()]);
            sc.project(&["_pos"]).unwrap();
            let b: Vec<RecordBatch> = sc
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let b = concat_batches(&b[0].schema(), &b).unwrap();
            assert!(
                crate::tables::order::sorted_by_pos(&b),
                "fragment {} is out of order",
                f.id()
            );
        }
        crate::tables::order::chains(spans).len()
    }

    #[tokio::test]
    async fn overlapping_fragments_read_in_table_order() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        // Six commits of a `by=` output: each spans every bucket.
        for k in 0..6 {
            t.upsert_rows("t", vec![bucket_rows(10, k * 3, 3)])
                .await
                .unwrap();
        }
        // Rows an upsert replaces keep their `_pos` in a fragment of their own.
        let mut replaced = bucket_rows(10, 4, 1);
        let x: ArrayRef = Arc::new(Int64Array::from(
            (0..10).map(|b| -(b as i64) - 1).collect::<Vec<_>>(),
        ));
        replaced = set_test_column(&replaced, "x", x);
        t.upsert_rows("t", vec![replaced]).await.unwrap();
        let ds = t.latest("t").await.unwrap().unwrap();
        assert_eq!(chains_of(&ds).await, 7);
        let mut want = Vec::new();
        for b in 0..10i64 {
            for i in 0..18 {
                want.push(if i == 4 { -b - 1 } else { b * 100_000 + i });
            }
        }
        assert_eq!(xs(&t.scan(&ds, None, None, 7).await.unwrap()), want);
        let cols = ["x".to_string()];
        let projected = t.scan(&ds, Some(&cols), None, 7).await.unwrap();
        assert_eq!(xs(&projected), want);
        assert!(projected.iter().all(|b| b.num_columns() == 1));
        let streamed: Vec<RecordBatch> = t
            .scan_stream(&ds, Some(&cols), None, 5)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert!(streamed.iter().all(|b| b.num_rows() <= 5));
        assert_eq!(xs(&streamed), want);
        let addressed: Vec<RecordBatch> = t
            .scan_addressed(&ds, None, 64)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(xs(&addressed), want);
        let filtered = t.scan(&ds, None, Some("x % 2 = 0"), 64).await.unwrap();
        let even: Vec<i64> = want.iter().copied().filter(|x| x % 2 == 0).collect();
        assert_eq!(xs(&filtered), even);
        // A scan of some of the fragments reads only those.
        let first = ds.fragments()[..2].to_vec();
        let some: Vec<RecordBatch> = t
            .scan_addressed(&ds, Some(first), 64)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut two: Vec<i64> = (0..10)
            .flat_map(|b| (0..6).map(move |i| b * 100_000 + i))
            .filter(|x| x % 100_000 != 4)
            .collect();
        two.sort();
        assert_eq!(xs(&some), two);
    }

    fn set_test_column(b: &RecordBatch, name: &str, a: ArrayRef) -> RecordBatch {
        let i = b.schema().index_of(name).unwrap();
        let mut columns = b.columns().to_vec();
        columns[i] = a;
        RecordBatch::try_new(b.schema(), columns).unwrap()
    }

    #[tokio::test]
    async fn a_merge_of_fragments_listed_out_of_manifest_order_commits() {
        use lance::dataset::optimize::{CompactionOptions, commit_compaction};
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        for k in 0..5 {
            t.upsert_rows("t", vec![bucket_rows(4, k * 10, 10)])
                .await
                .unwrap();
        }
        let mut ds = t.latest("t").await.unwrap().unwrap();
        let want = xs(&t.scan(&ds, None, None, 4096).await.unwrap());
        let f = ds.fragments().to_vec();
        // The last fragment first, then two that are not next to it.
        let group = vec![f[4].clone(), f[1].clone(), f[2].clone()];
        let params = WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        };
        let (result, perm) = crate::tables::order::rewrite(&ds, group, &params)
            .await
            .unwrap();
        let remap = Arc::new(crate::tables::order::Permuted::new(vec![perm]));
        commit_compaction(&mut ds, vec![result], remap, &CompactionOptions::default())
            .await
            .unwrap();
        assert_eq!(xs(&t.scan(&ds, None, None, 4096).await.unwrap()), want);
    }

    #[tokio::test]
    async fn compaction_merges_overlapping_fragments_into_table_order() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        // Enough rows for the `_id` index, which the compaction remaps.
        for k in 0..6 {
            t.upsert_rows("t", vec![bucket_rows(40, k * 250, 250)])
                .await
                .unwrap();
        }
        t.maintain_indexes("t").await.unwrap();
        let ds = t.latest("t").await.unwrap().unwrap();
        assert!(
            ds.load_indices()
                .await
                .unwrap()
                .iter()
                .any(|i| i.name == ID_INDEX)
        );
        assert_eq!(chains_of(&ds).await, 6);
        let want = xs(&t.scan(&ds, None, None, 4096).await.unwrap());
        assert!(want.windows(2).all(|w| w[0] < w[1]));
        // The index covers the first five commits; the sixth is merged once it does too.
        t.compact("t", Compaction::Merge).await.unwrap().unwrap();
        let ds = t.latest("t").await.unwrap().unwrap();
        assert_eq!(chains_of(&ds).await, 2);
        assert_eq!(xs(&t.scan(&ds, None, None, 4096).await.unwrap()), want);
        // The `_id` index names each row's new address.
        let ids = ["b0-0", "b17-999", "b39-1499", "b20-250"];
        let found = t
            .lookup_ids(&ds, &ids, &["_id".to_string(), "x".to_string()])
            .await
            .unwrap()
            .unwrap();
        let mut got: Vec<(String, i64)> = (0..found.num_rows())
            .map(|i| {
                (
                    found.column(0).as_string::<i32>().value(i).to_string(),
                    found
                        .column(1)
                        .as_primitive::<arrow::datatypes::Int64Type>()
                        .value(i),
                )
            })
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![
                ("b0-0".to_string(), 0),
                ("b17-999".to_string(), 1_700_999),
                ("b20-250".to_string(), 2_000_250),
                ("b39-1499".to_string(), 3_901_499),
            ]
        );
        let indexed = ds
            .load_indices()
            .await
            .unwrap()
            .iter()
            .find(|i| i.name == ID_INDEX)
            .and_then(|i| i.fragment_bitmap.clone())
            .unwrap();
        assert_eq!(
            ds.fragments()
                .iter()
                .filter(|f| !indexed.contains(f.id as u32))
                .count(),
            1
        );
        // Ten more commits, which the index does not cover: chains past `MAX_CHAINS` are
        // merged once one segment covers them all.
        for k in 6..16 {
            t.upsert_rows("t", vec![bucket_rows(40, k * 250, 250)])
                .await
                .unwrap();
        }
        let ds = t.latest("t").await.unwrap().unwrap();
        assert_eq!(chains_of(&ds).await, 12);
        let want = xs(&t.scan(&ds, None, None, 4096).await.unwrap());
        assert!(want.windows(2).all(|w| w[0] < w[1]));
        t.compact("t", Compaction::Merge).await.unwrap().unwrap();
        let ds = t.latest("t").await.unwrap().unwrap();
        assert!(chains_of(&ds).await <= crate::tables::order::MAX_CHAINS);
        assert_eq!(xs(&t.scan(&ds, None, None, 4096).await.unwrap()), want);
        let found = t
            .lookup_ids(
                &ds,
                &["b3-3999", "b39-0"],
                &["_id".to_string(), "x".to_string()],
            )
            .await
            .unwrap()
            .unwrap();
        let mut got: Vec<i64> = found
            .column(1)
            .as_primitive::<arrow::datatypes::Int64Type>()
            .values()
            .to_vec();
        got.sort();
        assert_eq!(got, vec![303_999, 3_900_000]);
    }
}

#[cfg(test)]
mod upsert_tests {
    use arrow::array::{ArrayRef, Int64Array};

    use super::*;
    use crate::tables::columns::{SystemColumns, with_system_columns};
    use crate::tables::indexes::ID_INDEX_MIN_ROWS;

    fn rows(ids: &[String], pos: &[u64], job: &str) -> RecordBatch {
        let user = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from_iter_values(pos.iter().map(|p| *p as i64))) as ArrayRef,
        )])
        .unwrap();
        with_system_columns(
            SystemColumns {
                ids: ids.to_vec(),
                positions: pos.iter().map(|p| vec![*p]).collect(),
                job: Some(job.into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    }

    fn ids(r: std::ops::Range<u64>) -> Vec<String> {
        r.map(|i| format!("r{i}")).collect()
    }

    #[tokio::test]
    async fn the_write_creating_a_table_keeps_one_row_per_id() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let again = vec![
            rows(&ids(0..2), &[0, 1], "job-a"),
            rows(&ids(1..2), &[1], "job-a"),
        ];
        t.upsert_rows("t", again).await.unwrap();
        let ds = t.latest("t").await.unwrap().unwrap();
        assert_eq!(ds.count_rows(None).await.unwrap(), 2);
        let err = t
            .upsert_rows(
                "u",
                vec![rows(&["r1".into(), "r1".into()], &[1, 2], "job-a")],
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("duplicate _id \"r1\""), "{err}");
    }

    #[tokio::test]
    async fn duplicate_ids_across_commits_fail_retries_do_not() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        t.upsert_rows("t", vec![rows(&ids(0..3), &[0, 1, 2], "job-a")])
            .await
            .unwrap();
        // The same rows again (a retried commit) replace themselves.
        t.upsert_rows("t", vec![rows(&ids(1..3), &[1, 2], "job-a")])
            .await
            .unwrap();
        assert_eq!(
            t.latest("t")
                .await
                .unwrap()
                .unwrap()
                .count_rows(None)
                .await
                .unwrap(),
            3
        );
        // A later batch of the same job yielding an existing _id at a new position fails.
        let err = t
            .upsert_rows("t", vec![rows(&["r1".to_string()], &[7], "job-a")])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("duplicate _id \"r1\""), "{err}");
        // Within one write, too.
        let err = t
            .upsert_rows(
                "t",
                vec![rows(&["r9".into(), "r9".into()], &[9, 10], "job-a")],
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("duplicate _id \"r9\""), "{err}");
        // Another job recomputing the table replaces the row.
        t.upsert_rows("t", vec![rows(&["r1".to_string()], &[7], "job-b")])
            .await
            .unwrap();
        assert_eq!(
            t.latest("t")
                .await
                .unwrap()
                .unwrap()
                .count_rows(None)
                .await
                .unwrap(),
            3
        );
    }

    #[tokio::test]
    async fn large_tables_index_their_ids() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let n = ID_INDEX_MIN_ROWS + 10;
        let pos: Vec<u64> = (0..n).collect();
        t.upsert_rows("t", vec![rows(&ids(0..n), &pos, "job-a")])
            .await
            .unwrap();
        t.upsert_rows(
            "t",
            vec![rows(
                &ids(n..n + 5),
                &[n, n + 1, n + 2, n + 3, n + 4],
                "job-a",
            )],
        )
        .await
        .unwrap();
        let ds = t.latest("t").await.unwrap().unwrap();
        let idx = ds.load_indices().await.unwrap();
        assert!(idx.iter().any(|i| i.name == ID_INDEX));
        assert_eq!(ds.count_rows(None).await.unwrap() as u64, n + 5);
        // A probe of new and existing ids through the index finds exactly the existing ones.
        let probe = rows(
            &["r3".into(), "zz".into(), format!("r{}", n + 4)],
            &[3, 0, n + 4],
            "job-a",
        );
        assert_eq!(existing_rows(&ds, &probe).await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn index_lookups_skip_deleted_rows_and_read_the_unindexed_tail() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let n = ID_INDEX_MIN_ROWS + 10;
        let pos: Vec<u64> = (0..n).collect();
        t.upsert_rows("t", vec![rows(&ids(0..n), &pos, "job-a")])
            .await
            .unwrap();
        // The second commit indexes `_id`; the last one is a tail the index does not cover.
        t.upsert_rows("t", vec![rows(&ids(n..n + 1), &[n], "job-a")])
            .await
            .unwrap();
        t.delete_ids("t", &["r7".to_string()]).await.unwrap();
        t.upsert_rows(
            "t",
            vec![rows(&ids(n + 1..n + 3), &[n + 1, n + 2], "job-a")],
        )
        .await
        .unwrap();
        let ds = t.latest("t").await.unwrap().unwrap();
        let idx = ds.load_indices().await.unwrap();
        let covered = idx.iter().find(|i| i.name == ID_INDEX).unwrap();
        assert!(
            ds.get_fragments().iter().any(|f| !covered
                .fragment_bitmap
                .as_ref()
                .unwrap()
                .contains(f.id() as u32)),
            "the last commit is not folded into the index yet"
        );
        let want = ["r3", "r7", format!("r{}", n + 1).leak(), "missing"];
        let found = id_addresses(&ds, &want).await.unwrap();
        let mut got: Vec<&str> = found.keys().map(String::as_str).collect();
        got.sort_unstable();
        let tail = format!("r{}", n + 1);
        let mut expected = vec!["r3", tail.as_str()];
        expected.sort_unstable();
        assert_eq!(got, expected);
        let rows_of = t
            .lookup_ids(&ds, &want, &["_id".to_string()])
            .await
            .unwrap()
            .unwrap();
        let mut got: Vec<&str> = rows_of
            .column(0)
            .as_string::<i32>()
            .iter()
            .flatten()
            .collect();
        got.sort_unstable();
        assert_eq!(got, expected);
        // A deleted id written again is a new row, not a duplicate.
        t.upsert_rows("t", vec![rows(&["r7".into()], &[7], "job-b")])
            .await
            .unwrap();
        let ds = t.latest("t").await.unwrap().unwrap();
        assert_eq!(ds.count_rows(None).await.unwrap() as u64, n + 3);
    }
}

#[cfg(test)]
mod evolution_tests {
    use arrow::array::{ArrayRef, AsArray, Float64Array, Int64Array, StructArray};
    use arrow::compute::concat_batches;
    use arrow::datatypes::{Fields, Float64Type, Int64Type};

    use super::*;
    use crate::tables::columns::{SystemColumns, with_system_columns};

    fn rows(start: u64, value: ArrayRef, extra: ArrayRef) -> RecordBatch {
        let n = value.len() as u64;
        let user = RecordBatch::try_from_iter([("value", value), ("score", extra)]).unwrap();
        with_system_columns(
            SystemColumns {
                ids: (start..start + n).map(|i| format!("r{i}")).collect(),
                positions: (start..start + n).map(|i| vec![i]).collect(),
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    }

    fn record(fields: &[(&str, ArrayRef)]) -> ArrayRef {
        Arc::new(
            StructArray::try_new(
                Fields::from(
                    fields
                        .iter()
                        .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
                        .collect::<Vec<_>>(),
                ),
                fields.iter().map(|(_, a)| a.clone()).collect(),
                None,
            )
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn yields_whose_fields_grow_and_widen_across_commits() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let ints = |v: Vec<i64>| Arc::new(Int64Array::from(v)) as ArrayRef;
        let floats = |v: Vec<f64>| Arc::new(Float64Array::from(v)) as ArrayRef;
        // Commit 1: dicts {step}; score as int.
        t.upsert_rows(
            "y",
            vec![rows(
                0,
                record(&[("step", ints(vec![0, 1]))]),
                ints(vec![1, 2]),
            )],
        )
        .await
        .unwrap();
        // Commit 2: dicts {step, lr} and a float score; commit 3: back to {step} only.
        t.upsert_rows(
            "y",
            vec![rows(
                2,
                record(&[("step", ints(vec![2])), ("lr", floats(vec![0.5]))]),
                floats(vec![2.5]),
            )],
        )
        .await
        .unwrap();
        t.append_rows(
            "y",
            vec![rows(3, record(&[("step", ints(vec![3]))]), ints(vec![4]))],
        )
        .await
        .unwrap();
        let ds = t.latest("y").await.unwrap().unwrap();
        let out = t
            .scan(&ds, Some(&["value".into(), "score".into()]), None, 100)
            .await
            .unwrap();
        let b = concat_batches(&out[0].schema(), &out).unwrap();
        assert_eq!(b.num_rows(), 4);
        let v = b.column(0).as_struct();
        let lr = v
            .column_by_name("lr")
            .unwrap()
            .as_primitive::<Float64Type>();
        let step = v
            .column_by_name("step")
            .unwrap()
            .as_primitive::<Int64Type>();
        assert_eq!(
            (0..4).map(|i| step.value(i)).collect::<Vec<_>>(),
            [0, 1, 2, 3]
        );
        assert_eq!(
            (0..4).map(|i| lr.is_valid(i)).collect::<Vec<_>>(),
            [false, false, true, false]
        );
        let score = b.column(1).as_primitive::<Float64Type>();
        assert_eq!(score.values().to_vec(), [1.0, 2.0, 2.5, 4.0]);
        // A type that does not unify fails, naming the column.
        let err = t
            .append_rows(
                "y",
                vec![rows(
                    9,
                    record(&[("step", ints(vec![9]))]),
                    Arc::new(arrow::array::StringArray::from(vec!["x"])) as ArrayRef,
                )],
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("column score"), "{err}");
    }
}

#[cfg(test)]
mod index_tests {
    use arrow::array::{ArrayRef, StringArray};

    use super::*;
    use crate::tables::indexes::ID_INDEX_MIN_ROWS;

    #[tokio::test]
    async fn tables_without_ids_are_not_indexed() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let keys: Vec<String> = (0..ID_INDEX_MIN_ROWS + 1).map(|i| i.to_string()).collect();
        let b = RecordBatch::try_from_iter([(
            "__fg_key",
            Arc::new(StringArray::from(keys)) as ArrayRef,
        )])
        .unwrap();
        t.append_rows("cache:op", vec![b]).await.unwrap();
        let ds = t.latest("cache:op").await.unwrap().unwrap();
        assert!(ds.load_indices().await.unwrap().is_empty());
    }
}

/// A Lance commit lost to a concurrent one (another process wrote the same dataset).
pub fn is_commit_conflict(e: &Error) -> bool {
    let m = e.to_string();
    m.contains("commit conflict") || m.contains("preempted by concurrent transaction")
}

/// Whether committing a prepared write failed because the table changed since it was
/// prepared: a conflicting commit, columns another commit added first under the field ids
/// it gave its own new columns, or new columns for other fragments than the table has now
/// (rows appended, or fragments compacted, since). Prepared again on the latest version, it
/// commits.
pub fn is_stale(e: &Error) -> bool {
    is_commit_conflict(e)
        || [
            "Merge must preserve the dataset's field ids",
            "Merge operation reduced fragment count",
            "Merge operation is missing original fragments",
        ]
        .iter()
        .any(|m| e.to_string().contains(m))
}
