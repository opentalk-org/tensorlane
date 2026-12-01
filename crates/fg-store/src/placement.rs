//! Per-table stores (`store=` on a table). Every object of table `t` lives under `tables/<t>/`,
//! so placement is one routing layer under the project store: `Router` sends paths under a placed
//! table's prefix to that table's store and the rest to the project store. Lance, cell runs and
//! key-map probes go through it unchanged. Blob packs stay in the project store.

use crate::catalog::{Catalog, on};
use crate::objstore::Store;
use async_trait::async_trait;
use bytes::Bytes;
use fg_model::ids::TableId;
use fg_model::{Error, Result};
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::{Arc, RwLock};

/// Each placed table's location and store, by table id.
type Routes = BTreeMap<u64, (String, Arc<dyn ObjectStore>)>;

/// The project store with each placed table's store over its `tables/<t>/` prefix.
#[derive(Clone, Debug)]
pub(crate) struct Router {
    pub(crate) home: Arc<dyn ObjectStore>,
    routes: Arc<RwLock<Routes>>,
}

impl Router {
    pub(crate) fn new(home: Arc<dyn ObjectStore>) -> Router {
        Router { home, routes: Arc::default() }
    }

    /// The store that holds `path`.
    fn of(&self, path: &Path) -> Arc<dyn ObjectStore> {
        let mut parts = path.parts();
        let table = match (parts.next(), parts.next()) {
            (Some(a), Some(b)) if a.as_ref() == "tables" => b.as_ref().parse::<u64>().ok(),
            _ => None,
        };
        let routed = table.and_then(|t| Some(self.routes.read().unwrap().get(&t)?.1.clone()));
        routed.unwrap_or_else(|| self.home.clone())
    }

    fn set(&self, t: TableId, location: &str, to: Arc<dyn ObjectStore>) {
        self.routes.write().unwrap().insert(t.0, (location.to_owned(), to));
    }
}

impl std::fmt::Display for Router {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Router({})", self.home)
    }
}

#[async_trait]
impl ObjectStore for Router {
    async fn put_opts(
        &self,
        at: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.of(at).put_opts(at, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        at: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.of(at).put_multipart_opts(at, opts).await
    }

    async fn get_opts(&self, at: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.of(at).get_opts(at, options).await
    }

    async fn get_ranges(&self, at: &Path, ranges: &[Range<u64>]) -> object_store::Result<Vec<Bytes>> {
        self.of(at).get_ranges(at, ranges).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        // One delete stream per store and 1,000 keys, so each stays one DeleteObjects call.
        let router = self.clone();
        let split = move |keys: Vec<Path>| {
            let mut stores: Vec<(Arc<dyn ObjectStore>, Vec<Path>)> = vec![];
            for p in keys {
                let s = router.of(&p);
                match stores.iter_mut().find(|(t, _)| Arc::ptr_eq(t, &s)) {
                    Some((_, keys)) => keys.push(p),
                    None => stores.push((s, vec![p])),
                }
            }
            let one = |(s, keys): (Arc<dyn ObjectStore>, Vec<Path>)| {
                s.delete_stream(stream::iter(keys).map(Ok).boxed())
            };
            stream::iter(stores.into_iter().map(one)).flatten()
        };
        paths.try_chunks(1_000).map_err(|e| e.1).map_ok(split).try_flatten().boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.of(prefix.unwrap_or(&Path::default())).list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.of(prefix.unwrap_or(&Path::default())).list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        let (a, b) = (self.of(from), self.of(to));
        match Arc::ptr_eq(&a, &b) {
            true => a.copy_opts(from, to, options).await,
            false => b.put(to, a.get(from).await?.bytes().await?.into()).await.map(drop),
        }
    }
}

/// The store at `location` (a URL, or a directory created if missing) for a table's objects,
/// checked by writing and deleting a probe object: a store that cannot hold a table fails here.
pub async fn open(location: &str) -> Result<Arc<dyn ObjectStore>> {
    let bad =
        |e: &dyn std::fmt::Display| Error::Invalid(format!("store {location} cannot hold a table: {e}"));
    let inner = connect(location).map_err(|e| bad(&e))?;
    let probe = Path::from("_fg_probe");
    inner.put(&probe, PutPayload::from_static(b"fg")).await.map_err(|e| bad(&e))?;
    inner.delete(&probe).await.map_err(|e| bad(&e))?;
    Ok(inner)
}

/// Whether `store` answers a read (a `HEAD` of a missing object): it is reachable and its
/// credentials hold. Nothing is written.
pub async fn probe(store: &Store) -> Result<()> {
    store.head(&Path::from("_fg_probe")).await.map(drop)
}

/// Deletes every object under the store root `location` (a removed project's).
pub async fn remove_all(location: &str) -> Result<()> {
    let inner = connect(location)?;
    let failed = |e: object_store::Error| Error::Failed(format!("{location}: {e}"));
    let paths = inner.list(None).map_ok(|m| m.location).boxed();
    inner.delete_stream(paths).try_collect::<Vec<_>>().await.map_err(failed).map(drop)
}

/// The store at `location`, with no request: one that is down fails only the reads and writes of
/// its tables, not the opening of the project.
fn connect(location: &str) -> Result<Arc<dyn ObjectStore>> {
    match location.split_once("://") {
        Some(_) => Ok(Store::connect(location, &[])?.router.home.clone()),
        None => {
            std::fs::create_dir_all(location).map_err(|e| Error::Invalid(e.to_string()))?;
            let fs = object_store::local::LocalFileSystem::new_with_prefix(location);
            Ok(Arc::new(fs.map_err(|e| Error::Invalid(e.to_string()))?))
        }
    }
}

/// Places table `t` in the store at `location`: copies its objects there from where they are now,
/// then routes its paths there, records the store in the catalog and deletes the old copies.
/// Results, versions and cache entries name paths under `tables/<t>/`, so they hold as they were.
pub async fn place(store: &Store, catalog: &Catalog, t: TableId, location: &str) -> Result<()> {
    let to = open(location).await?;
    let base = Path::from(store.table_path(t));
    let from = store.router.of(&base);
    let (mut objects, mut moved) = (from.list(Some(&base)), vec![]);
    while let Some(meta) = objects.try_next().await.map_err(|e| Error::Failed(e.to_string()))? {
        let moving = |e: object_store::Error| Error::Failed(format!("moving {}: {e}", meta.location));
        let bytes = from.get(&meta.location).await.map_err(moving)?.bytes().await.map_err(moving)?;
        to.put(&meta.location, bytes.into())
            .await
            .map_err(|e| Error::Failed(format!("store {location}: {e}")))?;
        moved.push(Ok(meta.location));
    }
    store.router.set(t, location, to);
    catalog.set_store(t, Some(location)).await?;
    let gone = from.delete_stream(futures::stream::iter(moved).boxed());
    drop(gone.collect::<Vec<_>>().await); // an old copy left behind is only bytes
    Ok(())
}

/// Routes every placed table of `catalog` to its store, as at open (no request).
pub async fn load(store: &Store, catalog: &Catalog) -> Result<()> {
    for table in catalog.tables().await? {
        if let Some(location) = &table.store {
            route(store, table.id, location).await?;
        }
    }
    Ok(())
}

/// Routes table `t` to the store at `location`, as a node does for the placed tables a lease names.
pub async fn route(store: &Store, t: TableId, location: &str) -> Result<()> {
    let known = store.router.routes.read().unwrap().get(&t.0).is_some_and(|r| r.0 == location);
    if !known {
        store.router.set(t, location, connect(location)?);
    }
    Ok(())
}

/// The directories at the top of `store`: a cluster store's project roots, among others.
pub async fn dirs(store: &Store) -> Result<Vec<String>> {
    let listed = store.lance().inner.list_with_delimiter(None).await;
    let listed = listed.map_err(|e| Error::Failed(format!("store: {e}")))?;
    Ok(listed.common_prefixes.iter().filter_map(|p| p.filename().map(str::to_owned)).collect())
}

/// The store `catalog` records for table `t`, if placed.
pub async fn placed(catalog: &Catalog, t: TableId) -> Result<Option<String>> {
    Ok(catalog.tables().await?.into_iter().find(|x| x.id == t).and_then(|x| x.store))
}

impl Catalog {
    /// Records the store table `t` lives in.
    pub async fn set_store(&self, t: TableId, location: Option<&str>) -> Result<()> {
        let sql = "UPDATE tables SET store = $1 WHERE id = $2";
        let done = on!(self, p => sqlx::query(sql).bind(location).bind(t).execute(p).await.map(drop));
        done.map_err(|e| Error::Failed(format!("catalog: {e}")))
    }
}
