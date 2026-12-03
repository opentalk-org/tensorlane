//! Reads of Lance datasets, single Lance files, deletion files, and manifests.

use crate::Ctx;
use crate::catalog::Catalog;
use crate::objstore::{Store, store_error};
use crate::tables::{FileKind, FileRef, VERSION};
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use fg_model::formats::Loc;
use fg_model::ids::{FileId, RowAddr, TableId};
use fg_model::lease::Base64;
use fg_model::{Error, Result};
use futures::{StreamExt, TryStreamExt};
use lance::dataset::builder::DatasetBuilder;
use lance::deps::datafusion::arrow::compute::concat_batches;
use lance::io::ObjectStore as LanceStore;
use lance::table::format::{Fragment, IndexMetadata, Manifest, Transaction};
use lance::{Dataset, session::Session};
use lance_core::cache::LanceCache;
use lance_core::utils::deletion::DeletionVector;
use lance_encoding::decoder::FilterExpression;
use lance_file::reader::{FileReader, FileReaderOptions};
use lance_io::ReadBatchParams;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_io::utils::CachedFileSize;
use lance_table::io::commit::{
    CommitError, CommitHandler, ConditionalPutCommitHandler, ManifestLocation, ManifestNamingScheme,
    ManifestWriter,
};
use lance_table::io::deletion::read_deletion_file;
use lance_table::io::manifest::read_manifest as load_manifest;
use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock, atomic::AtomicU64, atomic::Ordering};

pub(crate) async fn deletions(store: &Store, t: TableId, f: &Fragment) -> Result<Option<DeletionVector>> {
    let Some(file) = &f.deletion_file else { return Ok(None) };
    let base = Path::from(store.table_path(t));
    Ok(Some(read_deletion_file(f.id, file, &base, store.lance()).await.ctx("deletions")?))
}

async fn head(store: &Store, catalog: &Catalog, t: TableId) -> Result<Arc<Manifest>> {
    let head = catalog.head_row(t).await?.ok_or_else(|| Error::NotFound(format!("table {}", t.0)))?;
    store.manifest(t, if head.lance == 0 { head.version } else { head.lance }).await
}

pub async fn deleted(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    files: &BTreeSet<FileId>,
) -> Result<impl Fn(RowAddr) -> bool + use<>> {
    let (mut rows, mut absent) = (BTreeSet::new(), files.clone());
    if !files.is_empty() {
        for f in head(store, catalog, t).await?.fragments.iter().filter(|f| absent.remove(&FileId(f.id))) {
            let gone = deletions(store, t, f).await?.into_iter().flat_map(|d| d.into_sorted_iter());
            rows.extend(gone.map(|r| RowAddr::new(FileId(f.id), r)));
        }
    }
    Ok(move |a: RowAddr| absent.contains(&a.file()) || rows.contains(&a))
}

pub async fn rebased(store: &Store, catalog: &Catalog, t: TableId, moves: &Moves) -> Result<Vec<RowAddr>> {
    let (now, mut out) = (head(store, catalog, t).await?, vec![]);
    for (id, _, rows, gone) in &moves.olds {
        let Some(current) = now.fragments.iter().find(|g| g.id == id.0) else {
            out.extend((0..*rows).filter_map(|o| moves.get(RowAddr::new(*id, o))));
            continue;
        };
        let Some(gone_now) = deletions(store, t, current).await? else { continue };
        let fresh = gone_now.to_sorted_iter().filter(|o| gone.binary_search(o).is_err());
        out.extend(fresh.filter_map(|o| moves.get(RowAddr::new(*id, o))));
    }
    Ok(out)
}

pub struct Moves {
    olds: Vec<(FileId, u64, u32, Vec<u32>)>,
    new: Vec<(FileId, u64)>,
}

pub async fn moved(
    store: &Store,
    t: TableId,
    read: u64,
    replaced: &[FileId],
    written: &[FileRef],
) -> Result<Moves> {
    let then = store.manifest(t, read).await?;
    let mut fragments: Vec<_> = then.fragments.iter().filter(|f| replaced.contains(&FileId(f.id))).collect();
    fragments.sort_by_key(|f| f.id);
    let (mut olds, mut at) = (vec![], 0);
    for f in fragments {
        let gone: Vec<u32> = deletions(store, t, f).await?.map_or(vec![], |d| d.into_sorted_iter().collect());
        let rows = f.physical_rows.unwrap_or(0) as u32;
        let live = u64::from(rows) - gone.len() as u64;
        olds.push((FileId(f.id), at, rows, gone));
        at += live;
    }
    let mut new: Vec<_> =
        written.iter().filter(|f| f.kind == FileKind::Fragment).map(|f| (f.id, f.rows)).collect();
    new.sort_by_key(|f| f.0);
    match new.iter().map(|f| f.1).sum::<u64>() < at {
        true => Err(Error::Invalid(format!("a compaction of {replaced:?} wrote fewer rows than it read"))),
        false => Ok(Moves { olds, new }),
    }
}

impl Moves {
    pub fn get(&self, a: RowAddr) -> Option<RowAddr> {
        let (_, first, rows, gone) = self.olds.iter().find(|o| o.0 == a.file())?;
        if a.offset() >= *rows || gone.binary_search(&a.offset()).is_ok() {
            return None;
        }
        let mut at = first + u64::from(a.offset()) - gone.partition_point(|g| *g < a.offset()) as u64;
        for (id, n) in &self.new {
            if at < *n {
                return Some(RowAddr::new(*id, at as u32));
            }
            at -= n;
        }
        None
    }

    pub fn locs(&self, locs: &[Loc]) -> Vec<Loc> {
        let mut out: Vec<Loc> = vec![];
        for l in locs {
            if !self.olds.iter().any(|o| o.0 == l.file) {
                out.push(*l);
                continue;
            }
            for a in (l.row..l.row + l.n).filter_map(|o| self.get(RowAddr::new(l.file, o))) {
                match out.last_mut() {
                    Some(p) if p.file == a.file() && p.row + p.n == a.offset() => p.n += 1,
                    _ => out.push(Loc { file: a.file(), row: a.offset(), n: 1 }),
                }
            }
        }
        out
    }
}

pub(crate) async fn open(store: &Store, path: &Path, size: u64) -> Result<FileReader> {
    let lance = match size {
        1..=WHOLE => {
            let (mem, lance) = memory();
            mem.put(path, store.get(path, 0..size).await?.into()).await.map_err(store_error)?;
            Arc::new(lance)
        }
        _ => store.lance().clone(),
    };
    let cfg = SchedulerConfig::max_bandwidth(&lance);
    let file =
        ScanScheduler::new(lance, cfg).open_file(path, &CachedFileSize::new(size)).await.ctx("read")?;
    let opts = FileReaderOptions::default();
    FileReader::try_open(file, None, Arc::default(), &LanceCache::no_cache(), opts).await.ctx("read")
}

const WHOLE: u64 = 64 << 10;

#[derive(Clone)]
pub(crate) enum Decoded {
    Run(Arc<fg_model::formats::CellRun>),
    Manifest(Arc<Manifest>),
    Ahead(
        futures::future::Shared<
            futures::future::BoxFuture<'static, std::result::Result<bytes::Bytes, String>>,
        >,
    ),
}

pub(crate) async fn dataset(
    store: &Store,
    url: url::Url,
    session: &Arc<Session>,
    version: u64,
    known: Option<Arc<Manifest>>,
) -> Result<Dataset> {
    let base = Path::from(url.path().trim_start_matches('/'));
    let m = match known {
        Some(m) => m,
        None => read_manifest(store, &base, version).await?,
    };
    let (s, m, u, v, l, h) = (
        session.clone(),
        Some(m.as_ref().clone()),
        url.to_string(),
        Some(version),
        store.lance().clone(),
        Arc::new(Located),
    );
    DatasetBuilder::load_by_uri(s, m, None, u, v, l, base, h, None, None).await.ctx("open table")
}

pub(crate) async fn read_manifest(store: &Store, base: &Path, version: u64) -> Result<Arc<Manifest>> {
    let path = ManifestNamingScheme::V2.manifest_path(base, version);
    if let Some(Decoded::Manifest(m)) = store.runs.get(path.as_ref()) {
        return Ok(m);
    }
    if let Some(sz) =
        store.local_root().and_then(|r| std::fs::metadata(r.join(path.as_ref())).ok()).map(|m| m.len())
    {
        let m = Arc::new(load_manifest(store.lance(), &path, Some(sz)).await.ctx("manifest")?);
        store.runs.put(path.to_string(), Decoded::Manifest(m.clone()), 4 * sz as usize);
        return Ok(m);
    }
    let got = store.inner.get(&path).await.map_err(store_error)?;
    hold(store, &path, got.bytes().await.map_err(store_error)?.to_vec()).await
}

/// Reads many manifests: local stores read uncached files in one blocking batch; remote streams.
pub(crate) async fn read_manifests(store: &Store, list: &[(TableId, u64)]) -> Result<Vec<Arc<Manifest>>> {
    let mut out: Vec<_> = list.iter().map(|&(t, v)| store.cached_manifest(t, v)).collect();
    let mpath = |t, v| ManifestNamingScheme::V2.manifest_path(&Path::from(store.table_path(t)), v);
    let miss: Vec<_> =
        (0..out.len()).filter(|&i| out[i].is_none()).map(|i| (i, mpath(list[i].0, list[i].1))).collect();
    if miss.is_empty() {
        return Ok(out.into_iter().map(Option::unwrap).collect());
    }
    if let Some(root) = store.local_root() {
        let loaded = tokio::task::spawn_blocking(move || read_local_files(root, miss))
            .await
            .map_err(|e| Error::Failed(e.to_string()))??;
        let (mem, lance) = memory();
        let futs = loaded.into_iter().map(|(i, path, bytes)| {
            let (tmp, sz, mem, lance) =
                (Path::from(i.to_string()), bytes.len() as u64, mem.clone(), lance.clone());
            async move {
                mem.put(&tmp, bytes.into()).await.map_err(store_error)?;
                let m = Arc::new(load_manifest(&lance, &tmp, Some(sz)).await.ctx("manifest")?);
                let _ = mem.delete(&tmp).await;
                Ok::<_, Error>((i, path, sz, m))
            }
        });
        for (i, path, sz, m) in futures::future::try_join_all(futs).await? {
            store.runs.put(path.to_string(), Decoded::Manifest(m.clone()), 4 * sz as usize);
            out[i] = Some(m);
        }
        return Ok(out.into_iter().map(Option::unwrap).collect());
    }
    let futs = miss
        .into_iter()
        .map(|(i, _)| async move { Ok::<_, Error>((i, store.manifest(list[i].0, list[i].1).await?)) });
    for (i, m) in futures::stream::iter(futs).buffer_unordered(64).try_collect::<Vec<_>>().await? {
        out[i] = Some(m);
    }
    Ok(out.into_iter().map(Option::unwrap).collect())
}

fn read_local_files(
    root: std::path::PathBuf,
    miss: Vec<(usize, Path)>,
) -> Result<Vec<(usize, Path, Vec<u8>)>> {
    let step = miss.len().div_ceil((miss.len() / 64).clamp(1, 8));
    let mut results = Vec::with_capacity(miss.len());
    std::thread::scope(|s| {
        let hs: Vec<_> = miss
            .chunks(step)
            .map(|slice| {
                let root = &root;
                s.spawn(move || -> Result<Vec<_>> {
                    slice
                        .iter()
                        .map(|(i, p)| {
                            let b = std::fs::read(root.join(p.as_ref()))
                                .map_err(|e| Error::Failed(format!("manifest {p}: {e}")))?;
                            Ok((*i, p.clone(), b))
                        })
                        .collect()
                })
            })
            .collect();
        for h in hs {
            results.extend(h.join().map_err(|_| Error::Failed("manifest read panic".into()))??);
        }
        Ok(results)
    })
}

fn memory() -> (Arc<InMemory>, LanceStore) {
    let (m, url) = (Arc::new(InMemory::new()), url::Url::parse("memory:///").expect("a url"));
    let lance = LanceStore::new(m.clone(), url, None, None, false, true, 64, 3, None);
    (m, lance)
}

fn shared_memory() -> &'static (Arc<InMemory>, LanceStore) {
    static MEM: OnceLock<(Arc<InMemory>, LanceStore)> = OnceLock::new();
    MEM.get_or_init(memory)
}

async fn hold(store: &Store, path: &Path, bytes: Vec<u8>) -> Result<Arc<Manifest>> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let ((memory, lance), size) = (shared_memory(), bytes.len() as u64);
    let tmp = Path::from(NEXT.fetch_add(1, Ordering::Relaxed).to_string());
    memory.put(&tmp, bytes.into()).await.map_err(store_error)?;
    let m = load_manifest(lance, &tmp, Some(size)).await.ctx("manifest");
    let _ = memory.delete(&tmp).await;
    let m = Arc::new(m?);
    store.runs.put(path.to_string(), Decoded::Manifest(m.clone()), 4 * size as usize);
    Ok(m)
}

pub async fn manifest_files(store: &Store, lance: &[(TableId, u64)]) -> Vec<(TableId, u64, Base64)> {
    let file = async |&(t, v): &(TableId, u64)| {
        let m = store.cached_manifest(t, v)?;
        let (mut m, (mem, lance), path) = (m.as_ref().clone(), memory(), Path::from("m"));
        lance_table::io::commit::write_manifest_file_to_path(&lance, &mut m, Some(vec![]), &path, None)
            .await
            .ok()?;
        let bytes = mem.get(&path).await.ok()?.bytes().await.ok()?;
        (bytes.len() <= (1 << 20)).then(|| (t, v, Base64(bytes.to_vec())))
    };
    futures::future::join_all(lance.iter().map(file)).await.into_iter().flatten().collect()
}

pub async fn hold_manifests(store: &Store, files: &[(TableId, u64, Base64)]) -> Result<()> {
    for (t, version, bytes) in files {
        if store.cached_manifest(*t, *version).is_none() {
            let path = ManifestNamingScheme::V2.manifest_path(&Path::from(store.table_path(*t)), *version);
            hold(store, &path, bytes.0.clone()).await?;
        }
    }
    Ok(())
}

#[derive(Debug)]
struct Located;

#[async_trait::async_trait]
impl CommitHandler for Located {
    async fn resolve_version_location(
        &self,
        base: &Path,
        version: u64,
        _: &dyn object_store::ObjectStore,
    ) -> lance_core::Result<ManifestLocation> {
        let (naming_scheme, (size, e_tag, identity, last_modified)) =
            (ManifestNamingScheme::V2, Default::default());
        let path = naming_scheme.manifest_path(base, version);
        Ok(ManifestLocation { version, path, size, naming_scheme, e_tag, identity, last_modified })
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base: &Path,
        store: &lance_io::object_store::ObjectStore,
        writer: ManifestWriter,
        naming: ManifestNamingScheme,
        transaction: Option<Transaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        ConditionalPutCommitHandler.commit(manifest, indices, base, store, writer, naming, transaction).await
    }
}

pub(crate) async fn read(reader: &FileReader, params: ReadBatchParams) -> Result<RecordBatch> {
    let stream = reader.read_stream(params, 64 * 1024, 4, FilterExpression::no_filter()).await.ctx("read")?;
    let batches: Vec<RecordBatch> = stream.try_collect().await.ctx("read")?;
    Ok(concat_batches(&Arc::new(Schema::from(reader.schema().as_ref())), &batches)?)
}

pub(crate) async fn read_columns(reader: &FileReader, names: &[&str]) -> Result<RecordBatch> {
    let p = lance_file::versions::reader_projection_from_column_names(VERSION, reader.schema(), names)
        .ctx("projection")?;
    let schema = Arc::new(Schema::from(p.schema.as_ref()));
    let (all, f) = (ReadBatchParams::RangeFull, FilterExpression::no_filter());
    let batches: Vec<RecordBatch> = reader
        .read_stream_projected(all, 64 * 1024, 4, p, f)
        .await
        .ctx("read")?
        .try_collect()
        .await
        .ctx("read")?;
    Ok(concat_batches(&schema, &batches)?)
}

pub async fn fragment_file(store: &Store, t: TableId, id: FileId, size: u64) -> Result<RecordBatch> {
    let path = crate::tables::file_path(store, t, &format!("f{}", id.0));
    read_file(store, &path, size, ReadBatchParams::RangeFull).await
}

pub(crate) async fn read_file(
    store: &Store,
    path: &Path,
    size: u64,
    params: ReadBatchParams,
) -> Result<RecordBatch> {
    read(&open(store, path, size).await?, params).await
}
