//! Reads of Lance datasets at a version, of single Lance files (fragments, cell runs) without a
//! dataset, and of deletion files. A dataset opened on a head manifest this store holds costs no
//! request; any other costs one GET of its manifest. Also the one manifest writer (`put_manifest`)
//! and the `fg.*` keys it records.

use crate::Ctx;
use crate::objstore::{Store, store_error};
use crate::tables::VERSION;
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use fg_model::formats::Loc;
use fg_model::ids::{FileId, RowAddr, TableId};
use fg_model::lease::Base64;
use fg_model::{Error, Result};
use futures::TryStreamExt;
use lance::dataset::builder::DatasetBuilder;
use lance::deps::datafusion::arrow::compute::concat_batches;
use lance::table::format::Fragment;
use lance::table::format::{IndexMetadata, Manifest, Transaction};
use lance::{Dataset, session::Session};
use lance_core::cache::LanceCache;
use lance_core::utils::deletion::DeletionVector;
use lance_encoding::decoder::FilterExpression;
use lance_file::reader::{FileReader, FileReaderOptions};
use lance_io::ReadBatchParams;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_io::utils::CachedFileSize;
use lance_table::io::commit::{CommitError, CommitHandler, ConditionalPutCommitHandler};
use lance_table::io::commit::{ManifestLocation, ManifestNamingScheme, ManifestWriter};
use lance_table::io::deletion::read_deletion_file;
use object_store::ObjectStoreExt;
use object_store::path::Path;
use std::sync::Arc;

/// The deleted rows of fragment `f` of `t`; inline deletion vectors cost no request.
pub(crate) async fn deletions(store: &Store, t: TableId, f: &Fragment) -> Result<Option<DeletionVector>> {
    let Some(file) = &f.deletion_file else { return Ok(None) };
    let base = Path::from(store.table_path(t));
    Ok(Some(read_deletion_file(f.id, file, &base, store.lance()).await.ctx("deletions")?))
}

/// The rows a compaction (`moves`) wrote that deletes committed since it read void (an edit, a
/// job's retraction): the round that commits it deletes them too, so no voided row comes back.
pub async fn rebased(
    store: &Store,
    catalog: &crate::catalog::Catalog,
    t: TableId,
    moves: &Moves,
) -> Result<Vec<RowAddr>> {
    let head = catalog.head_row(t).await?.ok_or_else(|| Error::NotFound(format!("table {}", t.0)))?;
    let now = store.manifest(t, if head.lance == 0 { head.version } else { head.lance }).await?;
    let mut out = vec![];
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

/// Where a compaction put the rows it read. It holds the live rows of the fragments in id order,
/// in its fragments in id order.
pub struct Moves {
    /// Per old fragment: its id, the rewrite's index of its first live row, its rows and the
    /// sorted rows deleted when it read.
    olds: Vec<(FileId, u64, u32, Vec<u32>)>,
    new: Vec<(FileId, u64)>,
}

/// The `Moves` of `written`, a compaction of fragments `replaced` read at Lance version `read`.
pub async fn moved(
    store: &Store,
    t: TableId,
    read: u64,
    replaced: &[FileId],
    written: &[crate::tables::FileRef],
) -> Result<Moves> {
    let then = store.manifest(t, read).await?;
    let mut fragments: Vec<_> = then.fragments.iter().filter(|f| replaced.contains(&FileId(f.id))).collect();
    fragments.sort_by_key(|f| f.id);
    let (mut olds, mut at) = (vec![], 0);
    for f in fragments {
        let gone: Vec<u32> = deletions(store, t, f).await?.map_or(vec![], |d| d.into_sorted_iter().collect());
        let rows = f.physical_rows.unwrap_or(0) as u32;
        olds.push((FileId(f.id), at, rows, gone));
        at += u64::from(rows) - olds.last().map_or(0, |o| o.3.len() as u64);
    }
    let kind = |f: &&crate::tables::FileRef| f.kind == crate::tables::FileKind::Fragment;
    let mut new: Vec<(FileId, u64)> = written.iter().filter(kind).map(|f| (f.id, f.rows)).collect();
    new.sort_by_key(|f| f.0);
    match new.iter().map(|f| f.1).sum::<u64>() < at {
        true => Err(Error::Invalid(format!("a compaction of {replaced:?} wrote fewer rows than it read"))),
        false => Ok(Moves { olds, new }),
    }
}

impl Moves {
    /// Where row `a` went: `None` when the compaction did not read it (deleted, or not its row).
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

    /// `locs` with the rows the compaction moved at their new places, runs kept whole where they
    /// stay contiguous; rows it did not read and never kept (deleted) drop out.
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

/// The Lance file at `path` of `size` bytes (0: unknown, which costs a HEAD), opened for reading.
pub(crate) async fn open(store: &Store, path: &Path, size: u64) -> Result<FileReader> {
    let lance = store.lance().clone();
    let config = SchedulerConfig::max_bandwidth(&lance);
    let (scheduler, size) = (ScanScheduler::new(lance, config), CachedFileSize::new(size));
    let file = scheduler.open_file(path, &size).await.ctx("read")?;
    let (options, cache) = (FileReaderOptions::default(), LanceCache::no_cache());
    FileReader::try_open(file, None, Arc::default(), &cache, options).await.ctx("read")
}

/// An immutable file a store keeps decoded (`Store::runs`).
#[derive(Clone)]
pub(crate) enum Decoded {
    Run(Arc<fg_model::formats::CellRun>),
    Manifest(Arc<Manifest>),
    /// A blob's first bytes being read ahead of its reader (`blobs::ahead`).
    Ahead(
        futures::future::Shared<
            futures::future::BoxFuture<'static, std::result::Result<bytes::Bytes, String>>,
        >,
    ),
}

/// The table at `url` at Lance `version`; `known` is its manifest when this store holds it.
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
    let (uri, lance) = (url.to_string(), store.lance().clone());
    let manifest = Some(m.as_ref().clone());
    let handler = Arc::new(Located);
    let ds = DatasetBuilder::load_by_uri(
        session.clone(),
        manifest,
        None,
        uri,
        Some(version),
        lance,
        base,
        handler,
        None,
        None,
    );
    ds.await.ctx("open table")
}

/// The manifest of the table at `base` at Lance `version`, read once per store by one GET: Lance's
/// own reader parses it from memory, where reading it from the store would first ask for its size.
async fn read_manifest(store: &Store, base: &Path, version: u64) -> Result<Arc<Manifest>> {
    let path = ManifestNamingScheme::V2.manifest_path(base, version);
    if let Some(Decoded::Manifest(m)) = store.runs.get(path.as_ref()) {
        return Ok(m);
    }
    let got = store.inner.get(&path).await.map_err(store_error)?;
    hold(store, &path, got.bytes().await.map_err(store_error)?.to_vec()).await
}

/// Lance's own reader and writer over an empty in-memory store.
fn memory() -> (Arc<object_store::memory::InMemory>, lance::io::ObjectStore) {
    let (memory, url) = (Arc::new(object_store::memory::InMemory::new()), url::Url::parse("memory:///"));
    let lance = lance::io::ObjectStore::new(
        memory.clone(),
        url.expect("a url"),
        None,
        None,
        false,
        true,
        64,
        3,
        None,
    );
    (memory, lance)
}

/// Manifest file `bytes` at `path`, parsed by Lance and kept decoded by `store`.
async fn hold(store: &Store, path: &Path, bytes: Vec<u8>) -> Result<Arc<Manifest>> {
    let ((memory, lance), size) = (memory(), bytes.len() as u64);
    memory.put(path, bytes.into()).await.map_err(store_error)?;
    let m =
        Arc::new(lance_table::io::manifest::read_manifest(&lance, path, Some(size)).await.ctx("manifest")?);
    store.runs.put(path.to_string(), Decoded::Manifest(m.clone()), 4 * size as usize);
    Ok(m)
}

/// The manifest files of the Lance versions `lance` a lease reads, for `hold_manifests`; one that
/// fails or is above `SENT` bytes is left out, and the node GETs it. Fieldgraph keeps no Lance
/// index (its index runs sit in fragment tails), so the index section is always empty.
pub async fn manifest_files(store: &Store, lance: &[(TableId, u64)]) -> Vec<(TableId, u64, Base64)> {
    let file = async |&(t, v): &(TableId, u64)| {
        manifest_file(store, t, v).await.ok().flatten().map(|f| (t, v, Base64(f)))
    };
    futures::future::join_all(lance.iter().map(file)).await.into_iter().flatten().collect()
}

/// The manifest file of `t` at Lance `version` as Lance writes it, from the one this store holds
/// or reads; `None` above `SENT` bytes.
async fn manifest_file(store: &Store, t: TableId, version: u64) -> Result<Option<Vec<u8>>> {
    let mut m = store.manifest(t, version).await?.as_ref().clone();
    let ((memory, lance), path) = (memory(), Path::from("m"));
    lance_table::io::commit::write_manifest_file_to_path(&lance, &mut m, Some(vec![]), &path, None)
        .await
        .ctx("manifest")?;
    let bytes = memory.get(&path).await.map_err(store_error)?.bytes().await.map_err(store_error)?;
    Ok((bytes.len() <= SENT).then(|| bytes.to_vec()))
}

/// The largest manifest a lease carries: 1 MiB.
const SENT: usize = 1 << 20;

/// The manifest files a lease carries (`manifest_file`): opening those versions here sends no request.
pub async fn hold_manifests(store: &Store, files: &[(TableId, u64, Base64)]) -> Result<()> {
    for (t, version, bytes) in files {
        let path = ManifestNamingScheme::V2.manifest_path(&Path::from(store.table_path(*t)), *version);
        hold(store, &path, bytes.0.clone()).await?;
    }
    Ok(())
}

/// Commits as Lance's conditional PUTs do; locates a version by its V2 manifest path with no
/// HEAD, for a dataset opened on a manifest this store already holds.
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
        let put = ConditionalPutCommitHandler;
        put.commit(manifest, indices, base, store, writer, naming, transaction).await
    }
}

/// The rows `params` of an open Lance file, all columns, with its schema metadata.
pub(crate) async fn read(reader: &FileReader, params: ReadBatchParams) -> Result<RecordBatch> {
    let stream = reader.read_stream(params, 64 * 1024, 4, FilterExpression::no_filter()).await.ctx("read")?;
    let batches: Vec<RecordBatch> = stream.try_collect().await.ctx("read")?;
    let schema = Arc::new(Schema::from(reader.schema().as_ref()));
    Ok(concat_batches(&schema, &batches)?)
}

/// Columns `names` of every row of an open Lance file: only their pages are read.
pub(crate) async fn read_columns(reader: &FileReader, names: &[&str]) -> Result<RecordBatch> {
    let projection =
        lance_file::versions::reader_projection_from_column_names(VERSION, reader.schema(), names)
            .ctx("projection")?;
    let schema = Arc::new(Schema::from(projection.schema.as_ref()));
    let (all, filter) = (ReadBatchParams::RangeFull, FilterExpression::no_filter());
    let stream = reader.read_stream_projected(all, 64 * 1024, 4, projection, filter).await.ctx("read")?;
    let batches: Vec<RecordBatch> = stream.try_collect().await.ctx("read")?;
    Ok(concat_batches(&schema, &batches)?)
}

/// Every row of fragment file `f<id>` of `t` (`size` bytes; 0: unknown), committed or not.
pub async fn fragment_file(
    store: &Store,
    t: TableId,
    id: fg_model::ids::FileId,
    size: u64,
) -> Result<RecordBatch> {
    let path = crate::tables::file_path(store, t, &format!("f{}", id.0));
    read_file(store, &path, size, ReadBatchParams::RangeFull).await
}

/// The rows `params` of the Lance file at `path` of `size` bytes (0: unknown), all columns.
pub(crate) async fn read_file(
    store: &Store,
    path: &Path,
    size: u64,
    params: ReadBatchParams,
) -> Result<RecordBatch> {
    read(&open(store, path, size).await?, params).await
}

/// The `fg.round`, `fg.job` and `fg.tables` keys of a manifest (snapshot reconcile reads them):
/// the round, its job and how many tables it wrote manifests for. `None` drops them. The round's
/// catalog edits of the table, and of the tables it changes only by cell runs (`edits`, each with
/// its table), go in `fg.catalog`, so reconcile can replay them.
pub(crate) type Tags = Option<(u64, Option<fg_model::ids::JobId>, usize)>;

/// Writes the manifest of `tx` over `current` by plain PUT, with no transaction file.
pub(crate) async fn put_manifest(
    store: &Store,
    base: &Path,
    tx: lance::dataset::transaction::Transaction,
    current: Option<&Manifest>,
    tags: Tags,
    edits: &[(TableId, crate::reconcile::CatalogEdit)],
) -> Result<Manifest> {
    write_manifest(store, base, build_manifest(tx, current, tags, edits)?).await
}

/// A manifest built and not yet written, with its indices.
pub(crate) type Built = (Manifest, Vec<lance_table::format::IndexMetadata>);

/// The manifest of `tx` over `current`, tagged (`put_manifest`), not yet written.
pub(crate) fn build_manifest(
    tx: lance::dataset::transaction::Transaction,
    current: Option<&Manifest>,
    tags: Tags,
    edits: &[(TableId, crate::reconcile::CatalogEdit)],
) -> Result<Built> {
    let config = lance::table::format::ManifestBuildConfig::new().with_disable_transaction_file(true);
    let ids: Vec<u64> = match &tx.operation {
        lance::dataset::transaction::Operation::Overwrite { fragments, .. } => {
            fragments.iter().map(|f| f.id).collect()
        }
        _ => vec![],
    };
    let (mut manifest, indices) = tx.build_manifest(current, vec![], "", &config).ctx("manifest")?;
    if !ids.is_empty() {
        // An overwrite renumbers its fragments; a first version keeps the ids we assigned.
        let fragments = Arc::make_mut(&mut manifest.fragments);
        fragments.iter_mut().zip(ids).for_each(|(f, id)| f.id = id);
        manifest.update_max_fragment_id();
    }
    let meta = &mut manifest.table_metadata;
    meta.retain(|k, _| !["fg.round", "fg.job", "fg.tables", "fg.catalog"].contains(&k.as_str()));
    if let Some((round, job, tables)) = tags {
        meta.insert("fg.round".into(), round.to_string());
        meta.insert("fg.tables".into(), tables.to_string());
        job.into_iter().for_each(|j| drop(meta.insert("fg.job".into(), j.to_string())));
    }
    if !edits.is_empty() {
        meta.insert("fg.catalog".into(), serde_json::to_string(edits).expect("edits serialize"));
    }
    Ok((manifest, indices))
}

/// Writes a built manifest by plain PUT; a retry overwrites it.
pub(crate) async fn write_manifest(
    store: &Store,
    base: &Path,
    (mut manifest, indices): Built,
) -> Result<Manifest> {
    let put = lance_table::io::commit::UnsafeCommitHandler.commit(
        &mut manifest,
        Some(indices),
        base,
        store.lance(),
        lance_table::io::commit::write_manifest_file_to_path,
        ManifestNamingScheme::V2,
        None,
    );
    put.await.map_err(|e| fg_model::Error::Failed(format!("manifest: {e:?}")))?;
    Ok(manifest)
}
