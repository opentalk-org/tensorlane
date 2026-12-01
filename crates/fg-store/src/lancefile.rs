//! Reads of Lance datasets at a version, of single Lance files (fragments, cell runs) without a
//! dataset, and of deletion files. A dataset opened on a head manifest this store holds costs no
//! request.

use crate::Ctx;
use crate::objstore::Store;
use crate::tables::VERSION;
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use fg_model::Result;
use fg_model::ids::TableId;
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
use object_store::path::Path;
use std::sync::Arc;

/// The deleted rows of fragment `f` of `t`; inline deletion vectors cost no request.
pub(crate) async fn deletions(store: &Store, t: TableId, f: &Fragment) -> Result<Option<DeletionVector>> {
    let Some(file) = &f.deletion_file else { return Ok(None) };
    let base = Path::from(store.table_path(t));
    Ok(Some(read_deletion_file(f.id, file, &base, store.lance()).await.ctx("deletions")?))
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

/// The table at `url` at Lance `version`; `known` is its manifest when this store holds it.
pub(crate) async fn dataset(
    store: &Store,
    url: url::Url,
    session: &Arc<Session>,
    version: u64,
    known: Option<Arc<Manifest>>,
) -> Result<Dataset> {
    let base = Path::from(url.path().trim_start_matches('/'));
    let Some(m) = known else {
        let handler = Arc::new(ConditionalPutCommitHandler);
        #[allow(deprecated)]
        let builder =
            DatasetBuilder::from_uri(url.as_str()).with_object_store(store.inner.clone(), url, handler);
        let builder = builder.with_session(session.clone()).with_version(version);
        return builder.load().await.ctx("open table");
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

/// The rows `params` of the Lance file at `path` of `size` bytes (0: unknown), all columns.
pub(crate) async fn read_file(
    store: &Store,
    path: &Path,
    size: u64,
    params: ReadBatchParams,
) -> Result<RecordBatch> {
    read(&open(store, path, size).await?, params).await
}
