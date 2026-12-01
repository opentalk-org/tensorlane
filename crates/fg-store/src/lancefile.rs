//! Reads of single Lance files (fragments, cell runs) and deletion files, without a dataset.

use crate::Ctx;
use crate::objstore::Store;
use crate::tables::VERSION;
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use fg_model::Result;
use fg_model::ids::TableId;
use futures::TryStreamExt;
use lance::deps::datafusion::arrow::compute::concat_batches;
use lance::table::format::Fragment;
use lance_core::cache::LanceCache;
use lance_core::utils::deletion::DeletionVector;
use lance_encoding::decoder::FilterExpression;
use lance_file::reader::{FileReader, FileReaderOptions};
use lance_io::ReadBatchParams;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_io::utils::CachedFileSize;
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
