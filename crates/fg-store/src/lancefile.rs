//! Reads of single Lance v2.2 files.

use crate::Ctx;
use crate::lance_write::VERSION;
use crate::objstore::{Store, store_error};
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use fg_model::Result;
use futures::TryStreamExt;
use lance::deps::datafusion::arrow::compute::concat_batches;
use lance::io::ObjectStore as LanceStore;
use lance_core::cache::LanceCache;
use lance_encoding::decoder::FilterExpression;
use lance_file::reader::{FileReader, FileReaderOptions};
use lance_io::ReadBatchParams;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_io::utils::CachedFileSize;
use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
use std::sync::Arc;

const WHOLE: u64 = 64 << 10;

pub(crate) async fn open(store: &Store, path: &Path, size: u64) -> Result<FileReader> {
    let (lance, sz) = match size {
        0 => {
            let bytes = store.get_whole(path).await?;
            let sz = bytes.len() as u64;
            let (mem, lance) = memory();
            mem.put(path, bytes.into()).await.map_err(store_error)?;
            (Arc::new(lance), sz)
        }
        1..=WHOLE => {
            let (mem, lance) = memory();
            mem.put(path, store.get(path, 0..size).await?.into()).await.map_err(store_error)?;
            (Arc::new(lance), size)
        }
        _ => (store.lance().clone(), size),
    };
    let cfg = SchedulerConfig::max_bandwidth(&lance);
    let file = ScanScheduler::new(lance, cfg).open_file(path, &CachedFileSize::new(sz)).await.ctx("read")?;
    let opts = FileReaderOptions::default();
    FileReader::try_open(file, None, Arc::default(), &LanceCache::no_cache(), opts).await.ctx("read")
}

fn memory() -> (Arc<InMemory>, LanceStore) {
    let (m, url) = (Arc::new(InMemory::new()), url::Url::parse("memory:///").expect("a url"));
    let lance = LanceStore::new(m.clone(), url, None, None, false, true, 64, 3, None);
    (m, lance)
}

pub(crate) async fn open_lazy(store: &Store, path: &Path) -> Result<FileReader> {
    let sz = store.head(path).await?.ok_or_else(|| fg_model::Error::NotFound(path.to_string()))?;
    open(store, path, sz).await
}

pub(crate) async fn read(reader: &FileReader, params: ReadBatchParams) -> Result<RecordBatch> {
    let stream = reader.read_stream(params, 64 * 1024, 4, FilterExpression::no_filter()).await.ctx("read")?;
    let batches: Vec<RecordBatch> = stream.try_collect().await.ctx("read")?;
    Ok(concat_batches(&Arc::new(Schema::from(reader.schema().as_ref())), &batches)?)
}

pub(crate) async fn read_indices(reader: &FileReader, indices: &[u32], cols: &[&str]) -> Result<RecordBatch> {
    let params = ReadBatchParams::Indices(arrow_array::UInt32Array::from(indices.to_vec()));
    if cols.is_empty() {
        return read(reader, params).await;
    }
    let p = lance_file::versions::reader_projection_from_column_names(VERSION, reader.schema(), cols)
        .ctx("projection")?;
    let schema = Arc::new(Schema::from(p.schema.as_ref()));
    let batches: Vec<RecordBatch> = reader
        .read_stream_projected(params, 64 * 1024, 4, p, FilterExpression::no_filter())
        .await
        .ctx("read")?
        .try_collect()
        .await
        .ctx("read")?;
    Ok(concat_batches(&schema, &batches)?)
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
