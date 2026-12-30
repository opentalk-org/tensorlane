//! Rows of one input table, from wherever they are.
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use bytes::Bytes;
use futures_util::future::try_join_all;
use futures_util::stream::{self, BoxStream};
use futures_util::{StreamExt, TryStreamExt};
use tl_columns::{count_batch, decode_column, project_batch, visible_bytes};
use tl_core::{Map, Result, invalid, runtime};
use tl_graph::Schema;
use tl_mesh::{Mesh, PayloadRef};
use tl_storage::{KernelStorage, Storage};
use tl_tables::ScanRequest;
use tl_types::{Extent, WorkUnit};

use super::Host;
use crate::stage::{InputSource, InputTable};

pub(super) type Pages = BoxStream<'static, Result<RecordBatch>>;

/// Encoded bytes that one request asks for.
const WINDOW_BYTES: u64 = 8 << 20;
const WINDOW_BLOCKS: usize = 64;
const WINDOWS_AHEAD: usize = 2;

/// Chunks of `WorkUnit::inputs` that were read before the unit started, by their position there.
pub(crate) type Prefetched = Arc<Map<usize, Bytes>>;

/// Read `columns` of `table`, followed by `_pos` and `_id` if `identified`. Without columns, the pages only have
/// a length.
pub(super) async fn open(
    host: &Host,
    unit: &WorkUnit,
    table: &InputTable,
    columns: Vec<usize>,
    identified: bool,
    prefetched: Option<&Prefetched>,
) -> Result<Pages> {
    let schema = table.schema.clone();
    let pages = match &table.source {
        InputSource::Table { root, rows, origins, persist } => {
            let request = ScanRequest {
                table: root.as_ref().clone(),
                schema,
                projection: Some(columns),
                row_range: rows.clone(),
                filter_hint: None,
            };
            let tables = if origins.is_empty() { &host.tables } else { &host.tables.with_origins(origins) };
            tables.scan_persisted(request, *persist).await?
        }
        InputSource::Extents { .. } => {
            extents(host.tables.storage().clone(), &unit.inputs, schema, columns, prefetched.cloned())?
        }
        InputSource::Shuffle { stage } => {
            let mesh = host.mesh.as_ref().ok_or_else(|| invalid("a shuffled input needs a mesh"))?;
            let frames = mesh.open_shuffle(&unit.run_id, stage, unit.partition).await?;
            let storage = host.tables.storage().clone();
            let page = move |frame: tl_mesh::StreamFrame| {
                let (storage, schema, columns) = (storage.clone(), schema.clone(), columns.clone());
                async move { project(&schema, &columns, &receive(&storage, frame.payload).await?) }
            };
            frames.and_then(page).boxed()
        }
    };
    let pages = if identified { identify(table, pages)? } else { pages };
    let measured = stream::unfold((pages, host.metrics.clone()), |(mut pages, metrics)| async move {
        let page = metrics.transfer(pages.next()).await?;
        page.iter().for_each(|page| metrics.record_bytes_in(visible_bytes(page) as u64));
        Some((page, (pages, metrics)))
    });
    Ok(measured.boxed())
}

/// Append the identities of consecutive table rows.
fn identify(table: &InputTable, pages: Pages) -> Result<Pages> {
    let known = table.provenance.as_ref().zip(table.first_row());
    let (provenance, mut next) =
        known.ok_or_else(|| invalid("a query reads the identity of rows that came without one"))?;
    let identities = provenance.identities.clone();
    let mut append = move |page: RecordBatch| {
        let rows = next..next + page.num_rows() as u64;
        next = rows.end;
        let named = identities.page(rows)?;
        let names = named.schema_ref().fields().iter().map(|field| field.name().as_str());
        if named.num_rows() != page.num_rows() || names.ne(tl_graph::ROW_COLUMNS.map(|(name, _)| name)) {
            return Err(invalid("the identities do not fit the rows of the input"));
        }
        let fields = [page.schema_ref(), named.schema_ref()].map(|schema| schema.fields().iter().cloned());
        let fields: Vec<_> = fields.into_iter().flatten().collect();
        let columns = page.columns().iter().chain(named.columns()).cloned().collect();
        RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns).map_err(runtime)
    };
    Ok(pages.map(move |page| append(page?)).boxed())
}

async fn receive(storage: &KernelStorage, payload: PayloadRef) -> Result<RecordBatch> {
    match payload {
        PayloadRef::Batch(batch) => Ok(batch),
        PayloadRef::StoredBatch(extent) => {
            let data = storage.read(&[extent]).await?.pop().unwrap_or_default();
            decode_ipc(data)
        }
        PayloadRef::Cuda(_) => Err(invalid("rows in GPU memory go straight to an operator on this host")),
        PayloadRef::Bytes(_) | PayloadRef::Stored(_) => Err(invalid("expected rows from the shuffle")),
    }
}

/// Decode an Arrow stream with one batch.
pub(super) fn decode_ipc(data: Bytes) -> Result<RecordBatch> {
    let batch = StreamDecoder::new().decode(&mut Buffer::from(data)).map_err(runtime)?;
    batch.ok_or_else(|| runtime("an Arrow stream holds no batch"))
}

/// `columns` of a page that has all columns of `schema`.
pub(super) fn project(schema: &Schema, columns: &[usize], page: &RecordBatch) -> Result<RecordBatch> {
    if columns.is_empty() {
        return count_batch(page.num_rows());
    }
    if page.num_columns() != schema.len() {
        return Err(invalid("a page has other columns than its table"));
    }
    project_batch(schema, columns, columns.iter().map(|&index| page.column(index).clone()).collect())
}

/// Columns to read for `columns`. The length of a block is only known from one of its columns.
pub(super) fn stored_columns(columns: &[usize]) -> &[usize] {
    if columns.is_empty() { &[0] } else { columns }
}

fn extents(
    storage: KernelStorage,
    all: &[Extent],
    schema: Schema,
    columns: Vec<usize>,
    prefetched: Option<Prefetched>,
) -> Result<Pages> {
    if schema.is_empty() || !all.len().is_multiple_of(schema.len()) {
        return Err(invalid("the input chunks do not form whole blocks"));
    }
    // Windows of several blocks, so that small ones do not cost a request each.
    let (mut windows, mut bytes) = (vec![Vec::new()], 0);
    for (block, chunks) in all.chunks(schema.len()).enumerate() {
        let picked: Vec<_> = stored_columns(&columns)
            .iter()
            .map(|&column| (block * schema.len() + column, chunks[column].clone()))
            .collect();
        let size: u64 = picked.iter().map(|(_, extent)| extent.len).sum();
        if windows
            .last()
            .is_some_and(|w| !w.is_empty() && (bytes + size > WINDOW_BYTES || w.len() >= WINDOW_BLOCKS))
        {
            windows.push(Vec::new());
            bytes = 0;
        }
        bytes += size;
        windows.last_mut().into_iter().for_each(|window| window.push(picked.clone()));
    }
    let context = Arc::new((storage, schema, columns, prefetched));
    let read = move |window: Vec<Vec<(usize, Extent)>>| {
        let context = context.clone();
        async move {
            let (storage, schema, columns, prefetched) = &*context;
            let chunks: Vec<_> = window.iter().flatten().collect();
            let known = |index: &usize| prefetched.as_ref().and_then(|found| found.get(index)).cloned();
            let missing: Vec<_> =
                chunks.iter().filter(|(index, _)| known(index).is_none()).map(|(_, e)| e.clone()).collect();
            let mut read = storage.read(&missing).await?.into_iter();
            let data: Option<Vec<_>> =
                chunks.iter().map(|(index, _)| known(index).or_else(|| read.next())).collect();
            let data = data.ok_or_else(|| runtime("the store returned too few chunks"))?;
            let decoded = try_join_all(data.into_iter().map(|data| async move {
                // Decoding is computation, and other cores can do it.
                tokio::spawn(decode_column(data)).await.map_err(runtime)?
            }));
            let arrays = decoded.await?;
            let blocks = arrays.chunks(stored_columns(columns).len());
            let pages = blocks.map(|block| page(schema, columns, block)).collect::<Vec<_>>();
            Ok::<_, tl_core::Error>(stream::iter(pages))
        }
    };
    Ok(stream::iter(windows).map(read).buffered(WINDOWS_AHEAD).try_flatten().boxed())
}

fn page(schema: &Schema, columns: &[usize], block: &[ArrayRef]) -> Result<RecordBatch> {
    let rows = block.first().map_or(0, |array| array.len());
    if block.iter().any(|array| array.len() != rows) {
        return Err(invalid("the columns of an input block have different lengths"));
    }
    if columns.is_empty() { count_batch(rows) } else { project_batch(schema, columns, block.to_vec()) }
}
