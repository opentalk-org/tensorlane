//! Lance tables. Every file is a Lance file with an id the coordinator assigned (never 0) and its
//! key-map run in a Lance global buffer, so writing the run costs no extra PUT. Fragments are
//! `data/f<id>.lance`, cell runs `data/c<id>.lance`; the catalog head is the visible version.
//! Updates and literal sync re-insert rows into a new fragment and carry their cells there as one
//! run, in the same version as the delete (`commit::reinsert`).

use crate::catalog::Catalog;
use crate::keymap::{self, Run};
use crate::objstore::{Sink, Store};
use crate::{Ctx, overlay};
use arrow_array::{
    Array, ArrayRef, ListArray, RecordBatch, StringArray, UInt32Array, UInt64Array, cast::AsArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use bytes::Bytes;
use fg_model::formats::{self, Row};
use fg_model::ids::{Domain, FileId, Key, Pos, RowAddr, TableId, pos_type};
use fg_model::record::{File, Recipe};
use fg_model::{Error, Result};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use lance::deps::datafusion::arrow::compute::{cast, concat_batches};
use lance::deps::datafusion::prelude::SessionContext;
use lance::table::format::Fragment;
use lance_core::cache::LanceCache;
use lance_core::utils::deletion::DeletionVector;
use lance_encoding::decoder::FilterExpression;
use lance_file::reader::{FileReader, FileReaderOptions};
use lance_file::version::ConcreteFileVersion;
use lance_io::ReadBatchParams;
use lance_io::object_writer::WriteResult;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_io::utils::CachedFileSize;
use lance_table::io::deletion::read_deletion_file;
use object_store::path::Path;
use std::collections::BTreeMap;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

pub use crate::commit::{Carry, Change, Reinsert, commit, reinsert};

/// The Lance file version of every file fieldgraph writes.
pub(crate) const VERSION: ConcreteFileVersion = ConcreteFileVersion::V2_2;

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum FileKind {
    Fragment,
    /// A cell run of `column` under `op_key` on `fragment`, with `failed` failed cells.
    Cells {
        fragment: FileId,
        column: String,
        op_key: Key,
        failed: u64,
    },
}

/// A written, not yet committed, file.
#[derive(Clone, Debug)]
pub struct FileRef {
    pub id: FileId,
    pub kind: FileKind,
    pub path: Path,
    /// The bytes of its key-map run.
    pub tail: Range<u64>,
    pub rows: u64,
    pub size: u64,
    pub schema: SchemaRef,
}

impl FileRef {
    /// The fragment whose rows the file holds or annotates.
    pub fn fragment(&self) -> FileId {
        match &self.kind {
            FileKind::Fragment => self.id,
            FileKind::Cells { fragment, .. } => *fragment,
        }
    }
}

pub fn file_path(store: &Store, t: TableId, name: &str) -> Path {
    Path::from(format!("{}/data/{name}.lance", store.table_path(t)))
}

/// A Lance object writer that uploads the whole file at shutdown with the store's put policy.
/// Lance's writer over a `Sink`. Lance writes through `AsyncWrite` and awaits `tell`, so bytes
/// gather in `pending` and go to the sink at each `tell` and at shutdown.
struct Upload {
    sink: Option<Sink>,
    pending: Vec<u8>,
}

impl tokio::io::AsyncWrite for Upload {
    fn poll_write(mut self: Pin<&mut Self>, _: &mut Context, b: &[u8]) -> Poll<std::io::Result<usize>> {
        self.pending.extend_from_slice(b);
        Poll::Ready(Ok(b.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[async_trait]
impl lance_io::traits::Writer for Upload {
    async fn tell(&mut self) -> lance::Result<usize> {
        let sink = self.sink.as_mut().expect("tell before shutdown");
        sink.write(&std::mem::take(&mut self.pending)).await.map_err(|e| lance::Error::io(e.to_string()))?;
        Ok(sink.len() as usize)
    }
    async fn shutdown(&mut self) -> lance::Result<WriteResult> {
        self.tell().await?;
        let size = self.sink.take().expect("one shutdown").finish().await;
        let size = size.map_err(|e| lance::Error::io(e.to_string()))? as usize;
        Ok(WriteResult { size, e_tag: None })
    }
}

/// Writes `batch` as a Lance file at `path` with `tail` in a global buffer.
pub(crate) async fn write_lance(
    store: &Store,
    path: Path,
    batch: &RecordBatch,
    tail: &[u8],
) -> Result<(Range<u64>, u64)> {
    let schema = lance::datatypes::Schema::try_from(batch.schema().as_ref()).ctx("schema")?;
    let upload = Upload { sink: Some(store.sink(path)), pending: vec![] };
    let options = Default::default();
    let mut w =
        lance_file::versions::create_writer(VERSION, Box::new(upload), schema, options).ctx("write")?;
    w.write_batch(batch).await.ctx("write")?;
    let start = w.tell().await.ctx("write")?;
    w.add_global_buffer(Bytes::copy_from_slice(tail)).await.ctx("write")?;
    let size = w.finish().await.ctx("write")?.size_bytes;
    Ok((start..start + tail.len() as u64, size))
}

/// The `_id` key of each value of an `_id` column: its text form, hashed.
pub fn id_keys(ids: &dyn Array) -> Result<Vec<Key>> {
    let text = cast(ids, &DataType::Utf8)?;
    let key = |v: Option<&str>| v.map(|v| Key::derive(Domain::Id, &[v.as_bytes()]));
    let keys = text.as_string::<i32>().iter().map(key).collect::<Option<Vec<_>>>();
    keys.ok_or_else(|| Error::Invalid("_id is null".into()))
}

/// `_pos` as `pos_type()`, whatever its list field.
fn normalize(batch: &RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    let Ok(i) = schema.index_of("_pos") else {
        return Ok(batch.clone());
    };
    let list =
        batch.column(i).as_list_opt::<i32>().ok_or_else(|| Error::Invalid("_pos is not a list".into()))?;
    let item = Arc::new(Field::new_list_field(DataType::Int64, false));
    let (_, offsets, values, nulls) = list.clone().into_parts();
    let list: ArrayRef = Arc::new(ListArray::try_new(item, offsets, values, nulls)?);
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    fields[i] = Field::new("_pos", pos_type(), false);
    let mut columns = batch.columns().to_vec();
    columns[i] = list;
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// Writes rows `(_id, _pos, ...)`, in `_pos` order, as fragment `id` of `t`, with its `_id` run.
/// The future holds its own handles, not `rows`.
pub fn write_fragment(
    store: &Store,
    t: TableId,
    id: FileId,
    rows: &RecordBatch,
) -> impl Future<Output = Result<FileRef>> + use<> {
    let (store, rows) = (store.clone(), rows.clone());
    async move {
        if id.0 == 0 {
            return Err(Error::Invalid("fragment id 0 is Lance's to assign".into()));
        }
        let rows = normalize(&rows)?;
        let ids = rows.column_by_name("_id").ok_or_else(|| Error::Invalid("rows without _id".into()))?;
        let keys = id_keys(ids)?.into_iter().zip(0..);
        let mut run: Vec<(Key, Row)> = keys.map(|(k, row)| (k, Row { file: id, row })).collect();
        run.sort_by_key(|e| e.0);
        run.dedup_by_key(|e| e.0);
        let path = file_path(&store, t, &format!("f{}", id.0));
        let run = formats::encode(&run)?;
        let (tail, size) = write_lance(&store, path.clone(), &rows, &run).await?;
        crate::keymap::remember::<Row>(&store, &path, tail.start, &run)?;
        let (kind, n) = (FileKind::Fragment, rows.num_rows() as u64);
        Ok(FileRef { id, kind, path, tail, rows: n, size, schema: rows.schema() })
    }
}

/// Every visible row of `t` at its head, in `_pos` order, `_id` first, with the recipe overlay.
pub async fn scan(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let ctx = SessionContext::new();
    let table = overlay::OverlayTable::open(store, catalog, t, None).await?;
    let df = ctx.read_table(Arc::new(table)).ctx("scan")?;
    let df = df.sort_by(vec![lance::deps::datafusion::prelude::col("_pos")]).ctx("scan")?;
    let stream = df.execute_stream().await.ctx("scan")?;
    Ok(stream.map_err(|e| Error::Failed(e.to_string())).boxed())
}

/// The visible rows of fragment `fragment` of `t` at `version`, in `_pos` order: every column, the
/// computed ones overlaid from the committed `files` under the current `recipes` as SQL reads them,
/// then the row addresses (`_rowaddr`). It needs no catalog: a lease carries the rest.
pub async fn fragment_rows(
    store: &Store,
    t: TableId,
    version: u64,
    fragment: FileId,
    files: Vec<File>,
    recipes: Vec<Recipe>,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    Ok(overlay::fragment(store, t, version, fragment, files, recipes).await?.boxed())
}

/// The visible rows of `t` at its head with their addresses (`_rowaddr`), data columns only, in
/// fragment order; for literal sync, which compares the whole table.
pub async fn addressed(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let Some(v) = catalog.head(t).await? else { return Ok(futures::stream::empty().boxed()) };
    let ds = store.dataset(t, v).await?;
    let rows = ds.scan().with_row_address().try_into_stream().await.ctx("scan")?;
    Ok(rows.map_err(|e| Error::Failed(format!("scan: {e}"))).boxed())
}

/// The visible rows of `t` at its head whose `_id` is one of `ids`, data columns and `_rowaddr`,
/// by fragment; `None` before the first version. Each id is probed in the fragments' `_id`
/// key-map runs, newest first, and only the rows found are read: no `_id` column is scanned.
pub async fn by_id(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    ids: &[&str],
) -> Result<Option<RecordBatch>> {
    let Some(v) = catalog.head(t).await? else { return Ok(None) };
    let manifest = store.manifest(t, v).await?;
    let fragment = |id: FileId| manifest.fragments.iter().find(|f| f.id == id.0);
    let files = catalog.files(t, v).await?;
    let runs = files.iter().rev().filter(|f| f.id == f.fragment && fragment(f.id).is_some());
    let run =
        |f: &File| Run { path: file_path(store, t, &format!("f{}", f.id.0)), tail: f.tail_start..f.tail_end };
    let runs: Vec<Run> = runs.map(run).collect();
    let keys = id_keys(&StringArray::from_iter_values(ids))?;
    let mut found: BTreeMap<FileId, Vec<u32>> = BTreeMap::new();
    for row in keymap::lookup::<Row>(store, &runs, &keys).await?.into_iter().flatten() {
        found.entry(row.file).or_default().push(row.row);
    }
    let mut batches = vec![];
    for (id, mut offsets) in found {
        let deleted = deletions(store, t, fragment(id).expect("probed runs are live")).await?;
        offsets.retain(|o| !deleted.as_ref().is_some_and(|d| d.contains(*o)));
        offsets.sort();
        if offsets.is_empty() {
            continue;
        }
        let path = file_path(store, t, &format!("f{}", id.0));
        let rows =
            read_file(store, &path, ReadBatchParams::Indices(UInt32Array::from(offsets.clone()))).await?;
        let addr = offsets.iter().map(|o| u64::from(RowAddr::new(id, *o)));
        let mut columns: Vec<(String, ArrayRef)> = rows
            .schema()
            .fields()
            .iter()
            .zip(rows.columns())
            .map(|(f, c)| (f.name().clone(), c.clone()))
            .collect();
        columns.push(("_rowaddr".into(), Arc::new(UInt64Array::from_iter_values(addr))));
        batches.push(RecordBatch::try_from_iter(columns)?);
    }
    match batches.first() {
        Some(b) => Ok(Some(concat_batches(&b.schema(), &batches)?)),
        None => Ok(Some(RecordBatch::new_empty(Arc::new(Schema::empty())))),
    }
}

/// The deleted rows of fragment `f` of `t`; inline deletion vectors cost no request.
pub(crate) async fn deletions(store: &Store, t: TableId, f: &Fragment) -> Result<Option<DeletionVector>> {
    let Some(file) = &f.deletion_file else { return Ok(None) };
    let base = Path::from(store.table_path(t));
    Ok(Some(read_deletion_file(f.id, file, &base, store.lance()).await.ctx("deletions")?))
}

/// The rows `params` of the Lance file at `path`, all columns.
pub(crate) async fn read_file(store: &Store, path: &Path, params: ReadBatchParams) -> Result<RecordBatch> {
    let lance = store.lance().clone();
    let config = SchedulerConfig::max_bandwidth(&lance);
    let file =
        ScanScheduler::new(lance, config).open_file(path, &CachedFileSize::unknown()).await.ctx("read")?;
    let options = FileReaderOptions::default();
    let cache = LanceCache::no_cache();
    let reader = FileReader::try_open(file, None, Arc::default(), &cache, options).await.ctx("read")?;
    let stream = reader.read_stream(params, 64 * 1024, 4, FilterExpression::no_filter()).await.ctx("read")?;
    let batches: Vec<RecordBatch> = stream.try_collect().await.ctx("read")?;
    let schema = Arc::new(Schema::from(reader.schema().as_ref()));
    Ok(concat_batches(&schema, &batches)?)
}

/// The rows deleted between versions `from` and `to` of `t`: each address and its `_pos`.
pub async fn diff(store: &Store, t: TableId, from: u64, to: u64) -> Result<Vec<(RowAddr, Pos)>> {
    let (old, new) = (store.dataset(t, from).await?, store.dataset(t, to).await?);
    let mut gone: Vec<u64> = vec![];
    for f in old.get_fragments() {
        let deleted = |dv: Option<Arc<lance_core::utils::deletion::DeletionVector>>| {
            dv.map(|dv| dv.to_sorted_iter().collect::<Vec<u32>>()).unwrap_or_default()
        };
        let before = deleted(f.get_deletion_vector().await.ctx("diff")?);
        let after = match new.get_fragment(f.id()) {
            Some(g) => deleted(g.get_deletion_vector().await.ctx("diff")?),
            None => (0..f.physical_rows().await.ctx("diff")? as u32).collect(),
        };
        let addr = |o: u32| u64::from(RowAddr::new(FileId(f.id() as u64), o));
        gone.extend(after.into_iter().filter(|o| before.binary_search(o).is_err()).map(addr));
    }
    if gone.is_empty() {
        return Ok(vec![]);
    }
    let projection = old.schema().project(&["_pos"]).ctx("diff")?;
    let batch = old.take_rows(&gone, projection).await.ctx("diff")?;
    let pos = Pos::from_arrow(batch.column(0).as_list::<i32>())?;
    let addrs = gone.into_iter().map(|a| RowAddr::new(FileId(a >> 32), a as u32));
    Ok(addrs.zip(pos).collect())
}

/// Rows by address at version `v`: Z-set −1 rows and `by=` routing.
pub async fn take(
    _store: &Store,
    _t: TableId,
    _v: u64,
    _rows: &[RowAddr],
    _columns: &[&str],
) -> Result<RecordBatch> {
    todo!("S-data")
}

/// The committed rows of `t` at `v` after `after`, for feeds.
pub async fn scan_after(
    _store: &Store,
    _t: TableId,
    _v: u64,
    _after: Option<&Pos>,
    _columns: &[&str],
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    todo!("S-data")
}

/// What changed between two versions (F4).
pub struct VersionDiff {
    pub deleted: Vec<(RowAddr, Pos)>,
    pub added: Vec<FileId>,
    pub cells: Vec<FileId>,
}

pub async fn version_diff(_store: &Store, _t: TableId, _from: u64, _to: u64) -> Result<VersionDiff> {
    todo!("S-data")
}

#[cfg(test)]
#[path = "tests/tables.rs"]
mod tests;
