//! Lance tables. Every file is a Lance file with an id the coordinator assigned (never 0) and its
//! key-map run in a Lance global buffer, so writing the run costs no extra PUT. Fragments are
//! `data/f<id>.lance`, cell runs `data/c<id>.lance`; the catalog head is the visible version.
//! Updates and literal sync re-insert rows into a new fragment and carry their cells there as one
//! run, in the same version as the delete (`commit::reinsert`).

use crate::catalog::Catalog;
use crate::objstore::{Sink, Store};
use crate::{Ctx, overlay};
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, cast::AsArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use bytes::Bytes;
use fg_model::formats::{self, Row};
use fg_model::ids::{Domain, FileId, Key, Pos, RowAddr, TableId, pos_type};
use fg_model::{Error, Result};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use lance::deps::datafusion::arrow::compute::cast;
use lance::deps::datafusion::prelude::SessionContext;
use lance_file::version::ConcreteFileVersion;
use lance_io::object_writer::WriteResult;
use object_store::path::Path;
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

/// The visible rows of `t` at its head with their addresses (`_rowaddr`), data columns only, in
/// fragment order, filtered by a Lance SQL predicate; for edits.
pub async fn addressed(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    filter: Option<&str>,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let Some(v) = catalog.head(t).await? else { return Ok(futures::stream::empty().boxed()) };
    let ds = store.dataset(t, v).await?;
    let mut scan = ds.scan();
    if let Some(f) = filter {
        scan.filter(f).ctx("scan")?;
    }
    let rows = scan.with_row_address().try_into_stream().await.ctx("scan")?;
    Ok(rows.map_err(|e| Error::Failed(format!("scan: {e}"))).boxed())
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

#[cfg(test)]
#[path = "tests/tables.rs"]
mod tests;
