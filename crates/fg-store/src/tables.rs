//! Lance tables. Every file is a Lance file with an id the coordinator assigned (never 0) and its
//! key-map run in a Lance global buffer, so writing the run costs no extra PUT. Fragments are
//! `data/f<id>.lance`, cell runs `data/c<id>.lance`; the catalog head is the visible version.
//! Updates and literal sync re-insert rows into a new fragment and carry their cells there as one
//! run, in the same version as the delete (`commit::reinsert`).

use crate::Ctx;
use crate::catalog::Catalog;
use crate::cellrun_io::write_lance;
use crate::objstore::Store;
use crate::overlay::{self, Columns, OverlayTable, df_error};
use arrow_array::{Array, ArrayRef, BooleanArray, ListArray, RecordBatch, cast::AsArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use fg_model::formats::{self, Row};
use fg_model::ids::{Domain, FileId, JobId, Key, Pos, RowAddr, TableId, pos_type};
use fg_model::part::{MapKind, TailRun};
use fg_model::record::{File, Recipe};
use fg_model::{Error, Result};
use futures::future::try_join_all;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use lance::deps::datafusion::arrow::compute::{cast, concat_batches, filter_record_batch};
use lance::deps::datafusion::prelude::SessionContext;
use lance::deps::datafusion::prelude::col;
use lance::deps::datafusion::scalar::ScalarValue;
use lance::table::format::Fragment;
use lance_core::cache::LanceCache;
use lance_core::utils::deletion::DeletionVector;
use lance_encoding::decoder::FilterExpression;
use lance_file::reader::{FileReader, FileReaderOptions};
use lance_file::version::ConcreteFileVersion;
use lance_io::ReadBatchParams;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_io::utils::CachedFileSize;
use lance_table::io::deletion::read_deletion_file;
use object_store::path::Path;
use std::ops::Range;
use std::sync::Arc;

pub use crate::commit::{Carry, Change, Reinsert, commit, commit_with, reinsert, rename_field};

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
    /// Its other key-map runs (`index:<t>.<col>`, 1→N cache runs), stored as `files.extra`.
    pub extra: Vec<fg_model::part::TailRun>,
    pub rows: u64,
    pub size: u64,
    pub schema: SchemaRef,
}

impl FileRef {
    /// The computed column of a cell run.
    pub fn column(&self) -> Option<String> {
        match &self.kind {
            FileKind::Fragment => None,
            FileKind::Cells { column, .. } => Some(column.clone()),
        }
    }

    pub fn op_key(&self) -> Option<Key> {
        match &self.kind {
            FileKind::Fragment => None,
            FileKind::Cells { op_key, .. } => Some(*op_key),
        }
    }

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
    write_indexed(store, t, id, rows, &[])
}

/// `write_fragment`, with an `index:` run per column of `index` (the table's `index=`) after the
/// `_id` run in the tail (`FileRef.extra`).
pub fn write_indexed(
    store: &Store,
    t: TableId,
    id: FileId,
    rows: &RecordBatch,
    index: &[String],
) -> impl Future<Output = Result<FileRef>> + use<> {
    let (store, rows, index) = (store.clone(), rows.clone(), index.to_vec());
    async move {
        if id.0 == 0 {
            return Err(Error::Invalid("fragment id 0 is Lance's to assign".into()));
        }
        let rows = normalize(&rows)?;
        let column =
            |c: &str| rows.column_by_name(c).ok_or_else(|| Error::Invalid(format!("rows without {c}")));
        let keys = id_keys(column("_id")?)?.into_iter().zip(0..);
        let mut run: Vec<(Key, Row)> = keys.map(|(k, row)| (k, Row { file: id, row })).collect();
        run.sort_by_key(|e| e.0);
        run.dedup_by_key(|e| e.0);
        let mut tail = formats::encode(&run)?;
        let id_len = tail.len();
        // Each index run: its column and its bytes in `tail`; postings come before it.
        let mut runs = vec![];
        for c in &index {
            let (bytes, start) = crate::index::encode(column(c)?, id)?;
            runs.push((c.clone(), tail.len() + start..tail.len() + bytes.len()));
            tail.extend(bytes);
        }
        let path = file_path(&store, t, &format!("f{}", id.0));
        let (whole, size) = write_lance(&store, path.clone(), &rows, &tail).await?;
        crate::keymap::remember::<Row>(&store, &path, whole.start, &tail[..id_len])?;
        let at = |r: Range<usize>| whole.start + r.start as u64..whole.start + r.end as u64;
        let index = |(column, r)| TailRun { map: MapKind::Index { table: t, column }, range: at(r) };
        let (id_run, extra) = (at(0..id_len), runs.into_iter().map(index).collect());
        let (kind, n) = (FileKind::Fragment, rows.num_rows() as u64);
        Ok(FileRef { id, kind, path, tail: id_run, extra, rows: n, size, schema: rows.schema() })
    }
}

/// Every visible row of `t` at its head, in `_pos` order, `_id` first, with the recipe overlay.
pub async fn scan(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let table = OverlayTable::open(store, catalog, t, None, &[]).await?;
    let df = SessionContext::new().read_table(Arc::new(table)).map_err(df_error)?;
    let df = df.sort_by(vec![col("_pos")]).map_err(df_error)?;
    Ok(df.execute_stream().await.map_err(df_error)?.map_err(df_error).boxed())
}

/// The visible rows of fragment `fragment` of `t` at Lance version `lance`, in `_pos` order: every
/// column, the computed ones overlaid from the committed `files` under the current `recipes` as
/// SQL reads them, then the row addresses (`_rowaddr`); only `columns` of them when given. It needs
/// no catalog: a lease carries the rest.
pub async fn fragment_rows(
    store: &Store,
    t: TableId,
    lance: u64,
    fragment: FileId,
    files: Vec<File>,
    recipes: Vec<Recipe>,
    columns: Option<&[String]>,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let columns = columns.map_or(Columns::All, Columns::Named);
    OverlayTable::new(store, t, Some(lance), files, recipes).await?.read(fragment, columns, None).await
}

/// The visible rows of `t` at its head whose `_id` is one of `ids`, data columns, then `_rowaddr`;
/// `None` before the first version. No `_id` column is scanned: the fragments' `_id` runs are
/// probed in one parallel round, then the rows are taken in parallel.
pub async fn by_id(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    ids: &[&str],
) -> Result<Option<RecordBatch>> {
    if catalog.head(t).await?.is_none() {
        return Ok(None);
    }
    let table = OverlayTable::open(store, catalog, t, None, &[]).await?;
    let ids = ids.iter().map(|s| ScalarValue::Utf8(Some(s.to_string()))).collect();
    let found = table.find("_id", ids).await?;
    let table = &table;
    let read = found.into_iter().map(|(id, rows)| async move {
        table.read(id, Columns::Data, rows).await?.try_collect::<Vec<_>>().await
    });
    let batches: Vec<RecordBatch> = try_join_all(read).await?.into_iter().flatten().collect();
    match batches.first() {
        Some(b) => Ok(Some(concat_batches(&b.schema(), &batches)?)),
        None => Ok(Some(RecordBatch::new_empty(Arc::new(Schema::empty())))),
    }
}

/// The Lance version under catalog version `v` of `t` (O-D1: a round of cell runs only moves the
/// catalog version; versions before O-D1 record none and are their own), and the job of each
/// version that committed a fragment live at `v` (`_job`).
pub(crate) async fn lance_version(catalog: &Catalog, t: TableId, v: u64) -> Result<(u64, Jobs)> {
    let sql = "SELECT version, lance, job FROM versions WHERE table_id = $1 AND (version = $2
        OR job IS NOT NULL AND version IN (SELECT version FROM files WHERE table_id = $1 AND id = fragment
        AND version <= $2 AND (retired IS NULL OR retired > $2)))";
    let rows = crate::catalog::on!(catalog, p => {
        sqlx::query_as::<_, (i64, i64, Option<JobId>)>(sql).bind(t).bind(v as i64).fetch_all(p).await
    });
    let rows = rows.ctx("catalog")?;
    let lance = rows.iter().find(|r| r.0 as u64 == v).map(|r| r.1 as u64).filter(|l| *l > 0);
    Ok((lance.unwrap_or(v), rows.into_iter().filter_map(|(v, _, job)| Some((v as u64, job?))).collect()))
}

/// The job that committed each version, for the versions that have one.
pub(crate) type Jobs = std::collections::BTreeMap<u64, JobId>;

/// The visible rows of `t` at its head with their addresses (`_rowaddr`), data columns only, in
/// fragment order; for literal sync, which compares the whole table.
pub async fn addressed(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let Some(v) = catalog.head(t).await? else { return Ok(futures::stream::empty().boxed()) };
    let ds = store.dataset(t, lance_version(catalog, t, v).await?.0).await?;
    let rows = ds.scan().with_row_address().try_into_stream().await.ctx("scan")?;
    Ok(rows.map_err(|e| Error::Failed(format!("scan: {e}"))).boxed())
}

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

/// Rows of `t` by address at Lance version `v`, in the order given, data columns `columns`
/// only: Z-set −1 rows and `by=` routing.
pub async fn take(
    store: &Store,
    t: TableId,
    v: u64,
    rows: &[RowAddr],
    columns: &[&str],
) -> Result<RecordBatch> {
    let ds = store.dataset(t, v).await?;
    let projection = ds.schema().project(columns).ctx("take")?;
    let addrs: Vec<u64> = rows.iter().map(|a| u64::from(*a)).collect();
    ds.take_rows(&addrs, projection).await.ctx("take")
}

/// The committed rows of `t` at Lance version `v` after position `after`, in `_pos` order, data
/// columns `columns`, `_rowaddr` among them when asked (`_pos` is added when missing): what a feed
/// replays.
pub async fn scan_after(
    store: &Store,
    t: TableId,
    v: u64,
    after: Option<&Pos>,
    columns: &[&str],
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let ctx = SessionContext::new();
    let table = overlay::OverlayTable::new(store, t, Some(v), vec![], vec![]).await?.with_addr();
    let mut columns: Vec<_> = columns.iter().map(|c| lance::deps::datafusion::prelude::col(*c)).collect();
    if !columns.iter().any(|c| c.schema_name().to_string() == "_pos") {
        columns.push(lance::deps::datafusion::prelude::col("_pos"));
    }
    let df = ctx.read_table(Arc::new(table)).ctx("scan")?.select(columns).ctx("scan")?;
    let df = df.sort_by(vec![lance::deps::datafusion::prelude::col("_pos")]).ctx("scan")?;
    let rows = df.execute_stream().await.ctx("scan")?.map_err(|e| Error::Failed(e.to_string()));
    let after = after.cloned();
    let later = move |b: RecordBatch| {
        let Some(after) = &after else { return Ok(b) };
        let pos = Pos::from_arrow(b.column_by_name("_pos").expect("selected").as_list::<i32>())?;
        let keep = BooleanArray::from_iter(pos.iter().map(|p| Some(p > after)));
        Ok(filter_record_batch(&b, &keep)?)
    };
    Ok(rows.and_then(move |b| futures::future::ready(later(b))).boxed())
}

/// What changed between two Lance versions of a table (F4): the rows deleted, each with its
/// address and `_pos`, and the fragments added. Cell runs are not in Lance manifests (O-D1): the
/// catalog `files` (`LeaseState.files`) name them.
#[derive(Debug, Default)]
pub struct VersionDiff {
    pub deleted: Vec<(RowAddr, Pos)>,
    pub added: Vec<FileId>,
}

pub async fn version_diff(store: &Store, t: TableId, from: u64, to: u64) -> Result<VersionDiff> {
    let (old, new) = futures::try_join!(store.dataset(t, from), store.dataset(t, to))?;
    let ids = |ds: &lance::Dataset| ds.fragments().iter().map(|f| f.id).collect::<Vec<_>>();
    let (before, now) = (ids(&old), ids(&new));
    let added = now.iter().filter(|f| !before.contains(f)).map(|f| FileId(*f)).collect();
    let deleted = |dv: Option<Arc<DeletionVector>>| {
        dv.map(|dv| dv.to_sorted_iter().collect::<Vec<u32>>()).unwrap_or_default()
    };
    let gone = old.get_fragments().into_iter().map(|f| {
        let new = new.get_fragment(f.id());
        async move {
            let before = deleted(f.get_deletion_vector().await.ctx("diff")?);
            let after = match new {
                Some(g) => deleted(g.get_deletion_vector().await.ctx("diff")?),
                None => (0..f.physical_rows().await.ctx("diff")? as u32).collect(),
            };
            let addr = move |o: u32| u64::from(RowAddr::new(FileId(f.id() as u64), o));
            Ok::<_, Error>(after.into_iter().filter(move |o| before.binary_search(o).is_err()).map(addr))
        }
    });
    let gone: Vec<u64> = futures::future::try_join_all(gone).await?.into_iter().flatten().collect();
    let mut diff = VersionDiff { added, ..Default::default() };
    if !gone.is_empty() {
        let projection = old.schema().project(&["_pos"]).ctx("diff")?;
        let batch = old.take_rows(&gone, projection).await.ctx("diff")?;
        let pos = Pos::from_arrow(batch.column(0).as_list::<i32>())?;
        let addrs = gone.into_iter().map(|a| RowAddr::new(FileId(a >> 32), a as u32));
        diff.deleted = addrs.zip(pos).collect();
    }
    Ok(diff)
}

#[cfg(test)]
#[path = "tests/tables.rs"]
mod tests;
