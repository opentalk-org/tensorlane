//! Lance tables. Every file is a Lance file with an id the coordinator assigned (never 0) and its
//! key-map run in a Lance global buffer, so writing the run costs no extra PUT. Fragments are
//! `data/f<id>.lance`, cell runs `data/c<id>.lance`; the catalog head is the visible version.
//! Updates and literal sync re-insert rows into a new fragment and carry their cells there as one
//! run, in the same version as the delete (`commit::reinsert`).

use crate::Ctx;
use crate::catalog::{COUNTER, Catalog, i, now, on};
use crate::cellrun_io::write_lance;
use crate::objstore::Store;
use crate::overlay::{Columns, OverlayTable, PLAIN, df_error};
pub use crate::{
    lancefile::deleted, lancefile::fragment_file, lancefile::hold_manifests, lancefile::manifest_files,
    overlaid::accepted, overlay::addressed_provider, overlay::fragment_schema, overlay::id_addrs,
};
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, cast::AsArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use fg_model::formats::{self, CellRun, Loc, Row};
use fg_model::ids::{Domain, FileId, Key, TableId, pos_type};
use fg_model::part::{MapKind, TailRun};
use fg_model::record::{File, Recipe, Table, TableKind};
use fg_model::{Error, Result};
use futures::future::try_join_all;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use lance::deps::datafusion::arrow::compute::{cast, concat_batches};
use lance::deps::datafusion::catalog::TableProvider;
use lance::deps::datafusion::prelude::SessionContext;
use lance::deps::datafusion::prelude::col;
use lance::deps::datafusion::scalar::ScalarValue;
use lance_file::version::ConcreteFileVersion;
use lance_io::ReadBatchParams;
use object_store::path::Path;
use sqlx::{query, query_as};
use std::ops::Range;
use std::sync::Arc;

pub use crate::commit::{Change, commit, commit_with};
pub use crate::compact::{Carry, Reinsert, Reshape, reinsert, rename_field, retype, rewrite_all, widen_ids};
pub(crate) use crate::lancefile::{deletions, open, read, read_columns, read_file};
pub use crate::stage::{Base, Bases, OUTAGE, Staged, stage};
pub(crate) use crate::versions::{Jobs, lance_version};
pub use crate::versions::{VersionDiff, addressed, scan_after, take, version_diff};

/// The Lance file version of every file fieldgraph writes.
pub(crate) const VERSION: ConcreteFileVersion = ConcreteFileVersion::V2_2;

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum FileKind {
    Fragment,
    /// A cell run of `column` under `op_key` on `fragment`, with `failed` failed cells; `whole`: its
    /// lease's last of the fragment, every row of which got a cell that did not fail.
    Cells {
        fragment: FileId,
        column: String,
        op_key: Key,
        failed: u64,
        whole: bool,
        /// The recipe its coverage holds, when its writer read streams (K19 `recipe_at`).
        recipe: Option<Key>,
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
    let item = Arc::new(Field::new_list_field(DataType::Int64, true));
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
    write_children(store, t, id, rows, (&[], &[]), Key::default(), &[])
}

/// `write_fragment`, with an `index:` run per column of `index.0` (the table's `index=`); a
/// computed one's values are the cells of `index.1` (runs on fragment `id`).
pub fn write_indexed(
    store: &Store,
    t: TableId,
    id: FileId,
    rows: &RecordBatch,
    index: (&[String], &[CellRun]),
) -> impl Future<Output = Result<FileRef>> + use<> {
    write_children(store, t, id, rows, index, Key::default(), &[])
}

/// `write_indexed`, whose rows are the children of 1→N calls of op `op_key`: `calls` holds each
/// call's cell key, first row and child count, written as a `cache:<op>` run (`Loc` entries).
/// After the `_id` run, the tail holds the index runs, then the cache run (`FileRef.extra`).
pub fn write_children(
    store: &Store,
    t: TableId,
    id: FileId,
    rows: &RecordBatch,
    (index, cells): (&[String], &[CellRun]),
    op_key: Key,
    calls: &[(Key, u32, u32)],
) -> impl Future<Output = Result<FileRef>> + use<> {
    let (store, rows, index) = (store.clone(), rows.clone(), index.to_vec());
    let cells: Vec<CellRun> = cells.iter().filter(|r| index.contains(&r.column)).cloned().collect();
    let mut cache: Vec<(Key, Loc)> = calls.iter().map(|&(k, row, n)| (k, Loc { file: id, row, n })).collect();
    cache.sort_by_key(|e| e.0);
    cache.dedup_by_key(|e| e.0);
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
            let all: Vec<u32> = (0..rows.num_rows() as u32).collect();
            let mut parts: Vec<(&dyn Array, &[u32])> = vec![];
            cells.iter().filter(|r| &r.column == c).for_each(|r| parts.push((r.values.as_ref(), &r.offsets)));
            if parts.is_empty() || rows.column_by_name(c).is_some() {
                parts.push((column(c)?.as_ref(), &all));
            }
            let (bytes, start) = crate::index::encode(&parts, id)?;
            runs.push((c.clone(), tail.len() + start..tail.len() + bytes.len()));
            tail.extend(bytes);
        }
        let mut maps: Vec<(MapKind, Range<usize>)> =
            runs.into_iter().map(|(column, r)| (MapKind::Index { table: t, column }, r)).collect();
        if !cache.is_empty() {
            let bytes = formats::encode(&cache)?;
            maps.push((MapKind::Cache(op_key), tail.len()..tail.len() + bytes.len()));
            tail.extend(bytes);
        }
        let path = file_path(&store, t, &format!("f{}", id.0));
        let (whole, size) = write_lance(&store, path.clone(), &rows, &tail).await?;
        crate::keymap::remember::<Row>(&store, &path, whole.start, &tail[..id_len])?;
        let at = |r: Range<usize>| whole.start + r.start as u64..whole.start + r.end as u64;
        let extra = maps.into_iter().map(|(map, r)| TailRun { map, range: at(r) }).collect();
        let id_run = at(0..id_len);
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
    (recipes, keeps): (Vec<Recipe>, &std::collections::BTreeMap<Key, Vec<Key>>),
    columns: Option<&[String]>,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    crate::local::read_small(store, fragment, &files);
    let table = OverlayTable::new(store, t, Some(lance), files, recipes, (keeps, PLAIN.1)).await?;
    table.read(fragment, columns.map_or(Columns::All, Columns::Named), None).await
}

/// The children of a 1→N cache hit `loc` in fragment `f` (`keymap::cache_runs`): every column.
pub async fn children(store: &Store, f: &File, loc: Loc) -> Result<RecordBatch> {
    let path = file_path(store, f.table_id, &format!("f{}", f.id.0));
    let rows = loc.row as usize..(loc.row + loc.n) as usize;
    read_file(store, &path, f.size, ReadBatchParams::Range(rows)).await
}

/// Table `t` at Lance version `lance` (`None` before its first commit) as SQL reads it, from the
/// committed `files`, current `recipes` and `declared` fields a lease carries: a view's fixed side.
/// `_job` reads null.
pub async fn provider(
    store: &Store,
    t: TableId,
    lance: Option<u64>,
    files: Vec<File>,
    recipes: Vec<Recipe>,
    declared: &std::collections::BTreeMap<String, String>,
) -> Result<Arc<dyn TableProvider>> {
    Ok(Arc::new(OverlayTable::new(store, t, lance, files, recipes, (PLAIN.0, declared)).await?))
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
    let found = table.find("_id", crate::index::Lookup::Values(ids)).await?;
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

#[cfg(test)]
#[path = "tests/tables.rs"]
mod tests;

/// The catalog counter of table `t`'s position blocks.
pub fn block_counter(t: TableId) -> String {
    format!("blocks/{}", t.0)
}

/// A table, and the `block_counter` values reserved when the call created it.
pub type Made = (TableId, Option<Range<u64>>);

impl Catalog {
    /// Tables `names` of `kind`, the missing ones created in one transaction, which also reserves
    /// the first `block` values of each one's `block_counter`.
    pub async fn tables_of(&self, names: &[&str], kind: TableKind, block: u64) -> Result<Vec<Made>> {
        let mut ids = vec![];
        for name in names {
            let sql = "SELECT * FROM tables WHERE name = $1 AND dropped IS NULL";
            let row = on!(self, p => query_as::<_, Table>(sql).bind(name).fetch_optional(p).await)
                .ctx("catalog")?;
            if let Some(t) = row.as_ref().filter(|t| t.kind != kind) {
                return Err(Error::Invalid(format!("table {name:?} is {:?}, not {kind:?}", t.kind)));
            }
            ids.push(row.map(|t| (t.id, None)));
        }
        let missing: Vec<&str> =
            names.iter().zip(&ids).filter(|(_, id)| id.is_none()).map(|(n, _)| *n).collect();
        if missing.is_empty() {
            return Ok(ids.into_iter().flatten().collect());
        }
        let sql = "INSERT INTO tables (id, name, kind, defined) VALUES ($1, $2, $3, $4)";
        let made: Vec<_> = on!(self, p => {
            let mut tx = p.begin().await.ctx("catalog")?;
            let n = i(missing.len() as u64);
            let (end,) = query_as::<_, (i64,)>(COUNTER).bind("tables").bind(n).fetch_one(&mut *tx).await.ctx("catalog")?;
            let mut made = vec![];
            for (id, name) in (end - n..end).map(|id| TableId(id as u64)).zip(&missing) {
                query(sql).bind(id).bind(*name).bind(kind).bind(now()).execute(&mut *tx).await.ctx("catalog")?;
                let (end,) = query_as::<_, (i64,)>(COUNTER).bind(block_counter(id)).bind(i(block)).fetch_one(&mut *tx).await.ctx("catalog")?;
                made.push((id, (block > 0).then(|| end as u64 - block..end as u64)));
            }
            tx.commit().await.ctx("catalog")?;
            Ok::<_, Error>(made)
        })?;
        let mut made = made.into_iter();
        Ok(ids.into_iter().map(|id| id.unwrap_or_else(|| made.next().expect("one per missing"))).collect())
    }
}
