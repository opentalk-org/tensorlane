//! Lance tables: fragments `data/f<id>.lance`, cell runs `data/c<id>.lance`, key-map runs in tails.

use crate::Ctx;
use crate::catalog::{COUNTER, Catalog, i, now, on};
use crate::cellrun_io::write_lance;
use crate::objstore::Store;
use crate::overlay::{Columns, OverlayTable, PLAIN, df_error};
pub use crate::{
    lancefile::deleted, lancefile::fragment_file, lancefile::hold_manifests, lancefile::manifest_files,
    local::prefetch, overlaid::accepted, overlay::addressed_provider, overlay::fragment_schema,
    overlay::id_addrs,
};
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, cast::AsArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use fg_model::formats::{self, CellRun, Loc, Row};
use fg_model::ids::{Domain, FileId, Key, Pos, TableId, pos_type};
use fg_model::part::{MapKind, TailRun};
use fg_model::record::{File, Recipe, Table, TableKind};
use fg_model::{Error, Result};
use futures::{StreamExt, TryStreamExt, future::try_join_all, stream::BoxStream};
use lance::deps::datafusion::arrow::compute::{cast, concat_batches};
use lance::deps::datafusion::catalog::TableProvider;
use lance::deps::datafusion::prelude::{SessionContext, col};
use lance::deps::datafusion::scalar::ScalarValue;
use lance_file::version::ConcreteFileVersion;
use lance_io::ReadBatchParams;
use object_store::path::Path;
use sqlx::{query, query_as};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;

pub use crate::commit::{Change, commit, commit_with};
pub use crate::compact::{Carry, Reinsert, Reshape, reinsert, rename_field, retype, rewrite_all};
pub(crate) use crate::lancefile::{deletions, open, read, read_columns, read_file};
pub use crate::stage::{Base, Bases, OUTAGE, Staged, stage};
pub(crate) use crate::versions::{Jobs, lance_version};
pub use crate::versions::{VersionDiff, addressed, scan_after, take, version_diff};

pub(crate) const VERSION: ConcreteFileVersion = ConcreteFileVersion::V2_2;

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum FileKind {
    Fragment,
    Cells { fragment: FileId, column: String, op_key: Key, failed: u64, whole: bool, recipe: Option<Key> },
}

#[derive(Clone, Debug)]
pub struct FileRef {
    pub id: FileId,
    pub kind: FileKind,
    pub path: Path,
    pub tail: Range<u64>,
    pub extra: Vec<TailRun>,
    pub rows: u64,
    pub size: u64,
    pub schema: SchemaRef,
    pub span: Option<(Pos, Pos)>,
}

impl FileRef {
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

pub fn id_keys(ids: &dyn Array) -> Result<Vec<Key>> {
    let text = cast(ids, &DataType::Utf8)?;
    let key = |v: Option<&str>| v.map(|v| Key::derive(Domain::Id, &[v.as_bytes()]));
    text.as_string::<i32>()
        .iter()
        .map(key)
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| Error::Invalid("_id is null".into()))
}

fn normalize(batch: &RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    let Ok(i) = schema.index_of("_pos") else { return Ok(batch.clone()) };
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

pub fn write_fragment(
    store: &Store,
    t: TableId,
    id: FileId,
    rows: &RecordBatch,
) -> impl Future<Output = Result<FileRef>> + use<> {
    write_children(store, t, id, rows, (&[], &[]), Key::default(), &[])
}

pub fn write_indexed(
    store: &Store,
    t: TableId,
    id: FileId,
    rows: &RecordBatch,
    index: (&[String], &[CellRun]),
) -> impl Future<Output = Result<FileRef>> + use<> {
    write_children(store, t, id, rows, index, Key::default(), &[])
}

/// Writes fragment `id` with `_id`, `index:` runs, and optional 1→N `cache:<op>` tail run.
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
        let col = |c: &str| rows.column_by_name(c).ok_or_else(|| Error::Invalid(format!("rows without {c}")));
        let mut run: Vec<_> =
            id_keys(col("_id")?)?.into_iter().zip(0..).map(|(k, row)| (k, Row { file: id, row })).collect();
        run.sort_by_key(|e| e.0);
        run.dedup_by_key(|e| e.0);
        let mut tail = formats::encode(&run)?;
        let id_len = tail.len();
        let mut maps: Vec<(MapKind, Range<usize>)> = vec![];
        for c in &index {
            let all: Vec<u32> = (0..rows.num_rows() as u32).collect();
            let mut parts: Vec<(&dyn Array, &[u32])> = cells
                .iter()
                .filter(|r| &r.column == c)
                .map(|r| (r.values.as_ref(), r.offsets.as_slice()))
                .collect();
            if parts.is_empty() || rows.column_by_name(c).is_some() {
                parts.push((col(c)?.as_ref(), &all));
            }
            let (bytes, start) = crate::index::encode(&parts, id)?;
            maps.push((
                MapKind::Index { table: t, column: c.clone() },
                tail.len() + start..tail.len() + bytes.len(),
            ));
            tail.extend(bytes);
        }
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
        let (kind, n, span) = (FileKind::Fragment, rows.num_rows() as u64, span(&rows)?);
        Ok(FileRef { id, kind, path, tail: at(0..id_len), extra, rows: n, size, schema: rows.schema(), span })
    }
}

fn span(rows: &RecordBatch) -> Result<Option<(Pos, Pos)>> {
    let list = rows.column_by_name("_pos").and_then(|c| c.as_list_opt::<i32>()).filter(|l| !l.is_empty());
    let Some(list) = list else { return Ok(None) };
    let at = |i: usize| Ok::<_, Error>(Pos::from_arrow(&list.slice(i, 1))?.remove(0));
    Ok(Some((at(0)?, at(list.len() - 1)?)))
}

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

pub struct FragmentReader {
    store: Store,
    files: Vec<File>,
    table: OverlayTable,
}

impl FragmentReader {
    pub async fn open(
        store: &Store,
        t: TableId,
        lance: u64,
        files: Vec<File>,
        (recipes, keeps): (Vec<Recipe>, &BTreeMap<Key, Vec<Key>>),
    ) -> Result<FragmentReader> {
        let table =
            OverlayTable::new(store, t, Some(lance), files.clone(), recipes, (keeps, PLAIN.1)).await?;
        Ok(FragmentReader { store: store.clone(), files, table })
    }

    pub async fn read(
        &self,
        fragment: FileId,
        columns: Option<&BTreeSet<String>>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        crate::local::read_small(&self.store, fragment, &self.files);
        match columns.map(|want| self.table.present(want)).filter(|p| !p.is_empty()) {
            Some(present) => self.table.read(fragment, Columns::Named(&present), None).await,
            None => self.table.read(fragment, Columns::All, None).await,
        }
    }

    pub async fn by_ids(&self, ids: &[String]) -> Result<Vec<RecordBatch>> {
        if ids.is_empty() {
            return Ok(vec![]);
        }
        let vals = ids.iter().map(|s| ScalarValue::Utf8(Some(s.clone()))).collect();
        let found = self.table.find("_id", crate::index::Lookup::Values(vals)).await?;
        let reads = found.into_iter().map(|(id, rows)| async move {
            self.table.read(id, Columns::All, rows).await?.try_collect::<Vec<_>>().await
        });
        Ok(try_join_all(reads).await?.into_iter().flatten().collect())
    }

    pub async fn take_fragment(&self, fragment: FileId, rows: Vec<u32>) -> Result<Vec<RecordBatch>> {
        self.table.read(fragment, Columns::All, Some(rows)).await?.try_collect().await
    }
}

pub async fn fragment_rows(
    store: &Store,
    t: TableId,
    lance: u64,
    fragment: FileId,
    files: Vec<File>,
    (recipes, keeps): (Vec<Recipe>, &BTreeMap<Key, Vec<Key>>),
    columns: Option<&[String]>,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    crate::local::read_small(store, fragment, &files);
    let table = OverlayTable::new(store, t, Some(lance), files, recipes, (keeps, PLAIN.1)).await?;
    table.read(fragment, columns.map_or(Columns::All, Columns::Named), None).await
}

pub async fn children(store: &Store, f: &File, loc: Loc) -> Result<RecordBatch> {
    let path = file_path(store, f.table_id, &format!("f{}", f.id.0));
    read_file(store, &path, f.size, ReadBatchParams::Range(loc.row as usize..(loc.row + loc.n) as usize))
        .await
}

pub async fn provider(
    store: &Store,
    t: TableId,
    lance: Option<u64>,
    files: Vec<File>,
    recipes: Vec<Recipe>,
    declared: &BTreeMap<String, String>,
) -> Result<Arc<dyn TableProvider>> {
    Ok(Arc::new(OverlayTable::new(store, t, lance, files, recipes, (PLAIN.0, declared)).await?))
}

pub async fn by_id(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    ids: &[&str],
) -> Result<Option<RecordBatch>> {
    let Some(version) = catalog.head(t).await? else { return Ok(None) };
    if !ids.is_empty() {
        let cached =
            store.id_runs.lock().unwrap().get(&t).filter(|(v, _)| *v == version).map(|(_, r)| r.clone());
        let runs = match cached {
            Some(r) => r,
            None => {
                let sql = "SELECT id, tail_start, tail_end FROM files WHERE table_id = $1 AND version <= $2
                    AND retired IS NULL AND id = fragment AND tail_end > tail_start
                    ORDER BY version DESC, id DESC";
                let rows: Vec<(FileId, i64, i64)> =
                    on!(catalog, p => query_as(sql).bind(t).bind(i(version)).fetch_all(p).await)
                        .ctx(&catalog.name)?;
                let rs: Vec<_> = rows
                    .into_iter()
                    .map(|(id, s, e)| crate::keymap::Run {
                        path: file_path(store, t, &format!("f{}", id.0)),
                        tail: s as u64..e as u64,
                    })
                    .collect();
                let runs = Arc::new(rs);
                store.id_runs.lock().unwrap().insert(t, (version, Arc::clone(&runs)));
                runs
            }
        };
        let keys = id_keys(&arrow_array::StringArray::from(ids.to_vec()))?;
        if crate::keymap::lookup::<Row>(store, &runs, &keys).await?.iter().all(Option::is_none) {
            return Ok(Some(RecordBatch::new_empty(Arc::new(Schema::empty()))));
        }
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

pub fn block_counter(t: TableId) -> String {
    format!("blocks/{}", t.0)
}

pub type Made = (TableId, Option<Range<u64>>);

impl Catalog {
    pub async fn tables_of(&self, names: &[&str], kind: TableKind, block: u64) -> Result<Vec<Made>> {
        let mut ids = vec![];
        for name in names {
            let sql = "SELECT * FROM tables WHERE name = $1 AND dropped IS NULL";
            let row = on!(self, p => query_as::<_, Table>(sql).bind(name).fetch_optional(p).await)
                .ctx(&self.name)?;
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
            let mut tx = p.begin().await.ctx(&self.name)?;
            let n = i(missing.len() as u64);
            let (end,) = query_as::<_, (i64,)>(COUNTER).bind("tables").bind(n).fetch_one(&mut *tx).await.ctx(&self.name)?;
            let mut made = vec![];
            for (id, name) in (end - n..end).map(|id| TableId(id as u64)).zip(&missing) {
                query(sql).bind(id).bind(*name).bind(kind).bind(now()).execute(&mut *tx).await.ctx(&self.name)?;
                let (end,) = query_as::<_, (i64,)>(COUNTER).bind(block_counter(id)).bind(i(block)).fetch_one(&mut *tx).await.ctx(&self.name)?;
                made.push((id, (block > 0).then(|| end as u64 - block..end as u64)));
            }
            tx.commit().await.ctx(&self.name)?;
            Ok::<_, Error>(made)
        })?;
        let mut made = made.into_iter();
        Ok(ids.into_iter().map(|id| id.unwrap_or_else(|| made.next().expect("one per missing"))).collect())
    }
}
