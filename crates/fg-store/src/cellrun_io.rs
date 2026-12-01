//! Cell runs on storage: a writer that flushes one run per fragment per round (or at 32 MiB), runs
//! written as Lance files with their cache key-map run in the tail, read back whole, the cells a
//! re-insert carries, and coverage. A run's hits are references to the runs that hold their
//! values, in any table: a value is stored once.

use crate::Ctx;
use crate::schema::interleave;
use crate::tables::{self, FileKind, FileRef, VERSION, file_path, open, read_file};
use crate::{lancefile::Decoded, objstore::Sink, objstore::Store};
use arrow_array::cast::AsArray;
use arrow_array::types::{UInt32Type, UInt64Type};
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use bytes::Bytes;
use fg_model::formats::{self, CELLRUN_META, CellRun, Loc};
use fg_model::ids::{FileId, Key, RowAddr, TableId};
use fg_model::record::{Coverage, File};
use fg_model::{Error, Result};
use lance::deps::datafusion::arrow::compute::{concat, nullif};
use lance_io::ReadBatchParams;
use lance_io::object_writer::WriteResult;
use object_store::path::Path;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::ops::Range;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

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

/// A fragment's buffered cells are flushed as a run once they reach this size.
pub const FLUSH_BYTES: usize = 32 << 20;

#[derive(Default)]
struct Pending {
    offsets: Vec<u32>,
    keys: Vec<Key>,
    failed: Vec<u32>,
    values: Vec<ArrayRef>,
    bytes: usize,
}

/// Buffers the cells of one column per fragment.
pub struct CellWriter {
    column: String,
    op_key: Key,
    pending: BTreeMap<FileId, Pending>,
    /// The value field's metadata its runs carry (`CellRun::value_meta`).
    pub value_meta: HashMap<String, String>,
}

impl CellWriter {
    pub fn new(column: &str, op_key: Key) -> CellWriter {
        CellWriter { column: column.into(), op_key, pending: BTreeMap::new(), value_meta: HashMap::new() }
    }

    /// Adds cells at `offsets` of `fragment`; returns the fragment's run once it reaches 32 MiB.
    pub fn push(
        &mut self,
        fragment: FileId,
        offsets: &[u32],
        keys: &[Key],
        failed: &[u32],
        values: ArrayRef,
    ) -> Result<Option<CellRun>> {
        let p = self.pending.entry(fragment).or_default();
        p.offsets.extend(offsets);
        p.keys.extend(keys);
        p.failed.extend(failed);
        p.bytes += values.get_array_memory_size();
        p.values.push(values);
        let full = p.bytes >= FLUSH_BYTES;
        full.then(|| self.flush(fragment)).transpose()
    }

    fn flush(&mut self, fragment: FileId) -> Result<CellRun> {
        let p = self.pending.remove(&fragment).expect("flushed fragments are pending");
        let (column, op_key) = (self.column.clone(), self.op_key);
        // Batches whose rows all failed hold nulls of type Null; they take the others' type.
        let widen = |t: DataType, v: &ArrayRef| crate::schema::widen(&column, &t, v.data_type());
        let ty = p.values.iter().try_fold(DataType::Null, widen)?;
        let values =
            p.values.iter().map(|v| crate::schema::cast(&column, v, &ty)).collect::<Result<Vec<_>>>()?;
        let values = concat(&values.iter().map(|v| v.as_ref()).collect::<Vec<_>>())?;
        let (offsets, keys, failed) = (p.offsets, p.keys, p.failed);
        let (recipe, value_meta) = (Default::default(), self.value_meta.clone());
        Ok(CellRun { fragment, column, op_key, recipe, offsets, keys, failed, values, value_meta })
    }

    /// The round ends: one run per fragment with buffered cells.
    pub fn round(&mut self) -> Result<Vec<CellRun>> {
        let fragments: Vec<FileId> = self.pending.keys().copied().collect();
        fragments.into_iter().map(|f| self.flush(f)).collect()
    }
}

/// Where a hit's value is stored: entry `row` of cell file `file` of table `table`, a run that
/// holds the value itself.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Ref {
    pub table: TableId,
    pub file: FileId,
    pub row: u32,
}

/// The columns of a run's references, after the run's own; null where the run holds the value.
const REF_COLUMNS: [&str; 3] = ["__fg_ref_table", "__fg_ref_file", "__fg_ref_row"];

/// Writes `run` as cell file `id` of `t`, with its cache entries in the tail.
pub async fn write(store: &Store, t: TableId, id: FileId, run: &CellRun) -> Result<FileRef> {
    write_with_refs(store, t, id, run, &[]).await
}

/// Writes `run` as cell file `id` of `t`, where the entries of `refs` (by entry, ascending) are
/// hits: the file stores where each value is (a null stands in for it), never the value, and
/// its key-map tail leaves their keys to the runs that hold them (core-model §1 "cells stored once").
pub async fn write_with_refs(
    store: &Store,
    t: TableId,
    id: FileId,
    run: &CellRun,
    refs: &[(usize, Ref)],
) -> Result<FileRef> {
    let mut batch = run.to_batch()?;
    if !refs.is_empty() {
        let n = batch.num_rows();
        let hit =
            BooleanArray::from_iter((0..n).map(|e| Some(refs.binary_search_by_key(&e, |r| r.0).is_ok())));
        let mut placeholders = run.clone();
        placeholders.values = nullif(&run.values, &hit)?;
        batch = placeholders.to_batch()?;
        let mut at = vec![None; n];
        refs.iter().for_each(|(e, r)| at[*e] = Some(*r));
        let tables = UInt64Array::from_iter(at.iter().map(|r| r.map(|r| r.table.0)));
        let files = UInt64Array::from_iter(at.iter().map(|r| r.map(|r| r.file.0)));
        let rows = UInt32Array::from_iter(at.iter().map(|r| r.map(|r| r.row)));
        let added: [ArrayRef; 3] = [Arc::new(tables), Arc::new(files), Arc::new(rows)];
        let schema = batch.schema();
        let mut fields = schema.fields().to_vec();
        let typed = REF_COLUMNS.iter().zip(&added).map(|(n, a)| Field::new(*n, a.data_type().clone(), true));
        fields.extend(typed.map(Arc::new));
        let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
        let columns = batch.columns().iter().cloned().chain(added).collect();
        batch = RecordBatch::try_new(Arc::new(schema), columns)?;
    }
    let mut entries = fg_logic::commit::entries(run, id);
    entries.retain(|(_, loc)| refs.binary_search_by_key(&(loc.row as usize), |r| r.0).is_err());
    let tail = formats::encode(&entries)?;
    let path = file_path(store, t, &format!("c{}", id.0));
    let (range, size) = write_lance(store, path.clone(), &batch, &tail).await?;
    crate::keymap::remember::<Loc>(store, &path, range.start, &tail)?;
    let tail = range;
    let (fragment, column, op_key) = (run.fragment, run.column.clone(), run.op_key);
    let kind = FileKind::Cells { fragment, column, op_key, failed: run.failed.len() as u64 };
    let rows = batch.num_rows() as u64;
    Ok(FileRef { id, kind, path, tail, extra: vec![], rows, size, schema: batch.schema() })
}

/// The bytes of decoded cell runs and manifests a store keeps in memory.
pub(crate) const MEMO: usize = 256 << 20;

/// Decoded immutable files by name, within a byte budget; the oldest go first.
pub(crate) struct Memo<T> {
    pub(crate) budget: usize,
    pub(crate) held: Mutex<Held<T>>,
}

/// Names oldest first with their bytes, the values, and the bytes in all.
type Held<T> = (std::collections::VecDeque<(String, usize)>, HashMap<String, T>, usize);

impl<T: Clone> Memo<T> {
    pub(crate) fn get(&self, key: &str) -> Option<T> {
        self.held.lock().unwrap().1.get(key).cloned()
    }

    pub(crate) fn put(&self, key: String, value: T, bytes: usize) {
        let mut held = self.held.lock().unwrap();
        let (order, map, used) = &mut *held;
        if bytes > self.budget || map.insert(key.clone(), value).is_some() {
            return;
        }
        *used += bytes;
        order.push_back((key, bytes));
        while *used > self.budget {
            let (old, n) = order.pop_front().expect("held bytes have entries");
            map.remove(&old);
            *used -= n;
        }
    }
}

/// A committed cell run, read once per store: runs never change, so queries reuse it.
pub(crate) async fn read_cached(store: &Store, f: &File) -> Result<Arc<CellRun>> {
    let key = format!("{}/{}", f.table_id.0, f.id.0);
    if let Some(Decoded::Run(run)) = store.runs.get(&key) {
        return Ok(run);
    }
    let run = Arc::new(read(store, f).await?);
    store.runs.put(key, Decoded::Run(run.clone()), run.values.get_array_memory_size());
    Ok(run)
}

/// Reads a committed cell run whole; the values of its hits come from the runs that hold them.
pub async fn read(store: &Store, f: &File) -> Result<CellRun> {
    read_entries(store, f, None).await
}

/// The entries of a committed cell run at the fragment offsets `offsets`; only those are read.
pub async fn read_at(store: &Store, f: &File, offsets: &[u32]) -> Result<CellRun> {
    read_entries(store, f, Some(offsets)).await
}

fn ranges(offsets: &[u32]) -> Vec<(u32, u32)> {
    let mut out: Vec<(u32, u32)> = vec![];
    for &o in offsets {
        match out.last_mut() {
            Some(r) if r.1 == o => r.1 += 1,
            _ => out.push((o, o + 1)),
        }
    }
    out
}

async fn read_entries(store: &Store, f: &File, only: Option<&[u32]>) -> Result<CellRun> {
    let path = |t: TableId, id: FileId| file_path(store, t, &format!("c{}", id.0));
    let reader = open(store, &path(f.table_id, f.id), f.size).await?;
    let schema = Schema::from(reader.schema().as_ref());
    let corrupt = |e: &dyn std::fmt::Display| Error::Corrupt(format!("cell run {}: {e}", f.id.0));
    let meta = schema.metadata().get(CELLRUN_META).ok_or_else(|| corrupt(&"no metadata"))?;
    let mut meta: serde_json::Value = serde_json::from_str(meta).map_err(|e| corrupt(&e))?;
    let spans: Vec<(u32, u32)> = serde_json::from_value(meta["ranges"].take()).map_err(|e| corrupt(&e))?;
    let all: Vec<u32> = spans.iter().flat_map(|&(lo, hi)| lo..hi).collect();
    let (params, kept) = match only {
        None => (ReadBatchParams::RangeFull, all),
        Some(want) => {
            let (entries, kept): (Vec<u32>, Vec<u32>) =
                (0..).zip(all).filter(|(_, o)| want.contains(o)).unzip();
            (ReadBatchParams::Indices(UInt32Array::from(entries)), kept)
        }
    };
    let batch = tables::read(&reader, params).await?;
    meta["ranges"] = serde_json::json!(ranges(&kept));
    let mut metadata = schema.metadata().clone();
    metadata.insert(CELLRUN_META.into(), meta.to_string());
    let schema = Arc::new(Schema::new_with_metadata(schema.fields().clone(), metadata));
    let batch = RecordBatch::try_new(schema, batch.columns().to_vec())?;
    let Ok(at) = batch.schema().index_of(REF_COLUMNS[0]) else { return CellRun::from_batch(&batch) };
    let mut run = CellRun::from_batch(&batch.project(&(0..at).collect::<Vec<_>>())?)?;
    let column = |i: usize| batch.column(at + i).as_primitive::<UInt64Type>().clone();
    let (tables, files) = (column(0), column(1));
    let rows = batch.column(at + 2).as_primitive::<UInt32Type>();
    // Per source run, the rows its hits name, read in one parallel step.
    let mut wanted: BTreeMap<(u64, u64), Vec<u32>> = BTreeMap::new();
    for e in (0..batch.num_rows()).filter(|e| !files.is_null(*e)) {
        wanted.entry((tables.value(e), files.value(e))).or_default().push(rows.value(e));
    }
    let reads = wanted.into_iter().map(|(source, mut rows)| async move {
        rows.sort();
        rows.dedup();
        let source_path = path(TableId(source.0), FileId(source.1));
        let params = ReadBatchParams::Indices(UInt32Array::from(rows.clone()));
        let held = read_file(store, &source_path, 0, params).await?;
        Ok::<_, Error>((source, rows, held.column(1).clone()))
    });
    let sources = futures::future::try_join_all(reads).await?;
    // Source 0 is the run itself; then one source per referenced run.
    let mut values: Vec<&dyn Array> = vec![run.values.as_ref()];
    values.extend(sources.iter().map(|s| s.2.as_ref()));
    let pick = |e: usize| match files.is_null(e) {
        true => (0, e),
        false => {
            let s = sources.iter().position(|s| s.0 == (tables.value(e), files.value(e))).expect("read");
            (s + 1, sources[s].1.binary_search(&rows.value(e)).expect("read"))
        }
    };
    run.values =
        interleave(&run.column, &values, &(0..batch.num_rows()).map(pick).collect::<Vec<_>>(), None)?;
    Ok(run)
}

/// The runs `f`'s hits reference: they hold values `f` reads, so they stay while `f` does.
pub(crate) async fn refs(store: &Store, f: &File) -> Result<Vec<(TableId, FileId)>> {
    let reader = open(store, &file_path(store, f.table_id, &format!("c{}", f.id.0)), f.size).await?;
    if reader.schema().field(REF_COLUMNS[0]).is_none() {
        return Ok(vec![]);
    }
    let batch = tables::read_columns(&reader, &REF_COLUMNS[..2]).await?;
    let column = |n: &str| batch.column_by_name(n).expect("ref column").as_primitive::<UInt64Type>().clone();
    let (tables, files) = (column(REF_COLUMNS[0]), column(REF_COLUMNS[1]));
    let refs = tables.iter().zip(files.iter()).filter_map(|(t, f)| Some((TableId(t?), FileId(f?))));
    Ok(refs.collect::<std::collections::BTreeSet<_>>().into_iter().collect())
}

/// The newest committed cell at `at` under `op_key` among `runs`, oldest first: `(run, entry)`.
pub fn cell(runs: &[CellRun], at: RowAddr, op_key: Key) -> Option<(usize, usize)> {
    let on = |r: &&CellRun| r.fragment == at.file() && r.op_key == op_key;
    let mut newest_first = runs.iter().enumerate().rev().filter(|(_, r)| on(r));
    newest_first.find_map(|(i, r)| Some((i, r.offsets.binary_search(&at.offset()).ok()?)))
}

/// A run on `fragment` with the cells `picked`, `(new offset, (run, entry))` by new offset.
pub fn gather(
    fragment: FileId,
    column: &str,
    op_key: Key,
    runs: &[CellRun],
    picked: &[(u32, (usize, usize))],
) -> Result<CellRun> {
    let values: Vec<&dyn Array> = runs.iter().map(|r| r.values.as_ref()).collect();
    let values = interleave(column, &values, &picked.iter().map(|p| p.1).collect::<Vec<_>>(), None)?;
    let failed =
        picked.iter().filter(|(_, (r, e))| runs[*r].failed.binary_search(&runs[*r].offsets[*e]).is_ok());
    let run = CellRun {
        fragment,
        column: column.into(),
        op_key,
        recipe: Default::default(),
        offsets: picked.iter().map(|p| p.0).collect(),
        keys: picked.iter().map(|(_, (r, e))| runs[*r].keys[*e]).collect(),
        failed: failed.map(|p| p.0).collect(),
        values,
        value_meta: runs.first().map(|r| r.value_meta.clone()).unwrap_or_default(),
    };
    Ok(run)
}

/// The coverage a committed cell file gives its fragment of `rows` rows: some when it holds a
/// successful cell for every row. `sample` names a sampled run's provenance.
pub fn coverage(t: TableId, f: &FileRef, rows: u64, recipe: Key, sample: Option<&str>) -> Option<Coverage> {
    let FileKind::Cells { fragment, column, op_key, failed: 0 } = &f.kind else {
        return None;
    };
    let covered = Coverage {
        table_id: t,
        fragment: *fragment,
        column_name: column.clone(),
        op_key: *op_key,
        files_read: format!("f{}", fragment.0),
        sample: sample.map(str::to_owned),
        recipe,
    };
    (f.rows == rows).then_some(covered)
}

#[cfg(test)]
#[path = "tests/cellrun_io.rs"]
mod tests;
