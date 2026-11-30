//! Cell runs on storage: a writer that flushes one run per fragment per round (or at 32 MiB), runs
//! written as Lance files with their cache key-map run in the tail, read back whole, the cells a
//! re-insert carries, and coverage. A run's hits are references to the runs that hold their
//! values, in any table: a value is stored once.

use crate::objstore::Store;
use crate::tables::{FileKind, FileRef, file_path, read_file, write_lance};
use arrow_array::cast::AsArray;
use arrow_array::types::{UInt32Type, UInt64Type};
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array, UInt64Array};
use arrow_schema::{Field, Schema};
use fg_model::Result;
use fg_model::formats::{self, CellRun, Loc};
use fg_model::ids::{FileId, Key, RowAddr, TableId};
use fg_model::record::{Coverage, File};
use lance::deps::datafusion::arrow::compute::{concat, interleave, nullif};
use lance_io::ReadBatchParams;
use std::collections::BTreeMap;
use std::sync::Arc;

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
}

impl CellWriter {
    pub fn new(column: &str, op_key: Key) -> CellWriter {
        CellWriter { column: column.into(), op_key, pending: BTreeMap::new() }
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
        match p.bytes >= FLUSH_BYTES {
            true => self.flush(fragment).map(Some),
            false => Ok(None),
        }
    }

    fn flush(&mut self, fragment: FileId) -> Result<CellRun> {
        let p = self.pending.remove(&fragment).expect("flushed fragments are pending");
        let values: Vec<&dyn Array> = p.values.iter().map(|v| v.as_ref()).collect();
        let (column, op_key) = (self.column.clone(), self.op_key);
        let (offsets, keys, failed, values) = (p.offsets, p.keys, p.failed, concat(&values)?);
        Ok(CellRun { fragment, column, op_key, offsets, keys, failed, values })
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
    Ok(FileRef { id, kind, path, tail, rows, size, schema: batch.schema() })
}

/// Reads a committed cell run whole; the values of its hits come from the runs that hold them.
pub async fn read(store: &Store, f: &File) -> Result<CellRun> {
    let path = |t: TableId, id: FileId| file_path(store, t, &format!("c{}", id.0));
    let batch = read_file(store, &path(f.table_id, f.id), ReadBatchParams::RangeFull).await?;
    let Ok(at) = batch.schema().index_of(REF_COLUMNS[0]) else { return CellRun::from_batch(&batch) };
    let mut run = CellRun::from_batch(&batch.project(&(0..at).collect::<Vec<_>>())?)?;
    let column = |i: usize| batch.column(at + i).as_primitive::<UInt64Type>().clone();
    let (tables, files) = (column(0), column(1));
    let rows = batch.column(at + 2).as_primitive::<UInt32Type>();
    // Source 0 is the run itself; then one source run per referenced file.
    let mut sources: Vec<((u64, u64), ArrayRef)> = vec![((0, 0), run.values.clone())];
    let mut picks = vec![];
    for e in 0..batch.num_rows() {
        if files.is_null(e) {
            picks.push((0, e));
            continue;
        }
        let source = (tables.value(e), files.value(e));
        let i = match sources.iter().position(|s| s.0 == source) {
            Some(i) => i,
            None => {
                let source_path = path(TableId(source.0), FileId(source.1));
                let held = read_file(store, &source_path, ReadBatchParams::RangeFull).await?;
                let held = CellRun::from_batch(&held)?;
                sources.push((source, held.values));
                sources.len() - 1
            }
        };
        picks.push((i, rows.value(e) as usize));
    }
    let values: Vec<&dyn Array> = sources.iter().map(|s| s.1.as_ref()).collect();
    run.values = interleave(&values, &picks)?;
    Ok(run)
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
    let values = interleave(&values, &picked.iter().map(|p| p.1).collect::<Vec<_>>())?;
    let failed =
        picked.iter().filter(|(_, (r, e))| runs[*r].failed.binary_search(&runs[*r].offsets[*e]).is_ok());
    let run = CellRun {
        fragment,
        column: column.into(),
        op_key,
        offsets: picked.iter().map(|p| p.0).collect(),
        keys: picked.iter().map(|(_, (r, e))| runs[*r].keys[*e]).collect(),
        failed: failed.map(|p| p.0).collect(),
        values,
    };
    Ok(run)
}

/// The coverage a committed cell file gives its fragment of `rows` rows: some when it holds a
/// successful cell for every row. `sample` names a sampled run's provenance.
pub fn coverage(t: TableId, f: &FileRef, rows: u64, sample: Option<&str>) -> Option<Coverage> {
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
    };
    (f.rows == rows).then_some(covered)
}

#[cfg(test)]
#[path = "tests/cellrun_io.rs"]
mod tests;
