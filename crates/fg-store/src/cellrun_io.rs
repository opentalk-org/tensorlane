//! Cell runs on storage: a writer that flushes one run per fragment per round (or at 32 MiB), runs
//! written as Lance files with their cache key-map run in the tail, read back whole, the cells a
//! re-insert carries, and coverage.

use crate::Ctx;
use crate::objstore::Store;
use crate::tables::{FileKind, FileRef, file_path, write_lance};
use arrow_array::{Array, ArrayRef, RecordBatch};
use fg_model::Result;
use fg_model::formats::{self, CellRun, Loc};
use fg_model::ids::{FileId, Key, RowAddr, TableId};
use fg_model::record::{Coverage, File};
use futures::TryStreamExt;
use lance::deps::datafusion::arrow::compute::{concat, concat_batches, interleave};
use lance_core::cache::LanceCache;
use lance_encoding::decoder::FilterExpression;
use lance_file::reader::{FileReader, FileReaderOptions};
use lance_io::ReadBatchParams;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_io::utils::CachedFileSize;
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
        CellWriter {
            column: column.into(),
            op_key,
            pending: BTreeMap::new(),
        }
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
        let p = self
            .pending
            .remove(&fragment)
            .expect("flushed fragments are pending");
        let values: Vec<&dyn Array> = p.values.iter().map(|v| v.as_ref()).collect();
        let (column, op_key) = (self.column.clone(), self.op_key);
        let (offsets, keys, failed, values) = (p.offsets, p.keys, p.failed, concat(&values)?);
        Ok(CellRun {
            fragment,
            column,
            op_key,
            offsets,
            keys,
            failed,
            values,
        })
    }

    /// The round ends: one run per fragment with buffered cells.
    pub fn round(&mut self) -> Result<Vec<CellRun>> {
        let fragments: Vec<FileId> = self.pending.keys().copied().collect();
        fragments.into_iter().map(|f| self.flush(f)).collect()
    }
}

/// Writes `run` as cell file `id` of `t`, with its cache entries in the tail.
pub async fn write(store: &Store, t: TableId, id: FileId, run: &CellRun) -> Result<FileRef> {
    let batch = run.to_batch()?;
    let tail = formats::encode(&fg_logic::commit::entries(run, id))?;
    let path = file_path(store, t, &format!("c{}", id.0));
    let (range, size) = write_lance(store, path.clone(), &batch, &tail).await?;
    crate::keymap::remember::<Loc>(store, &path, range.start, &tail)?;
    let tail = range;
    let (fragment, column, op_key) = (run.fragment, run.column.clone(), run.op_key);
    let kind = FileKind::Cells {
        fragment,
        column,
        op_key,
        failed: run.failed.len() as u64,
    };
    let rows = batch.num_rows() as u64;
    Ok(FileRef {
        id,
        kind,
        path,
        tail,
        rows,
        size,
        schema: batch.schema(),
    })
}

/// Reads a committed cell run whole.
pub async fn read(store: &Store, f: &File) -> Result<CellRun> {
    let path = file_path(store, f.table_id, &format!("c{}", f.id.0));
    let lance = store.lance().clone();
    let config = SchedulerConfig::max_bandwidth(&lance);
    let file = ScanScheduler::new(lance, config)
        .open_file(&path, &CachedFileSize::unknown())
        .await
        .ctx("cell run")?;
    let options = FileReaderOptions::default();
    let reader = FileReader::try_open(file, None, Arc::default(), &LanceCache::no_cache(), options)
        .await
        .ctx("cell run")?;
    let all = ReadBatchParams::RangeFull;
    let stream = reader
        .read_stream(all, 64 * 1024, 4, FilterExpression::no_filter())
        .await
        .ctx("cell run")?;
    let batches: Vec<RecordBatch> = stream.try_collect().await.ctx("cell run")?;
    let schema = Arc::new(arrow_schema::Schema::from(reader.schema().as_ref()));
    CellRun::from_batch(&concat_batches(&schema, &batches)?)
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
    let failed = picked
        .iter()
        .filter(|(_, (r, e))| runs[*r].failed.binary_search(&runs[*r].offsets[*e]).is_ok());
    #[rustfmt::skip]
    let run = CellRun {
        fragment, column: column.into(), op_key,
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
    let FileKind::Cells {
        fragment,
        column,
        op_key,
        failed: 0,
    } = &f.kind
    else {
        return None;
    };
    #[rustfmt::skip]
    let covered = Coverage {
        table_id: t, fragment: *fragment, column_name: column.clone(), op_key: *op_key,
        files_read: format!("f{}", fragment.0), sample: sample.map(str::to_owned),
    };
    (f.rows == rows).then_some(covered)
}

#[cfg(test)]
#[path = "tests/cellrun_io.rs"]
mod tests;
