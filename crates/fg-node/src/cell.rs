//! The Cell driver for 1→1 ops (core-model §5: PerRow / Cell / Cells / Worker).
//!
//! Per input batch: rows of covered fragments are skipped before any probe; the others get their
//! cell keys (`fg_logic::ir::cell_key` over the hashes of the argument values), which are probed in
//! the op's cache key map. A hit reads its value from the cell run that holds it. Misses are packed
//! into calls of `max_items` rows (the batcher) and spread over the op's worker slots; a call
//! carries the cell key of its first row and that key's seed. A failed call fails each of its rows
//! with the worker's error, or with `FieldgraphError` when the worker is lost or misbehaves. A
//! failure is a record, never a cached cell. A 1→1 cell is a 1→N call with n = 1 whose sink writes
//! at its parent row's address.
//!
//! Argument hashes are hand-written (`value_keys`): a cache key needs bytes that stay stable across
//! Arrow versions, which `arrow-row` (in-memory only) does not promise and per-row IPC is too slow.
//!
//! Input rows carry `_rowaddr` (Lance's `fragment << 32 | offset`), `_id`, the argument columns and
//! the committed values of earlier columns.

use crate::procs::Caller;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, ArrayRef, RecordBatch, StringArray, UInt32Array, new_null_array};
use arrow_schema::DataType;
use fg_link::Link;
use fg_logic::commit::{Decision, per_row};
use fg_logic::ir::{self, OpSpec};
use fg_model::formats::{CellRun, Loc};
use fg_model::ids::{Domain, FileId, FileName, Key};
use fg_model::record::{Coverage, File};
use fg_model::wire::{Call, Msg};
use fg_model::{Error, Result};
use fg_store::cellrun_io::{self, CellWriter};
use fg_store::keymap::{self, Run};
use fg_store::objstore::Store;
use lance::deps::datafusion::arrow::compute::{interleave, take, take_record_batch};
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

/// The address column of input rows.
pub const ADDR: &str = "_rowaddr";

/// A 1→1 column op of a lease.
pub struct Stage {
    pub column: String,
    pub op: OpSpec,
    /// Argument columns, in call order.
    pub args: Vec<String>,
    /// The call-site constants digest of `cell_key`.
    pub constants: Vec<u8>,
    pub store: ir::Store,
    /// `{op_key} ∪ keeps(op_key)`.
    pub keys: Vec<Key>,
    /// The table's coverage rows.
    pub coverage: Vec<Coverage>,
    /// The committed cache runs under `keys`, newest first.
    pub cache: Vec<File>,
    /// Rows per call: 1 unless the op batches.
    pub max_items: usize,
    /// Worker processes.
    pub slots: usize,
}

impl Stage {
    /// A stored op with no keeps, no cache, one row per call and one worker.
    pub fn new(column: &str, op: OpSpec, args: Vec<String>) -> Stage {
        let (keys, column, store) = (vec![op.op_key], column.to_owned(), ir::Store::Stored);
        let (constants, coverage, cache) = Default::default();
        Stage { column, op, args, constants, store, keys, coverage, cache, max_items: 1, slots: 1 }
    }
}

/// What each row of a failed call records.
struct Failure {
    type_name: String,
    message: String,
    traceback: String,
}

fn lost(e: &dyn std::fmt::Display) -> Failure {
    let (type_name, message, traceback) = ("FieldgraphError".into(), e.to_string(), String::new());
    Failure { type_name, message, traceback }
}

/// Where a row's value comes from: its input, a hit, or row `j` of call `i`.
enum Source {
    Covered,
    Hit(ArrayRef),
    Call(usize, usize),
}

pub(crate) struct Driver {
    pub(crate) stage: Stage,
    store: Store,
    callers: Vec<Caller>,
    next: AtomicUsize,
    covered: BTreeSet<FileId>,
    runs: Vec<Run>,
    /// Cell runs read for hits.
    read: Mutex<HashMap<FileId, Arc<CellRun>>>,
}

/// One input batch through one stage.
pub(crate) struct Computed {
    /// The input with the stage's column set.
    pub batch: RecordBatch,
    /// Failure records: `_id`, `column`, `error_type`, `message`, `traceback`.
    pub errors: RecordBatch,
    /// Rows computed by a call: not covered, not hits, not failed.
    pub computed: Vec<u32>,
    /// `(row, cell key, failed)` of each cell the sink writes, in row order.
    cells: Vec<(usize, Key, bool)>,
    column: String,
}

impl Driver {
    /// Opens one call stream on each worker link.
    pub(crate) async fn new<'a>(
        stage: Stage,
        store: Store,
        links: impl IntoIterator<Item = &'a Link>,
    ) -> Result<Driver> {
        let mut callers = vec![];
        for link in links {
            callers.push(Caller::open(link.open(&format!("call/{}", stage.op.name)).await?));
        }
        let covered = stage.coverage.iter().filter(|c| c.column_name == stage.column).filter(|c| {
            let read: Vec<FileId> = c.files_read.split(',').filter_map(fragment).collect();
            per_row(Some((c.op_key, &read)), &[c.fragment], &stage.keys, None) == Decision::Covered
        });
        let covered = covered.map(|c| c.fragment).collect();
        let run = |f: &File| Run {
            path: format!("{}/data/c{}.lance", store.table_path(f.table_id), f.id.0).into(),
            tail: f.tail_start..f.tail_end,
        };
        let runs = stage.cache.iter().map(run).collect();
        let (next, read) = Default::default();
        Ok(Driver { stage, store, callers, next, covered, runs, read })
    }

    pub(crate) async fn compute(&self, batch: RecordBatch) -> Result<Computed> {
        let addrs =
            batch.column_by_name(ADDR).ok_or_else(|| Error::Invalid("rows without _rowaddr".into()))?;
        let addrs = addrs.as_primitive::<UInt64Type>();
        let n = batch.num_rows();
        let open = (0..n).filter(|r| !self.covered.contains(&FileId(addrs.value(*r) >> 32)));
        let open: Vec<usize> = open.collect();
        let mut sources: Vec<Source> = (0..n).map(|_| Source::Covered).collect();
        let keys = match open.is_empty() {
            true => vec![],
            false => cell_keys(&self.stage, &batch)?,
        };
        let probed: Vec<Key> = open.iter().map(|r| keys[*r]).collect();
        let hits = match self.runs.is_empty() || open.is_empty() {
            true => vec![None; open.len()],
            false => keymap::lookup::<Loc>(&self.store, &self.runs, &probed).await?,
        };
        let mut misses = vec![];
        for (&r, hit) in open.iter().zip(hits) {
            match hit {
                Some(loc) => sources[r] = Source::Hit(self.value(loc).await?),
                None => misses.push(r),
            }
        }
        let calls: Vec<&[usize]> = misses.chunks(self.stage.max_items).collect();
        for (i, rows) in calls.iter().enumerate() {
            rows.iter().enumerate().for_each(|(j, r)| sources[*r] = Source::Call(i, j));
        }
        let replies = calls.iter().map(|rows| self.call(&batch, rows, keys[rows[0]]));
        let replies = futures::future::join_all(replies).await;
        self.assemble(batch, sources, open.iter().map(|r| (*r, keys[*r])).collect(), replies)
    }

    /// Whether each worker slot's call stream still works.
    pub(crate) fn up(&self) -> impl Iterator<Item = bool> + '_ {
        self.callers.iter().map(|c| c.up())
    }

    /// The value at `loc`, from its cell run.
    async fn value(&self, loc: Loc) -> Result<ArrayRef> {
        let cached = self.read.lock().unwrap().get(&loc.file).cloned();
        let run = match cached {
            Some(run) => run,
            None => {
                let f = self.stage.cache.iter().find(|f| f.id == loc.file);
                let f =
                    f.ok_or_else(|| Error::Corrupt(format!("cache entry in unknown file c{}", loc.file.0)))?;
                let run = Arc::new(cellrun_io::read(&self.store, f).await?);
                self.read.lock().unwrap().insert(loc.file, run.clone());
                run
            }
        };
        Ok(run.values.slice(loc.row as usize, loc.n as usize))
    }

    async fn call(&self, batch: &RecordBatch, rows: &[usize], key: Key) -> Result<ArrayRef, Failure> {
        let schema = batch.schema();
        let indices: Result<Vec<usize>, _> = self.stage.args.iter().map(|a| schema.index_of(a)).collect();
        let args = batch.project(&indices.map_err(|e| lost(&e))?).map_err(|e| lost(&e))?;
        let args = match rows.windows(2).all(|w| w[1] == w[0] + 1) {
            true => args.slice(rows[0], rows.len()),
            false => {
                let rows = UInt32Array::from_iter_values(rows.iter().map(|r| *r as u32));
                take_record_batch(&args, &rows).map_err(|e| lost(&e))?
            }
        };
        let op = &self.stage.op;
        let (op_key, seed, lang, entry) = (op.op_key, ir::seed(&key), op.lang.clone(), op.entry.clone());
        let call = Call { op_key, call_key: key, seed, lang, entry, args };
        let caller = &self.callers[self.next.fetch_add(1, Relaxed) % self.callers.len()];
        match caller.call(call).await {
            Ok(Msg::Batch(b)) if b.num_rows() == rows.len() && b.num_columns() > 0 => Ok(b.column(0).clone()),
            Ok(Msg::Batch(b)) => {
                Err(lost(&format!("{} rows replied to a call of {}", b.num_rows(), rows.len())))
            }
            Ok(Msg::Error { type_name, message, traceback }) => {
                Err(Failure { type_name, message, traceback })
            }
            Ok(_) => Err(lost(&"the worker replied with a message that is not a result")),
            Err(e) => Err(lost(&e)),
        }
    }

    /// Sets the stage's column from `sources` and gathers the failure records.
    fn assemble(
        &self,
        batch: RecordBatch,
        sources: Vec<Source>,
        keys: Vec<(usize, Key)>,
        replies: Vec<Result<ArrayRef, Failure>>,
    ) -> Result<Computed> {
        let (n, column) = (batch.num_rows(), self.stage.column.clone());
        let input = batch.column_by_name(&column).cloned();
        let hit = sources.iter().filter_map(|s| match s {
            Source::Hit(a) => Some(a.data_type()),
            _ => None,
        });
        let called = replies.iter().filter_map(|r| r.as_ref().ok().map(|a| a.data_type()));
        let ty = called.chain(hit).chain(input.iter().map(|a| a.data_type())).next();
        let ty = ty.cloned().unwrap_or(DataType::Null);
        let mut arrays = vec![input.unwrap_or_else(|| new_null_array(&ty, n)), new_null_array(&ty, 1)];
        let first = arrays.len();
        arrays.extend(replies.iter().map(|r| r.as_ref().map_or_else(|_| new_null_array(&ty, 0), Arc::clone)));
        let (mut at, mut computed, mut failed) = (vec![], vec![], vec![]);
        for (r, s) in sources.into_iter().enumerate() {
            at.push(match s {
                Source::Covered => (0, r),
                Source::Hit(a) => {
                    arrays.push(a);
                    (arrays.len() - 1, 0)
                }
                Source::Call(i, j) if replies[i].is_ok() => {
                    computed.push(r as u32);
                    (first + i, j)
                }
                Source::Call(i, _) => {
                    failed.push((r, i));
                    (1, 0)
                }
            });
        }
        let refs: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
        let values = interleave(&refs, &at)?;
        let batch = with_column(&batch, &column, values)?;
        let errors = records(&batch, &column, &failed, &replies)?;
        let cells = keys.into_iter().map(|(r, k)| (r, k, failed.iter().any(|f| f.0 == r))).collect();
        Ok(Computed { batch, errors, computed, cells, column })
    }
}

/// `batch` with `column` set to `values`, replaced in place or appended.
fn with_column(batch: &RecordBatch, column: &str, values: ArrayRef) -> Result<RecordBatch> {
    let mut columns: Vec<(String, ArrayRef)> = (batch.schema().fields().iter())
        .zip(batch.columns())
        .filter(|(f, _)| f.name() != column)
        .map(|(f, c)| (f.name().clone(), c.clone()))
        .collect();
    columns.push((column.to_owned(), values));
    Ok(RecordBatch::try_from_iter(columns)?)
}

/// One failure record per failed row.
fn records(
    batch: &RecordBatch,
    column: &str,
    failed: &[(usize, usize)],
    replies: &[Result<ArrayRef, Failure>],
) -> Result<RecordBatch> {
    if failed.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty())));
    }
    let ids = batch.column_by_name("_id").ok_or_else(|| Error::Invalid("rows without _id".into()))?;
    let ids = take(ids, &UInt32Array::from_iter_values(failed.iter().map(|f| f.0 as u32)), None)?;
    let failure = |i: usize| replies[i].as_ref().expect_err("failed rows come from failed calls");
    let text = |f: &dyn Fn(&Failure) -> &str| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(failed.iter().map(|(_, i)| f(failure(*i)))))
    };
    let column: ArrayRef = Arc::new(StringArray::from_iter_values(failed.iter().map(|_| column)));
    Ok(RecordBatch::try_from_iter([
        ("_id", ids),
        ("column", column),
        ("error_type", text(&|f| &f.type_name)),
        ("message", text(&|f| &f.message)),
        ("traceback", text(&|f| &f.traceback)),
    ])?)
}

impl Computed {
    /// Pushes the cells to `w`, one run per fragment: each at its row's address. Returns the runs
    /// that reached 32 MiB.
    pub(crate) fn sink(&self, w: &mut CellWriter) -> Result<Vec<CellRun>> {
        let addrs = self.batch.column_by_name(ADDR).expect("computed rows have addresses");
        let addrs = addrs.as_primitive::<UInt64Type>();
        let values = self.batch.column_by_name(&self.column).expect("the stage's column is set");
        let mut flushed = vec![];
        for cells in self.cells.chunk_by(|a, b| addrs.value(a.0) >> 32 == addrs.value(b.0) >> 32) {
            let fragment = FileId(addrs.value(cells[0].0) >> 32);
            let offsets: Vec<u32> = cells.iter().map(|c| addrs.value(c.0) as u32).collect();
            let keys: Vec<Key> = cells.iter().map(|c| c.1).collect();
            let failed: Vec<u32> = cells.iter().filter(|c| c.2).map(|c| addrs.value(c.0) as u32).collect();
            let rows = UInt32Array::from_iter_values(cells.iter().map(|c| c.0 as u32));
            flushed.extend(w.push(fragment, &offsets, &keys, &failed, take(values, &rows, None)?)?);
        }
        Ok(flushed)
    }
}

fn fragment(name: &str) -> Option<FileId> {
    match name.parse() {
        Ok(FileName::Fragment(id)) => Some(id),
        _ => None,
    }
}

/// The cell key of each row of `batch`: the op key, the call-site constants and the hash of each
/// argument value.
pub(crate) fn cell_keys(stage: &Stage, batch: &RecordBatch) -> Result<Vec<Key>> {
    let missing = |a: &String| Error::Invalid(format!("rows without argument column {a}"));
    let args = stage.args.iter().map(|a| batch.column_by_name(a).ok_or_else(|| missing(a)));
    let args: Vec<Vec<Key>> = args.map(|a| value_keys(a?.as_ref())).collect::<Result<_>>()?;
    let row = |r: usize| args.iter().map(|a| a[r]).collect::<Vec<Key>>();
    Ok((0..batch.num_rows()).map(|r| ir::cell_key(&stage.op.op_key, &stage.constants, &row(r))).collect())
}

/// The hash of each value of `col`, tagged by its Arrow type: fixed-width values hash their
/// little-endian bytes, strings and binaries their bytes. Nested types are not keyed yet.
fn value_keys(col: &dyn Array) -> Result<Vec<Key>> {
    let data = col.to_data();
    Ok(match col.data_type() {
        t if t.is_primitive() => {
            let w = t.primitive_width().expect("primitive types have a width");
            let values = &data.buffers()[0].as_slice()[data.offset() * w..];
            keyed(col, |r| &values[r * w..(r + 1) * w])
        }
        DataType::Null => keyed(col, |_| b""),
        DataType::Boolean => keyed(col, |r| if col.as_boolean().value(r) { b"1" } else { b"0" }),
        DataType::Utf8 => keyed(col, |r| col.as_string::<i32>().value(r).as_bytes()),
        DataType::LargeUtf8 => keyed(col, |r| col.as_string::<i64>().value(r).as_bytes()),
        DataType::Utf8View => keyed(col, |r| col.as_string_view().value(r).as_bytes()),
        DataType::Binary => keyed(col, |r| col.as_binary::<i32>().value(r)),
        DataType::LargeBinary => keyed(col, |r| col.as_binary::<i64>().value(r)),
        DataType::BinaryView => keyed(col, |r| col.as_binary_view().value(r)),
        t => return Err(Error::Invalid(format!("arguments of type {t} cannot be keyed yet"))),
    })
}

fn keyed<'a>(col: &'a dyn Array, bytes: impl Fn(usize) -> &'a [u8]) -> Vec<Key> {
    let ty = col.data_type().to_string();
    let key = |r: usize| match col.is_null(r) {
        true => Key::derive(Domain::Cell, &[b"value", ty.as_bytes(), b"null"]),
        false => Key::derive(Domain::Cell, &[b"value", ty.as_bytes(), b"=", bytes(r)]),
    };
    (0..col.len()).map(key).collect()
}

#[cfg(test)]
#[path = "tests/cell.rs"]
pub(crate) mod tests;
