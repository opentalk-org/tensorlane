//! Call and failure records. Call records (`fg.calls`): one per attempt of a worker call, which
//! the node writes as rows of `fg.calls` in the part of the cells they describe (contracts K9, §8
//! decision 15); a stage's call-site constants are decoded once, as text, for every record's
//! `args`. Failure records (`records`): one per failed row, written to `fg.errors`. Log records
//! (`logs`): the lines a lease's workers wrote, written to `fg.logs` like call records.

use crate::batcher::Fault;
use crate::tmpdir::LogLine;
use arrow_array::builder::{MapBuilder, StringBuilder};
use arrow_array::{Array, ArrayRef, Float64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_array::{UInt32Array, UInt64Array};
use fg_logic::ir::{OpSpec, Param};
use fg_model::ids::Key;
use fg_model::{Error, Result};
use lance::deps::datafusion::arrow::compute::{concat_batches, take};
use lance::deps::datafusion::arrow::util::display::array_value_to_string;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// A stage's call-site constants as `(parameter, text)`: what `fg.calls.args` holds.
pub(crate) struct CallArgs(Vec<(String, String)>);

/// The field metadata key of an opened `fg.secret(name)` constant: records show `secret:<name>`.
pub(crate) const SECRET: &str = "fg.secret";

/// Turns each constant holding a blob value's address (`formats::VALUE`: its field path) into the
/// value it selects, read once per lease; its hash, the value's key, stays.
pub(crate) async fn open_values(
    store: &fg_store::objstore::Store,
    graph: &mut fg_logic::ir::GraphSpec,
) -> Result<()> {
    use arrow_array::cast::AsArray;
    use lance::deps::datafusion::arrow::ipc::reader::StreamReader;
    fn each<'a>(p: &'a mut Param, out: &mut Vec<&'a mut String>) {
        match p {
            Param::Constant { value, .. } => out.push(value),
            Param::List(ps) => ps.iter_mut().for_each(|p| each(p, out)),
            Param::Map(ps) => ps.values_mut().for_each(|p| each(p, out)),
            _ => {}
        }
    }
    let mut hexes = vec![];
    for node in graph.nodes.values_mut() {
        use fg_logic::ir::Node::{Actor, Column, Rows, Value};
        if let Column { params, .. } | Value { params, .. } | Rows { params, .. } | Actor { params, .. } =
            node
        {
            params.values_mut().for_each(|p| each(p, &mut hexes));
        }
    }
    for hex in hexes {
        let Ok((meta, blob)) = crate::stamp::constant(hex) else { continue };
        let Some(path) = meta.get(fg_model::formats::VALUE) else { continue };
        let fields: Vec<String> = serde_json::from_str(path).map_err(|e| Error::Corrupt(e.to_string()))?;
        let at = blob
            .as_struct_opt()
            .and_then(|b| b.column_by_name("at"))
            .and_then(|a| a.as_fixed_size_binary_opt());
        let at = at
            .and_then(|a| a.value(0).try_into().ok())
            .ok_or_else(|| Error::Corrupt("value address".into()))?;
        let span = fg_model::formats::blob_span(&at);
        let bytes = fg_store::blobs::read(store, span, 0..span.len).await?;
        let mut read = StreamReader::try_new(std::io::Cursor::new(bytes), None)?;
        let batch = read.next().ok_or_else(|| Error::Corrupt("value: no rows".into()))??;
        let (meta, array) = crate::stamp::leaf(&batch, "value", &fields)?;
        let field = arrow_schema::Field::new("value", array.data_type().clone(), true).with_metadata(meta);
        let one = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(vec![field])), vec![array])?;
        *hex = ipc(&one)?.iter().map(|b| format!("{b:02x}")).collect();
    }
    Ok(())
}

impl CallArgs {
    pub(crate) fn of(params: &[(String, Param)]) -> CallArgs {
        let text = |p: &Param| match p {
            Param::Constant { value, .. } => match crate::stamp::constant(value).ok()? {
                (meta, _) if meta.contains_key(SECRET) => Some(format!("secret:{}", meta[SECRET])),
                (_, a) => array_value_to_string(&a, 0).ok(),
            },
            _ => None,
        };
        CallArgs(params.iter().filter_map(|(k, p)| Some((k.clone(), text(p)?))).collect())
    }
}

/// One attempt of a worker call: its call key, attempt number, `(rows in, rows out)`, start
/// and finish (µs since the epoch), and whether it returned values.
pub(crate) struct CallRecord {
    pub key: Key,
    pub attempt: u32,
    pub rows: (usize, usize),
    pub at: (i64, i64),
    pub ok: bool,
    /// What the worker measured (`Stats`: `worker_s`, `gpu_seconds`, `blob_s`); none when it sent none.
    pub stats: Option<fg_model::wire::CallStats>,
    /// Rows the cache answered (a batch's hits, one record: status `cached`); 0 for a worker call.
    pub cached: usize,
}

/// How a call ran out of memory: both split the batch; `fg.errors` names them apart.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Oom {
    /// The user code raised `MemoryError` or CUDA OOM: `MemoryError`.
    Raised,
    /// The memory monitor, a cgroup or the kernel killed the worker: `OutOfMemory` (errors.md).
    Killed,
}

/// A row's final failure, after its attempts.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Failure {
    pub(crate) fault: Fault,
    pub(crate) attempts: u32,
}

impl Failure {
    pub(crate) fn texts(&self) -> (&str, &str, &str) {
        match &self.fault {
            Fault::User { type_name, message, traceback } => (type_name, message, traceback),
            Fault::Oom(Oom::Raised, m) => ("MemoryError", m, ""),
            Fault::Oom(Oom::Killed, m) => ("OutOfMemory", m, ""),
            Fault::Lost(m) => ("FieldgraphError", m, ""),
        }
    }
}

/// Microseconds since the epoch.
pub(crate) fn micros() -> i64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    since.as_micros() as i64
}

/// The `fg.calls` records of `op`'s `calls` (`fg_store::system::dataset_rows` stores them);
/// `None` for no call.
pub(crate) fn calls(op: &OpSpec, args: &CallArgs, calls: &[CallRecord]) -> Result<Option<RecordBatch>> {
    if calls.is_empty() {
        return Ok(None);
    }
    let text = |f: &dyn Fn(&CallRecord) -> String| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(calls.iter().map(f)))
    };
    let time = |f: &dyn Fn(&CallRecord) -> i64| -> ArrayRef {
        Arc::new(TimestampMicrosecondArray::from_iter_values(calls.iter().map(f)).with_timezone("UTC"))
    };
    let seconds = |f: &dyn Fn(&fg_model::wire::CallStats) -> f64| -> ArrayRef {
        Arc::new(Float64Array::from_iter(calls.iter().map(|c| c.stats.as_ref().map(f))))
    };
    let count = |f: &dyn Fn(&CallRecord) -> usize| -> ArrayRef {
        Arc::new(UInt64Array::from_iter_values(calls.iter().map(|c| f(c) as u64)))
    };
    let mut map = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for _ in calls {
        for (k, v) in &args.0 {
            map.keys().append_value(k);
            map.values().append_value(v);
        }
        map.append(true)?;
    }
    let status = |c: &CallRecord| match (c.cached, c.ok) {
        (1.., _) => "cached",
        (0, true) => "succeeded",
        (0, false) => "failed",
    };
    // Every column nullable, as `fg.calls` declares it: one batch has stats, the next may not.
    Ok(Some(RecordBatch::try_from_iter_with_nullable([
        ("_id", text(&|c| format!("{}-{}-{}", c.key, c.at.0, c.attempt)), true),
        ("op", text(&|_| op.name.clone()), true),
        ("op_key", text(&|_| op.op_key.to_string()), true),
        ("call_key", text(&|c| c.key.to_string()), true),
        (
            "attempt",
            Arc::new(UInt32Array::from_iter_values(calls.iter().map(|c| c.attempt))) as ArrayRef,
            true,
        ),
        ("started", time(&|c| c.at.0), true),
        ("finished", time(&|c| c.at.1), true),
        ("status", text(&|c| status(c).into()), true),
        ("rows_in", count(&|c| c.rows.0), true),
        ("rows_out", count(&|c| if c.ok { c.rows.1 } else { 0 }), true),
        ("rows_cached", count(&|c| c.cached), true),
        ("worker_s", seconds(&|s| s.worker_s), true),
        ("gpu_seconds", seconds(&|s| s.gpu_seconds), true),
        ("blob_s", seconds(&|s| s.blob_s), true),
        ("args", Arc::new(map.finish()), true),
    ])?))
}

static LOG_IDS: AtomicU64 = AtomicU64::new(0);

/// `fg.logs` records of a lease's output `lines` (`tmpdir::LeaseLogs::take`), `(op, line)`; a
/// line says how many were `dropped` before them. `None` for none.
pub(crate) fn logs(lines: Vec<crate::tmpdir::OpLine>, dropped: u64) -> Result<Option<RecordBatch>> {
    let gap = (dropped > 0).then(|| {
        let line = format!("fieldgraph: {dropped} worker output lines dropped (the log queue was full)");
        (
            None,
            LogLine { call: None, worker: String::new(), process: 0, time: micros(), stream: "stderr", line },
        )
    });
    let lines: Vec<_> = gap.into_iter().chain(lines).collect();
    if lines.is_empty() {
        return Ok(None);
    }
    let id = LOG_IDS.fetch_add(lines.len() as u64, Relaxed);
    let text = |f: &dyn Fn(usize, &LogLine) -> String| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(lines.iter().enumerate().map(|(i, l)| f(i, &l.1))))
    };
    let times = lines.iter().map(|l| l.1.time);
    let ops: ArrayRef = Arc::new(StringArray::from_iter(lines.iter().map(|l| l.0.as_deref())));
    Ok(Some(RecordBatch::try_from_iter([
        ("_id", text(&|i, l| format!("{}-{}-{}", l.process, l.time, id + i as u64))),
        ("op", ops),
        ("worker", text(&|_, l| l.worker.clone())),
        ("process", text(&|_, l| l.process.to_string())),
        (
            "time",
            Arc::new(TimestampMicrosecondArray::from_iter_values(times).with_timezone("UTC")) as ArrayRef,
        ),
        ("stream", text(&|_, l| l.stream.to_owned())),
        ("line", text(&|_, l| l.line.clone())),
    ])?))
}

/// The failure record of call `id` of op `op` (also its `column`): the error's type, message and
/// traceback.
pub(crate) fn error_row(id: &str, op: &str, e: &Error) -> Result<RecordBatch> {
    let text = if let Error::Oom(m) = e { format!("MemoryError\n{m}") } else { e.to_string() };
    let mut text = text.splitn(3, '\n').map(str::to_owned).collect::<Vec<_>>();
    text.resize(3, String::new());
    let col = |s: &str| Arc::new(StringArray::from(vec![s])) as ArrayRef;
    let names = ["_id", "column", "error_type", "message", "traceback", "op"];
    let values = [id, op, &text[0], &text[1], &text[2], op];
    Ok(RecordBatch::try_from_iter(names.into_iter().zip(values.map(col)))?)
}

/// A return value's bytes: one Arrow IPC stream.
pub(crate) fn ipc(batch: &RecordBatch) -> Result<Vec<u8>> {
    use lance::deps::datafusion::arrow::ipc::writer::StreamWriter;
    let mut w = StreamWriter::try_new(vec![], &batch.schema())?;
    w.write(batch)?;
    Ok(w.into_inner()?)
}

/// Holds `batch` for the next part: each run of 64 small batches at the tail becomes one, so rows
/// held for a commit interval cost their bytes, not arrays and a schema per row.
pub(crate) fn hold(held: &mut Vec<RecordBatch>, batch: RecordBatch) {
    held.push(batch);
    let at = held.len() - held.iter().rev().take_while(|b| b.num_rows() < 64).count();
    if held.len() - at < 64 {
        return;
    }
    if let Ok(one) = concat_batches(&held[at].schema(), &held[at..]) {
        held.truncate(at);
        held.push(one);
    }
}

#[cfg(test)]
#[path = "tests/records.rs"]
mod tests;

/// One failure record per failed row: `_id`, `column`, `error_type`, `message`, `traceback`,
/// `op`, `call` (the call key), `attempts` and `time`.
pub(crate) fn records(
    batch: &RecordBatch,
    column: &str,
    op: &str,
    failed: &[(usize, String, &Failure)],
) -> Result<Option<RecordBatch>> {
    if failed.is_empty() {
        return Ok(None);
    }
    let ids = batch.column_by_name("_id").ok_or_else(|| Error::Invalid("rows without _id".into()))?;
    let ids = take(ids, &UInt32Array::from_iter_values(failed.iter().map(|f| f.0 as u32)), None)?;
    let text = |f: &dyn Fn(&(usize, String, &Failure)) -> String| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(failed.iter().map(f)))
    };
    let micros = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    let time =
        TimestampMicrosecondArray::from(vec![micros.as_micros() as i64; failed.len()]).with_timezone("UTC");
    Ok(Some(RecordBatch::try_from_iter([
        ("_id", ids),
        ("column", text(&|_| column.to_owned())),
        ("error_type", text(&|f| f.2.texts().0.to_owned())),
        ("message", text(&|f| f.2.texts().1.to_owned())),
        ("traceback", text(&|f| f.2.texts().2.to_owned())),
        ("op", text(&|_| op.to_owned())),
        ("call", text(&|f| f.1.clone())),
        ("attempts", Arc::new(UInt32Array::from_iter_values(failed.iter().map(|f| f.2.attempts)))),
        ("time", Arc::new(time)),
    ])?))
}
