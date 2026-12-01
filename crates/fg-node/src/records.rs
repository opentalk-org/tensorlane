//! Call and failure records. Call records (`fg.calls`): one per attempt of a worker call, which
//! the node writes as rows of `fg.calls` in the part of the cells they describe (contracts K9, §8
//! decision 15); a stage's call-site constants are decoded once, as text, for every record's
//! `args`. Failure records (`records`): one per failed row, written to `fg.errors`. Log records
//! (`Logs`): the lines a driver's calls wrote, written to `fg.logs` like call records.

use crate::batcher::Failure;
use arrow_array::builder::{MapBuilder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch, StringArray, TimestampMicrosecondArray, UInt32Array, UInt64Array};
use fg_logic::ir::{OpSpec, Param};
use fg_model::ids::Key;
use fg_model::{Error, Result};
use lance::deps::datafusion::arrow::compute::take;
use lance::deps::datafusion::arrow::util::display::array_value_to_string;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// A stage's call-site constants as `(parameter, text)`: what `fg.calls.args` holds.
pub(crate) struct CallArgs(Vec<(String, String)>);

/// The field metadata key of an opened `fg.secret(name)` constant: records show `secret:<name>`.
pub(crate) const SECRET: &str = "fg.secret";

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
    Ok(Some(RecordBatch::try_from_iter([
        ("_id", text(&|c| format!("{}-{}-{}", c.key, c.at.0, c.attempt))),
        ("op", text(&|_| op.name.clone())),
        ("op_key", text(&|_| op.op_key.to_string())),
        ("call_key", text(&|c| c.key.to_string())),
        ("attempt", Arc::new(UInt32Array::from_iter_values(calls.iter().map(|c| c.attempt))) as ArrayRef),
        ("started", time(&|c| c.at.0)),
        ("finished", time(&|c| c.at.1)),
        ("status", text(&|c| if c.ok { "ok" } else { "failed" }.to_owned())),
        ("rows_in", count(&|c| c.rows.0)),
        ("rows_out", count(&|c| if c.ok { c.rows.1 } else { 0 })),
        ("args", Arc::new(map.finish())),
    ])?))
}

/// The `fg.logs` rows of one driver's calls. `expect` names the calls from their records (a Python
/// worker marks each one's output with two `end` marks: stdout and stderr); `take` moves their
/// captured lines out of the process table's queue (`procs::Shared::logs`), leaving other calls'.
#[derive(Default)]
pub(crate) struct Logs(BTreeMap<String, (String, usize)>); // call key → (op, end marks still due)

static LOG_IDS: AtomicU64 = AtomicU64::new(0);

impl Logs {
    pub(crate) fn expect(&mut self, calls: &RecordBatch) -> Result<()> {
        use arrow_array::cast::AsArray;
        let text = |c: &str| calls.column_by_name(c).and_then(|a| a.as_string_opt::<i32>());
        let lack = || Error::Invalid("call records lack call_key and op".into());
        let (keys, ops) = (text("call_key").ok_or_else(lack)?, text("op").ok_or_else(lack)?);
        for (key, op) in keys.iter().zip(ops.iter()).filter_map(|(k, o)| Some((k?, o?))) {
            self.0.entry(key.to_owned()).or_insert_with(|| (op.to_owned(), 0)).1 += 2;
        }
        Ok(())
    }

    /// Every expected call's output ended.
    pub(crate) fn done(&self) -> bool {
        self.0.is_empty()
    }

    /// The lines of the expected calls captured so far, as `fg.logs` records; `None` for none.
    pub(crate) fn take(&mut self, shared: &crate::procs::Shared) -> Result<Option<RecordBatch>> {
        let mut lines: Vec<(String, crate::procs::LogLine)> = vec![];
        let mut queue = shared.logs.lock().unwrap();
        let mut rest = VecDeque::with_capacity(queue.len());
        for l in queue.drain(..) {
            match l.call.as_ref().and_then(|c| self.0.get_mut(c)) {
                None => rest.push_back(l),
                Some(due) if l.stream == "end" => due.1 = due.1.saturating_sub(1),
                Some(due) => lines.push((due.0.clone(), l)),
            }
        }
        *queue = rest;
        drop(queue);
        self.0.retain(|_, due| due.1 > 0);
        if lines.is_empty() {
            return Ok(None);
        }
        let id = LOG_IDS.fetch_add(lines.len() as u64, Relaxed);
        let text = |f: &dyn Fn(usize, &(String, crate::procs::LogLine)) -> String| -> ArrayRef {
            Arc::new(StringArray::from_iter_values(lines.iter().enumerate().map(|(i, l)| f(i, l))))
        };
        let times = lines.iter().map(|l| l.1.time);
        Ok(Some(RecordBatch::try_from_iter([
            (
                "_id",
                text(&|i, (_, l)| {
                    format!("{}-{}-{}", l.call.as_deref().unwrap_or(""), l.time, id + i as u64)
                }),
            ),
            ("op", text(&|_, l| l.0.clone())),
            ("worker", text(&|_, l| l.1.worker.clone())),
            ("process", text(&|_, l| l.1.process.to_string())),
            (
                "time",
                Arc::new(TimestampMicrosecondArray::from_iter_values(times).with_timezone("UTC")) as ArrayRef,
            ),
            ("stream", text(&|_, l| l.1.stream.to_owned())),
            ("line", text(&|_, l| l.1.line.clone())),
        ])?))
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
