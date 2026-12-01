//! Call records (`fg.calls`): one per attempt of a worker call, which the node writes as rows
//! of `fg.calls` in the part of the cells they describe (contracts K9, §8 decision 15). A
//! stage's call-site constants are decoded once, as text, for every record's `args`.

use arrow_array::builder::{MapBuilder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch, StringArray, TimestampMicrosecondArray, UInt32Array, UInt64Array};
use fg_logic::ir::{OpSpec, Param};
use fg_model::Result;
use fg_model::ids::Key;
use lance::deps::datafusion::arrow::util::display::array_value_to_string;
use std::sync::Arc;

/// A stage's call-site constants as `(parameter, text)`: what `fg.calls.args` holds.
pub(crate) struct CallArgs(Vec<(String, String)>);

impl CallArgs {
    pub(crate) fn of(params: &[(String, Param)]) -> CallArgs {
        let text = |p: &Param| match p {
            Param::Constant { value, .. } => {
                crate::stamp::constant(value).ok().and_then(|(_, a)| array_value_to_string(&a, 0).ok())
            }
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

#[cfg(test)]
#[path = "tests/records.rs"]
mod tests;
