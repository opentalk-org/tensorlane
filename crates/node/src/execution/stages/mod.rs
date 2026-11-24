//! The stages a job is built from (plan.md "Execution model").

pub mod actor;
pub mod expand;
pub mod feed;
pub mod loop_rows;
pub(crate) mod misses;
pub mod of;
pub mod source;
pub mod stream;
pub mod table;
pub mod view;
pub mod yields;

use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch};
use arrow::datatypes::{Field, Schema};
use fg_core::{Error, Key, Result};
use fg_protocol::{ArgSpec, ArgValue};
use fg_store::system::{CallArgs, ErrorEvent, LogEvent};

use crate::execution::runtime::Ctx;
use crate::execution::util::{extract, row_struct};
use crate::execution::worker::{LogLine, RowError};

/// The per-row arguments of a call over `batch`: the arrays its cell keys hash (parameter
/// order) and the worker input batch (one column per parameter). `values` holds the
/// resolved `Value` arguments (one row each), repeated for every row; their identity is in
/// the caller's key base, so they are not hashed per row.
pub(crate) fn call_args(
    node: &str,
    args: &[ArgSpec],
    batch: &RecordBatch,
    computed: &[String],
    values: &[ResolvedValue],
) -> Result<(Vec<ArrayRef>, RecordBatch)> {
    let mut arrays = Vec::new();
    let mut fields = vec![Field::new("_id", arrow::datatypes::DataType::Utf8, true)];
    let mut cols: Vec<ArrayRef> = vec![
        batch
            .column_by_name("_id")
            .cloned()
            .ok_or_else(|| Error::Storage("batch without _id".into()))?,
    ];
    for a in args {
        let (arr, meta) = match &a.value {
            ArgValue::Column { column, fields, .. } => extract(batch, column, fields),
            ArgValue::Rows { .. } => (row_struct(batch, computed)?, Default::default()),
            ArgValue::Const { .. } | ArgValue::Secret { .. } | ArgValue::Stream { .. } => continue,
            ArgValue::Value { .. } => {
                let v = values.iter().find(|v| v.param == a.param).ok_or_else(|| {
                    Error::Planning(format!("node {node}: Value {:?} was not resolved", a.param))
                })?;
                let zeros = arrow::array::UInt32Array::from(vec![0u32; batch.num_rows()]);
                let arr = arrow::compute::take(&v.array, &zeros, None).map_err(Error::storage)?;
                fields.push(
                    Field::new(&a.param, arr.data_type().clone(), true)
                        .with_metadata(v.metadata.clone()),
                );
                cols.push(arr);
                continue;
            }
        };
        arrays.push(arr.clone());
        fields.push(Field::new(&a.param, arr.data_type().clone(), true).with_metadata(meta));
        cols.push(arr);
    }
    let input =
        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(Error::storage)?;
    Ok((arrays, input))
}

/// A `Value` argument of a per-row op or source, read once per job.
#[derive(Clone)]
pub(crate) struct ResolvedValue {
    pub(crate) param: String,
    pub(crate) array: ArrayRef,
    pub(crate) metadata: std::collections::HashMap<String, String>,
}

/// Wait for the `Value` arguments of a call (their calls may run in this job), and return
/// them with `key_base` extended by each value's content: a new value recomputes.
pub(crate) async fn resolve_value_args(
    ctx: &Ctx,
    args: &[ArgSpec],
    key_base: Key,
) -> Result<(Vec<ResolvedValue>, Key)> {
    let mut values = Vec::new();
    let mut key = key_base;
    for a in args {
        let ArgValue::Value { node } = &a.value else {
            continue;
        };
        let blob = ctx.value_blob(node).await?;
        let batch = stream::decode_value(&ctx.tables.store().blobs().read(&blob).await?)?;
        let field = batch.schema().field(0).clone();
        key = fg_core::Hasher::new("fg-value")
            .raw(&key.0)
            .field(a.param.as_bytes())
            .raw(blob.as_bytes())
            .finish();
        values.push(ResolvedValue {
            param: a.param.clone(),
            array: batch.column(0).clone(),
            metadata: field.metadata().clone(),
        });
    }
    Ok((values, key))
}

/// One attempt's response and the rows of the request it answers (its row `j` is row
/// `rows[j]` of the request).
pub(crate) struct Attempt<R> {
    pub resp: R,
    pub rows: Vec<u32>,
}

/// Run `attempt` on all rows of `input`, then on the rows that failed, after a backoff (100 ms,
/// doubling, and at least half as long as the failed attempt took), up to `retries` attempts
/// in all. The backoff holds no worker process, so the rows that waited for the failed
/// attempt pass the failing one. Returns every attempt, and the last error of each row that
/// failed all of them (with the number of attempts, rows of `input`).
pub(crate) async fn with_retries<R, F, Fut>(
    input: &RecordBatch,
    retries: u32,
    errors: impl Fn(&R) -> &[RowError],
    mut attempt: F,
) -> Result<(Vec<Attempt<R>>, Vec<RowError>)>
where
    F: FnMut(Vec<u32>, RecordBatch) -> Fut,
    Fut: std::future::Future<Output = Result<R>>,
{
    let mut rows: Vec<u32> = (0..input.num_rows() as u32).collect();
    let mut started = std::time::Instant::now();
    let mut resp = attempt(rows.clone(), input.clone()).await?;
    let mut attempts = Vec::new();
    let mut failures: Vec<RowError> = Vec::new();
    let mut backoff = std::time::Duration::from_millis(100);
    for tries in 1.. {
        let mut bad = vec![false; rows.len()];
        failures.clear();
        for e in errors(&resp) {
            bad[e.row as usize] = true;
            failures.push(RowError {
                row: rows[e.row as usize],
                attempt: tries,
                ..e.clone()
            });
        }
        let failed: Vec<u32> = rows
            .iter()
            .zip(&bad)
            .filter(|(_, b)| **b)
            .map(|(r, _)| *r)
            .collect();
        attempts.push(Attempt { resp, rows });
        rows = failed;
        if rows.is_empty() || tries >= retries {
            break;
        }
        tokio::time::sleep(backoff.max(started.elapsed() / 2)).await;
        backoff *= 2;
        started = std::time::Instant::now();
        resp = attempt(
            rows.clone(),
            crate::execution::util::take_rows(input, &rows)?,
        )
        .await?;
    }
    Ok((attempts, failures))
}

/// `fg.calls.args` of a call site: plain values as their text, columns and tables by name,
/// a `Value` by the id of the call that returned it, a secret by its name only.
pub(crate) async fn args_text(ctx: &Ctx, args: &[ArgSpec]) -> Result<Arc<CallArgs>> {
    let mut out = Vec::with_capacity(args.len());
    for a in args {
        let named = |parts: Vec<&String>| {
            parts
                .into_iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(".")
        };
        let text = match &a.value {
            ArgValue::Const { text, .. } => text.clone(),
            ArgValue::Column {
                table,
                column,
                fields,
            } => named([table, column].into_iter().chain(fields).collect()),
            ArgValue::Rows { table } => table.clone(),
            ArgValue::Stream {
                table,
                column,
                fields,
            } => named(std::iter::once(table).chain(column).chain(fields).collect()),
            ArgValue::Value { node } => ctx.value_call(node).await?.0,
            ArgValue::Secret { name } => format!("secret('{name}')"),
        };
        out.push((a.param.clone(), text));
    }
    Ok(Arc::new(out))
}

pub(crate) fn report_errors(
    ctx: &Ctx,
    op: &str,
    call: Option<&str>,
    ids: &[Option<String>],
    errors: &[RowError],
) {
    if !errors.is_empty() {
        ctx.failed_rows
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
    for e in errors {
        ctx.system.error(ErrorEvent {
            job: ctx.job_id.clone(),
            op: op.to_string(),
            call: call.map(str::to_string),
            row_id: ids.get(e.row as usize).cloned().flatten(),
            attempts: e.attempt,
            error_type: e.error_type.clone(),
            message: e.message.clone(),
            traceback: e.traceback.clone(),
            time: fg_catalog_now(),
        });
    }
}

pub(crate) fn report_logs(ctx: &Ctx, op: &str, worker: &str, logs: &[LogLine]) {
    for l in logs {
        ctx.system.log(LogEvent {
            job: ctx.job_id.clone(),
            op: op.to_string(),
            worker: worker.to_string(),
            process: std::process::id().to_string(),
            time: fg_catalog_now(),
            stream: l.stream.clone(),
            line: l.line.clone(),
        });
    }
}

/// Time a stage waited: for input, for a free lane (every chunk it may run at once is
/// running), or for its readers to take its output.
pub(crate) enum Waited {
    Starved(std::time::Duration),
    Saturated(std::time::Duration),
    Blocked(std::time::Duration),
}

impl Waited {
    /// As counters of each op the stage computes (`fg.edges`).
    pub(crate) fn report(self, ctx: &Ctx, ops: impl IntoIterator<Item = impl AsRef<str>>) {
        let us = |d: std::time::Duration| d.as_micros() as u64;
        let p = match self {
            Waited::Starved(d) => fg_protocol::Progress {
                starved_us: us(d),
                ..Default::default()
            },
            Waited::Saturated(d) => fg_protocol::Progress {
                saturated_us: us(d),
                ..Default::default()
            },
            Waited::Blocked(d) => fg_protocol::Progress {
                blocked_us: us(d),
                ..Default::default()
            },
        };
        if p == fg_protocol::Progress::default() {
            return;
        }
        for op in ops {
            ctx.control.progress(&ctx.job_id, op.as_ref(), p.clone());
        }
    }
}

pub(crate) fn fg_catalog_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
}

/// What of one op hit in a stage (cells, parents or whole calls): one `fg.calls` row for
/// the job, written when the stage ends, so an unchanged rerun adds a row per op, not per
/// batch, parent or call (design §3.4).
#[derive(Default)]
pub(crate) struct Hits(std::sync::Mutex<Option<Summed>>);

struct Summed {
    started: i64,
    rows_in: u64,
    rows_out: u64,
    rows_cached: u64,
    call_key: HitKey,
}

/// The call key of a summed row: that of the one call it stands for.
#[derive(PartialEq)]
enum HitKey {
    One(Key),
    Many,
}

impl Hits {
    pub(crate) fn add(&self, rows_in: u64, rows_out: u64, rows_cached: u64, call: Option<Key>) {
        let key = call.map_or(HitKey::Many, HitKey::One);
        let mut s = self.0.lock().unwrap();
        match s.as_mut() {
            Some(s) => {
                s.rows_in += rows_in;
                s.rows_out += rows_out;
                s.rows_cached += rows_cached;
                if s.call_key != key {
                    s.call_key = HitKey::Many;
                }
            }
            None => {
                *s = Some(Summed {
                    started: fg_catalog_now(),
                    rows_in,
                    rows_out,
                    rows_cached,
                    call_key: key,
                })
            }
        }
    }

    pub(crate) fn record(&self, ctx: &Ctx, op: &str, op_key: Key, args: Option<Arc<CallArgs>>) {
        let Some(s) = self.0.lock().unwrap().take() else {
            return;
        };
        ctx.system.call(fg_store::system::CallEvent {
            id: fg_core::new_call_id(),
            job: ctx.job_id.clone(),
            op: op.to_string(),
            op_key: op_key.to_hex(),
            call_key: match s.call_key {
                HitKey::One(k) => Some(k.to_hex()),
                HitKey::Many => None,
            },
            partition: 0,
            worker: String::new(),
            attempt: 1,
            started: s.started,
            finished: Some(fg_catalog_now()),
            status: "succeeded".into(),
            rows_in: s.rows_in,
            rows_out: s.rows_out,
            rows_cached: s.rows_cached,
            cursor: None,
            gpu_seconds: 0.0,
            times: None,
            args,
        });
    }
}
