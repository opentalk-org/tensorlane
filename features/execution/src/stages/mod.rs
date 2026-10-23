//! The stages a job is built from (plan.md "Execution model").

pub mod actor;
pub mod expand;
pub mod feed;
pub mod loop_rows;
mod misses;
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
use fg_system::{ErrorEvent, LogEvent};

use crate::runtime::Ctx;
use crate::util::{extract, row_struct};
use crate::worker::{LogLine, RowError};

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

pub(crate) fn report_errors(
    ctx: &Ctx,
    op: &str,
    call: Option<&str>,
    ids: &[Option<String>],
    errors: &[RowError],
) {
    for e in errors {
        ctx.system.error(ErrorEvent {
            job: ctx.job_id.clone(),
            op: op.to_string(),
            call: call.map(str::to_string),
            row_id: ids.get(e.row as usize).cloned().flatten(),
            attempt: e.attempt,
            error_type: e.error_type.clone(),
            message: e.message.clone(),
            traceback: e.traceback.clone(),
            time: fg_catalog_now(),
        });
    }
}

/// A duplicate `_id` in an op's yields fails the job; `fg.errors` records it first.
pub(crate) async fn report_duplicate(ctx: &Ctx, op: &str, r: &Result<()>) -> Result<()> {
    if let Err(Error::Definition(m)) = r
        && m.contains("duplicate _id")
    {
        ctx.system.error(ErrorEvent {
            job: ctx.job_id.clone(),
            op: op.to_string(),
            call: None,
            row_id: None,
            attempt: 1,
            error_type: "DuplicateId".into(),
            message: m.clone(),
            traceback: String::new(),
            time: fg_catalog_now(),
        });
        ctx.system.flush().await?;
    }
    Ok(())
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

pub(crate) fn fg_catalog_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
}
