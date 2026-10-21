//! The stages a job is built from (plan.md "Execution model").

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
/// order) and the worker input batch (one column per parameter).
pub(crate) fn call_args(
    node: &str,
    args: &[ArgSpec],
    batch: &RecordBatch,
    computed: &[String],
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
                return Err(Error::Planning(format!(
                    "node {node}: Value arguments of per-row ops are not implemented yet"
                )));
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

pub(crate) fn key_hex(keys: &[Key]) -> Vec<Option<String>> {
    keys.iter().map(|k| Some(k.to_hex())).collect()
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
