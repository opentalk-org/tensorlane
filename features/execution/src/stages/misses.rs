//! Sending a column's cache misses to workers. Ops with `batch=` go through the op's
//! dynamic batching queue (features/batching), shared by every table stage of the job that
//! calls the op with the same arguments; other ops get one request per stage batch.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, new_null_array};
use arrow::compute::interleave;
use arrow::datatypes::{DataType, Field, Schema};
use fg_batching::{Batcher, Dispatch, Outcome, Policy};
use fg_core::{Error, Result};
use fg_protocol::{ArgValue, BatchSpec};

use super::report_logs;
use crate::runtime::Ctx;
use crate::stages::table::ColumnPlan;
use crate::util::{cast_to, common_type};
use crate::worker::{RowError, RowsRequest, RowsResponse};

impl Outcome for RowsResponse {
    fn out_of_memory(&self) -> bool {
        self.errors.iter().any(|e| e.out_of_memory)
    }
}

/// Results for `input` (the misses of one stage batch), aligned with its rows. Logs are
/// already reported.
pub(crate) async fn call(
    ctx: &Arc<Ctx>,
    c: &ColumnPlan,
    batch: &RecordBatch,
    misses: &[u32],
    input: RecordBatch,
    streams: Option<Arc<dyn crate::worker::StreamFeed>>,
) -> Result<RowsResponse> {
    let Some(spec) = &c.op.options.batch else {
        let resp = ctx
            .workers
            .call_rows(RowsRequest {
                streams,
                job_id: ctx.job_id.clone(),
                node: c.node.clone(),
                op: c.op.name.clone(),
                input,
            })
            .await?;
        report_logs(ctx, &c.op.name, &resp.worker, &resp.logs);
        return Ok(resp);
    };
    let n = input.num_rows();
    let costs = costs(ctx, c, spec, batch, misses, &input).await?;
    let parts = batcher(ctx, c, spec, &input).submit(input, costs).await?;

    let mut pieces: Vec<ArrayRef> = Vec::new();
    let mut meta = Default::default();
    let mut index = vec![(usize::MAX, 0usize); n];
    let mut errors = Vec::new();
    let mut worker = String::new();
    for p in &parts {
        let o = &p.outcome;
        let vi = o
            .values
            .schema()
            .index_of("value")
            .map_err(|_| Error::Worker("worker result has no value column".into()))?;
        if !o.values.schema().field(vi).metadata().is_empty() {
            meta = o.values.schema().field(vi).metadata().clone();
        }
        pieces.push(o.values.column(vi).clone());
        let k = pieces.len() - 1;
        for (chunk_row, row) in &p.rows {
            index[*row as usize] = (k, *chunk_row as usize);
            errors.extend(
                o.errors
                    .iter()
                    .filter(|e| e.row == *chunk_row)
                    .map(|e| RowError {
                        row: *row,
                        ..e.clone()
                    }),
            );
        }
        worker.clone_from(&o.worker);
    }
    let refs: Vec<&ArrayRef> = pieces.iter().collect();
    let dt = common_type(&refs);
    let mut cast: Vec<ArrayRef> = pieces
        .iter()
        .map(|p| cast_to(p, &dt))
        .collect::<Result<_>>()?;
    cast.push(new_null_array(&dt, 1));
    let missing = cast.len() - 1;
    let index: Vec<(usize, usize)> = index
        .into_iter()
        .map(|(k, r)| {
            if k == usize::MAX {
                (missing, 0)
            } else {
                (k, r)
            }
        })
        .collect();
    let arrays: Vec<&dyn Array> = cast.iter().map(|a| a.as_ref()).collect();
    // One batch held every row, in order: its array as it came (no copy), and with it the
    // GPU handles of its values. Otherwise each row's handle goes back to its producer.
    let whole = cast.len() == 2
        && cast[0].len() == n
        && index.iter().enumerate().all(|(i, s)| *s == (0, i));
    let values = if whole {
        cast[0].clone()
    } else {
        interleave(&arrays, &index).map_err(Error::storage)?
    };
    let mut fields = vec![Field::new("value", dt, true).with_metadata(meta)];
    let mut columns = vec![values];
    for p in &parts {
        for (h, producer) in fg_protocol::split_handles(&p.outcome.values).1 {
            if whole {
                fields.push(
                    Field::new(
                        format!("{}value", fg_protocol::HANDLES),
                        DataType::Binary,
                        true,
                    )
                    .with_metadata([(fg_protocol::PRODUCER.to_string(), producer)].into()),
                );
                columns.push(h);
            } else {
                let mine =
                    arrow::array::UInt32Array::from_iter_values(p.rows.iter().map(|(c, _)| *c));
                let h = arrow::compute::take(h.as_ref(), &mine, None).map_err(Error::storage)?;
                ctx.workers.discard(&producer, h).await;
            }
        }
    }
    let values =
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(Error::storage)?;
    Ok(RowsResponse {
        values,
        errors,
        logs: Vec::new(),
        worker,
    })
}

/// The cost of each miss: a numeric column (an argument of the op, else a column of the
/// table), or the `cost` function evaluated by the worker over the whole request.
async fn costs(
    ctx: &Ctx,
    c: &ColumnPlan,
    spec: &BatchSpec,
    batch: &RecordBatch,
    misses: &[u32],
    input: &RecordBatch,
) -> Result<Vec<f64>> {
    let n = input.num_rows();
    if spec.cost_callable {
        return ctx
            .workers
            .call_costs(RowsRequest {
                streams: None,
                job_id: ctx.job_id.clone(),
                node: c.node.clone(),
                op: c.op.name.clone(),
                input: input.clone(),
            })
            .await;
    }
    let Some(name) = &spec.cost_column else {
        return Ok(vec![0.0; n]);
    };
    let (column, rows): (&ArrayRef, Option<&[u32]>) = match input.column_by_name(name) {
        Some(a) => (a, None),
        None => match batch.column_by_name(name) {
            Some(a) => (a, Some(misses)),
            None => {
                return Err(Error::Planning(format!(
                    "op {}: Batch(cost={name:?}) names no argument or column of the table",
                    c.op.name
                )));
            }
        },
    };
    let f = arrow::compute::cast(column, &DataType::Float64).map_err(|e| {
        Error::Planning(format!(
            "op {}: Batch(cost={name:?}) is not numeric: {e}",
            c.op.name
        ))
    })?;
    let f = f.as_primitive::<arrow::datatypes::Float64Type>();
    let at = |i: usize| if f.is_null(i) { 0.0 } else { f.value(i) };
    Ok(match rows {
        None => (0..n).map(at).collect(),
        Some(rows) => rows.iter().map(|r| at(*r as usize)).collect(),
    })
}

/// The batching queue of an op for one set of plain arguments and one input schema (rows
/// can share a batch only if the function gets the same constants for all of them).
fn batcher(
    ctx: &Arc<Ctx>,
    c: &ColumnPlan,
    spec: &BatchSpec,
    input: &RecordBatch,
) -> Batcher<RowsResponse> {
    let consts: Vec<String> = c
        .args
        .iter()
        .filter_map(|a| match &a.value {
            ArgValue::Const { hash, .. } => Some(format!("{}={}", a.param, hash.to_hex())),
            ArgValue::Secret { name } => Some(format!("{}=secret:{name}", a.param)),
            _ => None,
        })
        .collect();
    let key = format!(
        "{}|{}|{:?}",
        c.op.name,
        consts.join(","),
        input.schema().fields()
    );
    let processes = ctx
        .plan
        .graph
        .workers
        .iter()
        .find(|w| w.ops.contains(&c.op.name))
        .map_or(1, |w| w.count.max(1) as usize);
    let policy = Policy {
        max_items: spec.max_items.max(1) as usize,
        max_cost: spec.max_cost,
        max_wait: Duration::from_millis(spec.max_wait_ms),
        inflight: processes * c.op.options.concurrency.max(1) as usize,
    };
    ctx.batcher(&key, || {
        let (ctx, node, op) = (ctx.clone(), c.node.clone(), c.op.name.clone());
        let dispatch: Dispatch<RowsResponse> = Arc::new(move |input: RecordBatch| {
            let (ctx, node, op) = (ctx.clone(), node.clone(), op.clone());
            Box::pin(async move {
                let resp = ctx
                    .workers
                    .call_rows(RowsRequest {
                        streams: None,
                        job_id: ctx.job_id.clone(),
                        node,
                        op: op.clone(),
                        input,
                    })
                    .await?;
                report_logs(&ctx, &op, &resp.worker, &resp.logs);
                Ok(resp)
            })
        });
        Batcher::spawn(policy, dispatch)
    })
}
