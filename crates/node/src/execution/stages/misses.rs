//! Sending a column's cache misses to workers. Ops with `batch=` go through the op's
//! dynamic batching queue (crates/node/src/batching.rs), shared by every table stage of the job that
//! calls the op with the same arguments; other ops get one request per stage batch.

use std::sync::Arc;
use std::time::Duration;

use crate::batching::{Batcher, Dispatch, Fit, Outcome, Policy};
use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, new_null_array};
use arrow::compute::interleave;
use arrow::datatypes::{DataType, Field, Schema};
use fg_core::{Error, Result};
use fg_graph::GraphIndex;
use fg_protocol::{ArgSpec, ArgValue, BatchSpec, Cost, NodeKind, NodeSpec};

use super::{report_logs, with_retries};
use crate::execution::runtime::Ctx;
use crate::execution::stages::table::ColumnPlan;
use crate::execution::util::{cast_to, common_type, is_user_column};
use crate::execution::worker::{RowError, RowsRequest, RowsResponse};

impl Outcome for RowsResponse {
    fn fit(&self, rows: usize) -> Fit {
        if self.errors.iter().any(|e| e.out_of_memory) {
            Fit::OutOfMemory
        } else if !self.errors.is_empty() && self.errors.len() >= rows {
            Fit::Failed
        } else {
            Fit::Ran
        }
    }
}

/// Results for `input` (the misses of one stage batch), aligned with its rows, retried as
/// `with_retries` says. Logs are already reported.
pub(crate) async fn call(
    ctx: &Arc<Ctx>,
    c: &ColumnPlan,
    batch: &RecordBatch,
    misses: &[u32],
    input: RecordBatch,
    streams: Option<Arc<dyn crate::execution::worker::StreamFeed>>,
) -> Result<RowsResponse> {
    let n = input.num_rows();
    let (mut attempts, errors) = with_retries(
        &input,
        c.op.options.retries,
        |r: &RowsResponse| &r.errors,
        |rows: Vec<u32>, input| {
            let misses: Vec<u32> = rows.iter().map(|r| misses[*r as usize]).collect();
            let streams = streams.clone();
            async move { attempt(ctx, c, batch, &misses, input, streams).await }
        },
    )
    .await?;
    if attempts.len() == 1 {
        return Ok(RowsResponse {
            errors,
            ..attempts.pop().expect("one attempt").resp
        });
    }
    let ok: Vec<Vec<(u32, u32)>> = attempts
        .iter()
        .map(|a| {
            let mut bad = vec![false; a.rows.len()];
            for e in &a.resp.errors {
                bad[e.row as usize] = true;
            }
            (0..a.rows.len() as u32)
                .filter(|j| !bad[*j as usize])
                .map(|j| (j, a.rows[j as usize]))
                .collect()
        })
        .collect();
    let parts: Vec<(&RowsResponse, &[(u32, u32)])> = attempts
        .iter()
        .zip(&ok)
        .map(|(a, r)| (&a.resp, r.as_slice()))
        .collect();
    let compute = attempts.iter().map(|a| a.resp.compute).sum();
    let in_worker = attempts.iter().map(|a| a.resp.in_worker).sum();
    let (values, worker) = merge(ctx, n, &parts).await?;
    Ok(RowsResponse {
        values,
        errors,
        logs: Vec::new(),
        worker,
        compute,
        in_worker,
    })
}

/// One attempt at `input`, through the op's batching queue for `batch=` ops.
async fn attempt(
    ctx: &Arc<Ctx>,
    c: &ColumnPlan,
    batch: &RecordBatch,
    misses: &[u32],
    input: RecordBatch,
    streams: Option<Arc<dyn crate::execution::worker::StreamFeed>>,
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
                root_skip: crate::execution::worker::root_skip(&ctx.plan.graph, &c.node),
            })
            .await?;
        report_logs(ctx, &c.op.name, &resp.worker, &resp.logs);
        return Ok(resp);
    };
    let n = input.num_rows();
    let costs = costs(ctx, c, spec, batch, misses, &input).await?;
    let parts = batcher(ctx, c, spec, &input).submit(input, costs).await?;
    let mut errors = Vec::new();
    for p in &parts {
        for (chunk_row, row) in &p.rows {
            errors.extend(
                p.outcome
                    .errors
                    .iter()
                    .filter(|e| e.row == *chunk_row)
                    .map(|e| RowError {
                        row: *row,
                        ..e.clone()
                    }),
            );
        }
    }
    let parts: Vec<(&RowsResponse, &[(u32, u32)])> = parts
        .iter()
        .map(|p| (p.outcome.as_ref(), p.rows.as_slice()))
        .collect();
    let compute = parts
        .iter()
        .map(|(r, _)| r.compute)
        .max()
        .unwrap_or_default();
    let in_worker = parts
        .iter()
        .map(|(r, _)| r.in_worker)
        .try_fold(Duration::ZERO, |m, w| Some(m.max(w?)));
    let (values, worker) = merge(ctx, n, &parts).await?;
    Ok(RowsResponse {
        values,
        errors,
        logs: Vec::new(),
        worker,
        compute,
        in_worker,
    })
}

/// The `value` column of `n` rows from responses that each hold some of them: `(row in the
/// response, row in the result)`; a later response wins, and a row in none is null.
async fn merge(
    ctx: &Ctx,
    n: usize,
    parts: &[(&RowsResponse, &[(u32, u32)])],
) -> Result<(RecordBatch, String)> {
    let mut pieces: Vec<ArrayRef> = Vec::new();
    let mut meta = Default::default();
    let mut index = vec![(usize::MAX, 0usize); n];
    let mut worker = String::new();
    for (o, rows) in parts {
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
        for (chunk_row, row) in rows.iter() {
            index[*row as usize] = (k, *chunk_row as usize);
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
    for (o, rows) in parts {
        for (h, producer) in fg_protocol::split_handles(&o.values).1 {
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
                    arrow::array::UInt32Array::from_iter_values(rows.iter().map(|(c, _)| *c));
                let h = arrow::compute::take(h.as_ref(), &mine, None).map_err(Error::storage)?;
                ctx.workers.discard(&producer, h).await;
            }
        }
    }
    let values =
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(Error::storage)?;
    Ok((values, worker))
}

/// Check `Batch(cost="name")` of a listed per-row call against its table before any op
/// runs: the name is an argument of the call, or a numeric column of the table. A table
/// that is live, written in this job, not written yet or gaining that column in the job
/// is checked at its first batch instead.
pub(crate) async fn check_cost(ctx: &Ctx, index: &GraphIndex<'_>, node: &NodeSpec) -> Result<()> {
    let NodeKind::Call {
        op,
        args,
        row_table: Some(table),
        ..
    } = &node.kind
    else {
        return Ok(());
    };
    let Some(Cost::Column(name)) = index
        .op(op)?
        .options
        .batch
        .as_ref()
        .and_then(|b| b.cost.as_ref())
    else {
        return Ok(());
    };
    let plan = &ctx.plan;
    let computed = plan
        .listed
        .iter()
        .any(|n| index.column_of(n) == Some((table.as_str(), name.as_str())));
    let live = plan.live_tables.contains(table)
        || index
            .producers(table)
            .iter()
            .any(|p| plan.listed.contains(&p.id));
    if args.iter().any(|a| &a.param == name) || computed || live {
        return Ok(());
    }
    let Some(ds) = ctx.tables.latest(table).await? else {
        return Ok(());
    };
    let schema = arrow::datatypes::Schema::from(ds.schema());
    match schema.field_with_name(name) {
        // None in every row so far: no type yet (`fg.none`).
        Ok(f) if f.metadata().contains_key(fg_store::tables::NO_VALUES) => Ok(()),
        Ok(f) => numeric_cost(op, name, f.data_type()),
        Err(_) => Err(no_cost_column(
            op,
            name,
            args,
            &format!("table {table:?}"),
            &schema,
        )),
    }
}

fn numeric_cost(op: &str, name: &str, t: &DataType) -> Result<()> {
    match t.is_numeric() || t == &DataType::Null {
        true => Ok(()),
        false => Err(Error::Planning(format!(
            "op {op}: Batch(cost={name:?}) names a column of type {t}, not a number"
        ))),
    }
}

fn no_cost_column(op: &str, name: &str, args: &[ArgSpec], table: &str, schema: &Schema) -> Error {
    let params: Vec<&str> = args.iter().map(|a| a.param.as_str()).collect();
    let columns: Vec<&str> = schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|c| is_user_column(c))
        .collect();
    Error::Planning(format!(
        "op {op}: Batch(cost={name:?}) names no argument or column of {table} (arguments: {}; columns: {})",
        params.join(", "),
        columns.join(", ")
    ))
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
    let name = match &spec.cost {
        None => return Ok(vec![0.0; n]),
        Some(Cost::Column(name)) => name,
        Some(Cost::Callable) => {
            return ctx
                .workers
                .call_costs(RowsRequest {
                    streams: None,
                    job_id: ctx.job_id.clone(),
                    node: c.node.clone(),
                    op: c.op.name.clone(),
                    input: input.clone(),
                    root_skip: crate::execution::worker::root_skip(&ctx.plan.graph, &c.node),
                })
                .await;
        }
    };
    let (column, rows): (&ArrayRef, Option<&[u32]>) = match input.column_by_name(name) {
        Some(a) => (a, None),
        None => match batch.column_by_name(name) {
            Some(a) => (a, Some(misses)),
            None => {
                let schema = batch.schema();
                return Err(no_cost_column(
                    &c.op.name,
                    name,
                    &c.args,
                    "the table",
                    &schema,
                ));
            }
        },
    };
    if column.null_count() < column.len() {
        numeric_cost(&c.op.name, name, column.data_type())?;
    }
    let f = arrow::compute::cast(column, &DataType::Float64).map_err(Error::storage)?;
    let f = f.as_primitive::<arrow::datatypes::Float64Type>();
    let at = |i: usize| if f.is_null(i) { 0.0 } else { f.value(i) };
    Ok(match rows {
        None => (0..n).map(at).collect(),
        Some(rows) => rows.iter().map(|r| at(*r as usize)).collect(),
    })
}

/// The batching queue of an op for one set of arguments and one input schema: the call sites
/// of one `key_base` (op key, constants, `init` Values) and the same `Value` arguments share
/// it, since the worker runs a batch as the call site it names and gets the same arguments.
fn batcher(
    ctx: &Arc<Ctx>,
    c: &ColumnPlan,
    spec: &BatchSpec,
    input: &RecordBatch,
) -> Batcher<RowsResponse> {
    let values: Vec<&str> = c
        .args
        .iter()
        .filter_map(|a| match &a.value {
            ArgValue::Value { node } => Some(node.as_str()),
            _ => None,
        })
        .collect();
    let key = format!(
        "{}|{}|{values:?}|{:?}",
        c.op.name,
        c.key_base.to_hex(),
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
                        root_skip: crate::execution::worker::root_skip(&ctx.plan.graph, &node),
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
