//! `RowOp`: the `Variant` of 1→1 ops (`Shape::Row`, `Shape::RowStream`), with `fg.Batch`
//! queues through `batching.rs`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, StringArray, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema};
use async_trait::async_trait;
use fg_core::{Error, Key, Result, StoredKey, new_call_id};
use fg_protocol::{ArgSpec, Cost, NodeKind, OpSpec, Progress};
use fg_store::cache::store::{OpCache, Probe, entry_keys};
use fg_store::system::{CallEvent, CallTimes};
use fg_store::tables::columns::{
    internal_key_column, internal_recipe_column, key_array, key_array_values, repeat_key,
};

use crate::batching::{Batcher, Dispatch, Fit, Outcome, Policy};
use crate::execution::runtime::Ctx;
use crate::execution::stage::*;
use crate::execution::util::{cast_to, scatter, set_column, strings};
use crate::execution::worker::{RowError, RowsRequest, RowsResponse, StreamFeed, root_skip};

struct RowResolved {
    key_base: Key,
    values: Vec<ResolvedValue>,
    args_text: Arc<Vec<(String, String)>>,
    batcher: Option<Batcher<RowsResponse>>,
}

pub struct RowOp {
    node: String,
    table: String,
    column: String,
    op: Arc<OpSpec>,
    raw_key_base: Key,
    args: Vec<ArgSpec>,
    computed: Vec<String>,
    #[allow(dead_code)]
    cache: Option<Arc<OpCache>>,
    streams: Option<Arc<dyn StreamFeed>>,
    root_skip: usize,
    hits: Hits,
    resolved: tokio::sync::OnceCell<RowResolved>,
    ctx: Arc<Ctx>,
}

impl RowOp {
    pub fn new(ctx: &Arc<Ctx>, spec: &StageSpec) -> Result<RowOp> {
        let no_table = || Error::Planning(format!("column node {} has no table", spec.node));
        let (Output::Column { table, column, .. }, Some(op)) = (&spec.output, spec.op.clone())
        else {
            return Err(no_table());
        };
        let Some(NodeKind::Call { args, key_base, .. }) =
            ctx.graph.node(&spec.node).map(|n| &n.kind)
        else {
            return Err(no_table());
        };
        let cache = if ctx.lease.caches.contains_key(&op.name) {
            Some(ctx.op_cache(&op.name)?)
        } else {
            None
        };
        Ok(RowOp {
            node: spec.node.clone(),
            table: table.clone(),
            column: column.clone(),
            computed: computed_columns(ctx, args),
            root_skip: root_skip(&ctx.graph, &spec.node),
            op,
            raw_key_base: *key_base,
            args: args.clone(),
            cache,
            streams: None,
            hits: Hits::default(),
            resolved: tokio::sync::OnceCell::new(),
            ctx: ctx.clone(),
        })
    }

    pub fn with_stream(
        ctx: &Arc<Ctx>,
        spec: &StageSpec,
        feed: Arc<dyn StreamFeed>,
    ) -> Result<RowOp> {
        let mut op = RowOp::new(ctx, spec)?;
        op.streams = Some(feed);
        Ok(op)
    }

    async fn resolve(&self, ctx: &Ctx) -> Result<&RowResolved> {
        self.resolved
            .get_or_try_init(|| async move {
                let key_base =
                    init_values_key(ctx, &self.op, ctx.plan.coded(&self.op.name, self.raw_key_base))
                        .await?;
                let (values, key_base) = resolve_value_args(ctx, &self.args, key_base).await?;
                let batcher = self
                    .op
                    .options
                    .batch
                    .as_ref()
                    .map(|_| Self::batcher(&self.ctx, &self.op, key_base, &self.args, &self.node));
                Ok(RowResolved {
                    key_base,
                    values,
                    args_text: args_text(ctx, &self.args).await?,
                    batcher,
                })
            })
            .await
    }

    /// One unit's results aligned with its rows, retried and merged, with its `CallTimes` and attempt count.
    async fn run(&self, ctx: &Ctx, unit: &Unit) -> Result<(RowsResponse, CallTimes, u32)> {
        let res = self.resolve(ctx).await?;
        let n = unit.rows.num_rows();
        let col_costs = match self.op.options.batch.as_ref().and_then(|b| b.cost.as_ref()) {
            Some(Cost::Column(name)) => {
                let c = unit.rows.column_by_name(name).ok_or_else(|| {
                    Error::Planning(format!(
                        "op {}: Batch(cost={name:?}) names no column on {}",
                        self.op.name, self.table
                    ))
                })?;
                let f = arrow::compute::cast(c, &DataType::Float64).map_err(Error::storage)?;
                let f = f.as_primitive::<arrow::datatypes::Float64Type>();
                Some(
                    (0..n)
                        .map(|i| if f.is_null(i) { 0.0 } else { f.value(i) })
                        .collect::<Vec<f64>>(),
                )
            }
            _ => None,
        };
        let (_, input) = call_args(
            &self.node,
            &self.args,
            &unit.rows,
            &self.computed,
            &res.values,
        )?;
        let seed_arr: ArrayRef = Arc::new(arrow::array::UInt64Array::from_iter_values(
            (0..n).map(|i| {
                unit.keys
                    .get(i)
                    .map(|k| fg_protocol::seed(&full_key(k)))
                    .unwrap_or(i as u64)
            }),
        ));
        let input = set_column(&input, fg_protocol::SEED, seed_arr, Default::default())?;
        let mut hashes = Vec::new();
        fg_store::refs::batch_blobs(&unit.rows, &mut hashes);
        let fetching = Instant::now();
        if !hashes.is_empty()
            && let Err(e) = ctx
                .workers
                .fetch_blobs(&self.op.name, &node_blobs(ctx), &hashes)
                .await
        {
            tracing::debug!("fetching blobs of {}: {e}", self.op.name);
        }
        let (blob, calling, bytes_in) = (
            fetching.elapsed().as_secs_f64(),
            Instant::now(),
            crate::execution::util::batch_bytes(&input) as u64,
        );
        let (attempts, errors) = with_retries(
            &input,
            self.op.options.retries,
            |r: &RowsResponse| &r.errors,
            |row_idx, input| {
                let sub_costs = col_costs
                    .as_ref()
                    .map(|cs| row_idx.iter().map(|i| cs[*i as usize]).collect());
                self.attempt(ctx, res, input, sub_costs)
            },
        )
        .await?;
        let ok: Vec<Vec<(u32, u32)>> = attempts
            .iter()
            .map(|a| {
                let bad = failed_rows(a.rows.len(), &a.resp.errors);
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
        if parts.len() > 1 {
            for (o, _) in &parts {
                for (h, producer) in fg_protocol::split_handles(&o.values).1 {
                    ctx.workers.discard(&producer, h).await;
                }
            }
        }
        let (values, worker) = Self::merge(n, &parts)?;
        let compute: Duration = attempts.iter().map(|a| a.resp.compute).sum();
        let in_worker: Option<Duration> = attempts.iter().map(|a| a.resp.in_worker).sum();
        let values = value_batch(values, &attempts[0].resp.values)?;
        let times = CallTimes {
            wait: calling.elapsed().saturating_sub(compute).as_secs_f64(),
            blob,
            worker: in_worker.map(|w| w.as_secs_f64()),
            transfer: in_worker.map(|w| compute.saturating_sub(w).as_secs_f64()),
            bytes_in,
            bytes_out: crate::execution::util::batch_bytes(&values) as u64,
        };
        let gpu_seconds = attempts.iter().map(|a| a.resp.gpu_seconds).sum();
        let attempt = attempts.len().max(1) as u32;
        Ok((
            RowsResponse {
                values,
                errors,
                logs: Vec::new(),
                worker,
                compute,
                in_worker,
                gpu_seconds,
            },
            times,
            attempt,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn call_event(
        &self,
        ctx: &Ctx,
        unit: &Unit,
        id: String,
        started: i64,
        resp: &RowsResponse,
        times: CallTimes,
        args_text: Arc<Vec<(String, String)>>,
        attempt: u32,
    ) -> CallEvent {
        let (rows_in, failed) = (unit.rows.num_rows() as u64, resp.errors.len() as u64);
        CallEvent {
            id,
            job: ctx.job.clone(),
            op: self.op.name.clone(),
            op_key: ctx.plan.coded(&self.op.name, self.op.op_key).to_hex(),
            call_key: None,
            partition: call_partition(ctx, &unit.rows, 0),
            worker: resp.worker.clone(),
            attempt,
            started,
            finished: Some(now_us()),
            status: if failed == 0 { "succeeded" } else { "failed" }.into(),
            rows_in,
            rows_out: rows_in.saturating_sub(failed),
            rows_cached: 0,
            cursor: None,
            gpu_seconds: resp.gpu_seconds,
            times: Some(times),
            args: Some(args_text),
        }
    }

    fn request(
        &self,
        ctx: &Ctx,
        input: RecordBatch,
        streams: Option<Arc<dyn StreamFeed>>,
    ) -> RowsRequest {
        RowsRequest {
            job_id: ctx.job.clone(),
            node: self.node.clone(),
            op: self.op.name.clone(),
            input,
            streams,
            root_skip: self.root_skip,
        }
    }

    /// kept: `E/stages/misses.rs:94-158`: through the op's `Batcher` for `batch=` ops.
    async fn attempt(
        &self,
        ctx: &Ctx,
        res: &RowResolved,
        input: RecordBatch,
        col_costs: Option<Vec<f64>>,
    ) -> Result<RowsResponse> {
        let Some(batcher) = &res.batcher else {
            let resp = ctx
                .workers
                .call_rows(self.request(ctx, input, self.streams.clone()))
                .await?;
            report_logs(ctx, &self.op.name, &resp.worker, &resp.logs);
            return Ok(resp);
        };
        let n = input.num_rows();
        let costs = match self.op.options.batch.as_ref().and_then(|b| b.cost.as_ref()) {
            None => vec![0.0; n],
            Some(Cost::Callable) => {
                ctx.workers
                    .call_costs(self.request(ctx, input.clone(), None))
                    .await?
            }
            Some(Cost::Column(_)) => col_costs.unwrap_or_else(|| vec![0.0; n]),
        };
        let parts = batcher.submit(input, costs).await?;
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
        let refs: Vec<(&RowsResponse, &[(u32, u32)])> = parts
            .iter()
            .map(|p| (p.outcome.as_ref(), p.rows.as_slice()))
            .collect();
        if refs.len() > 1 {
            for (o, _) in &refs {
                for (h, producer) in fg_protocol::split_handles(&o.values).1 {
                    ctx.workers.discard(&producer, h).await;
                }
            }
        }
        let (values, worker) = Self::merge(n, &refs)?;
        let values = value_batch(
            values,
            parts
                .first()
                .map_or(&RecordBatch::new_empty(Arc::new(Schema::empty())), |p| {
                    &p.outcome.values
                }),
        )?;
        // A packed batch's GPU time is shared by its submissions by rows.
        let share = |p: &crate::batching::Part<RowsResponse>| {
            p.outcome.gpu_seconds * p.rows.len() as f64 / p.outcome.values.num_rows().max(1) as f64
        };
        Ok(RowsResponse {
            values,
            errors,
            logs: Vec::new(),
            worker,
            gpu_seconds: parts.iter().map(share).sum(),
            compute: parts
                .iter()
                .map(|p| p.outcome.compute)
                .max()
                .unwrap_or_default(),
            in_worker: parts
                .iter()
                .map(|p| p.outcome.in_worker)
                .try_fold(Duration::ZERO, |m, w| Some(m.max(w?))),
        })
    }

    /// The `value`s of `n` rows from answers holding some of them; a later one wins, none is NULL.
    // plan gap: GPU handle columns (`HANDLES`) of the answers are not carried over.
    fn merge(n: usize, parts: &[(&RowsResponse, &[(u32, u32)])]) -> Result<(ArrayRef, String)> {
        let (mut worker, mut pieces) = (String::new(), Vec::with_capacity(parts.len()));
        for (o, rows) in parts {
            let v = o
                .values
                .column_by_name("value")
                .ok_or_else(|| Error::Worker("worker result has no value column".into()))?;
            worker.clone_from(&o.worker);
            if parts.len() == 1
                && v.len() == n
                && rows
                    .iter()
                    .enumerate()
                    .all(|(i, r)| *r == (i as u32, i as u32))
                && rows.len() == n
            {
                return Ok((v.clone(), worker));
            }
            let at = UInt32Array::from_iter_values(rows.iter().map(|(c, _)| *c));
            pieces.push((
                rows.iter().map(|(_, r)| *r).collect(),
                arrow::compute::take(v.as_ref(), &at, None).map_err(Error::storage)?,
            ));
        }
        match pieces.is_empty() {
            true => Ok((arrow::array::new_null_array(&DataType::Null, n), worker)),
            false => Ok((scatter(n, pieces)?, worker)),
        }
    }

    // plan gap: `Ctx` keeps no batcher map, so a queue is per stage, not shared by the lease's
    // stages with the same `key_base`.
    fn batcher(
        ctx: &Arc<Ctx>,
        op: &OpSpec,
        key_base: Key,
        args: &[ArgSpec],
        node: &str,
    ) -> Batcher<RowsResponse> {
        let _ = (key_base, args);
        let (max_items, max_cost, wait) = op
            .options
            .batch
            .as_ref()
            .map_or((1, None, 0), |b| (b.max_items, b.max_cost, b.max_wait_ms));
        let processes = ctx
            .graph
            .workers
            .iter()
            .find(|w| w.ops.contains(&op.name))
            .map_or(1, |w| w.count.max(1) as usize);
        let inflight = processes * op.options.concurrency.max(1) as usize;
        let policy = Policy {
            max_items: max_items.max(1) as usize,
            max_cost,
            max_wait: Duration::from_millis(wait),
            inflight,
            prepare: None,
        };
        let (ctx, node, op, skip) = (
            ctx.clone(),
            node.to_string(),
            op.name.clone(),
            root_skip(&ctx.graph, node),
        );
        let dispatch: Dispatch<RowsResponse> = Arc::new(move |input: RecordBatch| {
            let (ctx, node, op) = (ctx.clone(), node.clone(), op.clone());
            Box::pin(async move {
                let req = RowsRequest {
                    job_id: ctx.job.clone(),
                    node,
                    op: op.clone(),
                    input,
                    streams: None,
                    root_skip: skip,
                };
                let resp = ctx.workers.call_rows(req).await?;
                report_logs(&ctx, &op, &resp.worker, &resp.logs);
                Ok(resp)
            })
        });
        Batcher::spawn(policy, dispatch)
    }

    /// `_pos`, the column cast to its stored type, its key and recipe columns; failed rows NULL.
    fn cells(
        &self,
        ctx: &Ctx,
        unit: &Unit,
        values: &ArrayRef,
        meta: &std::collections::HashMap<String, String>,
        errors: &[RowError],
    ) -> Result<RecordBatch> {
        let n = unit.rows.num_rows();
        let schema = output_schema(ctx, &self.table)?;
        let values = match schema.field_with_name(&self.column) {
            Ok(f)
                if f.data_type() != values.data_type() && values.data_type() != &DataType::Null =>
            {
                match fg_store::tables::schema::unify(f.data_type(), values.data_type()) {
                    Some(t) if t == *values.data_type() => values.clone(),
                    Some(t) => cast_to(values, &t).map_err(|e| {
                        Error::Storage(format!("{}.{}: {e}", self.table, self.column))
                    })?,
                    None => values.clone(),
                }
            }
            _ => values.clone(),
        };
        let recipe_key = ctx
            .recipe(&self.table, &self.column)
            .and_then(Key::from_hex)
            .map(StoredKey::from);
        let (values, keys, recipes) = if errors.is_empty() {
            let keys = if unit.keys.len() == n {
                key_array_values(&unit.keys)
            } else {
                key_array((0..n).map(|i| unit.keys.get(i).copied()))
            };
            (values, keys, repeat_key(recipe_key, n))
        } else {
            let failed = failed_rows(n, errors);
            let idx = UInt32Array::from(
                failed
                    .iter()
                    .enumerate()
                    .map(|(i, f)| (!f).then_some(i as u32))
                    .collect::<Vec<_>>(),
            );
            let values = arrow::compute::take(values.as_ref(), &idx, None).map_err(Error::storage)?;
            let keys = key_array(
                failed
                    .iter()
                    .enumerate()
                    .map(|(i, f)| (!f).then(|| unit.keys.get(i).copied()).flatten()),
            );
            let recipes = key_array(failed.iter().map(|f| recipe_key.filter(|_| !f)));
            (values, keys, recipes)
        };
        let pos = unit
            .rows
            .column_by_name("_pos")
            .cloned()
            .ok_or_else(|| Error::Storage(format!("{}: rows without _pos", self.table)))?;
        let mut col_meta = meta.clone();
        if values.data_type() == &DataType::Null {
            col_meta
                .entry(fg_store::tables::schema::NO_VALUES.to_string())
                .or_insert_with(|| "1".to_string());
        }
        let fields = vec![
            Field::new("_pos", pos.data_type().clone(), true),
            Field::new(&self.column, values.data_type().clone(), true).with_metadata(col_meta),
            Field::new(
                internal_key_column(&self.column),
                keys.data_type().clone(),
                true,
            ),
            Field::new(
                internal_recipe_column(&self.column),
                recipes.data_type().clone(),
                true,
            ),
        ];
        RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            vec![pos, values, keys, recipes],
        )
        .map_err(Error::storage)
    }

    fn entries(
        &self,
        ctx: &Ctx,
        unit: &Unit,
        value_field: &Field,
        values: &ArrayRef,
        errors: &[RowError],
    ) -> Result<Option<RecordBatch>> {
        if unit.keys.is_empty() {
            return Ok(None);
        }
        if errors.is_empty() {
            if let Some(id_arr) = unit
                .rows
                .column_by_name("_id")
                .and_then(|c| c.as_string_opt::<i32>())
            {
                return OpCache::entries(
                    &self.op.name,
                    &self.table,
                    &self.column,
                    &unit.keys,
                    id_arr,
                    &ctx.job,
                    value_field,
                    values.clone(),
                    None,
                )
                .map(Some);
            }
        }
        let failed = failed_rows(unit.rows.num_rows(), errors);
        let ok: Vec<u32> = (0..failed.len() as u32)
            .filter(|i| !failed[*i as usize])
            .collect();
        if ok.is_empty() {
            return Ok(None);
        }
        let ids = strings(&unit.rows, "_id");
        let keys: Vec<StoredKey> = ok.iter().map(|i| unit.keys[*i as usize]).collect();
        let ids = StringArray::from(
            ok.iter()
                .map(|i| ids[*i as usize].clone())
                .collect::<Vec<_>>(),
        );
        let values = arrow::compute::take(values.as_ref(), &UInt32Array::from(ok), None)
            .map_err(Error::storage)?;
        OpCache::entries(
            &self.op.name,
            &self.table,
            &self.column,
            &keys,
            &ids,
            &ctx.job,
            value_field,
            values,
            None,
        )
        .map(Some)
    }

    /// The unit's rows with the cell as a column and, when a row failed, the failed mark.
    fn joined(
        &self,
        unit: &Unit,
        values: &ArrayRef,
        meta: std::collections::HashMap<String, String>,
        errors: &[RowError],
    ) -> Result<RecordBatch> {
        let rows = set_column(&unit.rows, &self.column, values.clone(), meta)?;
        if errors.is_empty() {
            return Ok(rows);
        }
        let mark: ArrayRef = Arc::new(BooleanArray::from(failed_rows(
            unit.rows.num_rows(),
            errors,
        )));
        set_column(
            &rows,
            &format!("{FAILED}{}", self.column),
            mark,
            Default::default(),
        )
    }
}

fn failed_rows(n: usize, errors: &[RowError]) -> Vec<bool> {
    let mut failed = vec![false; n];
    for e in errors {
        if let Some(f) = failed.get_mut(e.row as usize) {
            *f = true;
        }
    }
    failed
}

/// A `value` batch with the field metadata of `like`'s `value` column.
fn value_batch(values: ArrayRef, like: &RecordBatch) -> Result<RecordBatch> {
    let meta = like
        .schema()
        .field_with_name("value")
        .map(|f| f.metadata().clone())
        .unwrap_or_default();
    let field = Field::new("value", values.data_type().clone(), true).with_metadata(meta);
    RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![values]).map_err(Error::storage)
}

/// kept: `E/stages/misses.rs:22-33`.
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

#[async_trait]
impl Variant for RowOp {
    async fn prepare(&self, ctx: &Ctx) -> Result<()> {
        self.resolve(ctx).await?;
        Ok(())
    }

    /// One unit: `run_stage` already cut the rows to `ChunkRows::rows()`.
    async fn misses(
        &self,
        _ctx: &Ctx,
        rows: &RecordBatch,
        keys: &[StoredKey],
    ) -> Result<Vec<Unit>> {
        Ok(vec![Unit {
            rows: rows.clone(),
            keys: keys.to_vec(),
            kind: UnitKind::Rows,
        }])
    }

    async fn call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced> {
        let res = self.resolve(ctx).await?;
        let (started, id) = (now_us(), new_call_id());
        let (resp, times, attempt) = self.run(ctx, &unit).await?;
        report_call(
            ctx,
            self.call_event(
                ctx,
                &unit,
                id.clone(),
                started,
                &resp,
                times,
                res.args_text.clone(),
                attempt,
            ),
        );
        let value_field = resp
            .values
            .schema()
            .field_with_name("value")
            .map_err(|_| Error::Worker("worker result has no value column".into()))?
            .clone();
        let values = resp
            .values
            .column_by_name("value")
            .cloned()
            .ok_or_else(|| Error::Worker("worker result has no value column".into()))?;
        let meta = value_field.metadata().clone();
        let cells = self.cells(ctx, &unit, &values, &meta, &resp.errors)?;
        let entries = self.entries(ctx, &unit, &value_field, &values, &resp.errors)?;
        let rows = self.joined(&unit, cells.column(1), meta, &resp.errors)?;
        let failed = resp.errors.len() as u64;
        ctx.count(
            &self.op.name,
            Progress {
                done: (unit.rows.num_rows() as u64).saturating_sub(failed),
                failed,
                ..Default::default()
            },
        );
        let seconds = resp.compute.as_secs_f64();
        Ok(Produced {
            cells: Some(cells),
            rows: Some(rows),
            replayed: Vec::new(),
            errors: resp.errors,
            seconds,
            entries,
            call: Some(id),
        })
    }

    /// Hit cells from the probe (keys from its `__fg_key` column), counted in `Hits`.
    async fn hits(&self, ctx: &Ctx, rows: &RecordBatch, probe: &Probe) -> Result<Produced> {
        let n = rows.num_rows() as u64;
        let meta = probe
            .values
            .schema()
            .field_with_name("value")
            .map(|f| f.metadata().clone())
            .unwrap_or_default();
        let values = hit_cells(rows, probe)?
            .cells
            .and_then(|c| c.column_by_name("value").cloned())
            .unwrap_or_else(|| arrow::array::new_null_array(&DataType::Null, n as usize));
        let stored = entry_keys(&probe.values);
        let keys = probe
            .hits
            .iter()
            .map(|h| {
                h.and_then(|h| stored.get(h as usize).copied().flatten())
                    .unwrap_or(StoredKey([0; 16]))
            })
            .collect();
        let unit = Unit {
            rows: rows.clone(),
            keys,
            kind: UnitKind::Rows,
        };
        let cells = self.cells(ctx, &unit, &values, &meta, &[])?;
        let joined = self.joined(&unit, cells.column(1), meta, &[])?;
        self.hits.add(n, n, n, None);
        Ok(Produced {
            cells: Some(cells),
            rows: Some(joined),
            ..Produced::empty()
        })
    }

    async fn take(&self, _ctx: &Ctx, input: &str, _msg: &crate::execution::edge::Msg) -> Result<Option<Vec<Unit>>> {
        if input != self.table {
            return Ok(Some(Vec::new()));
        }
        Ok(None)
    }

    async fn end(&mut self, ctx: &Ctx, _out: &Outlets) -> Result<()> {
        let args = self.resolved.get().map(|r| {
            let _ = r.key_base;
            r.args_text.clone()
        });
        self.hits.record(
            ctx,
            &self.op.name,
            ctx.plan.coded(&self.op.name, self.op.op_key),
            args,
        );
        if let Some(r) = self.resolved.get_mut() {
            r.batcher = None;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;

    fn resp(values: Vec<i64>, errors: Vec<u32>) -> RowsResponse {
        let err = |row| RowError {
            row,
            attempt: 1,
            error_type: "E".into(),
            message: String::new(),
            traceback: String::new(),
            out_of_memory: false,
        };
        RowsResponse {
            values: RecordBatch::try_from_iter([(
                "value",
                Arc::new(Int64Array::from(values)) as ArrayRef,
            )])
            .unwrap(),
            errors: errors.into_iter().map(err).collect(),
            logs: Vec::new(),
            worker: "w".into(),
            compute: Duration::ZERO,
            in_worker: None,
            gpu_seconds: 0.0,
        }
    }

    #[test]
    fn merge_puts_retried_rows_back_in_place_and_leaves_unanswered_rows_null() {
        let (first, second) = (resp(vec![10, 0, 30], vec![1]), resp(vec![20], vec![]));
        let parts: Vec<(&RowsResponse, &[(u32, u32)])> =
            vec![(&first, &[(0, 0), (2, 2)]), (&second, &[(0, 1)])];
        let (v, worker) = RowOp::merge(4, &parts).unwrap();
        let v = v.as_primitive::<arrow::datatypes::Int64Type>();
        assert_eq!((v.value(0), v.value(1), v.value(2)), (10, 20, 30));
        assert!(v.is_null(3));
        assert_eq!(worker, "w");
    }

    #[test]
    fn a_batch_where_every_row_failed_is_split() {
        assert_eq!(resp(vec![0, 0], vec![0, 1]).fit(2), Fit::Failed);
        assert_eq!(resp(vec![0, 0], vec![1]).fit(2), Fit::Ran);
    }
}
