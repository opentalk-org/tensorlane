//! Per-row ops with a stream parameter inside a feedback loop (design §3.10): each input row
//! is one call that reads its stream live. A 1→N op yields as it goes (RL players reading the
//! newest policy); these calls usually never return and stop when the loop's returning calls
//! have returned. A 1→1 op's return value is the row's cell (`loop_cells`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch, new_null_array};
use arrow::datatypes::{DataType, Field, Schema};
use fg_core::{Error, Key, Result, new_call_id};
use fg_graph::GraphIndex;
use fg_graph::streaming::LiveLog;
use fg_protocol::{CallRecord, CallStatus, NodeKind, NodeSpec, OpSpec};
use fg_store::system::CallEvent;
use fg_store::tables::KEY_COLUMN;
use tokio::task::JoinSet;

use super::call_args;
use super::feed::{CallFeed, Kept, Param, Select, Source};
use super::stream::{CURSOR, StreamArg, cursor_rows, resolve_values, stream_args};
use super::yields::{INDEX, Owner, Scope, rows_from_entries};
use super::{fg_catalog_now, report_errors, report_logs};
use crate::execution::commit::Write;
use crate::execution::edge::{Msg, Receiver, Sender};
use crate::execution::runtime::Ctx;
use crate::execution::util::{cast_to, common_type, positions, set_column, strings, take_rows};
use crate::execution::worker::{LogLine, RowError, RowsResponse, StreamRequest};

pub struct LoopRowsStage {
    scope: Option<Scope>,
    node: NodeSpec,
    op: OpSpec,
    table: String,
    computed: Vec<String>,
    streams: Vec<StreamArg>,
    key_base: Key,
    /// `fg.calls.args`, set when the stage starts.
    call_args: Arc<fg_store::system::CallArgs>,
}

/// Live stream parameters of a node inside a loop: each table read through a live log, the
/// others at the version the job read.
fn live_params(
    ctx: &Ctx,
    streams: &[StreamArg],
    logs: &HashMap<String, (Arc<LiveLog>, Kept)>,
) -> Vec<Param> {
    streams
        .iter()
        .map(|s| Param {
            name: s.param.clone(),
            source: match logs.get(&s.table) {
                Some((log, kept)) => Source::Live {
                    table: s.table.clone(),
                    log: log.clone(),
                    kept: *kept,
                },
                None => Source::Fixed {
                    table: s.table.clone(),
                    version: ctx.plan.fixed.get(&s.table).copied().unwrap_or(0),
                },
            },
            column: s.column.clone(),
        })
        .collect()
}

/// One row's call: its index, return value, errors and logs.
type RowOutcome = (usize, Option<RecordBatch>, Vec<RowError>, Vec<LogLine>);

/// The cells of a 1→1 op with a live stream inside a loop, one call per row of `input`
/// (the worker input, one column per parameter). A call cut off by the end of the loop
/// leaves its cell NULL. Nothing here is cached on its own: the loop is cached as a whole.
pub(crate) async fn loop_cells(
    ctx: &Arc<Ctx>,
    node: &NodeSpec,
    op: &str,
    input: &RecordBatch,
    seeds: &[u64],
    logs: &HashMap<String, (Arc<LiveLog>, Kept)>,
) -> Result<RowsResponse> {
    let started = std::time::Instant::now();
    let streams = stream_args(node);
    let mut calls: JoinSet<Result<RowOutcome>> = JoinSet::new();
    for (i, &seed) in seeds.iter().enumerate().take(input.num_rows()) {
        let row = take_rows(input, &[i as u32])?;
        let (ctx, node, op) = (ctx.clone(), node.clone(), op.to_string());
        let params = live_params(&ctx, &streams, logs);
        calls.spawn(async move {
            let feed = Arc::new(
                CallFeed::new(ctx.clone(), params, Select::All, None, HashSet::new())
                    .fetching_blobs(&op),
            );
            let mut call = ctx
                .workers
                .start_stream(StreamRequest {
                    job_id: ctx.job_id.clone(),
                    node: node.id.clone(),
                    op,
                    call_id: new_call_id(),
                    seed,
                    row: Some(row),
                    values: None,
                    resume: None,
                    starts: Vec::new(),
                    feed,
                    rank: 0,
                    ranks: 1,
                    partition: 0,
                })
                .await?;
            let mut logs = Vec::new();
            let mut errors = Vec::new();
            let finished = loop {
                let next = tokio::select! {
                    c = call.next() => Some(c?),
                    _ = ctx.loop_done(&node.id) => None,
                };
                match next {
                    None => break false,
                    Some(None) => break true,
                    Some(Some(chunk)) => {
                        logs.extend(chunk.chunk.logs);
                        errors.extend(chunk.chunk.errors.into_iter().map(|mut e| {
                            e.row = i as u32;
                            e
                        }));
                    }
                }
            };
            let value = if finished && errors.is_empty() {
                call.result().await?
            } else {
                None
            };
            call.close().await;
            Ok((i, value, errors, logs))
        });
    }
    let n = input.num_rows();
    let mut values: Vec<Option<RecordBatch>> = vec![None; n];
    let mut errors = Vec::new();
    let mut logs = Vec::new();
    while let Some(r) = calls.join_next().await {
        let (i, v, e, l) = r.map_err(Error::worker)??;
        values[i] = v;
        errors.extend(e);
        logs.extend(l);
    }
    let field = values
        .iter()
        .flatten()
        .next()
        .map(|b| b.schema().field(0).clone());
    let pieces: Vec<ArrayRef> = values
        .iter()
        .map(|v| match v {
            Some(b) => b.column(0).clone(),
            None => new_null_array(&DataType::Null, 1),
        })
        .collect();
    let refs: Vec<&ArrayRef> = pieces.iter().collect();
    let dt = common_type(&refs);
    let cast: Vec<ArrayRef> = pieces
        .iter()
        .map(|a| cast_to(a, &dt))
        .collect::<Result<_>>()?;
    let column = if cast.is_empty() {
        new_null_array(&dt, 0)
    } else {
        arrow::compute::concat(&cast.iter().map(|a| a.as_ref()).collect::<Vec<_>>())
            .map_err(Error::storage)?
    };
    let meta = field.map(|f| f.metadata().clone()).unwrap_or_default();
    let values = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("value", column.data_type().clone(), true).with_metadata(meta),
        ])),
        vec![column],
    )
    .map_err(Error::storage)?;
    Ok(RowsResponse {
        values,
        errors,
        logs,
        worker: "default".into(),
        compute: started.elapsed(),
        in_worker: None,
    })
}

impl LoopRowsStage {
    pub fn new(index: &GraphIndex<'_>, node: &NodeSpec) -> Result<LoopRowsStage> {
        let NodeKind::Call {
            op,
            key_base,
            row_table: Some(parent),
            ..
        } = &node.kind
        else {
            return Err(Error::Planning(format!(
                "{} is not a per-row call",
                node.id
            )));
        };
        let table = index
            .table_of(&node.id)
            .ok_or_else(|| Error::Planning(format!("{} has no output table", node.id)))?;
        Ok(LoopRowsStage {
            scope: Scope::of(index, &node.id),
            op: index.op(op)?.clone(),
            table: table.to_string(),
            computed: index
                .table(parent)
                .map(|t| t.columns.iter().map(|c| c.name.clone()).collect())
                .unwrap_or_default(),
            streams: stream_args(node),
            key_base: *key_base,
            call_args: Arc::default(),
            node: node.clone(),
        })
    }

    fn params(&self, ctx: &Ctx, logs: &HashMap<String, (Arc<LiveLog>, Kept)>) -> Vec<Param> {
        live_params(ctx, &self.streams, logs)
    }

    pub async fn run(
        mut self,
        ctx: Arc<Ctx>,
        mut input: Receiver,
        logs: HashMap<String, (Arc<LiveLog>, Kept)>,
        out: Option<Sender>,
    ) -> Result<()> {
        let values = resolve_values(&ctx, &self.node).await?;
        if let NodeKind::Call { args, .. } = &self.node.kind {
            self.call_args = super::args_text(&ctx, args).await?;
        }
        let this = Arc::new(self);
        let mut calls: JoinSet<Result<()>> = JoinSet::new();
        let mut started = HashSet::new();
        loop {
            let msg = tokio::select! {
                m = input.recv() => m?,
                _ = ctx.loop_done(&this.node.id) => None,
            };
            let Some(msg) = msg else { break };
            if msg.kind.is_deleted() {
                continue;
            }
            let ids = strings(&msg.batch, "_id");
            for (i, id) in ids.into_iter().enumerate() {
                let Some(id) = id else { continue };
                if !started.insert(id) {
                    continue;
                }
                let row = take_rows(&msg.batch, &[i as u32])?;
                let (this, ctx, logs, values, out) = (
                    this.clone(),
                    ctx.clone(),
                    logs.clone(),
                    values.clone(),
                    out.clone(),
                );
                calls.spawn(async move { this.row_call(&ctx, row, &logs, values, out).await });
            }
        }
        drop(out);
        let mut first = None;
        while let Some(r) = calls.join_next().await {
            if let Err(e) = r.map_err(Error::worker).and_then(|r| r)
                && first.is_none()
            {
                first = Some(e);
            }
        }
        ctx.sink(&this.table).flush().await?;
        match first {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    async fn row_call(
        &self,
        ctx: &Arc<Ctx>,
        row: RecordBatch,
        logs: &HashMap<String, (Arc<LiveLog>, Kept)>,
        values: Option<RecordBatch>,
        out: Option<Sender>,
    ) -> Result<()> {
        let parent = strings(&row, "_id")[0].clone().unwrap_or_default();
        let parent_pos = positions(&row).remove(0);
        let NodeKind::Call { args, .. } = &self.node.kind else {
            unreachable!()
        };
        let (_, input) = call_args(&self.node.id, args, &row, &self.computed, &[])?;
        let call_id = new_call_id();
        let record = |status| CallRecord {
            id: call_id.clone(),
            job_id: ctx.job_id.clone(),
            op: self.op.name.clone(),
            call_key: self.key_base,
            table: Some(self.table.clone()),
            status,
            rows_out: 0,
            result_blob: None,
            cursor: None,
            base: None,
        };
        ctx.control.record_call(record(CallStatus::Running)).await?;
        let started = fg_catalog_now();
        let feed = Arc::new(
            CallFeed::new(
                ctx.clone(),
                self.params(ctx, logs),
                Select::All,
                None,
                HashSet::new(),
            )
            .fetching_blobs(&self.op.name),
        );
        let mut call = ctx
            .workers
            .start_stream(StreamRequest {
                job_id: ctx.job_id.clone(),
                node: self.node.id.clone(),
                op: self.op.name.clone(),
                call_id: call_id.clone(),
                seed: fg_protocol::seed(&self.key_base),
                row: Some(input),
                values,
                resume: None,
                starts: Vec::new(),
                feed: feed.clone(),
                rank: 0,
                ranks: 1,
                partition: 0,
            })
            .await?;
        let mut index = 0u64;
        let status = loop {
            let next = tokio::select! {
                c = call.next() => Some(c?),
                _ = ctx.loop_done(&self.node.id) => None,
            };
            let Some(next) = next else {
                break CallStatus::Cancelled;
            };
            let Some(chunk) = next else {
                break CallStatus::Succeeded;
            };
            report_logs(ctx, &self.op.name, "default", &chunk.chunk.logs);
            if !chunk.chunk.errors.is_empty() {
                report_errors(
                    ctx,
                    &self.op.name,
                    Some(&call_id),
                    &[Some(parent.clone())],
                    &chunk.chunk.errors,
                );
                break CallStatus::Failed;
            }
            let rows = chunk.chunk.rows;
            if rows.num_rows() == 0 || rows.column_by_name(INDEX).is_none() {
                continue;
            }
            let batch = self
                .child_rows(ctx, &rows, &call_id, &parent, &parent_pos, index, &feed)
                .await?;
            index += batch.num_rows() as u64;
            ctx.sink(&self.table)
                .write(Write::Upsert(batch.clone()))
                .await?;
            if let Some(o) = &out {
                o.send(Msg::rows(batch, true)).await?;
            }
        };
        call.close().await;
        ctx.system.call(CallEvent {
            id: call_id.clone(),
            job: ctx.job_id.clone(),
            op: self.op.name.clone(),
            op_key: self.op.op_key.to_hex(),
            call_key: Some(self.key_base.to_hex()),
            partition: 0,
            worker: "default".into(),
            attempt: 1,
            started,
            finished: Some(fg_catalog_now()),
            status: status.as_str().into(),
            rows_in: 0,
            rows_out: index,
            rows_cached: 0,
            cursor: None,
            gpu_seconds: 0.0,
            times: None,
            args: Some(self.call_args.clone()),
        });
        ctx.control.record_call(record(status)).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn child_rows(
        &self,
        ctx: &Ctx,
        rows: &RecordBatch,
        call_id: &str,
        parent: &str,
        parent_pos: &[u64],
        start: u64,
        feed: &CallFeed,
    ) -> Result<RecordBatch> {
        let n = rows.num_rows();
        let index: ArrayRef = Arc::new(arrow::array::UInt32Array::from(
            (0..n)
                .map(|i| (start + i as u64) as u32)
                .collect::<Vec<_>>(),
        ));
        let rows = set_column(rows, INDEX, index, Default::default())?;
        let cursors = strings(&rows, CURSOR);
        let keep: Vec<usize> = (0..rows.num_columns())
            .filter(|i| rows.schema().field(*i).name() != CURSOR)
            .collect();
        let rows = rows.project(&keep).map_err(Error::storage)?;
        let owners: Vec<Owner<'_>> = (0..n)
            .map(|_| Owner {
                id: parent,
                pos: parent_pos,
                key: None,
                is_parent: true,
            })
            .collect();
        let batch = rows_from_entries(
            &rows,
            &owners,
            &self.table,
            &ctx.job_id,
            Some(call_id),
            self.scope.as_ref(),
        )?;
        let keep: Vec<usize> = (0..batch.num_columns())
            .filter(|i| batch.schema().field(*i).name() != KEY_COLUMN)
            .collect();
        let batch = batch.project(&keep).map_err(Error::storage)?;
        let cursor = cursor_rows(&cursors, &self.streams, feed).await;
        set_column(&batch, "_cursor", cursor, Default::default())
    }
}
