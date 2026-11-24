//! A source: a generator with no table input. One call yields the table; its call key is
//! hash(op key, plain args), so an unchanged source is a hit and its committed rows are
//! replayed to readers.

use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow_ipc::writer::StreamWriter;
use fg_core::{Error, Hasher, Key, Result, new_call_id};
use fg_graph::GraphIndex;
use fg_protocol::{CallRecord, CallStatus, NodeKind, NodeSpec, OpSpec, Progress};
use fg_store::system::CallEvent;
use futures::StreamExt;

use std::time::Instant;

use super::Waited;
use super::yields::{INDEX, Owner, Scope, rows_from_entries};
use super::{fg_catalog_now, report_errors, report_logs};
use crate::execution::commit::Write;
use crate::execution::edge::{Msg, Sender};
use crate::execution::runtime::Ctx;
use crate::execution::util::{quote, u32s};

pub struct SourceStage {
    node: String,
    op: OpSpec,
    args: Vec<fg_protocol::ArgSpec>,
    key_base: Key,
    call_key: Key,
    table: String,
    scope: Option<Scope>,
    /// `fg.calls.args`, set when the stage starts.
    call_args: Arc<fg_store::system::CallArgs>,
}

/// The call key of a source call: the record holding its `.result`.
pub(crate) fn result_call_key(key_base: &Key) -> Key {
    Hasher::new("fg-call").raw(&key_base.0).finish()
}

impl SourceStage {
    pub fn new(_ctx: &Arc<Ctx>, index: &GraphIndex<'_>, node: &NodeSpec) -> Result<SourceStage> {
        let NodeKind::Call {
            op, key_base, args, ..
        } = &node.kind
        else {
            return Err(Error::Planning(format!("{} is not a call", node.id)));
        };
        let table = index
            .table_of(&node.id)
            .ok_or_else(|| Error::Planning(format!("{} has no output table", node.id)))?;
        let call_key = result_call_key(key_base);
        Ok(SourceStage {
            node: node.id.clone(),
            op: index.op(op)?.clone(),
            args: args.clone(),
            key_base: *key_base,
            call_key,
            table: table.to_string(),
            scope: Scope::of(index, &node.id),
            call_args: Arc::default(),
        })
    }

    pub async fn run(mut self, ctx: Arc<Ctx>, out: Option<Sender>) -> Result<()> {
        // `Value` arguments: the worker reads them itself; their content picks the call.
        let r = match super::resolve_value_args(&ctx, &self.args, self.key_base).await {
            Ok((values, key)) => {
                if !values.is_empty() {
                    self.call_key = result_call_key(&key);
                }
                match super::args_text(&ctx, &self.args).await {
                    Ok(args) => {
                        self.call_args = args;
                        self.run_calls(&ctx, out).await
                    }
                    Err(e) => Err(e),
                }
            }
            Err(e) => Err(Error::Planning(format!(
                "op {}: Value argument: {e}",
                self.op.name
            ))),
        };
        ctx.call_finished(&self.node, r.is_ok());
        r
    }

    async fn run_calls(&self, ctx: &Arc<Ctx>, out: Option<Sender>) -> Result<()> {
        if !ctx.refresh(&self.op.name)
            && let Some(prev) = ctx.control.find_call(self.call_key).await?
            && prev.status == CallStatus::Succeeded
            && ctx.tables.latest(&self.table).await?.is_some()
        {
            let hit = super::Hits::default();
            hit.add(0, prev.rows_out, 1, Some(self.call_key));
            hit.record(
                ctx,
                &self.op.name,
                self.op.op_key,
                Some(self.call_args.clone()),
            );
            return self.replay(ctx, &prev.id, out).await;
        }
        let mut attempt = 0;
        loop {
            attempt += 1;
            match self.call(ctx, out.as_ref(), attempt).await {
                Ok(()) => return Ok(()),
                Err(Error::Worker(e)) if attempt < self.op.options.retries => {
                    tracing::warn!("source {} attempt {attempt} failed: {e}", self.op.name);
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn replay(&self, ctx: &Arc<Ctx>, call: &str, out: Option<Sender>) -> Result<()> {
        let Some(out) = out else { return Ok(()) };
        let ds = ctx.tables.latest(&self.table).await?.unwrap();
        let mut stream = ctx
            .tables
            .scan_stream(
                &ds,
                None,
                Some(&Scope::filter(
                    self.scope.as_ref(),
                    &format!("_call = {}", quote(call)),
                )),
                ctx.config.batch_rows,
            )
            .await?;
        let mut n = 0;
        while let Some(b) = stream.next().await {
            let b = b?;
            n += b.num_rows() as u64;
            out.send(Msg::rows(b, false)).await?;
        }
        ctx.control.progress(
            &ctx.job_id,
            &self.op.name,
            Progress {
                rows_in: n,
                done: 0,
                cached: n,
                failed: 0,
                ..Default::default()
            },
        );
        Ok(())
    }

    async fn call(&self, ctx: &Arc<Ctx>, out: Option<&Sender>, attempt: u32) -> Result<()> {
        let call_id = new_call_id();
        let record = |status, rows_out, result_blob| CallRecord {
            id: call_id.clone(),
            job_id: ctx.job_id.clone(),
            op: self.op.name.clone(),
            call_key: self.call_key,
            table: Some(self.table.clone()),
            status,
            rows_out,
            result_blob,
            cursor: None,
            base: Some(self.key_base),
        };
        let started = fg_catalog_now();
        ctx.control
            .record_call(record(CallStatus::Running, 0, None))
            .await?;
        let mut src = ctx
            .workers
            .start_source(
                &ctx.job_id,
                &self.node,
                &self.op.name,
                &call_id,
                fg_protocol::seed(&self.call_key),
            )
            .await?;
        let limit = ctx.plan.limit;
        let mut produced = 0u64;
        let mut stopped_early = false;
        loop {
            let chunk = tokio::select! {
                c = src.next() => c?,
                _ = ctx.cancelled() => {
                    src.abort().await;
                    return Err(Error::Cancelled);
                }
            };
            let Some(chunk) = chunk else { break };
            report_logs(ctx, &self.op.name, "default", &chunk.logs);
            if !chunk.errors.is_empty() {
                let e = &chunk.errors[0];
                ctx.control
                    .record_call(record(CallStatus::Failed, produced, None))
                    .await?;
                if attempt >= self.op.options.retries {
                    let errors: Vec<_> = chunk
                        .errors
                        .iter()
                        .map(|e| crate::execution::worker::RowError {
                            attempt,
                            ..e.clone()
                        })
                        .collect();
                    report_errors(ctx, &self.op.name, Some(&call_id), &[None], &errors);
                    return Err(Error::Worker(format!(
                        "{}: {}: {}",
                        self.op.name, e.error_type, e.message
                    )));
                }
                return Err(Error::Worker(e.message.clone()));
            }
            let mut rows = chunk.rows;
            if let Some(l) = limit {
                let room = l.saturating_sub(produced) as usize;
                if rows.num_rows() > room {
                    rows = rows.slice(0, room);
                    stopped_early = true;
                }
            }
            if rows.num_rows() > 0 {
                let idx = u32s(&rows, INDEX);
                let pos: Vec<Vec<u64>> = idx.iter().map(|_| Vec::new()).collect();
                let owners: Vec<Owner<'_>> = (0..rows.num_rows())
                    .map(|i| Owner {
                        id: &call_id,
                        pos: &pos[i],
                        key: None,
                        is_parent: false,
                    })
                    .collect();
                let batch = rows_from_entries(
                    &rows,
                    &owners,
                    &self.table,
                    &ctx.job_id,
                    Some(&call_id),
                    self.scope.as_ref(),
                )?;
                let batch = drop_key(batch)?;
                let n = batch.num_rows() as u64;
                produced += n;
                ctx.control.progress(
                    &ctx.job_id,
                    &self.op.name,
                    Progress {
                        rows_in: n,
                        done: n,
                        cached: 0,
                        failed: 0,
                        ..Default::default()
                    },
                );
                ctx.sink(&self.table)
                    .write(Write::Upsert(batch.clone()))
                    .await?;
                if let Some(o) = out {
                    let sending = Instant::now();
                    o.send(Msg::rows(batch, true)).await?;
                    Waited::Blocked(sending.elapsed()).report(ctx, [&self.op.name]);
                }
            }
            if stopped_early || limit.is_some_and(|l| produced >= l) {
                stopped_early = true;
                break;
            }
        }
        let result = if stopped_early {
            src.close().await;
            None
        } else {
            src.result().await?
        };
        let result_blob = match result {
            Some(b) => Some(ctx.put_result(&b).await?),
            None => None,
        };
        let sink = ctx.sink(&self.table);
        sink.flush().await?;
        if !stopped_early {
            sink.write(Write::Delete(Scope::filter(
                self.scope.as_ref(),
                &format!("_call IS NULL OR _call <> {}", quote(&call_id)),
            )))
            .await?;
            sink.flush().await?;
        }
        super::yields::ensure_declared(ctx, &self.table, &self.op).await?;
        let status = if stopped_early {
            CallStatus::Partial
        } else {
            CallStatus::Succeeded
        };
        ctx.system.call(CallEvent {
            id: call_id.clone(),
            job: ctx.job_id.clone(),
            op: self.op.name.clone(),
            op_key: self.op.op_key.to_hex(),
            call_key: Some(self.call_key.to_hex()),
            partition: 0,
            worker: "default".into(),
            attempt,
            started,
            finished: Some(fg_catalog_now()),
            status: status.as_str().into(),
            rows_in: 0,
            rows_out: produced,
            rows_cached: 0,
            cursor: None,
            gpu_seconds: 0.0,
            times: None,
            args: Some(self.call_args.clone()),
        });
        ctx.control
            .record_call(record(status, produced, result_blob))
            .await?;
        Ok(())
    }
}

fn drop_key(b: RecordBatch) -> Result<RecordBatch> {
    let keep: Vec<usize> = (0..b.num_columns())
        .filter(|i| b.schema().field(*i).name() != fg_store::tables::KEY_COLUMN)
        .collect();
    b.project(&keep).map_err(Error::storage)
}

/// Arrow IPC stream bytes of a return value (stored as a blob; `.result` reads it).
pub fn ipc_bytes(b: &RecordBatch) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut w = StreamWriter::try_new(&mut out, &b.schema()).map_err(Error::storage)?;
    w.write(b).map_err(Error::storage)?;
    w.finish().map_err(Error::storage)?;
    drop(w);
    Ok(out)
}
