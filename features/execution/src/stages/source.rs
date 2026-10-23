//! A source: a generator with no table input. One call yields the table; its call key is
//! hash(op key, plain args), so an unchanged source is a hit and its committed rows are
//! replayed to readers.

use std::sync::Arc;

use arrow::array::{RecordBatch, UInt32Array};
use arrow_ipc::writer::StreamWriter;
use fg_core::{Error, Hasher, Key, Result, new_call_id};
use fg_graph::GraphIndex;
use fg_protocol::{CallRecord, CallStatus, NodeKind, NodeSpec, OpSpec, Progress};
use fg_system::CallEvent;
use futures::StreamExt;

use super::yields::{INDEX, Owner, rows_from_entries};
use super::{fg_catalog_now, report_errors, report_logs};
use crate::commit::Write;
use crate::edge::{Msg, Sender};
use crate::runtime::Ctx;
use crate::util::{quote, set_column, strings, u32s};

pub struct SourceStage {
    node: String,
    op: OpSpec,
    args: Vec<fg_protocol::ArgSpec>,
    key_base: Key,
    call_key: Key,
    table: String,
    /// `resume=`: the annotated type (`module:qualname`) whose last yield a retry resumes from.
    resume_type: Option<String>,
}

/// Where the next attempt of a source call starts (design §5): from scratch, or with
/// `resume=` from the last yield of the resume type, the yields after it deleted.
#[derive(Default)]
struct Resume {
    value: Option<RecordBatch>,
    next_index: u32,
    /// `_id`s yielded after `value`.
    after: Vec<String>,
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
        let op = index.op(op)?.clone();
        let resume_type = op.options.resume.as_ref().and_then(|r| {
            op.params
                .iter()
                .find(|p| &p.name == r)
                .and_then(|p| p.annotation.clone())
        });
        Ok(SourceStage {
            node: node.id.clone(),
            op,
            args: args.clone(),
            key_base: *key_base,
            call_key,
            table: table.to_string(),
            resume_type,
        })
    }

    pub async fn run(mut self, ctx: Arc<Ctx>, out: Option<Sender>) -> Result<()> {
        // `Value` arguments: the worker reads them itself; their content picks the call.
        let r = match super::resolve_value_args(&ctx, &self.args, self.key_base).await {
            Ok((values, key)) => {
                if !values.is_empty() {
                    self.call_key = result_call_key(&key);
                }
                self.run_calls(&ctx, out).await
            }
            Err(e) => Err(Error::Planning(format!(
                "op {}: Value argument: {e}",
                self.op.name
            ))),
        };
        super::report_duplicate(&ctx, &self.op.name, &r).await?;
        ctx.call_finished(&self.node, r.is_ok());
        r
    }

    async fn run_calls(&self, ctx: &Arc<Ctx>, out: Option<Sender>) -> Result<()> {
        if !ctx.refresh(&self.op.name)
            && let Some(prev) = ctx.control.find_call(self.call_key).await?
            && prev.status == CallStatus::Succeeded
            && ctx.tables.latest(&self.table).await?.is_some()
        {
            return self.replay(ctx, &prev.id, out).await;
        }
        // Attempts share the call: a retry's yields replace the failed attempt's.
        let call_id = new_call_id();
        let mut resume = Resume::default();
        let mut attempt = 0;
        loop {
            attempt += 1;
            match self
                .call(ctx, out.as_ref(), attempt, &call_id, &mut resume)
                .await
            {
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
                Some(&format!("_call = {}", quote(call))),
                ctx.config.batch_rows,
            )
            .await?;
        let mut n = 0;
        while let Some(b) = stream.next().await {
            let b = b.map_err(Error::storage)?;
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
            },
        );
        Ok(())
    }

    async fn call(
        &self,
        ctx: &Arc<Ctx>,
        out: Option<&Sender>,
        attempt: u32,
        call_id: &str,
        resume: &mut Resume,
    ) -> Result<()> {
        let call_id = call_id.to_string();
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
            .start_source(&ctx.job_id, &self.node, &self.op.name, resume.value.clone())
            .await?;
        let base = resume.next_index;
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
            let mut rows = chunk.rows.clone();
            if let Some(l) = limit {
                let room = l.saturating_sub(produced) as usize;
                if rows.num_rows() > room {
                    rows = rows.slice(0, room);
                    stopped_early = true;
                }
            }
            if rows.num_rows() > 0 {
                if base > 0 {
                    let idx = u32s(&rows, INDEX).into_iter().map(|i| i.map(|i| i + base));
                    rows = set_column(
                        &rows,
                        INDEX,
                        Arc::new(UInt32Array::from_iter(idx)),
                        Default::default(),
                    )?;
                }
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
                let batch = rows_from_entries(&rows, &owners, &ctx.job_id, Some(&call_id))?;
                let batch = drop_key(batch)?;
                if let Some(t) = &self.resume_type {
                    self.track(t, &rows, &batch, resume)?;
                }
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
                    },
                );
                ctx.sink(&self.table)
                    .write(Write::Upsert(batch.clone()))
                    .await?;
                if let Some(o) = out {
                    o.send(Msg::rows(batch, true)).await?;
                }
            }
            // Yields before the failure count: the last of the resume type is where a retry
            // starts.
            if !chunk.errors.is_empty() {
                let errors: Vec<_> = chunk
                    .errors
                    .iter()
                    .map(|e| crate::worker::RowError {
                        attempt,
                        ..e.clone()
                    })
                    .collect();
                report_errors(ctx, &self.op.name, Some(&call_id), &[None], &errors);
                if attempt < self.op.options.retries {
                    self.forget_failed(ctx, &call_id, resume).await?;
                }
                let e = &chunk.errors[0];
                ctx.control
                    .record_call(record(CallStatus::Failed, produced, None))
                    .await?;
                if attempt >= self.op.options.retries {
                    return Err(Error::Worker(format!(
                        "{}: {}: {}",
                        self.op.name, e.error_type, e.message
                    )));
                }
                return Err(Error::Worker(e.message.clone()));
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
            Some(b) => Some(ctx.tables.store().blobs().put_bytes(ipc_bytes(&b)?).await?),
            None => None,
        };
        let sink = ctx.sink(&self.table);
        sink.flush().await?;
        if !stopped_early {
            sink.write(Write::Delete(format!(
                "_call IS NULL OR _call <> {}",
                quote(&call_id)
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
        });
        ctx.control
            .record_call(record(status, produced, result_blob))
            .await?;
        Ok(())
    }
}

impl SourceStage {
    /// Remember the newest yield of the resume type and the `_id`s yielded since.
    fn track(
        &self,
        resume_type: &str,
        entries: &RecordBatch,
        rows: &RecordBatch,
        resume: &mut Resume,
    ) -> Result<()> {
        let types = strings(entries, "type");
        let idx = u32s(entries, INDEX);
        let ids = strings(rows, "_id");
        let fields: Vec<usize> = (0..entries.num_columns())
            .filter(|c| !entries.schema().field(*c).name().starts_with("__fg_"))
            .collect();
        for i in 0..entries.num_rows() {
            if types[i].as_deref() == Some(resume_type) {
                let value = entries
                    .slice(i, 1)
                    .project(&fields)
                    .map_err(Error::storage)?;
                resume.value = Some(value);
                resume.next_index = idx[i].unwrap_or(0) + 1;
                resume.after.clear();
            } else if let Some(id) = &ids[i] {
                resume.after.push(id.clone());
            }
        }
        Ok(())
    }

    /// A failed attempt's yields that the next attempt yields again: those after the resume
    /// point, or all of them.
    async fn forget_failed(
        &self,
        ctx: &Arc<Ctx>,
        call_id: &str,
        resume: &mut Resume,
    ) -> Result<()> {
        let sink = ctx.sink(&self.table);
        if resume.value.is_none() {
            return sink
                .write(Write::Delete(format!("_call = {}", quote(call_id))))
                .await;
        }
        for chunk in std::mem::take(&mut resume.after).chunks(1000) {
            let list: Vec<String> = chunk.iter().map(|i| quote(i)).collect();
            sink.write(Write::Delete(format!("_id IN ({})", list.join(","))))
                .await?;
        }
        Ok(())
    }
}

fn drop_key(b: RecordBatch) -> Result<RecordBatch> {
    let keep: Vec<usize> = (0..b.num_columns())
        .filter(|i| b.schema().field(*i).name() != fg_tables::KEY_COLUMN)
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
