//! The worker pool of one job on its home node: batches go to a process serving the op
//! on this machine first, else to the least-loaded peer node with one placed there
//! (design §6, routing). A worker gets its next `Batch` only after returning a `Result`.
//! A batch whose worker dies is sent again (idempotent commits absorb the duplicate).

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::RecordBatch;
use fg_core::{Error, Result};
use fg_execution::{
    LogLine, RowError, RowsRequest, RowsResponse, SourceCall, WorkerPool, YieldChunk,
};
use fg_protocol::{BatchMode, Frame, Message, Placement, WireError};
use futures::future::BoxFuture;

use crate::node::{JobState, NodeHost, Proc};

fn row_error(e: WireError) -> RowError {
    RowError {
        row: e.row,
        attempt: e.attempt,
        error_type: e.error_type,
        message: e.message,
        traceback: e.traceback,
        out_of_memory: e.out_of_memory,
    }
}

/// Send a request to a local worker process and wait for its reply.
pub(crate) async fn exec_on(proc: &Proc, frame: Frame) -> Result<Frame> {
    let peer = proc
        .connected()
        .ok_or_else(|| Error::Worker(format!("worker {} is not connected", proc.id)))?;
    if let Message::Batch { job, .. } = &frame.message {
        *proc.running.lock().unwrap() = Some(job.clone());
    }
    proc.logs.lock().unwrap().clear();
    let r = peer.request(frame).await;
    *proc.running.lock().unwrap() = None;
    r
}

fn serves(job: &JobState, proc: &Proc, op: &str) -> bool {
    proc.project == job.project
        && job.workers_of(op).contains(&proc.worker)
        && proc.assigned.lock().unwrap().contains(&job.plan.job_id)
        && proc.connected().is_some()
}

/// Claim an idle local process serving `op`, if there is one now.
fn try_local(node: &NodeHost, job: &JobState, op: &str) -> Option<Arc<Proc>> {
    let procs: Vec<Arc<Proc>> = node.procs.lock().unwrap().values().cloned().collect();
    procs.into_iter().find(|p| {
        serves(job, p, op)
            && p
                .busy
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
    })
}

/// Wait for an idle local process serving `op` (relayed batches run here).
pub(crate) async fn acquire_local(node: &NodeHost, job: &JobState, op: &str) -> Result<Arc<Proc>> {
    loop {
        if job.cancelled.load(Ordering::SeqCst) {
            return Err(Error::Cancelled);
        }
        let woken = node.notify.notified();
        if let Some(p) = try_local(node, job, op) {
            return Ok(p);
        }
        let _ = tokio::time::timeout(Duration::from_secs(1), woken).await;
    }
}

enum Exec {
    Local(Arc<Proc>),
    Remote { placement: Placement, slot: usize },
}

pub(crate) struct JobPool(Arc<Inner>);

struct Inner {
    node: Arc<NodeHost>,
    job: Arc<JobState>,
    /// Batches in flight per remote placement.
    remote_inflight: Mutex<HashMap<usize, u32>>,
}

impl JobPool {
    pub fn new(node: Arc<NodeHost>, job: Arc<JobState>) -> JobPool {
        JobPool(Arc::new(Inner {
            node,
            job,
            remote_inflight: Mutex::default(),
        }))
    }
}

impl Inner {
    fn try_remote(&self, op: &str) -> Option<Exec> {
        let names = self.job.workers_of(op);
        let mut inflight = self.remote_inflight.lock().unwrap();
        let best = self
            .job
            .placement
            .iter()
            .enumerate()
            .filter(|(_, p)| p.node != self.node.id && names.contains(&p.worker) && p.addr.is_some())
            .filter(|(i, p)| inflight.get(i).copied().unwrap_or(0) < p.count)
            .min_by_key(|(i, _)| inflight.get(i).copied().unwrap_or(0))
            .map(|(i, p)| (i, p.clone()));
        let (i, p) = best?;
        *inflight.entry(i).or_default() += 1;
        Some(Exec::Remote {
            placement: p,
            slot: i,
        })
    }

    async fn acquire(&self, op: &str) -> Result<Exec> {
        if self.job.workers_of(op).is_empty() {
            return Err(Error::Planning(format!("no worker serves op {op:?}")));
        }
        loop {
            if self.job.cancelled.load(Ordering::SeqCst) {
                return Err(Error::Cancelled);
            }
            let woken = self.node.notify.notified();
            if let Some(p) = try_local(&self.node, &self.job, op) {
                return Ok(Exec::Local(p));
            }
            if let Some(r) = self.try_remote(op) {
                return Ok(r);
            }
            let _ = tokio::time::timeout(Duration::from_secs(1), woken).await;
        }
    }

    fn release(&self, e: &Exec) {
        match e {
            Exec::Local(p) => p.busy.store(false, Ordering::SeqCst),
            Exec::Remote { slot, .. } => {
                if let Some(n) = self.remote_inflight.lock().unwrap().get_mut(slot) {
                    *n = n.saturating_sub(1);
                }
            }
        }
        self.node.notify.notify_waiters();
    }

    /// Run one request; the reply and the logs the worker wrote meanwhile.
    async fn run(&self, e: &Exec, msg: Message, body: Option<RecordBatch>) -> Result<(Frame, Vec<LogLine>)> {
        match e {
            Exec::Local(p) => {
                let mut msg = msg;
                set_seq(&mut msg, p.connected().map(|x| x.seq()).unwrap_or(0));
                let f = exec_on(p, Frame { message: msg, body }).await?;
                let logs = std::mem::take(&mut *p.logs.lock().unwrap());
                Ok((f, logs))
            }
            Exec::Remote { placement, .. } => {
                let peer = self
                    .node
                    .peer(&placement.node, placement.addr.as_deref().unwrap_or_default())
                    .await?;
                let mut msg = msg;
                set_seq(&mut msg, peer.seq());
                let f = peer.request(Frame { message: msg, body }).await?;
                Ok((f, vec![]))
            }
        }
    }

    fn attempts(&self, op: &str) -> u32 {
        self.job
            .plan
            .graph
            .op(op)
            .map(|o| o.options.retries + 1)
            .unwrap_or(1)
            .max(2)
    }

    /// Send a batch, again on another (or the restarted) process if its worker dies.
    async fn batch(&self, req: RowsRequest, mode: BatchMode) -> Result<(Frame, Vec<LogLine>, String)> {
        let attempts = self.attempts(&req.op);
        let mut last = None;
        for attempt in 1..=attempts {
            let exec = self.acquire(&req.op).await?;
            let worker = match &exec {
                Exec::Local(p) => p.id.clone(),
                Exec::Remote { placement, .. } => format!("{}@{}", placement.worker, placement.node),
            };
            let msg = Message::Batch {
                seq: 0,
                job: req.job_id.clone(),
                op: req.op.clone(),
                node: req.node.clone(),
                mode,
            };
            let r = self.run(&exec, msg, Some(req.input.clone())).await;
            let oom = match &exec {
                Exec::Local(p) if r.is_err() => oom_killed(p),
                _ => false,
            };
            self.release(&exec);
            match r {
                Ok((f, logs)) => return Ok((f, logs, worker)),
                Err(Error::Cancelled) => return Err(Error::Cancelled),
                Err(e) => {
                    tracing::warn!(op = %req.op, attempt, worker, "batch failed: {e}");
                    last = Some((e, oom));
                }
            }
        }
        let (e, oom) = last.expect("at least one attempt");
        Err(if oom {
            Error::Worker(format!("OutOfMemory: worker was killed by its memory limit ({e})"))
        } else {
            e
        })
    }

    /// Every row failed because its worker kept failing: per-row errors, not a job error.
    fn all_failed(n: usize, e: &Error, attempts: u32) -> Vec<RowError> {
        let text = e.to_string();
        let oom = text.contains("OutOfMemory");
        (0..n as u32)
            .map(|row| RowError {
                row,
                attempt: attempts,
                error_type: if oom {
                    "OutOfMemory"
                } else if matches!(e, Error::Worker(_)) {
                    "WorkerError"
                } else {
                    "WorkerDied"
                }
                .into(),
                message: text.clone(),
                traceback: String::new(),
                out_of_memory: oom,
            })
            .collect()
    }
}

fn set_seq(m: &mut Message, to: u64) {
    match m {
        Message::Batch { seq, .. } | Message::Read { seq, .. } => *seq = to,
        _ => {}
    }
}

/// Whether a process's cgroup recorded an OOM kill.
fn oom_killed(p: &Proc) -> bool {
    let Some(path) = p.cgroup.lock().unwrap().clone() else {
        return false;
    };
    std::fs::read_to_string(format!("/sys/fs/cgroup{path}/memory.events"))
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("oom_kill ").map(|n| n.trim().parse::<u64>().unwrap_or(0)))
        })
        .is_some_and(|n| n > 0)
}

fn reply_errors(f: &Frame) -> Result<(Vec<RowError>, String)> {
    match &f.message {
        Message::Result { errors, worker, .. } => Ok((
            errors.iter().cloned().map(row_error).collect(),
            worker.clone(),
        )),
        Message::Error { kind, message, .. } => Err(Error::from_wire(kind, message)),
        other => Err(Error::Protocol(format!("expected Result, got {}", other.name()))),
    }
}

impl WorkerPool for JobPool {
    fn call_rows(&self, req: RowsRequest) -> BoxFuture<'_, Result<RowsResponse>> {
        let this = self.0.clone();
        Box::pin(async move {
            let this = &this;
            let n = req.input.num_rows();
            let attempts = this.attempts(&req.op);
            match this.batch(req, BatchMode::Rows).await {
                Ok((f, logs, _)) => {
                    let (errors, worker) = reply_errors(&f)?;
                    let values = f
                        .body
                        .ok_or_else(|| Error::Protocol("Result without values".into()))?;
                    Ok(RowsResponse {
                        values,
                        errors,
                        logs,
                        worker,
                    })
                }
                Err(Error::Cancelled) => Err(Error::Cancelled),
                Err(e) => Ok(RowsResponse {
                    values: RecordBatch::new_empty(Arc::new(arrow_schema::Schema::new(vec![
                        arrow_schema::Field::new("value", arrow_schema::DataType::Null, true),
                    ])))
                    .with_null_rows(n),
                    errors: Inner::all_failed(n, &e, attempts),
                    logs: vec![],
                    worker: String::new(),
                }),
            }
        })
    }

    fn call_expand(&self, req: RowsRequest) -> BoxFuture<'_, Result<YieldChunk>> {
        let this = self.0.clone();
        Box::pin(async move {
            let this = &this;
            let n = req.input.num_rows();
            let attempts = this.attempts(&req.op);
            match this.batch(req, BatchMode::Expand).await {
                Ok((f, logs, _)) => {
                    let (errors, _) = reply_errors(&f)?;
                    let rows = f
                        .body
                        .ok_or_else(|| Error::Protocol("Result without yields".into()))?;
                    Ok(YieldChunk { rows, errors, logs })
                }
                Err(Error::Cancelled) => Err(Error::Cancelled),
                Err(e) => Ok(YieldChunk {
                    rows: empty_yields(),
                    errors: Inner::all_failed(n, &e, attempts),
                    logs: vec![],
                }),
            }
        })
    }

    fn start_source(
        &self,
        job_id: &str,
        node: &str,
        op: &str,
    ) -> BoxFuture<'_, Result<Box<dyn SourceCall>>> {
        let (job_id, node, op) = (job_id.to_string(), node.to_string(), op.to_string());
        let this = self.0.clone();
        Box::pin(async move {
            let exec = this.acquire(&op).await?;
            let msg = Message::Batch {
                seq: 0,
                job: job_id,
                op: op.clone(),
                node,
                mode: BatchMode::Source,
            };
            let started = this.run(&exec, msg, None).await;
            let (f, _) = match started {
                Ok(x) => x,
                Err(e) => {
                    this.release(&exec);
                    return Err(e);
                }
            };
            let call = match &f.message {
                Message::Result { seq, .. } => *seq,
                Message::Error { kind, message, .. } => {
                    this.release(&exec);
                    return Err(Error::from_wire(kind, message));
                }
                other => {
                    this.release(&exec);
                    return Err(Error::Protocol(format!("expected Result, got {}", other.name())));
                }
            };
            // The call keeps its process until it ends: the generator lives there.
            Ok(Box::new(Source {
                pool: this.clone(),
                exec: Some(exec),
                call,
                result: None,
            }) as Box<dyn SourceCall>)
        })
    }
}

/// An empty yield chunk (the system columns only).
fn empty_yields() -> RecordBatch {
    use arrow_schema::{DataType, Field, Schema};
    let schema = Schema::new(vec![
        Field::new(fg_execution::ROW, DataType::UInt32, false),
        Field::new(fg_execution::INDEX, DataType::UInt32, false),
        Field::new(fg_execution::IDVAL, DataType::Utf8, true),
        Field::new("type", DataType::Utf8, true),
    ]);
    RecordBatch::new_empty(Arc::new(schema))
}

trait NullRows {
    fn with_null_rows(self, n: usize) -> RecordBatch;
}

impl NullRows for RecordBatch {
    fn with_null_rows(self, n: usize) -> RecordBatch {
        RecordBatch::try_new(
            self.schema(),
            vec![arrow_array::new_null_array(&arrow_schema::DataType::Null, n)],
        )
        .expect("one null column")
    }
}

struct Source {
    pool: Arc<Inner>,
    /// The process running the call (it holds the generator) until the call ends.
    exec: Option<Exec>,
    call: u64,
    result: Option<RecordBatch>,
}

impl SourceCall for Source {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<YieldChunk>>> {
        Box::pin(async move {
            let Some(exec) = &self.exec else {
                return Ok(None);
            };
            let msg = Message::Read {
                seq: 0,
                call: self.call,
                param: String::new(),
                from: 0,
                max_rows: 256,
            };
            let (f, logs) = self.pool.run(exec, msg, None).await?;
            match f.message {
                Message::Yield { errors, .. } => Ok(Some(YieldChunk {
                    rows: f.body.unwrap_or_else(empty_yields),
                    errors: errors.into_iter().map(row_error).collect(),
                    logs,
                })),
                Message::Return { errors, .. } => {
                    self.result = f.body;
                    let exec = self.exec.take();
                    if let Some(e) = &exec {
                        self.pool.release(e);
                    }
                    if errors.is_empty() {
                        Ok(None)
                    } else {
                        Ok(Some(YieldChunk {
                            rows: empty_yields(),
                            errors: errors.into_iter().map(row_error).collect(),
                            logs,
                        }))
                    }
                }
                Message::Error { kind, message, .. } => Err(Error::from_wire(&kind, &message)),
                other => Err(Error::Protocol(format!("expected Yield, got {}", other.name()))),
            }
        })
    }

    fn result(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        Box::pin(async move { Ok(self.result.clone()) })
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Some(exec) = self.exec.take() {
                let msg = Message::Read {
                    seq: 0,
                    call: self.call,
                    param: String::new(),
                    from: 0,
                    max_rows: 0,
                };
                let _ = self.pool.run(&exec, msg, None).await;
                self.pool.release(&exec);
            }
        })
    }
}
