//! The worker pool of one job on its home node: batches go to a process serving the op
//! on this machine first, else to the least-loaded peer node with one placed there
//! (design §6, routing). A worker gets its next `Batch` only after returning a `Result`.
//! A batch whose worker dies is sent again (idempotent commits absorb the duplicate).

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::execution::{
    LogLine, RowError, RowsRequest, RowsResponse, SourceCall, StreamCall, StreamChunk, StreamFeed,
    StreamRequest, WorkerPool, YieldChunk,
};
use arrow_array::RecordBatch;
use fg_core::{Error, Result};
use fg_protocol::{BatchMode, Frame, Message, Placement, RankPlace, StreamStart, WireError};
use futures::future::BoxFuture;

use fg_protocol::transport::Peer;

use crate::node::{JobOp, JobState, NodeHost, Proc};
use crate::wait::{LongWait, StartWait};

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

/// Send a request to a local worker process and wait for its reply. A `Batch` of `job` is
/// one of the process's running calls until the reply, so a cancel of `job` finds it.
pub(crate) async fn exec_on(proc: &Proc, job: Option<&JobState>, frame: Frame) -> Result<Frame> {
    let peer = proc
        .connected()
        .ok_or_else(|| Error::Worker(format!("worker {} is not connected", proc.id)))?;
    let Some(job) = job.filter(|_| matches!(frame.message, Message::Batch { .. })) else {
        return peer.request(frame).await;
    };
    let id = &job.plan.job_id;
    proc.begin(id);
    let _ends = Running(proc, id);
    // After `begin`: a cancel either sees the call or is seen here.
    if job.cancelled.load(Ordering::SeqCst) {
        return Err(Error::Cancelled);
    }
    peer.request(frame).await
}

/// A call of a job on a process, ended when dropped (an aborted stage drops it mid-call).
struct Running<'a>(&'a Proc, &'a str);

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.end(self.1);
    }
}

/// Send GPU handles back to the worker process that exported them; it releases them.
pub(crate) async fn send_discard(proc: &Proc, handles: arrow_array::ArrayRef) {
    let Some(peer) = proc.connected() else {
        return; // the process is gone, and its GPU memory with it
    };
    let Ok(body) = RecordBatch::try_from_iter([("handle", handles)]) else {
        return;
    };
    let _ = peer
        .send(Frame {
            message: Message::Discard {},
            body: Some(body),
        })
        .await;
}

/// What a batch of `op` waits for, for the warning of a long wait.
fn waits_for(job: &JobState, op: &str, what: &str) -> String {
    format!(
        "job {} waits for {what} to run op {op:?} (workers {:?})",
        job.plan.job_id,
        job.workers_of(op)
    )
}

fn serves(job: &JobState, proc: &Proc, op: &str) -> bool {
    proc.project == job.project
        && job.workers_of(op).contains(&proc.worker)
        && proc.assigned.lock().unwrap().contains(&job.plan.job_id)
        && proc.connected().is_some()
}

/// Whether the wait for `op`'s process makes progress: a connected local process of one of
/// its workers, a placement on another node (that node keeps its own deadline), or one in
/// admission behind processes that run calls (a queue, not a stall).
fn started(node: &NodeHost, job: &JobState, op: &str) -> bool {
    let names = job.workers_of(op);
    let mine = |p: &Proc| p.project == job.project && names.contains(&p.worker);
    let procs = node.procs.lock().unwrap();
    job.placement()
        .iter()
        .any(|p| p.node != node.id && p.count > 0 && names.contains(&p.worker))
        || procs.values().any(|p| mine(p) && p.connected().is_some())
        || procs
            .values()
            .any(|p| mine(p) && p.waiting.lock().unwrap().is_some())
            && procs
                .values()
                .any(|p| !p.running.lock().unwrap().is_empty())
}

/// Why no local process of `op`'s workers runs: admission's reason, if one waits.
fn not_started(node: &NodeHost, job: &JobState, op: &str) -> String {
    let names = job.workers_of(op);
    let why = node.procs.lock().unwrap().values().find_map(|p| {
        (p.project == job.project && names.contains(&p.worker))
            .then(|| p.waiting.lock().unwrap().clone())
            .flatten()
    });
    why.unwrap_or_else(|| format!("no process of workers {names:?} connected to this node"))
}

/// Claim an idle local process serving `op` with `code` (the version the job keys it by),
/// if there is one now.
fn try_local(node: &NodeHost, job: &JobState, op: &str, code: Option<&str>) -> Option<Arc<Proc>> {
    let procs: Vec<Arc<Proc>> = node.procs.lock().unwrap().values().cloned().collect();
    procs.into_iter().find(|p| {
        serves(job, p, op)
            && p.declared.lock().unwrap().runs(op) == Some(code)
            && p.busy
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
    })
}

/// Claim local process `index` of `worker`, if it is idle now.
fn try_local_index(
    node: &NodeHost,
    job: &JobState,
    op: &str,
    worker: &str,
    index: u32,
) -> Option<Arc<Proc>> {
    let id = format!("{}/{worker}/{index}", job.project);
    let p = node.procs.lock().unwrap().get(&id).cloned()?;
    (serves(job, &p, op)
        && p.busy
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok())
    .then_some(p)
}

/// Wait for local process `index` of `worker` (a fused batch relayed from a peer).
pub(crate) async fn acquire_local_index(
    node: &NodeHost,
    job: &JobState,
    op: &str,
    worker: &str,
    index: u32,
) -> Result<Arc<Proc>> {
    let mut waiting = LongWait::start();
    let mut start = StartWait::start();
    loop {
        if job.cancelled.load(Ordering::SeqCst) {
            return Err(Error::Cancelled);
        }
        let woken = node.notify.notified();
        if let Some(p) = try_local_index(node, job, op, worker, index) {
            return Ok(p);
        }
        start.round(started(node, job, op), || not_started(node, job, op))?;
        waiting.round(|| waits_for(job, op, &format!("process {index} of worker {worker}")));
        let _ = tokio::time::timeout(Duration::from_secs(1), woken).await;
    }
}

/// Local process `index` of `worker` for a generator call relayed from a peer, once it is
/// connected: generator calls share their process.
pub(crate) async fn acquire_local_shared(
    node: &NodeHost,
    job: &JobState,
    op: &str,
    worker: &str,
    index: u32,
) -> Result<Arc<Proc>> {
    let id = format!("{}/{worker}/{index}", job.project);
    let mut waiting = LongWait::start();
    let mut start = StartWait::start();
    loop {
        if job.cancelled.load(Ordering::SeqCst) {
            return Err(Error::Cancelled);
        }
        let woken = node.notify.notified();
        let p = node.procs.lock().unwrap().get(&id).cloned();
        if let Some(p) = p.filter(|p| serves(job, p, op)) {
            p.calls.fetch_add(1, Ordering::SeqCst);
            p.begin(&job.plan.job_id);
            return Ok(p);
        }
        start.round(started(node, job, op), || not_started(node, job, op))?;
        waiting.round(|| {
            waits_for(
                job,
                op,
                &format!("process {index} of worker {worker} to connect"),
            )
        });
        let _ = tokio::time::timeout(Duration::from_secs(1), woken).await;
    }
}

/// Wait for an idle local process serving `op` (relayed batches run here). An op keyed by a
/// declared code version runs on the job's home node only, so these run the Python code.
pub(crate) async fn acquire_local(node: &NodeHost, job: &JobState, op: &str) -> Result<Arc<Proc>> {
    let mut waiting = LongWait::start();
    let mut start = StartWait::start();
    loop {
        if job.cancelled.load(Ordering::SeqCst) {
            return Err(Error::Cancelled);
        }
        let woken = node.notify.notified();
        if let Some(p) = try_local(node, job, op, None) {
            return Ok(p);
        }
        start.round(started(node, job, op), || not_started(node, job, op))?;
        waiting.round(|| waits_for(job, op, "an idle process of this node"));
        let _ = tokio::time::timeout(Duration::from_secs(1), woken).await;
    }
}

/// A process taken for a call, given back when dropped: however the call ends, a stage
/// aborted mid-call included.
struct Taken<P: Deref<Target = Inner>> {
    pool: P,
    exec: Exec,
}

impl<P: Deref<Target = Inner>> Drop for Taken<P> {
    fn drop(&mut self) {
        self.pool.release(&self.exec);
    }
}

enum Exec {
    /// A process of this node, held for one batch.
    Local(Arc<Proc>),
    /// A process of this node running a generator call; it runs other calls alongside.
    Shared(Arc<Proc>),
    /// `process`: the index of the process on that node a fused batch must run on.
    Remote {
        placement: Placement,
        slot: usize,
        process: Option<u32>,
    },
}

/// Which process may take a batch.
#[derive(Clone, Debug)]
enum Target {
    /// Any serving this op: same machine first, then the least-loaded peer.
    Any,
    /// Process `slot` (counted over the worker's placements): every step of a row of a
    /// fused worker, a DDP rank, a `by=` partition.
    Slot { worker: String, slot: u32 },
    /// A process on this node (the call reads streams this node serves).
    Local,
}

/// One part of a batch split over a fused worker's processes: the original row indices
/// and the reply.
/// Rows of a part, and the reply, its logs, the worker and how long the worker took.
type Part = (Vec<u32>, Result<(Frame, Vec<LogLine>, String, Duration)>);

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
            .placement()
            .iter()
            .enumerate()
            .filter(|(_, p)| {
                p.node != self.node.id && names.contains(&p.worker) && p.addr.is_some()
            })
            .filter(|(i, p)| inflight.get(i).copied().unwrap_or(0) < p.count)
            .min_by_key(|(i, _)| inflight.get(i).copied().unwrap_or(0))
            .map(|(i, p)| (i, p.clone()));
        let (i, p) = best?;
        *inflight.entry(i).or_default() += 1;
        Some(Exec::Remote {
            placement: p,
            slot: i,
            process: None,
        })
    }

    /// The fused worker serving `op` and its process count, when there is more than one.
    fn fused_slots(&self, op: &str) -> Option<(String, u32)> {
        let spec = self
            .job
            .specs
            .iter()
            .find(|w| w.fused && w.ops.iter().any(|o| o == op))?;
        let n: u32 = self
            .job
            .placement()
            .iter()
            .filter(|p| p.worker == spec.name)
            .map(|p| p.count)
            .sum();
        (n > 1).then(|| (spec.name.clone(), n))
    }

    /// Placement index, placement and process index on its node of a worker's `slot`.
    fn slot_of(&self, worker: &str, slot: u32) -> Option<(usize, Placement, u32)> {
        let mut s = slot;
        for (i, p) in self
            .job
            .placement()
            .iter()
            .enumerate()
            .filter(|(_, p)| p.worker == worker)
        {
            if s < p.count {
                return Some((i, p.clone(), s));
            }
            s -= p.count;
        }
        None
    }

    async fn acquire(&self, op: &str, target: &Target) -> Result<Exec> {
        self.job.placed(op)?;
        if self.job.workers_of(op).is_empty() {
            return Err(Error::Planning(format!("no worker serves op {op:?}")));
        }
        let code = self.job.code(op).map(str::to_string);
        let mut waiting = LongWait::start();
        let mut start = StartWait::start();
        loop {
            if self.job.cancelled.load(Ordering::SeqCst) {
                return Err(Error::Cancelled);
            }
            let woken = self.node.notify.notified();
            match target {
                Target::Any => {
                    if let Some(p) = try_local(&self.node, &self.job, op, code.as_deref()) {
                        return Ok(Exec::Local(p));
                    }
                    // An op keyed by a declared version runs on the home node only.
                    if code.is_none()
                        && let Some(r) = self.try_remote(op)
                    {
                        return Ok(r);
                    }
                    self.check_declared(op, code.as_deref())?;
                }
                Target::Local => {
                    let names = self.job.workers_of(op);
                    if !self
                        .job
                        .placement()
                        .iter()
                        .any(|p| p.node == self.node.id && names.contains(&p.worker))
                    {
                        return Err(Error::Worker(format!(
                            "op {op:?} reads streams, so it runs on workers of the job's home node, and none is placed there"
                        )));
                    }
                    if let Some(p) = try_local(&self.node, &self.job, op, code.as_deref()) {
                        return Ok(Exec::Local(p));
                    }
                    self.check_declared(op, code.as_deref())?;
                }
                Target::Slot { worker, slot } => {
                    let (i, p, k) = self.slot_of(worker, *slot).ok_or_else(|| {
                        Error::Planning(format!("worker {worker} has no process {slot}"))
                    })?;
                    if p.node != self.node.id {
                        *self.remote_inflight.lock().unwrap().entry(i).or_default() += 1;
                        return Ok(Exec::Remote {
                            placement: p,
                            slot: i,
                            process: Some(k),
                        });
                    }
                    if let Some(p) = try_local_index(&self.node, &self.job, op, worker, k) {
                        return Ok(Exec::Local(p));
                    }
                }
            }
            start.round(started(&self.node, &self.job, op), || {
                not_started(&self.node, &self.job, op)
            })?;
            waiting.round(|| waits_for(&self.job, op, &format!("an idle process ({target:?})")));
            let _ = tokio::time::timeout(Duration::from_secs(1), woken).await;
        }
    }

    /// An op keyed by a declared code version fails once no process of this node that
    /// declares it is connected, rather than wait for one.
    fn check_declared(&self, op: &str, code: Option<&str>) -> Result<()> {
        let Some(code) = code else { return Ok(()) };
        let procs: Vec<Arc<Proc>> = self.node.procs.lock().unwrap().values().cloned().collect();
        if procs.iter().any(|p| {
            p.project == self.job.project
                && p.connected().is_some()
                && p.declared.lock().unwrap().runs(op) == Some(Some(code))
        }) {
            return Ok(());
        }
        Err(Error::Worker(format!(
            "op {op:?}: no connected process declares code version {code:?}, the version this job keys it by"
        )))
    }

    /// A process for a generator call: on this node, the one running the fewest calls, or
    /// the process `target` names (on any node). Generator calls do not hold their process:
    /// a worker runs each call in its own thread.
    async fn acquire_shared(&self, op: &str, target: &Target) -> Result<Exec> {
        self.job.placed(op)?;
        if let Target::Slot { worker, slot } = target {
            let (i, p, k) = self
                .slot_of(worker, *slot)
                .ok_or_else(|| Error::Planning(format!("worker {worker} has no process {slot}")))?;
            if p.node != self.node.id {
                *self.remote_inflight.lock().unwrap().entry(i).or_default() += 1;
                return Ok(Exec::Remote {
                    placement: p,
                    slot: i,
                    process: Some(k),
                });
            }
        }
        let names = self.job.workers_of(op);
        if !self
            .job
            .placement()
            .iter()
            .any(|p| p.node == self.node.id && names.contains(&p.worker))
        {
            return self.remote_shared(op);
        }
        let mut waiting = LongWait::start();
        let mut start = StartWait::start();
        loop {
            if self.job.cancelled.load(Ordering::SeqCst) {
                return Err(Error::Cancelled);
            }
            let woken = self.node.notify.notified();
            let procs: Vec<Arc<Proc>> = self.node.procs.lock().unwrap().values().cloned().collect();
            let pick = procs
                .into_iter()
                .filter(|p| serves(&self.job, p, op))
                .filter(|p| match target {
                    Target::Slot { worker, slot } => {
                        self.slot_of(worker, *slot).is_some_and(|(_, pl, k)| {
                            pl.node == self.node.id
                                && p.id == format!("{}/{worker}/{k}", self.job.project)
                        })
                    }
                    _ => true,
                })
                .min_by_key(|p| p.calls.load(Ordering::SeqCst));
            if let Some(p) = pick {
                p.calls.fetch_add(1, Ordering::SeqCst);
                p.begin(&self.job.plan.job_id);
                return Ok(Exec::Shared(p));
            }
            start.round(started(&self.node, &self.job, op), || {
                not_started(&self.node, &self.job, op)
            })?;
            waiting
                .round(|| waits_for(&self.job, op, &format!("a connected process ({target:?})")));
            let _ = tokio::time::timeout(Duration::from_secs(1), woken).await;
        }
    }

    /// A process of another node for a generator call whose workers have none here: the
    /// placement running the fewest of this job's calls, its processes taken in turn.
    fn remote_shared(&self, op: &str) -> Result<Exec> {
        let names = self.job.workers_of(op);
        let mut inflight = self.remote_inflight.lock().unwrap();
        let (i, p) = self
            .job
            .placement()
            .iter()
            .enumerate()
            .filter(|(_, p)| names.contains(&p.worker) && p.addr.is_some() && p.count > 0)
            .min_by_key(|(i, _)| inflight.get(i).copied().unwrap_or(0))
            .map(|(i, p)| (i, p.clone()))
            .ok_or_else(|| Error::Planning(format!("no worker serves op {op:?}")))?;
        let n = inflight.entry(i).or_default();
        let process = *n % p.count;
        *n += 1;
        Ok(Exec::Remote {
            placement: p,
            slot: i,
            process: Some(process),
        })
    }

    fn release(&self, e: &Exec) {
        match e {
            Exec::Local(p) => p.busy.store(false, Ordering::SeqCst),
            Exec::Shared(p) => {
                p.calls.fetch_sub(1, Ordering::SeqCst);
                p.end(&self.job.plan.job_id);
            }
            Exec::Remote { slot, .. } => {
                if let Some(n) = self.remote_inflight.lock().unwrap().get_mut(slot) {
                    *n = n.saturating_sub(1);
                }
            }
        }
        self.node.notify.notify_waiters();
    }

    /// Run one request of op `of.1` in job `of.0`; the reply and the lines the process logged
    /// for that op meanwhile (other calls on the process log theirs alongside).
    /// `feed` answers the worker's reads of stream parameters while the batch runs (and,
    /// for a `Stream` batch, until the call ends).
    async fn run(
        &self,
        e: &Exec,
        msg: Message,
        body: Option<RecordBatch>,
        feed: Option<&Arc<dyn StreamFeed>>,
        of: &JobOp,
    ) -> Result<(Frame, Vec<LogLine>)> {
        match e {
            Exec::Local(p) | Exec::Shared(p) => {
                let mut msg = msg;
                let seq = p.connected().map(|x| x.seq()).unwrap_or(0);
                set_seq(&mut msg, seq);
                let keep = matches!(
                    msg,
                    Message::Batch {
                        mode: BatchMode::Stream,
                        ..
                    }
                );
                if let Some(f) = feed {
                    p.feeds.lock().unwrap().insert(seq, f.clone());
                }
                let r = exec_on(p, Some(&*self.job), Frame { message: msg, body }).await;
                if feed.is_some() && (!keep || r.is_err()) {
                    p.feeds.lock().unwrap().remove(&seq);
                }
                let f = r?;
                Ok((f, p.take_logs(of)))
            }
            Exec::Remote {
                placement, process, ..
            } => {
                let peer = self
                    .node
                    .peer(
                        &placement.node,
                        placement.addr.as_deref().unwrap_or_default(),
                    )
                    .await?;
                let mut msg = msg;
                let seq = peer.seq();
                set_seq(&mut msg, seq);
                if let Message::Batch { process: p, .. } = &mut msg {
                    *p = *process;
                }
                let key = (placement.node.clone(), seq);
                if let Some(f) = feed {
                    self.node
                        .peer_feeds
                        .lock()
                        .unwrap()
                        .insert(key.clone(), f.clone());
                }
                let r = peer.request(Frame { message: msg, body }).await;
                if feed.is_some() && r.is_err() {
                    self.node.peer_feeds.lock().unwrap().remove(&key);
                }
                Ok((r?, vec![]))
            }
        }
    }

    /// A `Read` of a generator call, on the connection the call started on: a restarted
    /// process numbers its calls again, so its own calls would answer.
    async fn pull(
        &self,
        e: &Exec,
        link: &Option<Arc<Peer>>,
        msg: Message,
        of: &JobOp,
    ) -> Result<(Frame, Vec<LogLine>)> {
        if let (Exec::Local(p) | Exec::Shared(p), Some(link)) = (e, link)
            && !p.connected().is_some_and(|now| Arc::ptr_eq(&now, link))
        {
            return Err(Error::Protocol("peer closed".into()));
        }
        self.run(e, msg, None, None, of).await
    }

    async fn discard_to(&self, producer: &str, handles: arrow_array::ArrayRef) {
        let proc = self.node.procs.lock().unwrap().get(producer).cloned();
        if let Some(p) = proc {
            send_discard(&p, handles).await;
        }
    }

    fn batched(&self, op: &str) -> bool {
        self.job
            .plan
            .graph
            .op(op)
            .is_some_and(|o| o.options.batch.is_some())
    }

    fn attempts(&self, op: &str) -> u32 {
        self.job
            .plan
            .graph
            .op(op)
            .map(|o| o.options.retries)
            .unwrap_or(1)
            .max(2)
    }

    /// Send a batch, again on another (or the restarted) process if its worker dies.
    async fn batch(
        &self,
        req: &RowsRequest,
        mode: BatchMode,
        target: &Target,
    ) -> Result<(Frame, Vec<LogLine>, String, Duration)> {
        let attempts = self.attempts(&req.op);
        let mut last = None;
        for attempt in 1..=attempts {
            let taken = Taken {
                pool: self,
                exec: self.acquire(&req.op, target).await?,
            };
            let exec = &taken.exec;
            let pid = match exec {
                Exec::Local(p) => p.pid.load(Ordering::SeqCst),
                _ => 0,
            };
            let worker = match exec {
                Exec::Local(p) | Exec::Shared(p) => p.id.clone(),
                Exec::Remote { placement, .. } => {
                    format!("{}@{}", placement.worker, placement.node)
                }
            };
            let msg = Message::Batch {
                seq: 0,
                job: req.job_id.clone(),
                op: req.op.clone(),
                node: req.node.clone(),
                mode,
                process: None,
                stream: None,
                feed: req.streams.is_some(),
            };
            // A fused graph's router places rows by root `_id`; any other worker gets the
            // op's columns alone.
            let body = match self.fused_slots(&req.op) {
                Some(_) => req.input.clone(),
                None => fg_protocol::worker_body(&req.input),
            };
            // GPU handles reach one process on this machine, once: a costs request, a resend
            // (the first process may have opened them before it died) and another machine
            // get the host values alone, and handles never sent go back to their producer.
            let (host_only, handles) = fg_protocol::split_handles(&body);
            let body = if handles.is_empty() {
                body
            } else if matches!(exec, Exec::Remote { .. }) {
                for (h, producer) in handles {
                    self.discard_to(&producer, h).await;
                }
                host_only
            } else if mode == BatchMode::Costs || attempt > 1 {
                host_only
            } else {
                body
            };
            let sent = std::time::Instant::now();
            let of = (req.job_id.clone(), req.op.clone());
            let r = self
                .run(exec, msg, Some(body), req.streams.as_ref(), &of)
                .await;
            let took = sent.elapsed();
            let oom = match exec {
                Exec::Local(p) => match &r {
                    Err(e) => died_of_oom(p, pid, e).await,
                    Ok(_) => None,
                },
                _ => None,
            };
            if let (Ok(_), Exec::Remote { placement, .. }) = (&r, exec) {
                // Its reply names blobs that peer made: fetch them from it first.
                self.node.announced(&self.job.project, &placement.host);
            }
            drop(taken);
            match r {
                Ok((f, logs)) => return Ok((f, logs, worker, took)),
                Err(Error::Cancelled) => return Err(Error::Cancelled),
                // A cancel stopped its process: no retry, and no row failed.
                Err(_) if self.job.cancelled.load(Ordering::SeqCst) => {
                    return Err(Error::Cancelled);
                }
                Err(e) => {
                    tracing::warn!(op = %req.op, attempt, worker, "batch failed: {e}");
                    match oom {
                        // The op's `batch=` queue splits it instead of sending it again whole.
                        Some(oom) if req.input.num_rows() > 1 && self.batched(&req.op) => {
                            return Err(oom);
                        }
                        Some(oom) => last = Some(oom),
                        None => last = Some(e),
                    }
                }
            }
        }
        Err(last.expect("at least one attempt"))
    }

    /// Send a batch: whole, or for a fused worker with several processes, split so each
    /// row goes to the process its root `_id` hashes to (the part before the first `:` after
    /// its writers' names, which children without a `key` inherit), so every step of a row
    /// runs there.
    async fn dispatch(&self, req: RowsRequest, mode: BatchMode) -> Result<Vec<Part>> {
        let n = req.input.num_rows() as u32;
        let target = if req.streams.is_some() {
            Some(Target::Local)
        } else {
            None
        };
        let fused = self.fused_slots(&req.op).filter(|_| target.is_none());
        let Some((worker, slots)) = fused else {
            let r = self
                .batch(&req, mode, target.as_ref().unwrap_or(&Target::Any))
                .await;
            // A cancel, or a worker no node can hold, fails the job, not its rows.
            if let Err(e @ (Error::Cancelled | Error::Planning(_))) = r {
                return Err(e);
            }
            return Ok(vec![((0..n).collect(), r)]);
        };
        let ids = req
            .input
            .column_by_name("_id")
            .and_then(|c| c.as_any().downcast_ref::<arrow_array::StringArray>())
            .ok_or_else(|| Error::Protocol("batch without _id".into()))?;
        let mut groups: Vec<Vec<u32>> = vec![vec![]; slots as usize];
        for i in 0..n {
            let id = ids.value(i as usize);
            let root = id.split(':').nth(req.root_skip).unwrap_or(id);
            let h = u64::from_le_bytes(
                blake3::hash(root.as_bytes()).as_bytes()[..8]
                    .try_into()
                    .unwrap(),
            );
            groups[(h % slots as u64) as usize].push(i);
        }
        let parts = groups
            .into_iter()
            .enumerate()
            .filter(|(_, g)| !g.is_empty())
            .map(|(slot, g)| {
                let worker = worker.clone();
                let req = &req;
                async move {
                    let idx = arrow_array::UInt32Array::from(g.clone());
                    let sub = RowsRequest {
                        input: arrow::compute::take_record_batch(&req.input, &idx)
                            .map_err(|e| Error::Protocol(e.to_string()))?,
                        ..req.clone()
                    };
                    let target = Target::Slot {
                        worker,
                        slot: slot as u32,
                    };
                    let r = self.batch(&sub, mode, &target).await;
                    if let Err(e @ (Error::Cancelled | Error::Planning(_))) = r {
                        return Err(e);
                    }
                    Ok((g, r))
                }
            });
        futures::future::try_join_all(parts).await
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

/// How long a failed batch waits for its process's supervisor to say how it ended.
const EXIT_REPORT: Duration = Duration::from_secs(10);

/// When process `pid` of `p`, which a batch failed on with `failed`, was killed by its
/// memory limit: the `OutOfMemory` error to report, naming the worker, its `memory=` and
/// its peak usage. The supervisor's report (written once the process is reaped, before the
/// slot restarts) decides. A link the worker closed means its process is ending: the report
/// is awaited even while the kernel has not reaped it yet. On any other failure, a process
/// still running did not die.
async fn died_of_oom(p: &Proc, pid: u32, failed: &Error) -> Option<Error> {
    let closed = matches!(failed, Error::Protocol(m) if m == "peer closed");
    // Processes started by hand have no supervisor to report.
    if pid == 0 || p.hand_started || (!closed && running(pid)) {
        return None;
    }
    let mut exits = p.exit.subscribe();
    let report = exits.wait_for(|e| e.is_some_and(|(dead, _)| dead == pid));
    let peak = match tokio::time::timeout(EXIT_REPORT, report).await {
        Ok(Ok(e)) => (*e)?.1?,
        _ => return None,
    };
    let memory = p.spec.lock().unwrap().memory.clone();
    Some(Error::Worker(format!(
        "OutOfMemory: worker {} (memory={memory}) was killed by its memory limit at a peak \
         of {} MiB; raise memory= in p.worker",
        p.worker,
        peak >> 20
    )))
}

/// Whether `pid` is alive (a zombie, dead but not yet reaped, is not).
fn running(pid: u32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .ok()
        .and_then(|s| {
            s.rsplit_once(')')
                .and_then(|(_, rest)| rest.split_whitespace().next().map(|st| st != "Z"))
        })
        .unwrap_or(false)
}

fn reply_errors(f: &Frame) -> Result<(Vec<RowError>, String)> {
    match &f.message {
        Message::Result { errors, worker, .. } => Ok((
            errors.iter().cloned().map(row_error).collect(),
            worker.clone(),
        )),
        Message::Error { kind, message, .. } => Err(Error::from_wire(kind, message)),
        other => Err(Error::Protocol(format!(
            "expected Result, got {}",
            other.name()
        ))),
    }
}

impl WorkerPool for JobPool {
    fn code_version(&self, op: &str) -> Result<Option<String>> {
        Ok(self.0.job.code(op).map(str::to_string))
    }

    /// Only where a worker of `op` is placed: a batch sent to another machine has its blobs
    /// fetched there.
    fn fetch_blobs<'a>(
        &'a self,
        op: &'a str,
        _blobs: &'a fg_store::BlobStore,
        hashes: &'a [String],
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let names = self.0.job.workers_of(op);
            let here = self
                .0
                .job
                .placement()
                .iter()
                .any(|p| p.node == self.0.node.id && names.contains(&p.worker));
            if !here {
                return Ok(());
            }
            self.0.node.fetch_blobs(&self.0.job.project, hashes).await
        })
    }

    fn call_rows(&self, req: RowsRequest) -> BoxFuture<'_, Result<RowsResponse>> {
        let this = self.0.clone();
        Box::pin(async move {
            let attempts = this.attempts(&req.op);
            let n = req.input.num_rows();
            let parts = this.dispatch(req, BatchMode::Rows).await?;
            if parts.len() > 1 {
                // Values merged from several processes are copied, so their GPU handles
                // reach no reader.
                for (_, r) in &parts {
                    if let Ok((f, _, worker, _)) = r
                        && let Some(body) = &f.body
                    {
                        for (h, _) in fg_protocol::split_handles(body).1 {
                            this.discard_to(worker, h).await;
                        }
                    }
                }
            }
            merge_rows(n, parts, attempts)
        })
    }

    fn discard(&self, producer: &str, handles: arrow_array::ArrayRef) -> BoxFuture<'_, ()> {
        let this = self.0.clone();
        let producer = producer.to_string();
        Box::pin(async move { this.discard_to(&producer, handles).await })
    }

    fn call_expand(&self, req: RowsRequest) -> BoxFuture<'_, Result<YieldChunk>> {
        let this = self.0.clone();
        Box::pin(async move {
            let attempts = this.attempts(&req.op);
            let parts = this.dispatch(req, BatchMode::Expand).await?;
            merge_yields(parts, attempts)
        })
    }

    fn call_costs(&self, req: RowsRequest) -> BoxFuture<'_, Result<Vec<f64>>> {
        let this = self.0.clone();
        Box::pin(async move {
            let n = req.input.num_rows();
            let mut costs = vec![0.0; n];
            for (idx, r) in this.dispatch(req, BatchMode::Costs).await? {
                let (f, _, _, _) = r?;
                reply_errors(&f)?;
                let col = f
                    .body
                    .as_ref()
                    .and_then(|b| b.column_by_name("cost"))
                    .and_then(|c| {
                        c.as_any()
                            .downcast_ref::<arrow_array::Float64Array>()
                            .cloned()
                    })
                    .ok_or_else(|| Error::Protocol("costs reply without a cost column".into()))?;
                for (k, i) in idx.iter().enumerate() {
                    costs[*i as usize] = col.value(k);
                }
            }
            Ok(costs)
        })
    }

    fn start_source(
        &self,
        job_id: &str,
        node: &str,
        op: &str,
        call_id: &str,
        seed: u64,
    ) -> BoxFuture<'_, Result<Box<dyn SourceCall>>> {
        let (job_id, node, op, call_id) = (
            job_id.to_string(),
            node.to_string(),
            op.to_string(),
            call_id.to_string(),
        );
        let this = self.0.clone();
        Box::pin(async move {
            let exec = Taken {
                pool: this.clone(),
                exec: this.acquire_shared(&op, &Target::Any).await?,
            };
            let link = link_of(&exec.exec);
            let of = (job_id.clone(), op.clone());
            let msg = Message::Batch {
                seq: 0,
                job: job_id,
                op: op.clone(),
                node,
                mode: BatchMode::Source,
                process: None,
                stream: Some(StreamStart {
                    call_id,
                    seed,
                    starts: Vec::new(),
                    rank: 0,
                    ranks: 1,
                    group: None,
                }),
                feed: false,
            };
            let (f, _) = this.run(&exec.exec, msg, None, None, &of).await?;
            let call = match &f.message {
                Message::Result { seq, .. } => *seq,
                Message::Error { kind, message, .. } => {
                    return Err(Error::from_wire(kind, message));
                }
                other => {
                    return Err(Error::Protocol(format!(
                        "expected Result, got {}",
                        other.name()
                    )));
                }
            };
            // The call keeps its process until it ends: the generator lives there.
            Ok(Box::new(Source {
                pool: this.clone(),
                exec: Some(exec),
                link,
                of,
                call,
                result: None,
            }) as Box<dyn SourceCall>)
        })
    }

    fn start_stream(&self, req: StreamRequest) -> BoxFuture<'_, Result<Box<dyn StreamCall>>> {
        let this = self.0.clone();
        Box::pin(async move {
            let target = this.stream_target(&req)?;
            let exec = Taken {
                pool: this.clone(),
                exec: this.acquire_shared(&req.op, &target).await?,
            };
            let link = link_of(&exec.exec);
            let of = (req.job_id.clone(), req.op.clone());
            let msg = Message::Batch {
                seq: 0,
                job: req.job_id.clone(),
                op: req.op.clone(),
                node: req.node.clone(),
                mode: BatchMode::Stream,
                process: None,
                stream: Some(StreamStart {
                    call_id: req.call_id.clone(),
                    seed: req.seed,
                    starts: req
                        .starts
                        .iter()
                        .map(|s| (s.param.clone(), s.pass, s.offset))
                        .collect(),
                    rank: req.rank,
                    ranks: req.ranks,
                    group: this.rank_place(&req, &target),
                }),
                feed: true,
            };
            let started = match stream_body(&req) {
                Ok(body) => {
                    this.run(&exec.exec, msg, Some(body), Some(&req.feed), &of)
                        .await
                }
                Err(e) => Err(e),
            };
            let call = match started.map(|(f, _)| f.message) {
                Ok(Message::Result { seq, .. }) => seq,
                Ok(Message::Error { kind, message, .. }) => {
                    return Err(Error::from_wire(&kind, &message));
                }
                Ok(other) => {
                    return Err(Error::Protocol(format!(
                        "expected Result, got {}",
                        other.name()
                    )));
                }
                Err(e) => return Err(e),
            };
            let pid = match &exec.exec {
                Exec::Local(p) | Exec::Shared(p) => p.pid.load(Ordering::SeqCst),
                Exec::Remote { .. } => 0,
            };
            Ok(Box::new(Stream {
                pool: this,
                exec: Some(exec),
                link,
                of,
                pid,
                call,
                result: None,
            }) as Box<dyn StreamCall>)
        })
    }
}

impl Inner {
    /// A DDP rank's place: rank 0's host (from its node's announced address) and the
    /// rank's index among the group's processes on its machine.
    fn rank_place(&self, req: &StreamRequest, target: &Target) -> Option<RankPlace> {
        let Target::Slot { worker, slot } = target else {
            return None;
        };
        if req.ranks < 2 {
            return None;
        }
        let (_, lead, _) = self.slot_of(worker, 0)?;
        let (_, mine, local_rank) = self.slot_of(worker, *slot)?;
        let master = lead
            .addr
            .as_deref()
            .and_then(|a| fg_protocol::transport::Address::parse(a).ok())
            .and_then(|a| match a {
                fg_protocol::transport::Address::Tcp { host, .. } => Some(host),
                fg_protocol::transport::Address::Unix(_) => None,
            })
            .unwrap_or_else(|| "127.0.0.1".into());
        Some(RankPlace {
            master,
            local_rank,
            local_ranks: mine.count.min(req.ranks),
        })
    }

    /// Where a call that reads streams runs: DDP rank `r` and `by=` partition `p` on
    /// process `r` / `p` of the op's worker, other calls on any process of this node.
    fn stream_target(&self, req: &StreamRequest) -> Result<Target> {
        self.job.placed(&req.op)?;
        let by = self.job.plan.calls.get(&req.node).and_then(|c| c.by);
        let index = match by {
            _ if req.ranks > 1 => req.rank,
            Some(processes) if processes > 1 => req.partition,
            _ => return Ok(Target::Local),
        };
        let worker = self
            .job
            .workers_of(&req.op)
            .into_iter()
            .next()
            .ok_or_else(|| Error::Planning(format!("no worker serves op {:?}", req.op)))?;
        let total: u32 = self
            .job
            .placement()
            .iter()
            .filter(|p| p.worker == worker)
            .map(|p| p.count)
            .sum();
        let need = req.ranks.max(by.unwrap_or(1));
        if total < need {
            return Err(Error::Planning(format!(
                "op {:?} runs {need} calls at once (ranks or by= partitions), but worker {worker:?} has {total} processes",
                req.op
            )));
        }
        Ok(Target::Slot {
            worker,
            slot: index,
        })
    }
}

/// The one-row body of a `Stream` batch: a struct column per part present.
fn stream_body(req: &StreamRequest) -> Result<RecordBatch> {
    let mut fields = Vec::new();
    let mut cols: Vec<arrow_array::ArrayRef> = Vec::new();
    for (name, b) in [
        ("row", &req.row),
        ("values", &req.values),
        ("resume", &req.resume),
    ] {
        if let Some(b) = b {
            let one = b.slice(0, 1.min(b.num_rows()));
            let st = arrow_array::StructArray::from(one);
            fields.push(arrow_schema::Field::new(
                name,
                arrow_array::Array::data_type(&st).clone(),
                true,
            ));
            cols.push(Arc::new(st));
        }
    }
    if cols.is_empty() {
        return RecordBatch::try_new_with_options(
            Arc::new(arrow_schema::Schema::empty()),
            vec![],
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(1)),
        )
        .map_err(|e| Error::Protocol(e.to_string()));
    }
    RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), cols)
        .map_err(|e| Error::Protocol(e.to_string()))
}

/// The connection of the local process a generator call starts on.
fn link_of(e: &Exec) -> Option<Arc<Peer>> {
    match e {
        Exec::Local(p) | Exec::Shared(p) => p.connected(),
        Exec::Remote { .. } => None,
    }
}

/// Drop the stream feed of `call` once it ended.
fn forget_feed(pool: &Inner, e: &Exec, call: u64) {
    match e {
        Exec::Shared(p) | Exec::Local(p) => {
            p.feeds.lock().unwrap().remove(&call);
        }
        Exec::Remote { placement, .. } => {
            pool.node
                .peer_feeds
                .lock()
                .unwrap()
                .remove(&(placement.node.clone(), call));
        }
    }
}

/// A call that reads streams, running on one process until it ends.
struct Stream {
    pool: Arc<Inner>,
    exec: Option<Taken<Arc<Inner>>>,
    link: Option<Arc<Peer>>,
    of: JobOp,
    /// The process the call runs on (0: on another machine).
    pid: u32,
    call: u64,
    result: Option<RecordBatch>,
}

impl Stream {
    fn end(&mut self) {
        if let Some(e) = self.exec.take() {
            forget_feed(&self.pool, &e.exec, self.call);
        }
    }
}

impl StreamCall for Stream {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<StreamChunk>>> {
        Box::pin(async move {
            let Some(Taken { exec, .. }) = &self.exec else {
                return Ok(None);
            };
            let msg = Message::Read {
                seq: 0,
                call: self.call,
                param: String::new(),
                pass: 0,
                from: 0,
                max_rows: 256,
            };
            let r = self.pool.pull(exec, &self.link, msg, &self.of).await;
            let (f, logs) = match r {
                Ok(x) => x,
                Err(e) => {
                    let oom = match exec {
                        Exec::Local(p) | Exec::Shared(p) => died_of_oom(p, self.pid, &e).await,
                        Exec::Remote { .. } => None,
                    };
                    self.end();
                    return Err(oom.unwrap_or(e));
                }
            };
            match f.message {
                Message::Yield {
                    errors, positions, ..
                } => Ok(Some(StreamChunk {
                    chunk: YieldChunk {
                        rows: f.body.unwrap_or_else(empty_yields),
                        errors: errors.into_iter().map(row_error).collect(),
                        logs,
                    },
                    positions,
                })),
                Message::Return { errors, .. } => {
                    self.result = f.body;
                    self.end();
                    if errors.is_empty() {
                        Ok(None)
                    } else {
                        Ok(Some(StreamChunk {
                            chunk: YieldChunk {
                                rows: empty_yields(),
                                errors: errors.into_iter().map(row_error).collect(),
                                logs,
                            },
                            positions: None,
                        }))
                    }
                }
                Message::Error { kind, message, .. } => {
                    self.end();
                    Err(Error::from_wire(&kind, &message))
                }
                other => Err(Error::Protocol(format!(
                    "expected Yield, got {}",
                    other.name()
                ))),
            }
        })
    }

    fn result(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        Box::pin(async move { Ok(self.result.clone()) })
    }

    fn abort(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            match self.exec.as_ref().map(|t| &t.exec) {
                Some(Exec::Local(p) | Exec::Shared(p)) => {
                    crate::node::kill(p.pid.load(std::sync::atomic::Ordering::SeqCst));
                }
                Some(Exec::Remote { placement, .. }) => {
                    let addr = placement.addr.clone().unwrap_or_default();
                    if let Ok(peer) = self.pool.node.peer(&placement.node, &addr).await {
                        let _ = peer
                            .call("abort", serde_json::json!({"call": self.call}))
                            .await;
                    }
                }
                None => {}
            }
            self.end();
        })
    }

    /// Returns at once: a generator still computing answers when it next yields or ends,
    /// and its process is released then.
    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let Some(exec) = self.exec.take() else {
                return;
            };
            let (pool, link, call, of) = (
                self.pool.clone(),
                self.link.clone(),
                self.call,
                self.of.clone(),
            );
            tokio::spawn(async move {
                let msg = Message::Read {
                    seq: 0,
                    call,
                    param: String::new(),
                    pass: 0,
                    from: 0,
                    max_rows: 0,
                };
                let _ = pool.pull(&exec.exec, &link, msg, &of).await;
                forget_feed(&pool, &exec.exec, call);
            });
        })
    }
}

/// The `fg.logs` line of a batch whose worker its memory limit killed.
fn oom_log(e: &Error) -> Option<LogLine> {
    let line = e.to_string();
    line.contains("OutOfMemory: worker").then(|| LogLine {
        stream: "stderr".into(),
        line,
    })
}

/// The values of a split batch, back in the order of its rows.
fn merge_rows(n: usize, parts: Vec<Part>, attempts: u32) -> Result<RowsResponse> {
    let mut field = None;
    let mut arrays = Vec::new();
    let mut errors = Vec::new();
    let mut logs = Vec::new();
    let mut worker = String::new();
    let mut compute = Duration::ZERO;
    let mut in_worker = Some(Duration::ZERO);
    for (idx, r) in &parts {
        match r {
            Ok((f, l, _, took)) => {
                compute = compute.max(*took);
                in_worker = match (in_worker, &f.message) {
                    (
                        Some(w),
                        Message::Result {
                            seconds: Some(s), ..
                        },
                    ) => Some(w.max(Duration::from_secs_f64(s.max(0.0)))),
                    _ => None,
                };
                let (errs, w) = reply_errors(f)?;
                let body = f
                    .body
                    .as_ref()
                    .ok_or_else(|| Error::Protocol("Result without values".into()))?;
                field.get_or_insert_with(|| body.schema().field(0).clone());
                errors.extend(errs.into_iter().map(|mut e| {
                    e.row = idx[e.row as usize];
                    e
                }));
                logs.extend(l.iter().cloned());
                worker = w;
                arrays.push(Some(body.column(0).clone()));
            }
            Err(e) => {
                logs.extend(oom_log(e));
                errors.extend(Inner::all_failed(idx.len(), e, attempts).into_iter().map(
                    |mut x| {
                        x.row = idx[x.row as usize];
                        x
                    },
                ));
                arrays.push(None);
            }
        }
    }
    let field = field
        .unwrap_or_else(|| arrow_schema::Field::new("value", arrow_schema::DataType::Null, true));
    let arrays: Vec<arrow_array::ArrayRef> = parts
        .iter()
        .zip(arrays)
        .map(|((idx, _), a)| {
            a.unwrap_or_else(|| arrow_array::new_null_array(field.data_type(), idx.len()))
        })
        .collect();
    let mut order = vec![(0usize, 0usize); n];
    for (p, (idx, _)) in parts.iter().enumerate() {
        for (k, i) in idx.iter().enumerate() {
            order[*i as usize] = (p, k);
        }
    }
    let refs: Vec<&dyn arrow_array::Array> = arrays.iter().map(|a| a.as_ref()).collect();
    // An unsplit batch: its values as they came (no copy), with the GPU handles of its
    // values if the worker exported any.
    if let [(_, Ok((f, _, process, _)))] = parts.as_slice()
        && let Some(body) = &f.body
        && body.num_rows() == n
    {
        let (_, handles) = fg_protocol::split_handles(body);
        let mut fields = vec![field];
        let mut columns = vec![arrays[0].clone()];
        for (h, _) in handles {
            fields.push(
                arrow_schema::Field::new(
                    format!("{}value", fg_protocol::HANDLES),
                    arrow_schema::DataType::Binary,
                    true,
                )
                .with_metadata([(fg_protocol::PRODUCER.to_string(), process.clone())].into()),
            );
            columns.push(h);
        }
        let values = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns)
            .map_err(|e| Error::Protocol(e.to_string()))?;
        return Ok(RowsResponse {
            values,
            errors,
            logs,
            worker,
            compute,
            in_worker,
        });
    }
    let values =
        arrow::compute::interleave(&refs, &order).map_err(|e| Error::Protocol(e.to_string()))?;
    let values = RecordBatch::try_new(
        Arc::new(arrow_schema::Schema::new(vec![field])),
        vec![values],
    )
    .map_err(|e| Error::Protocol(e.to_string()))?;
    Ok(RowsResponse {
        values,
        errors,
        logs,
        worker,
        compute,
        in_worker,
    })
}

/// The yields of a split batch as one chunk: row indices mapped back, records of every
/// part under the union of their columns.
fn merge_yields(parts: Vec<Part>, attempts: u32) -> Result<YieldChunk> {
    let mut batches = Vec::new();
    let mut errors = Vec::new();
    let mut logs = Vec::new();
    for (idx, r) in parts {
        match r {
            Ok((f, l, _, _)) => {
                let (errs, _) = reply_errors(&f)?;
                errors.extend(errs.into_iter().map(|mut e| {
                    e.row = idx[e.row as usize];
                    e
                }));
                logs.extend(l);
                let rows = f
                    .body
                    .ok_or_else(|| Error::Protocol("Result without yields".into()))?;
                batches.push(remap_rows(rows, &idx)?);
            }
            Err(e) => {
                logs.extend(oom_log(&e));
                errors.extend(Inner::all_failed(idx.len(), &e, attempts).into_iter().map(
                    |mut x| {
                        x.row = idx[x.row as usize];
                        x
                    },
                ))
            }
        }
    }
    let rows = match batches.len() {
        0 => empty_yields(),
        1 => batches.pop().unwrap(),
        _ => concat_unified(&batches)?,
    };
    Ok(YieldChunk { rows, errors, logs })
}

/// Rewrite `__fg_row` from part-local row indices to the batch's.
fn remap_rows(rows: RecordBatch, idx: &[u32]) -> Result<RecordBatch> {
    let Some(pos) = rows.schema().index_of(crate::execution::ROW).ok() else {
        return Ok(rows);
    };
    let local = rows
        .column(pos)
        .as_any()
        .downcast_ref::<arrow_array::UInt32Array>()
        .ok_or_else(|| Error::Protocol("__fg_row is not UInt32".into()))?;
    let mapped: arrow_array::UInt32Array =
        local.iter().map(|r| r.map(|r| idx[r as usize])).collect();
    let mut cols = rows.columns().to_vec();
    cols[pos] = Arc::new(mapped);
    RecordBatch::try_new(rows.schema(), cols).map_err(|e| Error::Protocol(e.to_string()))
}

/// Concatenate batches whose columns may differ: missing columns are nulls.
fn concat_unified(batches: &[RecordBatch]) -> Result<RecordBatch> {
    let mut fields: Vec<arrow_schema::Field> = Vec::new();
    for b in batches {
        for f in b.schema().fields() {
            match fields.iter().find(|x| x.name() == f.name()) {
                Some(x) if x.data_type() != f.data_type() => {
                    return Err(Error::Protocol(format!(
                        "yields of column {} have types {} and {}",
                        f.name(),
                        x.data_type(),
                        f.data_type()
                    )));
                }
                Some(_) => {}
                None => fields.push(f.as_ref().clone().with_nullable(true)),
            }
        }
    }
    let schema = Arc::new(arrow_schema::Schema::new(fields));
    let aligned: Vec<RecordBatch> = batches
        .iter()
        .map(|b| {
            let cols = schema
                .fields()
                .iter()
                .map(|f| {
                    b.column_by_name(f.name())
                        .cloned()
                        .unwrap_or_else(|| arrow_array::new_null_array(f.data_type(), b.num_rows()))
                })
                .collect();
            RecordBatch::try_new(schema.clone(), cols).map_err(|e| Error::Protocol(e.to_string()))
        })
        .collect::<Result<_>>()?;
    arrow::compute::concat_batches(&schema, &aligned).map_err(|e| Error::Protocol(e.to_string()))
}

/// An empty yield chunk (the system columns only).
fn empty_yields() -> RecordBatch {
    use arrow_schema::{DataType, Field, Schema};
    let schema = Schema::new(vec![
        Field::new(crate::execution::ROW, DataType::UInt32, false),
        Field::new(crate::execution::INDEX, DataType::UInt32, false),
        Field::new(crate::execution::IDVAL, DataType::Utf8, true),
        Field::new("type", DataType::Utf8, true),
    ]);
    RecordBatch::new_empty(Arc::new(schema))
}

struct Source {
    pool: Arc<Inner>,
    /// The process running the call (it holds the generator) until the call ends.
    exec: Option<Taken<Arc<Inner>>>,
    link: Option<Arc<Peer>>,
    of: JobOp,
    call: u64,
    result: Option<RecordBatch>,
}

impl SourceCall for Source {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<YieldChunk>>> {
        Box::pin(async move {
            let Some(Taken { exec, .. }) = &self.exec else {
                return Ok(None);
            };
            let msg = Message::Read {
                seq: 0,
                call: self.call,
                param: String::new(),
                pass: 0,
                from: 0,
                max_rows: 256,
            };
            let (f, logs) = self.pool.pull(exec, &self.link, msg, &self.of).await?;
            match f.message {
                Message::Yield { errors, .. } => Ok(Some(YieldChunk {
                    rows: f.body.unwrap_or_else(empty_yields),
                    errors: errors.into_iter().map(row_error).collect(),
                    logs,
                })),
                Message::Return { errors, .. } => {
                    self.result = f.body;
                    self.exec = None;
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
                other => Err(Error::Protocol(format!(
                    "expected Yield, got {}",
                    other.name()
                ))),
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
                    pass: 0,
                    from: 0,
                    max_rows: 0,
                };
                let _ = self.pool.pull(&exec.exec, &self.link, msg, &self.of).await;
            }
        })
    }
}
