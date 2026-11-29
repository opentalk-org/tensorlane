//! The node's worker pool: one attempt per batch (`with_retries` is the only retry loop, spec 7.3).

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use arrow::array::{
    Array, ArrayRef, AsArray, Float64Array, LargeListArray, ListArray, MapArray, RecordBatch,
    RecordBatchOptions, StringArray, StructArray, UInt32Array, new_null_array,
};
use arrow::datatypes::{DataType, Field, Schema};
use fg_core::{Error, Key, Result};
use fg_protocol::transport::{
    Conn, Incoming, Lane, Listener, Peer, TransportKind, client_hello, in_process_pair,
};
use fg_store::refs::is_blob;
use fg_protocol::{
    BatchMode, Frame, Message, Pipe, PipeOpts, PipeSend, Placement, RankPlace, Retry, StreamStart,
    Window, WireError,
};
use fg_store::blobs::Blobs;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::execution::expand::{IDVAL, INDEX, ROW};
use crate::execution::runtime::publish_blobs;
use crate::execution::{
    Ctx, LogLine, RowError, RowsRequest, RowsResponse, StreamCall, StreamChunk, StreamFeed,
    StreamRequest, WorkerPool, YieldChunk,
};
use crate::host::{JobState, NodeHost, unseal_secrets};
use crate::processes::{
    Declared, JobOp, Proc, answer_read, blob_path, blob_reply, is_cancelled, job_peers,
    local_worker_request, log_tap, placed, placement, put_blob_with, request_job_id,
    send_assigns, workers_of,
};
use crate::wait::{LongWait, StartWait};

pub(crate) struct WorkerBatch {
    peer: Arc<Peer>,
}
#[derive(Clone)]
pub(crate) struct BatchReq {
    pub msg: Message,
    pub body: Option<RecordBatch>,
    pub job: String,
    pub op: String,
}
pub(crate) struct BatchReply {
    pub result: Message,
    pub body: Option<RecordBatch>,
}

impl PipeSend for WorkerBatch {
    type Req = BatchReq;
    type Resp = BatchReply;

    fn bytes(&self, req: &BatchReq) -> u64 {
        req.body
            .as_ref()
            .map_or(0, |b| b.get_array_memory_size() as u64)
    }

    fn send<'a>(&'a self, _key: u64, req: &'a BatchReq) -> BoxFuture<'a, Result<BatchReply>> {
        Box::pin(async move {
            let f = self
                .peer
                .request(Frame {
                    message: req.msg.clone(),
                    body: req.body.clone(),
                })
                .await?;
            Ok(BatchReply {
                result: f.message,
                body: f.body,
            })
        })
    }

    fn retryable(&self, _err: &Error) -> bool {
        false
    }
}
pub(crate) fn worker_pipe(peer: Arc<Peer>, timeout: bool) -> Arc<Pipe<WorkerBatch>> {
    let link = Arc::new(WorkerBatch { peer });
    let window = if timeout {
        Window::Count(1)
    } else {
        Window::Bytes {
            floor: 0,
            cap: u64::MAX,
        }
    };
    let connect = Arc::new(move || {
        let link = link.clone();
        async move { Ok(link) }.boxed()
    });
    Arc::new(Pipe::new(
        connect,
        PipeOpts {
            window,
            retry: Retry::ONCE,
            start: None,
            stripe: false,
            link: "worker",
        },
    ))
}

fn row_error(e: WireError) -> RowError {
    #[rustfmt::skip]
    let r = RowError { row: e.row, attempt: e.attempt, error_type: e.error_type, message: e.message,
        traceback: e.traceback, out_of_memory: e.out_of_memory };
    r
}

/// Determines whether packed remote-store blobs produced by `node`/`op` in `job` should be
/// mirrored into local `BlockCache/blobs/<hash>`: yes when the output table is `disk_cache=True`,
/// has an active downstream consumer in this job, or is a non-table `Value` producer; otherwise
/// skip mirroring remote packs so bulk leaf ingestion does not thrash `BlockCache`.
fn cache_on_write_for(
    job: &JobState,
    node: Option<&str>,
    op: &str,
) -> fg_store::blobs::CacheOnWrite {
    use fg_store::blobs::CacheOnWrite;

    let Ok(index) = fg_graph::GraphIndex::new(&job.graph) else {
        return CacheOnWrite::Yes;
    };
    let node_ids: Vec<&str> = match node {
        Some(n) => vec![n],
        None => job
            .graph
            .nodes
            .iter()
            .filter(|n| {
                matches!(&n.kind, fg_protocol::NodeKind::Call { op: o, .. } if o == op)
            })
            .map(|n| n.id.as_str())
            .collect(),
    };
    if node_ids.is_empty() {
        return CacheOnWrite::Yes;
    }
    let disk_cached = index.disk_cached();
    let lease_stages: HashSet<String> = job
        .lease
        .lock()
        .as_ref()
        .map(|(l, _)| {
            l.sets
                .iter()
                .flat_map(|s| s.stages.iter().cloned())
                .collect()
        })
        .unwrap_or_default();
    for nid in node_ids {
        let Some(table) = index
            .table_of(nid)
            .or_else(|| index.column_of(nid).map(|(t, _)| t))
        else {
            // Value-producing op (no output table): keep locally for downstream value reads.
            return CacheOnWrite::Yes;
        };
        if disk_cached.contains(table) {
            return CacheOnWrite::Yes;
        }
        let has_downstream = job.graph.nodes.iter().any(|n| {
            n.id != nid
                && (job.plan.listed.contains(&n.id) || lease_stages.contains(&n.id))
                && index.inputs(&n.id).iter().any(|i| i.table == table)
        });
        if has_downstream {
            return CacheOnWrite::Yes;
        }
    }
    CacheOnWrite::SkipRemotePacks
}

/// A made blob's file in a local worker's reply: an absolute path (a hash is 64 hex digits).
fn made_path(s: &str) -> bool {
    s.starts_with('/') && Key::from_hex(s).is_none()
}

fn has_blobs(f: &Field) -> bool {
    is_blob(f)
        || match f.data_type() {
            DataType::Struct(fields) => fields.iter().any(|c| has_blobs(c)),
            DataType::List(inner) | DataType::LargeList(inner) | DataType::Map(inner, _) => {
                has_blobs(inner)
            }
            _ => false,
        }
}

/// The array with each string value under an `fg.blob` field (at any depth of structs,
/// lists and maps) replaced by `f`'s answer; None keeps the value.
fn map_blob_strings(
    field: &Field,
    a: &ArrayRef,
    blob: bool,
    f: &mut dyn FnMut(&str) -> Option<String>,
) -> Result<ArrayRef> {
    let blob = blob || is_blob(field);
    let out: ArrayRef = match field.data_type() {
        DataType::Utf8 if blob => {
            let s = a.as_string::<i32>();
            let mut changed = false;
            let values: StringArray = s
                .iter()
                .map(|v| {
                    v.map(|v| match f(v) {
                        Some(n) => {
                            changed = true;
                            n
                        }
                        None => v.to_string(),
                    })
                })
                .collect();
            if !changed {
                return Ok(a.clone());
            }
            Arc::new(values)
        }
        DataType::Struct(fields) => {
            let s = a.as_struct();
            let children = s
                .columns()
                .iter()
                .zip(fields.iter())
                .map(|(c, cf)| map_blob_strings(cf, c, blob, f))
                .collect::<Result<Vec<_>>>()?;
            Arc::new(
                StructArray::try_new(fields.clone(), children, s.nulls().cloned())
                    .map_err(Error::storage)?,
            )
        }
        DataType::List(inner) => {
            let l = a.as_list::<i32>();
            let values = map_blob_strings(inner, l.values(), blob, f)?;
            Arc::new(
                ListArray::try_new(inner.clone(), l.offsets().clone(), values, l.nulls().cloned())
                    .map_err(Error::storage)?,
            )
        }
        DataType::LargeList(inner) => {
            let l = a.as_list::<i64>();
            let values = map_blob_strings(inner, l.values(), blob, f)?;
            Arc::new(
                LargeListArray::try_new(
                    inner.clone(),
                    l.offsets().clone(),
                    values,
                    l.nulls().cloned(),
                )
                .map_err(Error::storage)?,
            )
        }
        DataType::Map(entries, sorted) => {
            let m = a.as_map();
            let e: ArrayRef = Arc::new(m.entries().clone());
            let e = map_blob_strings(entries, &e, blob, f)?;
            Arc::new(
                MapArray::try_new(
                    entries.clone(),
                    m.offsets().clone(),
                    e.as_struct().clone(),
                    m.nulls().cloned(),
                    *sorted,
                )
                .map_err(Error::storage)?,
            )
        }
        _ => a.clone(),
    };
    Ok(out)
}

#[derive(Clone, Debug)]
enum Target {
    Any,
    Slot { worker: String, slot: u32 },
    Local,
    LocalIndex { worker: String, index: u32 },
}

#[derive(Clone)]
enum Exec {
    Local(Arc<Proc>),
    Remote {
        host: Arc<NodeHost>,
        placement: Placement,
        job_id: String,
        slot: usize,
        process: Option<u32>,
    },
}

struct TakenExec {
    pool: Arc<JobPool>,
    exec: Exec,
    job: String,
}

impl Drop for TakenExec {
    fn drop(&mut self) {
        match &self.exec {
            Exec::Local(proc) => {
                proc.end(&self.job, None);
                self.pool.release(proc, false);
            }
            Exec::Remote { job_id, slot, .. } => {
                let mut inflight = self.pool.remote_inflight.lock();
                if let Some(n) = inflight.get_mut(&(job_id.clone(), *slot)) {
                    *n = n.saturating_sub(1);
                }
                drop(inflight);
                self.pool.notify().notify_waiters();
            }
        }
    }
}

struct Taken {
    pool: Arc<JobPool>,
    proc: Arc<Proc>,
    job: String,
    call: Option<String>,
    shared: bool,
}

impl Drop for Taken {
    fn drop(&mut self) {
        self.proc.end(&self.job, self.call.as_deref());
        self.pool.release(&self.proc, self.shared);
    }
}

type Part = (
    Vec<u32>,
    Result<(BatchReply, Vec<LogLine>, String, Duration)>,
);
type Fetch = Shared<BoxFuture<'static, std::result::Result<(), WireError>>>;

pub struct JobPool {
    me: Weak<JobPool>,
    host: PoolHost,
    project: String,
    rates: Mutex<HashMap<String, f64>>,
    fetching: Mutex<HashMap<Key, Fetch>>,
    starting: Mutex<HashSet<(String, String)>>,
    remote_inflight: Mutex<HashMap<(String, usize), u32>>,
}

pub trait ThreadWorkers: Send + Sync {
    fn start(&self, conn: Conn, hello: Message) -> Result<()>;
    fn pythonpath(&self) -> Option<String> {
        None
    }
}

enum PoolHost {
    Node(Arc<NodeHost>),
    InProcess(InProcess),
}

struct InProcess {
    threads: Arc<dyn ThreadWorkers>,
    // plan gap: the plan hands the test-mode pool a `Budget` but names no use for it.
    #[allow(dead_code)]
    budget: fg_core::Budget,
    python: PathBuf,
    /// The key `lease_local` seals the job's secrets under (spec 6.47).
    seal_key: [u8; 32],
    slots: Mutex<HashMap<String, Arc<Proc>>>,
    // plan gap: test mode has no `Jobs`: `WorkerPool::lease` holds each lease's job state here.
    jobs: Mutex<HashMap<String, Arc<JobState>>>,
    /// Per job its lease context (`Blobs`, publisher) for the worker requests; weak, as the
    /// context holds this pool.
    ctxs: Mutex<HashMap<String, Weak<Ctx>>>,
    notify: Notify,
    children: Mutex<Vec<(tokio::process::Child, tokio::task::JoinHandle<()>)>>,
}

impl Drop for InProcess {
    fn drop(&mut self) {
        self.children
            .get_mut()
            .iter()
            .for_each(|(_, listener)| listener.abort());
    }
}

pub(crate) fn op_timeout(job: &JobState, op: &str) -> bool {
    job.graph
        .op(op)
        .is_some_and(|o| o.options.timeout.is_some())
}
fn try_claim(p: &Proc, job: &str, max: usize) -> bool {
    let mut running = p.running.lock();
    let mut batch_count = 0usize;
    let mut same_job = true;
    for (j, c) in running.iter() {
        if c.is_none() {
            batch_count += 1;
            if j != job {
                same_job = false;
            }
        }
    }
    let room = batch_count < max && (batch_count == 0 || same_job);
    if room {
        running.push((job.to_string(), None));
    }
    room
}

impl JobPool {
    pub fn new(node: Arc<NodeHost>, project: &str) -> Arc<Self> {
        Self::with_host(PoolHost::Node(node), project)
    }

    pub fn in_process(
        threads: Arc<dyn ThreadWorkers>,
        project: &str,
        budget: fg_core::Budget,
        python: PathBuf,
        seal_key: [u8; 32],
    ) -> Arc<dyn WorkerPool> {
        #[rustfmt::skip]
        let host = InProcess { threads, budget, python, seal_key, slots: Mutex::default(), jobs: Mutex::default(),
            ctxs: Mutex::default(), notify: Notify::new(), children: Mutex::default() };
        Self::with_host(PoolHost::InProcess(host), project)
    }

    fn with_host(host: PoolHost, project: &str) -> Arc<Self> {
        #[rustfmt::skip]
        let pool = Arc::new_cyclic(|me| JobPool { me: me.clone(), host, project: project.to_string(),
            rates: Mutex::default(), fetching: Mutex::default(), starting: Mutex::default(),
            remote_inflight: Mutex::default() });
        pool
    }
    pub(crate) fn hold(&self, job: Arc<JobState>) {
        let PoolHost::InProcess(i) = &self.host else {
            return;
        };
        i.jobs.lock().insert(job.job.clone(), job.clone());
        let (slots, me): (Vec<Arc<Proc>>, _) =
            (i.slots.lock().values().cloned().collect(), self.me.clone());
        tokio::spawn(async move {
            for p in slots {
                let host = p
                    .connected()
                    .is_some_and(|peer| peer.kind != TransportKind::Direct)
                    .then(|| job.plan.code.as_ref().map(|c| c.host.as_str()))
                    .flatten();
                if let Err(e) = send_assigns(&p, &job, host).await {
                    tracing::warn!(worker = %p.id, "assign failed: {e}");
                }
            }
            if let Some(pool) = me.upgrade() {
                pool.notify().notify_waiters();
            }
        });
    }

    pub(crate) fn rate(&self, proc: &str) -> Option<f64> {
        self.rates.lock().get(proc).copied()
    }

    fn arc(&self) -> Arc<JobPool> {
        self.me
            .upgrade()
            .expect("the pool is alive while it is called")
    }

    fn notify(&self) -> &Notify {
        match &self.host {
            PoolHost::Node(h) => &h.notify,
            PoolHost::InProcess(i) => &i.notify,
        }
    }

    fn procs(&self) -> Vec<Arc<Proc>> {
        match &self.host {
            PoolHost::Node(h) => h.procs.lock().values().cloned().collect(),
            PoolHost::InProcess(i) => i.slots.lock().values().cloned().collect(),
        }
    }

    fn proc(&self, id: &str) -> Option<Arc<Proc>> {
        self.procs().into_iter().find(|p| p.id == id)
    }
    fn here(&self, p: &Placement) -> bool {
        match &self.host {
            PoolHost::Node(h) => p.node == h.id,
            PoolHost::InProcess(_) => true,
        }
    }

    fn process_name(&self, p: &Proc) -> String {
        let host = match &self.host {
            PoolHost::Node(h) => h.opts.host.as_str(),
            PoolHost::InProcess(_) => "local",
        };
        format!("{}@{host}:{}", p.worker, p.pid.load(Ordering::SeqCst))
    }

    fn job(&self, job: &str) -> Result<Arc<JobState>> {
        let held = match &self.host {
            PoolHost::Node(h) => h.jobs.get(job),
            PoolHost::InProcess(i) => i.jobs.lock().get(job).cloned(),
        };
        held.ok_or_else(|| Error::NotFound(format!("job {job} on this node")))
    }

    fn serves(&self, job: &JobState, p: &Proc, op: &str, code: Option<&str>) -> bool {
        p.project == job.project
            && !p.draining.load(Ordering::Acquire)
            && workers_of(job, op).contains(&p.worker)
            && p.assigned
                .lock()
                .contains(&(job.job.clone(), op.to_string()))
            && p.connected().is_some()
            && p.declared.lock().runs(op) == Some(code)
    }
    fn started(&self, job: &JobState, op: &str) -> bool {
        let (names, procs) = (workers_of(job, op), self.procs());
        let mine = |p: &Proc| p.project == job.project && names.contains(&p.worker);
        let remote_only = match &self.host {
            PoolHost::Node(h) => {
                let ps = placement(job);
                !ps.iter()
                    .any(|p| p.node == h.id && names.contains(&p.worker) && p.count > 0)
                    && ps.iter().any(|p| {
                        p.node != h.id
                            && names.contains(&p.worker)
                            && p.addr.is_some()
                            && p.count > 0
                    })
            }
            PoolHost::InProcess(_) => false,
        };
        matches!(self.host, PoolHost::InProcess(_))
            || remote_only
            || procs.iter().any(|p| mine(p) && p.connected().is_some())
            || procs.iter().any(|p| mine(p) && p.waiting.lock().is_some())
                && procs.iter().any(|p| !p.running.lock().is_empty())
    }

    fn not_started(&self, job: &JobState, op: &str) -> String {
        let names = workers_of(job, op);
        let mine = self
            .procs()
            .into_iter()
            .filter(|p| p.project == job.project && names.contains(&p.worker));
        let why = mine.into_iter().find_map(|p| p.waiting.lock().clone());
        why.unwrap_or_else(|| format!("no process of workers {names:?} connected to this node"))
    }
    async fn start_workers(
        &self,
        job: &JobState,
        op: &str,
        restart_stopped: bool,
    ) -> Result<()> {
        let names = workers_of(job, op);
        let host = match &self.host {
            PoolHost::Node(h) => h,
            PoolHost::InProcess(i) => return self.thread_slots(i, job, &names),
        };
        let procs = self.procs();
        for p in placement(job) {
            if p.node != host.id
                || (p.start && !restart_stopped)
                || p.count == 0
                || !names.contains(&p.worker)
                || procs
                    .iter()
                    .any(|x| x.project == job.project && x.worker == p.worker)
            {
                continue;
            }
            let key = (job.job.clone(), p.worker.clone());
            if !self.starting.lock().insert(key.clone()) {
                continue;
            }
            struct Clear<'a>(&'a Mutex<HashSet<(String, String)>>, (String, String));
            impl Drop for Clear<'_> {
                fn drop(&mut self) {
                    self.0.lock().remove(&self.1);
                }
            }
            let _clear = Clear(&self.starting, key);
            let unknown =
                || Error::Planning(format!("placement names unknown worker {}", p.worker));
            let spec = job
                .specs
                .iter()
                .find(|s| s.name == p.worker)
                .cloned()
                .ok_or_else(unknown)?;
            let pn = host.projects.lock().await.get(&job.project).cloned();
            let pn =
                pn.ok_or_else(|| Error::NotFound(format!("project {} on this node", job.project)))?;
            host.ensure_workers(&pn, &spec, p.count, job).await?;
        }
        Ok(())
    }

    fn thread_slots(&self, i: &InProcess, job: &JobState, names: &[String]) -> Result<()> {
        for name in names {
            let id = format!("{}/{name}/0", self.project);
            let Some(spec) = job.specs.iter().find(|s| &s.name == name).cloned() else {
                continue;
            };
            let proc = Arc::new(Proc::new(
                id.clone(),
                &self.project,
                spec,
                String::new(),
                true,
            ));
            let slot = i
                .slots
                .lock()
                .entry(id.clone())
                .or_insert_with(|| proc.clone())
                .clone();
            if !Arc::ptr_eq(&slot, &proc) {
                continue;
            }
            let (node_end, worker_end) = in_process_pair();
            let mut hello = client_hello("worker", &self.project, None, "python");
            if let Message::Hello { worker, .. } = &mut hello {
                *worker = Some(name.clone());
            }
            if let Err(e) = i.threads.start(
                worker_end,
                client_hello("node", &self.project, None, "rust"),
            ) {
                i.slots.lock().remove(&id);
                return Err(e);
            }
            self.connect_slot(&proc, node_end, hello);
        }
        Ok(())
    }
    fn connect_slot(&self, proc: &Arc<Proc>, conn: Conn, hello: Message) {
        let PoolHost::InProcess(i) = &self.host else {
            return;
        };
        if let Message::Hello {
            ops,
            code,
            language,
            ..
        } = &hello
        {
            let ops = if language == "python" {
                Vec::new()
            } else {
                ops.clone()
            };
            *proc.declared.lock() = Declared {
                ops,
                code: code.clone(),
            };
        }
        let (peer, mut incoming) = Peer::start_with_tap(vec![conn], hello, log_tap(proc));
        let jobs: Vec<Arc<JobState>> = i.jobs.lock().values().cloned().collect();
        let spec = proc.spec.lock().clone();
        let timeout = jobs
            .iter()
            .any(|j| spec.ops.iter().any(|o| op_timeout(j, o)));
        *proc.batches.lock() = Some(worker_pipe(peer.clone(), timeout));
        *proc.peer.lock() = Some(peer.clone());
        let (me, proc) = (self.me.clone(), proc.clone());
        tokio::spawn(async move {
            let is_subproc = peer.kind != TransportKind::Direct;
            for j in &jobs {
                let host = is_subproc
                    .then(|| j.plan.code.as_ref().map(|c| c.host.as_str()))
                    .flatten();
                if let Err(e) = send_assigns(&proc, j, host).await {
                    tracing::warn!(worker = %proc.id, "assign failed: {e}");
                }
            }
            if let Some(pool) = me.upgrade() {
                pool.notify().notify_waiters();
            }
            loop {
                let frame = tokio::select! {
                    biased;
                    f = incoming.recv() => f,
                    _ = peer.wait_closed() => incoming.try_recv().ok(),
                };
                let Some(frame) = frame else { break };
                if answer_read(&proc, &peer, &frame) {
                    continue;
                }
                // Each in a task of its own: a slow `put_blob` must not hold up `Read`s.
                let (me, proc, peer) = (me.clone(), proc.clone(), peer.clone());
                tokio::spawn(async move {
                    match me.upgrade() {
                        Some(pool) => pool.in_process_frame(&proc, &peer, frame).await,
                        None => {
                            if let Some(seq) = frame.message.request_seq() {
                                let e = Error::Worker("the worker pool is closed".into());
                                let _ = peer
                                    .send(Frame::new(Message::error(seq, &e)), Lane::Path, None)
                                    .await;
                            }
                        }
                    }
                });
            }
            {
                let mut link = proc.peer.lock();
                if link.as_ref().is_some_and(|l| Arc::ptr_eq(l, &peer)) {
                    *link = None;
                    *proc.batches.lock() = None;
                }
            }
            if let Some(pool) = me.upgrade() {
                pool.notify().notify_waiters();
            }
        });
    }
    fn ddp_slot(
        &self,
        i: &InProcess,
        job: &JobState,
        worker: &str,
        rank: u32,
        ranks: u32,
    ) -> Result<()> {
        let (id, token) = (
            format!("{}/{worker}/ddp-{rank}", self.project),
            fg_core::new_call_id(),
        );
        let spec = job.specs.iter().find(|s| s.name == worker).cloned();
        let spec = spec.ok_or_else(|| Error::Planning(format!("no worker {worker}")))?;
        let proc = Arc::new(Proc::new(
            id.clone(),
            &self.project,
            spec,
            token.clone(),
            true,
        ));
        {
            let mut slots = i.slots.lock();
            if let Some(existing) = slots.get(&id) {
                let pid = existing.pid.load(Ordering::SeqCst);
                if existing.connected().is_some() || (pid > 0 && running(pid)) {
                    return Ok(());
                }
                slots.remove(&id);
            }
            slots.insert(id.clone(), proc.clone());
        }
        let dir = std::env::temp_dir().join(format!("fg-ddp-{}", fg_core::new_store_id()));
        std::fs::create_dir_all(&dir)?;
        let socket = dir.join("node.sock");
        let (me, slot) = (self.me.clone(), proc.clone());
        let hello = client_hello("node", &self.project, None, "rust");
        let serving = Listener::unix(socket.clone())?.serve(hello, move |inc: Incoming| {
            let (me, slot) = (me.clone(), slot.clone());
            async move {
                match (inc.accept().await, me.upgrade()) {
                    (Ok((conn, hello)), Some(pool)) => pool.connect_slot(&slot, conn, hello),
                    (Err(e), _) => tracing::warn!("DDP rank connection: {e}"),
                    _ => {}
                }
            }
        });
        let k = Key::of(format!("{}/{worker}", job.job).as_bytes()).0;
        let port = (20_000 + (u32::from(k[0]) * 256 + u32::from(k[1])) % 20_000).to_string();
        let (rank, ranks, socket) = (
            rank.to_string(),
            ranks.to_string(),
            socket.display().to_string(),
        );
        #[rustfmt::skip]
        let env: [(&str, &str); 9] = [("FG_NODE_SOCKET", &socket), ("FG_PROJECT", &self.project), ("FG_WORKER_NAME", worker),
            ("FG_WORKER_TOKEN", &token), ("RANK", &rank), ("WORLD_SIZE", &ranks), ("LOCAL_RANK", &rank),
            ("MASTER_ADDR", "127.0.0.1"), ("MASTER_PORT", &port)];
        let mut cmd = tokio::process::Command::new(&i.python);
        cmd.args(["-m", "fieldgraph.workers"])
            .stdin(std::process::Stdio::null())
            .envs(env)
            .kill_on_drop(true);
        if let Some(pp) = i.threads.pythonpath() {
            cmd.env("PYTHONPATH", pp);
        }
        let child = cmd.spawn();
        let child = child.map_err(|e| {
            serving.abort();
            i.slots.lock().remove(&id);
            Error::Worker(format!("starting DDP rank {rank}: {e}"))
        })?;
        proc.pid.store(child.id().unwrap_or(0), Ordering::SeqCst);
        i.children.lock().push((child, serving));
        Ok(())
    }

    fn try_remote(&self, host: &Arc<NodeHost>, job: &JobState, op: &str) -> Option<Exec> {
        let names = workers_of(job, op);
        let mut inflight = self.remote_inflight.lock();
        let best = placement(job)
            .into_iter()
            .enumerate()
            .filter(|(_, p)| {
                p.node != host.id
                    && names.contains(&p.worker)
                    && p.addr.is_some()
                    && p.count > 0
            })
            .filter(|(i, p)| inflight.get(&(job.job.clone(), *i)).copied().unwrap_or(0) < p.count)
            .min_by_key(|(i, _)| inflight.get(&(job.job.clone(), *i)).copied().unwrap_or(0));
        let (i, p) = best?;
        *inflight.entry((job.job.clone(), i)).or_default() += 1;
        Some(Exec::Remote {
            host: host.clone(),
            placement: p,
            job_id: job.job.clone(),
            slot: i,
            process: None,
        })
    }

    async fn acquire_batch(&self, job: &JobState, op: &str, target: &Target) -> Result<Exec> {
        placed(job, op)?;
        if workers_of(job, op).is_empty() {
            return Err(Error::Planning(format!("no worker serves op {op:?}")));
        }
        let code = job.plan.declared.get(op).map(String::as_str);
        let max = if op_timeout(job, op) { 1 } else { 2 };
        if let Target::Slot { worker, slot } = target
            && let PoolHost::Node(host) = &self.host
            && let Some((i, p, k)) = self.slot_of(job, worker, *slot)
            && !self.here(&p)
        {
            *self
                .remote_inflight
                .lock()
                .entry((job.job.clone(), i))
                .or_default() += 1;
            return Ok(Exec::Remote {
                host: host.clone(),
                placement: p,
                job_id: job.job.clone(),
                slot: i,
                process: Some(k),
            });
        }
        let wanted = match target {
            Target::Slot { worker, slot } => Some(self.slot_id(job, worker, *slot)?),
            Target::LocalIndex { worker, index } => {
                Some(format!("{}/{worker}/{index}", job.project))
            }
            _ => None,
        };
        let has_local = match &self.host {
            PoolHost::Node(h) => {
                let names = workers_of(job, op);
                placement(job)
                    .iter()
                    .any(|p| p.node == h.id && names.contains(&p.worker) && p.count > 0)
            }
            PoolHost::InProcess(_) => true,
        };
        let (mut waiting, mut start) = (LongWait::start(), StartWait::start());
        loop {
            if is_cancelled(job) {
                return Err(Error::Cancelled);
            }
            let woken = self.notify().notified();
            tokio::pin!(woken);
            woken.as_mut().enable();
            self.start_workers(
                job,
                op,
                matches!(target, Target::Local | Target::LocalIndex { .. }),
            )
            .await?;
            let fits = |p: &Arc<Proc>| {
                self.serves(job, p, op, code)
                    && wanted.as_ref().is_none_or(|id| &p.id == id)
                    && (!matches!(target, Target::Local | Target::LocalIndex { .. })
                        || p.connected()
                            .is_some_and(|peer| peer.kind != TransportKind::Tcp))
            };
            let mut candidates: Vec<Arc<Proc>> = self.procs().into_iter().filter(fits).collect();
            if matches!(target, Target::Any) {
                if let Some(i) = candidates.iter().position(|p| try_claim(p, &job.job, 1)) {
                    return Ok(Exec::Local(candidates.swap_remove(i)));
                }
                let can_overflow = !has_local || {
                    let lease = job.lease.lock();
                    lease.as_ref().is_none_or(|(l, _)| {
                        !l.sets.iter().any(|s| {
                            s.mode != fg_protocol::SplitMode::Home
                                && s.stages.iter().any(|st| {
                                    matches!(
                                        job.graph.nodes.iter().find(|n| &n.id == st).map(|n| &n.kind),
                                        Some(fg_protocol::NodeKind::Call { op: o, .. }) if o == op
                                    )
                                })
                        })
                    })
                };
                if code.is_none()
                    && can_overflow
                    && (!has_local || !candidates.is_empty())
                    && let PoolHost::Node(host) = &self.host
                    && let Some(remote) = self.try_remote(host, job, op)
                {
                    return Ok(remote);
                }
                if max > 1
                    && let Some(i) = candidates.iter().position(|p| try_claim(p, &job.job, max))
                {
                    return Ok(Exec::Local(candidates.swap_remove(i)));
                }
            } else if let Some(i) = candidates.iter().position(|p| try_claim(p, &job.job, max)) {
                return Ok(Exec::Local(candidates.swap_remove(i)));
            }
            self.check_declared(job, op, code)?;
            start.round(self.started(job, op), || self.not_started(job, op))?;
            waiting.round(|| {
                format!(
                    "job {} waits for a process ({target:?}) to run op {op:?}",
                    job.job
                )
            });
            let _ = tokio::time::timeout(Duration::from_secs(5), woken).await;
        }
    }

    async fn acquire(
        &self,
        job: &JobState,
        op: &str,
        target: &Target,
        shared: bool,
    ) -> Result<Arc<Proc>> {
        placed(job, op)?;
        if workers_of(job, op).is_empty() {
            return Err(Error::Planning(format!("no worker serves op {op:?}")));
        }
        let code = job.plan.declared.get(op).map(String::as_str);
        let max = if op_timeout(job, op) { 1 } else { 2 };
        let wanted = match target {
            Target::Slot { worker, slot } => Some(self.slot_id(job, worker, *slot)?),
            _ => None,
        };
        let (mut waiting, mut start) = (LongWait::start(), StartWait::start());
        loop {
            if is_cancelled(job) {
                return Err(Error::Cancelled);
            }
            let woken = self.notify().notified();
            tokio::pin!(woken);
            woken.as_mut().enable();
            self.start_workers(
                job,
                op,
                matches!(target, Target::Local | Target::LocalIndex { .. }),
            )
            .await?;
            let fits = |p: &Arc<Proc>| {
                self.serves(job, p, op, code)
                    && wanted.as_ref().is_none_or(|id| &p.id == id)
                    && (!matches!(target, Target::Local)
                        || p.connected()
                            .is_some_and(|peer| peer.kind != TransportKind::Tcp))
            };
            let mut candidates: Vec<Arc<Proc>> = self.procs().into_iter().filter(fits).collect();
            if shared {
                if let Some(p) = candidates
                    .into_iter()
                    .min_by_key(|p| p.calls.load(Ordering::SeqCst))
                {
                    p.calls.fetch_add(1, Ordering::SeqCst);
                    return Ok(p);
                }
            } else if let Some(i) = candidates.iter().position(|p| try_claim(p, &job.job, max)) {
                return Ok(candidates.swap_remove(i));
            }
            self.check_declared(job, op, code)?;
            start.round(self.started(job, op), || self.not_started(job, op))?;
            waiting.round(|| {
                format!(
                    "job {} waits for a process ({target:?}) to run op {op:?}",
                    job.job
                )
            });
            let _ = tokio::time::timeout(Duration::from_secs(5), woken).await;
        }
    }

    fn slot_id(&self, job: &JobState, worker: &str, slot: u32) -> Result<String> {
        if let PoolHost::InProcess(_) = self.host {
            return Ok(format!("{}/{worker}/ddp-{slot}", self.project));
        }
        let none = || Error::Planning(format!("worker {worker} has no process {slot}"));
        let (_, p, k) = self.slot_of(job, worker, slot).ok_or_else(none)?;
        if !self.here(&p) {
            return Err(Error::Planning(format!(
                "process {slot} of worker {worker} is placed on node {}",
                p.node
            )));
        }
        Ok(format!("{}/{worker}/{k}", job.project))
    }
    fn check_declared(&self, job: &JobState, op: &str, code: Option<&str>) -> Result<()> {
        let Some(code) = code else {
            return Ok(());
        };
        let declares = |p: &Arc<Proc>| {
            p.project == job.project
                && p.connected().is_some()
                && p.declared.lock().runs(op) == Some(Some(code))
        };
        if self.procs().iter().any(declares) {
            return Ok(());
        }
        Err(Error::Worker(format!(
            "op {op}: no connected process declares code version {code}, the version this job keys it by"
        )))
    }

    fn release(&self, proc: &Proc, shared: bool) {
        if shared {
            proc.calls.fetch_sub(1, Ordering::SeqCst);
        }
        if proc.orphaned.load(Ordering::Acquire) > 0 && proc.running.lock().is_empty() {
            self.retire_orphaned(proc);
        }
        self.notify().notify_waiters();
    }

    fn retire_orphaned(&self, proc: &Proc) {
        match &self.host {
            PoolHost::Node(_) => {
                if !proc.hand_started {
                    proc.kill_fast();
                }
            }
            PoolHost::InProcess(i) => {
                proc.draining.store(true, Ordering::SeqCst);
                {
                    let mut slots = i.slots.lock();
                    if slots
                        .get(&proc.id)
                        .is_some_and(|s| std::ptr::eq(Arc::as_ptr(s), proc))
                    {
                        slots.remove(&proc.id);
                    }
                }
                if let Some(peer) = proc.peer.lock().take() {
                    *proc.batches.lock() = None;
                    peer.abort();
                }
            }
        }
    }

    fn mark_orphaned(&self, proc: &Proc, job: &str) {
        if proc.connected().is_none() {
            return;
        }
        proc.orphaned.fetch_add(1, Ordering::SeqCst);
        let solo = proc.running.lock().iter().all(|(j, _)| j == job);
        match &self.host {
            PoolHost::Node(_) => {
                if !proc.hand_started {
                    if solo {
                        proc.kill_fast();
                    } else {
                        proc.draining.store(true, Ordering::SeqCst);
                    }
                }
            }
            PoolHost::InProcess(i) => {
                proc.draining.store(true, Ordering::SeqCst);
                {
                    let mut slots = i.slots.lock();
                    if slots
                        .get(&proc.id)
                        .is_some_and(|s| std::ptr::eq(Arc::as_ptr(s), proc))
                    {
                        slots.remove(&proc.id);
                    }
                }
                if solo && let Some(peer) = proc.peer.lock().take() {
                    *proc.batches.lock() = None;
                    peer.abort();
                }
            }
        }
        self.notify().notify_waiters();
    }

    fn record(&self, proc: &Proc, rows: usize, took: Duration) {
        if rows > 0 && !took.is_zero() {
            let rate = rows as f64 / took.as_secs_f64();
            let mut rates = self.rates.lock();
            let r = rates.entry(proc.id.clone()).or_insert(rate);
            *r = 0.5 * *r + 0.5 * rate;
        }
    }
    fn fused_slots(&self, job: &JobState, op: &str) -> Option<(String, u32, u32)> {
        if matches!(self.host, PoolHost::InProcess(_)) {
            return None;
        }
        let spec = job
            .specs
            .iter()
            .find(|w| w.fused && w.ops.iter().any(|o| o == op))?;
        let mut base = 0;
        for p in placement(job).iter().filter(|p| p.worker == spec.name) {
            if self.here(p) {
                return (p.count > 1).then(|| (spec.name.clone(), base, p.count));
            }
            base += p.count;
        }
        None
    }

    fn slot_of(&self, job: &JobState, worker: &str, slot: u32) -> Option<(usize, Placement, u32)> {
        let mut s = slot;
        for (i, p) in placement(job)
            .into_iter()
            .enumerate()
            .filter(|(_, p)| p.worker == worker)
        {
            if s < p.count {
                return Some((i, p, s));
            }
            s -= p.count;
        }
        None
    }
    async fn run(
        &self,
        proc: &Proc,
        job: &JobState,
        mut req: BatchReq,
        feed: Option<&Arc<dyn StreamFeed>>,
        of: &JobOp,
    ) -> Result<(BatchReply, Vec<LogLine>)> {
        let not_connected = || Error::Worker(format!("worker {} is not connected", proc.id));
        let peer = proc.connected().ok_or_else(not_connected)?;
        let pipe = proc.batches.lock().clone().ok_or_else(not_connected)?;
        let seq = peer.seq();
        set_seq(&mut req.msg, seq);
        let keep = matches!(
            req.msg,
            Message::Batch {
                mode: BatchMode::Stream,
                ..
            }
        );
        if let Some(f) = feed {
            proc.feeds.lock().insert(seq, f.clone());
        }
        struct InFlight<'a> {
            pool: &'a JobPool,
            proc: &'a Proc,
            job: &'a str,
            done: bool,
        }
        impl Drop for InFlight<'_> {
            fn drop(&mut self) {
                if !self.done {
                    self.pool.mark_orphaned(self.proc, self.job);
                }
            }
        }
        let node_id = match &req.msg {
            Message::Batch { node, .. } => Some(node.clone()),
            _ => None,
        };
        let cache_mode = cache_on_write_for(job, node_id.as_deref(), &of.1);
        let mut cancel_rx = job.cancelled.subscribe();
        let r = if *cancel_rx.borrow() {
            Err(Error::Cancelled)
        } else {
            let mut guard = InFlight {
                pool: self,
                proc,
                job: &job.job,
                done: false,
            };
            tokio::select! {
                biased;
                res = pipe.call(req) => {
                    guard.done = true;
                    res
                }
                Ok(_) = cancel_rx.wait_for(|c| *c) => Err(Error::Cancelled),
            }
        };
        if feed.is_some() && (!keep || r.is_err()) {
            proc.feeds.lock().remove(&seq);
        }
        let mut reply = r?;
        self.put_made_blobs(job, peer.kind == TransportKind::Tcp, cache_mode, &mut reply)
            .await?;
        Ok((reply, proc.take_logs(of)))
    }

    /// Spec 7.23: a local worker's reply names the blobs it made by their absolute file path
    /// in its `fg.blob` fields; each is put into the store (`put_file`, `learn`, the lease's
    /// `blobs.lance` part) and the field gets its hash. Hashes stay as they are; a TCP
    /// worker's reply is left alone (it sent `put_blob`).
    async fn put_made_blobs(
        &self,
        job: &JobState,
        remote: bool,
        cache_mode: fg_store::blobs::CacheOnWrite,
        reply: &mut BatchReply,
    ) -> Result<()> {
        let Some(body) = reply.body.as_ref().filter(|_| !remote) else {
            return Ok(());
        };
        let schema = body.schema();
        if !schema.fields().iter().any(|f| has_blobs(f)) {
            return Ok(());
        }
        let mut paths = Vec::new();
        for (f, c) in schema.fields().iter().zip(body.columns()) {
            map_blob_strings(f, c, false, &mut |s| {
                if made_path(s) {
                    paths.push(s.to_string());
                }
                None
            })?;
        }
        if paths.is_empty() {
            return Ok(());
        }
        paths.sort();
        paths.dedup();
        let path_refs: Vec<&Path> = paths.iter().map(|p| Path::new(p.as_str())).collect();
        let keys = self.put_made_many(job, &path_refs, cache_mode).await?;
        let hashes: HashMap<String, String> = paths
            .into_iter()
            .zip(keys)
            .map(|(p, k)| (p, k.to_hex()))
            .collect();
        let columns = schema
            .fields()
            .iter()
            .zip(body.columns())
            .map(|(f, c)| map_blob_strings(f, c, false, &mut |s| hashes.get(s).cloned()))
            .collect::<Result<Vec<_>>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(body.num_rows()));
        let rebuilt = RecordBatch::try_new_with_options(schema.clone(), columns, &options)
            .map_err(Error::storage)?;
        reply.body = Some(rebuilt);
        Ok(())
    }

    /// Multiple made blob files into the job's store and lease publish (batched).
    async fn put_made_many(
        &self,
        job: &JobState,
        paths: &[&Path],
        cache_mode: fg_store::blobs::CacheOnWrite,
    ) -> Result<Vec<Key>> {
        match &self.host {
            PoolHost::Node(h) => h.put_blob_files(&job.project, job, paths, cache_mode).await,
            PoolHost::InProcess(_) => {
                let ctx = self.ctx_of(&job.job)?;
                let add = |rows: RecordBatch| Ok(publish_blobs(&ctx.publisher, rows));
                crate::processes::put_blobs_with_cache(&ctx.blobs(), paths, &add, cache_mode).await
            }
        }
    }

    /// One made blob file into the job's store and lease publish.
    async fn put_made(&self, job: &JobState, path: &Path) -> Result<Key> {
        match &self.host {
            PoolHost::Node(h) => h.put_blob_file(&job.project, job, path).await,
            PoolHost::InProcess(_) => {
                let ctx = self.ctx_of(&job.job)?;
                let add = |rows: RecordBatch| Ok(publish_blobs(&ctx.publisher, rows));
                put_blob_with(&ctx.blobs(), path, &add).await
            }
        }
    }

    /// Test mode: the lease context of `job`, while its lease runs.
    fn ctx_of(&self, job: &str) -> Result<Arc<Ctx>> {
        let PoolHost::InProcess(i) = &self.host else {
            return Err(Error::Protocol("no lease contexts on a node".into()));
        };
        let ctx = i.ctxs.lock().get(job).and_then(Weak::upgrade);
        ctx.ok_or_else(|| Error::NotFound(format!("no running lease of job {job}")))
    }

    /// Test mode: a worker's `value`, `secret`, `put_blob` and `Fetch`, from the lease
    /// (spec 6.47, 7.23), as a node answers a local worker.
    async fn in_process_frame(&self, proc: &Proc, peer: &Peer, frame: Frame) {
        match &frame.message {
            Message::Request {
                seq, method, args, ..
            } => {
                let args: serde_json::Value =
                    serde_json::from_str(args.get()).unwrap_or(serde_json::Value::Null);
                let r = self.in_process_request(proc, method, &args).await;
                let _ = peer.reply_frame(*seq, r.map(|v| (v, None))).await;
            }
            Message::Fetch {
                seq,
                hash,
                offset,
                len,
                ..
            } => {
                // Every lease of test mode reads the one store: the job the process runs, else any.
                let running = proc.running.lock().first().map(|(j, _)| j.clone());
                let ctx = running
                    .and_then(|j| self.ctx_of(&j).ok())
                    .map_or_else(|| self.any_ctx(), Ok);
                let path = match ctx {
                    Ok(ctx) => {
                        let blobs = ctx.blobs();
                        if blobs.path(hash).await.is_err()
                            && blobs.locate(&[*hash]).await.ok().and_then(|mut v| v.pop()).flatten().is_none()
                        {
                            ensure_ctx_blobs_head(&ctx).await;
                        }
                        blob_path(&blobs, ctx.tables.store(), &[], hash).await
                    }
                    Err(e) => Err(e),
                };
                let remote = peer.kind == TransportKind::Tcp;
                let reply = blob_reply(*seq, *hash, *offset, *len, remote, path).await;
                let _ = peer.send(reply, Lane::Path, None).await;
            }
            m => {
                if let Some(seq) = m.request_seq() {
                    let e = Error::Protocol(format!("a worker sent {}", m.name()));
                    let _ = peer
                        .send(Frame::new(Message::error(seq, &e)), Lane::Path, None)
                        .await;
                }
            }
        }
    }

    async fn in_process_request(
        &self,
        proc: &Proc,
        method: &str,
        args: &serde_json::Value,
    ) -> Result<serde_json::Value> {
        let job = self.job(&request_job_id(proc, args))?;
        let ctx = self.ctx_of(&job.job)?;
        if method == "value" {
            let name = args["name"].as_str().unwrap_or_default();
            let key = match job.value(name) {
                Ok(k) => k,
                Err(_) => ctx.value(name).await?.0,
            };
            let blobs = ctx.blobs();
            if blobs.path(&key).await.is_err()
                && blobs.locate(&[key]).await?.pop().flatten().is_none()
            {
                ensure_ctx_blobs_head(&ctx).await;
            }
            let path = blob_path(&blobs, ctx.tables.store(), &[], &key).await?;
            return Ok(serde_json::json!(path.display().to_string()));
        }
        let add = |rows: RecordBatch| Ok(publish_blobs(&ctx.publisher, rows));
        local_worker_request(
            &job,
            &ctx.blobs(),
            ctx.tables.store(),
            &[],
            method,
            args,
            &add,
        )
        .await
    }

    fn any_ctx(&self) -> Result<Arc<Ctx>> {
        let PoolHost::InProcess(i) = &self.host else {
            return Err(Error::Protocol("no lease contexts on a node".into()));
        };
        let ctx = i.ctxs.lock().values().find_map(Weak::upgrade);
        ctx.ok_or_else(|| Error::NotFound("no running lease to fetch a blob for".into()))
    }
    async fn pull(
        &self,
        proc: &Proc,
        link: &Option<Arc<Peer>>,
        mut msg: Message,
        of: &JobOp,
    ) -> Result<(BatchReply, Vec<LogLine>)> {
        let peer = match (link, proc.connected()) {
            (Some(l), Some(now)) if Arc::ptr_eq(l, &now) => now,
            _ => return Err(Error::transient(None, "peer closed")),
        };
        set_seq(&mut msg, peer.seq());
        let f = peer.request(Frame::new(msg)).await?;
        let mut reply = BatchReply {
            result: f.message,
            body: f.body,
        };
        // A stream's `Yield`/`Return` body names made blobs as a batch reply does (spec 7.23).
        if reply.body.is_some() {
            let job = self.job(&of.0)?;
            let cache_mode = cache_on_write_for(&job, None, &of.1);
            self.put_made_blobs(
                &job,
                peer.kind == TransportKind::Tcp,
                cache_mode,
                &mut reply,
            )
            .await?;
        }
        Ok((reply, proc.take_logs(of)))
    }

    async fn batch(
        &self,
        job: &JobState,
        req: &RowsRequest,
        mode: BatchMode,
        target: &Target,
    ) -> Result<(BatchReply, Vec<LogLine>, String, Duration)> {
        let exec = self.acquire_batch(job, &req.op, target).await?;
        let taken = TakenExec {
            pool: self.arc(),
            exec: exec.clone(),
            job: job.job.clone(),
        };
        let body = match self.fused_slots(job, &req.op) {
            Some(_) => req.input.clone(),
            None => fg_protocol::worker_body(&req.input),
        };
        let body = if mode == BatchMode::Costs {
            fg_protocol::split_handles(&body).0
        } else {
            body
        };
        match exec {
            Exec::Local(proc) => {
                let pid = proc.pid.load(Ordering::SeqCst);
                #[rustfmt::skip]
                let msg = Message::Batch { seq: 0, job: req.job_id.clone(), op: req.op.clone(), node: req.node.clone(), mode,
                    process: None, stream: None, feed: req.streams.is_some() };
                let (sent, of) = (Instant::now(), (req.job_id.clone(), req.op.clone()));
                let batch = BatchReq {
                    msg,
                    body: Some(body),
                    job: job.job.clone(),
                    op: req.op.clone(),
                };
                let r = self.run(&proc, job, batch, req.streams.as_ref(), &of).await;
                let took = sent.elapsed();
                drop(taken);
                match r {
                    Ok((reply, logs)) => {
                        self.record(&proc, req.input.num_rows(), took);
                        Ok((reply, logs, proc.id.clone(), took))
                    }
                    Err(_) if is_cancelled(job) => Err(Error::Cancelled),
                    Err(e) => {
                        tracing::warn!(op = %req.op, worker = %proc.id, "batch failed: {e}");
                        Err(died_of_oom(&proc, pid, &e).await.unwrap_or(e))
                    }
                }
            }
            Exec::Remote {
                host,
                placement,
                process,
                ..
            } => {
                let (host_only, handles) = fg_protocol::split_handles(&body);
                for (h, producer) in handles {
                    self.discard_to(&producer, h).await;
                }
                let sent = Instant::now();
                let r = self
                    .run_remote_batch(&host, job, &placement, process, req, mode, host_only)
                    .await;
                let took = sent.elapsed();
                drop(taken);
                match r {
                    Ok((reply, logs, worker_id)) => Ok((reply, logs, worker_id, took)),
                    Err(_) if is_cancelled(job) => Err(Error::Cancelled),
                    Err(e) => {
                        tracing::warn!(op = %req.op, node = %placement.node, "remote batch failed: {e}");
                        Err(e)
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_remote_batch(
        &self,
        host: &Arc<NodeHost>,
        job: &JobState,
        placement: &Placement,
        process: Option<u32>,
        req: &RowsRequest,
        mode: BatchMode,
        body: RecordBatch,
    ) -> Result<(BatchReply, Vec<LogLine>, String)> {
        let addr = placement.addr.as_deref().ok_or_else(|| {
            Error::Planning(format!(
                "worker {} on node {} has no address",
                placement.worker, placement.node
            ))
        })?;
        let peer = host.peer(&placement.node, addr).await?;
        let mode_str = match mode {
            BatchMode::Rows => "rows",
            BatchMode::Expand => "expand",
            BatchMode::Costs => "costs",
            _ => "rows",
        };
        let remote_lease = stripped_remote_lease(job);
        let secrets = job.secrets.lock().clone();
        let args = serde_json::json!({
            "project": self.project,
            "job_id": req.job_id,
            "node": req.node,
            "op": req.op,
            "mode": mode_str,
            "process": process,
            "root_skip": req.root_skip,
            "plan": &*job.plan,
            "graph": &*job.graph,
            "lease": remote_lease,
            "secrets": secrets,
        });
        let frame = Frame {
            message: Message::Request {
                seq: peer.seq(),
                method: "remote_batch".into(),
                args: fg_protocol::to_raw(&args)?,
                env: None,
            },
            body: Some(body),
        };
        let reply = peer.request(frame).await?;
        if let Some(e) = reply.message.as_error() {
            return Err(e);
        }
        let Message::Reply { value, .. } = reply.message else {
            return Err(Error::Protocol("remote_batch: expected Reply".into()));
        };
        let v: serde_json::Value = fg_protocol::parse_args(&value)?;
        let errors: Vec<WireError> =
            serde_json::from_value(v["errors"].clone()).unwrap_or_default();
        let worker = v["worker"].as_str().unwrap_or_default().to_string();
        let seconds = v["seconds"].as_f64();
        let gpu_seconds = v["gpu_seconds"].as_f64();
        let logs: Vec<LogLine> = v["logs"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|l| LogLine {
                stream: l["stream"].as_str().unwrap_or_default().to_string(),
                line: l["line"].as_str().unwrap_or_default().to_string(),
            })
            .collect();
        Ok((
            BatchReply {
                result: Message::Result {
                    seq: 0,
                    errors,
                    worker,
                    seconds,
                    gpu_seconds,
                },
                body: reply.body,
            },
            logs,
            format!("{}@{}", placement.worker, placement.node),
        ))
    }

    pub(crate) async fn handle_remote_batch(
        &self,
        job: &JobState,
        args: &serde_json::Value,
        body: Option<RecordBatch>,
    ) -> Result<(serde_json::Value, Option<RecordBatch>)> {
        let op = args["op"].as_str().unwrap_or_default().to_string();
        let node = args["node"].as_str().unwrap_or_default().to_string();
        let mode = match args["mode"].as_str().unwrap_or("rows") {
            "expand" => BatchMode::Expand,
            "costs" => BatchMode::Costs,
            _ => BatchMode::Rows,
        };
        let process = args["process"].as_u64().map(|p| p as u32);
        let root_skip = args["root_skip"].as_u64().unwrap_or(0) as usize;
        let target = match process {
            Some(index) => {
                let worker = workers_of(job, &op)
                    .into_iter()
                    .next()
                    .ok_or_else(|| Error::Planning(format!("no worker serves op {op:?}")))?;
                Target::LocalIndex { worker, index }
            }
            None => Target::Local,
        };
        let req = RowsRequest {
            job_id: job.job.clone(),
            node,
            op: op.clone(),
            input: body.unwrap_or_else(empty_yields),
            streams: None,
            root_skip,
        };
        let names = workers_of(job, &op);
        let key = (job.job.clone(), op);
        for p in self.procs() {
            if p.project == job.project && names.contains(&p.worker) {
                p.ended.lock().remove(&key);
            }
        }
        let (mut reply, logs, proc_id, _) = self.batch(job, &req, mode, &target).await?;
        if let Some(b) = &reply.body {
            let (host_only, handles) = fg_protocol::split_handles(b);
            if !handles.is_empty() {
                for (h, _) in handles {
                    self.discard_to(&proc_id, h).await;
                }
                reply.body = Some(host_only);
            }
        }
        let Message::Result {
            errors,
            worker,
            seconds,
            gpu_seconds,
            ..
        } = reply.result
        else {
            return Err(reply.result.as_error().unwrap_or_else(|| {
                Error::Protocol(format!("expected Result, got {}", reply.result.name()))
            }));
        };
        let logs: Vec<serde_json::Value> = logs
            .into_iter()
            .map(|l| serde_json::json!({"stream": l.stream, "line": l.line}))
            .collect();
        Ok((
            serde_json::json!({
                "errors": errors,
                "worker": worker,
                "seconds": seconds,
                "gpu_seconds": gpu_seconds,
                "logs": logs,
            }),
            reply.body,
        ))
    }

    async fn dispatch(
        &self,
        job: &JobState,
        req: RowsRequest,
        mode: BatchMode,
    ) -> Result<Vec<Part>> {
        let n = req.input.num_rows() as u32;
        let target = if req.streams.is_some() {
            Target::Local
        } else {
            Target::Any
        };
        let Some((worker, base, slots)) = self
            .fused_slots(job, &req.op)
            .filter(|_| req.streams.is_none())
        else {
            let r = self.batch(job, &req, mode, &target).await;
            if let Err(e @ (Error::Cancelled | Error::Planning(_))) = r {
                return Err(e);
            }
            return Ok(vec![((0..n).collect(), r)]);
        };
        let ids = req
            .input
            .column_by_name("_id")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>());
        let ids = ids.ok_or_else(|| Error::Protocol("batch without _id".into()))?;
        let mut groups: Vec<Vec<u32>> = vec![vec![]; slots as usize];
        for i in 0..n {
            let id = ids.value(i as usize);
            let root = id.split(':').nth(req.root_skip).unwrap_or(id);
            let h = u64::from_le_bytes(
                blake3::hash(root.as_bytes()).as_bytes()[..8]
                    .try_into()
                    .expect("8 bytes"),
            );
            groups[(h % u64::from(slots)) as usize].push(i);
        }
        let parts = groups
            .into_iter()
            .enumerate()
            .filter(|(_, g)| !g.is_empty())
            .map(|(slot, g)| {
                let (worker, req) = (worker.clone(), &req);
                async move {
                    let input = arrow::compute::take_record_batch(
                        &req.input,
                        &UInt32Array::from(g.clone()),
                    )
                    .map_err(|e| Error::Protocol(e.to_string()))?;
                    let sub = RowsRequest {
                        input,
                        ..req.clone()
                    };
                    let r = self
                        .batch(
                            job,
                            &sub,
                            mode,
                            &Target::Slot {
                                worker,
                                slot: base + slot as u32,
                            },
                        )
                        .await;
                    if let Err(e @ (Error::Cancelled | Error::Planning(_))) = r {
                        return Err(e);
                    }
                    Ok((g, r))
                }
            });
        futures::future::try_join_all(parts).await
    }

    fn rank_place(
        &self,
        job: &JobState,
        req: &StreamRequest,
        target: &Target,
    ) -> Option<RankPlace> {
        let (Target::Slot { worker, slot }, true) = (target, req.ranks > 1) else {
            return None;
        };
        if let PoolHost::InProcess(_) = self.host {
            return Some(RankPlace {
                master: "127.0.0.1".into(),
                local_rank: *slot,
                local_ranks: req.ranks,
            });
        }
        let (_, lead, _) = self.slot_of(job, worker, 0)?;
        let (_, mine, local_rank) = self.slot_of(job, worker, *slot)?;
        use fg_protocol::transport::Address;
        let master = match lead.addr.as_deref().map(Address::parse) {
            Some(Ok(Address::Tcp { host, .. })) => host,
            _ => "127.0.0.1".into(),
        };
        Some(RankPlace {
            master,
            local_rank,
            local_ranks: mine.count.min(req.ranks),
        })
    }
    fn stream_target(&self, job: &JobState, req: &StreamRequest) -> Result<Target> {
        placed(job, &req.op)?;
        let by = job.plan.calls.get(&req.node).and_then(|c| c.by);
        let worker = workers_of(job, &req.op).into_iter().next();
        let worker = || {
            worker
                .clone()
                .ok_or_else(|| Error::Planning(format!("no worker serves op {:?}", req.op)))
        };
        if let PoolHost::InProcess(i) = &self.host {
            if req.ranks < 2 {
                return Ok(Target::Local);
            }
            self.ddp_slot(i, job, &worker()?, req.rank, req.ranks)?;
            return Ok(Target::Slot {
                worker: worker()?,
                slot: req.rank,
            });
        }
        let index = match by {
            _ if req.ranks > 1 => req.rank,
            Some(processes) if processes > 1 => req.partition,
            _ => return Ok(Target::Local),
        };
        let worker = worker()?;
        let total: u32 = placement(job)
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
    async fn fetch_into_cache(
        &self,
        blobs: Arc<Blobs>,
        store: Arc<fg_store::Store>,
        peers: Vec<String>,
        hashes: &[Key],
    ) -> Result<()> {
        struct Clear<'a>(&'a Mutex<HashMap<Key, Fetch>>, Vec<Key>);
        impl Drop for Clear<'_> {
            fn drop(&mut self) {
                let mut fetching = self.0.lock();
                for k in &self.1 {
                    fetching.remove(k);
                }
            }
        }
        let mut mine = Vec::new();
        let wait: Vec<Fetch> = {
            let mut fetching = self.fetching.lock();
            hashes
                .iter()
                .map(|h| {
                    fetching
                        .get(h)
                        .filter(|f| !f.peek().is_some_and(Result::is_err))
                        .cloned()
                        .unwrap_or_else(|| {
                            let (blobs, store, peers, h) =
                                (blobs.clone(), store.clone(), peers.clone(), *h);
                            let f = async move {
                                blob_path(&blobs, &store, &peers, &h)
                                    .await
                                    .map(drop)
                                    .map_err(|e| WireError::from(&e))
                            };
                            let f = f.boxed().shared();
                            fetching.insert(h, f.clone());
                            mine.push(h);
                            f
                        })
                })
                .collect()
        };
        let _clear = Clear(&self.fetching, mine);
        let result = futures::future::join_all(wait).await;
        result
            .into_iter()
            .try_for_each(|r| r.map_err(|w| w.to_error()))
    }

    async fn discard_to(&self, producer: &str, handles: ArrayRef) {
        let Some(peer) = self.proc(producer).and_then(|p| p.connected()) else {
            return; // the process is gone, and its GPU memory with it
        };
        if let Ok(body) = RecordBatch::try_from_iter([("handle", handles)]) {
            let _ = peer
                .send(
                    Frame::with_body(Message::Discard {}, body),
                    Lane::Path,
                    None,
                )
                .await;
        }
    }
    #[allow(clippy::too_many_arguments)]
    async fn start_call(
        &self,
        job: &JobState,
        op: &str,
        call_id: &str,
        target: &Target,
        msg: Message,
        body: Option<RecordBatch>,
        feed: Option<&Arc<dyn StreamFeed>>,
    ) -> Result<GenCall> {
        let proc = self.acquire(job, op, target, true).await?;
        proc.begin(&job.job, Some(call_id));
        #[rustfmt::skip]
        let taken = Taken { pool: self.arc(), proc: proc.clone(), job: job.job.clone(), call: Some(call_id.into()), shared: true };
        let (link, of) = (proc.connected(), (job.job.clone(), op.to_string()));
        let source = matches!(
            msg,
            Message::Batch {
                mode: BatchMode::Source,
                ..
            }
        );
        let req = BatchReq {
            msg,
            body,
            job: job.job.clone(),
            op: op.to_string(),
        };
        let (reply, _) = self.run(&proc, job, req, feed, &of).await?;
        let Message::Result { seq: call, .. } = reply.result else {
            return Err(Error::Protocol(format!(
                "expected Result, got {}",
                reply.result.name()
            )));
        };
        let (pid, worker) = (proc.pid.load(Ordering::SeqCst), self.process_name(&proc));
        #[rustfmt::skip]
        let c = GenCall { pool: self.arc(), taken: Some(taken), link, of, pid, worker, call, source, result: None };
        Ok(c)
    }

    async fn start_remote_stream(
        &self,
        host: &Arc<NodeHost>,
        job: &JobState,
        node: &str,
        addr: &str,
        req: StreamRequest,
    ) -> Result<RemoteStreamCall> {
        let peer = host.peer(node, addr).await?;
        let feed_id = crate::host::random_u64();
        host.remote_feeds.lock().insert(feed_id, req.feed.clone());
        let starts: Vec<serde_json::Value> = req
            .starts
            .iter()
            .map(|s| {
                serde_json::json!({
                    "param": s.param,
                    "pass": s.pass,
                    "offset": s.offset,
                })
            })
            .collect();
        let remote_lease = stripped_remote_lease(job);
        let secrets = job.secrets.lock().clone();
        let args = serde_json::json!({
            "project": self.project,
            "job_id": req.job_id,
            "node": req.node,
            "op": req.op,
            "call_id": req.call_id,
            "seed": req.seed,
            "starts": starts,
            "rank": req.rank,
            "ranks": req.ranks,
            "partition": req.partition,
            "feed_id": feed_id,
            "plan": &*job.plan,
            "graph": &*job.graph,
            "lease": remote_lease,
            "secrets": secrets,
        });
        let body = Some(stream_body(&req)?);
        let frame = Frame {
            message: Message::Request {
                seq: peer.seq(),
                method: "remote_stream_start".into(),
                args: fg_protocol::to_raw(&args)?,
                env: None,
            },
            body,
        };
        let reply = match peer.request(frame).await {
            Ok(r) => r,
            Err(e) => {
                host.remote_feeds.lock().remove(&feed_id);
                return Err(e);
            }
        };
        if let Some(e) = reply.message.as_error() {
            host.remote_feeds.lock().remove(&feed_id);
            return Err(e);
        }
        let Message::Reply { value, .. } = reply.message else {
            host.remote_feeds.lock().remove(&feed_id);
            return Err(Error::Protocol("remote_stream_start: expected Reply".into()));
        };
        let v: serde_json::Value = fg_protocol::parse_args(&value)?;
        let id = v["id"].as_u64().ok_or_else(|| {
            host.remote_feeds.lock().remove(&feed_id);
            Error::Protocol("remote_stream_start: missing id".into())
        })?;
        Ok(RemoteStreamCall {
            host: Arc::downgrade(host),
            peer,
            id,
            feed_id,
            done: false,
        })
    }
}

struct RemoteStreamCall {
    host: Weak<NodeHost>,
    peer: Arc<Peer>,
    id: u64,
    feed_id: u64,
    done: bool,
}

impl RemoteStreamCall {
    fn cleanup_feed(&mut self) {
        if let Some(h) = self.host.upgrade() {
            h.remote_feeds.lock().remove(&self.feed_id);
        }
    }

    async fn rpc(&self, method: &str) -> Result<(serde_json::Value, Option<RecordBatch>)> {
        let args = serde_json::json!({ "id": self.id });
        let reply = self
            .peer
            .request(Frame::new(Message::Request {
                seq: self.peer.seq(),
                method: method.into(),
                args: fg_protocol::to_raw(&args)?,
                env: None,
            }))
            .await?;
        if let Some(e) = reply.message.as_error() {
            return Err(e);
        }
        let Message::Reply { value, .. } = reply.message else {
            return Err(Error::Protocol(format!("{method}: expected Reply")));
        };
        Ok((fg_protocol::parse_args(&value)?, reply.body))
    }
}

impl Drop for RemoteStreamCall {
    fn drop(&mut self) {
        self.cleanup_feed();
        if !self.done {
            let (peer, id) = (self.peer.clone(), self.id);
            tokio::spawn(async move {
                let args = serde_json::json!({ "id": id });
                if let Ok(raw) = fg_protocol::to_raw(&args) {
                    let _ = peer
                        .request(Frame::new(Message::Request {
                            seq: peer.seq(),
                            method: "remote_stream_close".into(),
                            args: raw,
                            env: None,
                        }))
                        .await;
                }
            });
        }
    }
}

impl StreamCall for RemoteStreamCall {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<StreamChunk>>> {
        Box::pin(async move {
            if self.done {
                return Ok(None);
            }
            let (v, body) = match self.rpc("remote_stream_next").await {
                Ok(x) => x,
                Err(e) => {
                    self.done = true;
                    self.cleanup_feed();
                    return Err(e);
                }
            };
            if v["done"].as_bool() == Some(true) {
                self.done = true;
                self.cleanup_feed();
                return Ok(None);
            }
            let errors: Vec<RowError> = serde_json::from_value::<Vec<WireError>>(v["errors"].clone())
                .unwrap_or_default()
                .into_iter()
                .map(row_error)
                .collect();
            let logs: Vec<LogLine> = v["logs"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|l| LogLine {
                    stream: l["stream"].as_str().unwrap_or_default().to_string(),
                    line: l["line"].as_str().unwrap_or_default().to_string(),
                })
                .collect();
            let positions = serde_json::from_value(v["positions"].clone()).ok().flatten();
            Ok(Some(StreamChunk {
                chunk: YieldChunk {
                    rows: body.unwrap_or_else(empty_yields),
                    errors,
                    logs,
                    worker: v["worker"].as_str().unwrap_or_default().to_string(),
                    gpu_seconds: v["gpu_seconds"].as_f64().unwrap_or(0.0),
                },
                positions,
            }))
        })
    }

    fn result(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        Box::pin(async move { Ok(self.rpc("remote_stream_result").await?.1) })
    }

    fn abort(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.done = true;
            self.cleanup_feed();
            let _ = self.rpc("remote_stream_abort").await;
        })
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.done = true;
            self.cleanup_feed();
            let _ = self.rpc("remote_stream_close").await;
        })
    }
}

fn stripped_remote_lease(job: &JobState) -> Option<fg_protocol::LeaseSpec> {
    job.lease.lock().as_ref().map(|(l, _)| {
        let mut s = (**l).clone();
        s.graph = None;
        s.bundle = None;
        s.entry = None;
        s.secrets.clear();
        s.inputs.clear();
        s.outputs.clear();
        s.files.clear();
        s.caches.clear();
        s.coverage.clear();
        s.positions.clear();
        s.replace_children.clear();
        s.blobs.clear();
        s.orphans.clear();
        s
    })
}

fn set_seq(m: &mut Message, to: u64) {
    if let Message::Batch { seq, .. } | Message::Read { seq, .. } = m {
        *seq = to;
    }
}
const EXIT_REPORT: Duration = Duration::from_secs(10);
async fn died_of_oom(p: &Proc, pid: u32, failed: &Error) -> Option<Error> {
    let closed = matches!(failed, Error::Transient { message, .. } if message == "peer closed");
    if pid == 0 || p.hand_started || (!closed && running(pid)) {
        return None;
    }
    let mut exits = p.exit.subscribe();
    let report = exits.wait_for(|e| e.is_some_and(|(dead, _)| dead == pid));
    let peak = match tokio::time::timeout(EXIT_REPORT, report).await {
        Ok(Ok(e)) => (*e)?.1?,
        _ => return None,
    };
    let memory = p.spec.lock().memory.clone();
    Some(Error::Worker(format!(
        "OutOfMemory: worker {} (memory={memory}) was killed by its memory limit at a peak of {} MiB; \
         raise memory= in p.worker",
        p.worker,
        peak >> 20
    )))
}
fn running(pid: u32) -> bool {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok();
    let state = stat
        .as_deref()
        .and_then(|s| s.rsplit_once(')'))
        .and_then(|(_, r)| r.split_whitespace().next());
    state.is_some_and(|s| s != "Z")
}

fn reply_errors(r: &BatchReply) -> Result<(Vec<RowError>, String)> {
    match &r.result {
        Message::Result { errors, worker, .. } => Ok((
            errors.iter().cloned().map(row_error).collect(),
            worker.clone(),
        )),
        other => Err(other
            .as_error()
            .unwrap_or_else(|| Error::Protocol(format!("expected Result, got {}", other.name())))),
    }
}

fn oom_log(e: &Error) -> Option<LogLine> {
    let line = e.to_string();
    line.contains("OutOfMemory: worker").then(|| LogLine {
        stream: "stderr".into(),
        line,
    })
}
fn failed_rows(idx: &[u32], e: &Error) -> Vec<RowError> {
    let message = e.to_string();
    let oom = message.contains("OutOfMemory");
    let error_type = match e {
        _ if oom => "OutOfMemory",
        Error::Worker(_) => "WorkerError",
        _ => "WorkerDied",
    };
    #[rustfmt::skip]
    let rows = idx.iter().map(|&row| RowError { row, attempt: 1, error_type: error_type.into(), message: message.clone(),
        traceback: String::new(), out_of_memory: oom }).collect();
    rows
}
fn merge_rows(n: usize, parts: Vec<Part>) -> Result<RowsResponse> {
    let (mut field, mut pieces, mut errors, mut logs) =
        (None::<Field>, Vec::new(), Vec::new(), Vec::new());
    let (mut worker, mut compute, mut in_worker, mut gpu_seconds) =
        (String::new(), Duration::ZERO, Some(Duration::ZERO), 0.0);
    for (idx, r) in &parts {
        let (reply, l, _, took) = match r {
            Ok(x) => x,
            Err(e) => {
                logs.extend(oom_log(e));
                errors.extend(failed_rows(idx, e));
                continue;
            }
        };
        compute = compute.max(*took);
        if let Message::Result {
            seconds,
            gpu_seconds: g,
            ..
        } = &reply.result
        {
            in_worker = in_worker
                .zip(*seconds)
                .map(|(w, s)| w.max(Duration::from_secs_f64(s.max(0.0))));
            gpu_seconds += g.unwrap_or(0.0);
        }
        let (errs, w) = reply_errors(reply)?;
        let body = reply
            .body
            .as_ref()
            .ok_or_else(|| Error::Protocol("Result without values".into()))?;
        field.get_or_insert_with(|| body.schema().field(0).clone());
        errors.extend(errs.into_iter().map(|e| RowError {
            row: idx[e.row as usize],
            ..e
        }));
        logs.extend(l.iter().cloned());
        if worker.is_empty() {
            worker = w;
        }
        pieces.push((idx.clone(), body.column(0).clone()));
    }
    let field = field.unwrap_or_else(|| Field::new("value", DataType::Null, true));
    let (mut fields, mut columns) = (vec![], vec![]);
    if let [(_, Ok((reply, _, process, _)))] = parts.as_slice()
        && let Some(body) = reply.body.as_ref().filter(|b| b.num_rows() == n)
    {
        fields.push(field);
        columns.push(body.column(0).clone());
        for (h, _) in fg_protocol::split_handles(body).1 {
            let meta = [(fg_protocol::PRODUCER.to_string(), process.clone())].into();
            fields.push(
                Field::new(
                    format!("{}value", fg_protocol::HANDLES),
                    DataType::Binary,
                    true,
                )
                .with_metadata(meta),
            );
            columns.push(h);
        }
    } else {
        let values = match pieces.is_empty() {
            true => new_null_array(field.data_type(), n),
            false => crate::execution::util::scatter(n, pieces)?,
        };
        fields.push(
            Field::new(field.name(), values.data_type().clone(), true)
                .with_metadata(field.metadata().clone()),
        );
        columns.push(values);
    }
    let values = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|e| Error::Protocol(e.to_string()))?;
    Ok(RowsResponse {
        values,
        errors,
        logs,
        worker,
        compute,
        in_worker,
        gpu_seconds,
    })
}
fn merge_yields(parts: Vec<Part>) -> Result<YieldChunk> {
    let (mut batches, mut errors, mut logs, mut worker, mut gpu_seconds) =
        (vec![], vec![], vec![], String::new(), 0.0);
    for (idx, r) in parts {
        let (reply, l, _, _) = match r {
            Ok(x) => x,
            Err(e) => {
                logs.extend(oom_log(&e));
                errors.extend(failed_rows(&idx, &e));
                continue;
            }
        };
        let (errs, w) = reply_errors(&reply)?;
        if let Message::Result {
            gpu_seconds: Some(g),
            ..
        } = &reply.result
        {
            gpu_seconds += g;
        }
        if worker.is_empty() {
            worker = w;
        }
        errors.extend(errs.into_iter().map(|e| RowError {
            row: idx[e.row as usize],
            ..e
        }));
        logs.extend(l);
        let rows = reply
            .body
            .ok_or_else(|| Error::Protocol("Result without yields".into()))?;
        batches.push(remap_rows(rows, &idx)?);
    }
    let rows = match batches.len() {
        0 => empty_yields(),
        1 => batches.pop().expect("one batch"),
        _ => concat_unified(&batches)?,
    };
    Ok(YieldChunk {
        rows,
        errors,
        logs,
        worker,
        gpu_seconds,
    })
}
fn remap_rows(rows: RecordBatch, idx: &[u32]) -> Result<RecordBatch> {
    let Ok(pos) = rows.schema().index_of(ROW) else {
        return Ok(rows);
    };
    let local = rows.column(pos).as_any().downcast_ref::<UInt32Array>();
    let local = local.ok_or_else(|| Error::Protocol("__fg_row is not UInt32".into()))?;
    let mapped: UInt32Array = local.iter().map(|r| r.map(|r| idx[r as usize])).collect();
    let mut cols = rows.columns().to_vec();
    cols[pos] = Arc::new(mapped);
    RecordBatch::try_new(rows.schema(), cols).map_err(|e| Error::Protocol(e.to_string()))
}
fn concat_unified(batches: &[RecordBatch]) -> Result<RecordBatch> {
    let mut fields: Vec<Field> = Vec::new();
    for f in batches
        .iter()
        .flat_map(|b| b.schema().fields().iter().cloned().collect::<Vec<_>>())
    {
        match fields.iter().find(|x| x.name() == f.name()) {
            Some(x) if x.data_type() != f.data_type() => {
                let (a, b) = (x.data_type(), f.data_type());
                return Err(Error::Protocol(format!(
                    "yields of column {} have types {a} and {b}",
                    f.name()
                )));
            }
            Some(_) => {}
            None => fields.push(f.as_ref().clone().with_nullable(true)),
        }
    }
    let schema = Arc::new(Schema::new(fields));
    let aligned = batches.iter().map(|b| {
        let col = |f: &Arc<Field>| {
            b.column_by_name(f.name())
                .cloned()
                .unwrap_or_else(|| new_null_array(f.data_type(), b.num_rows()))
        };
        RecordBatch::try_new(schema.clone(), schema.fields().iter().map(col).collect())
            .map_err(|e| Error::Protocol(e.to_string()))
    });
    let aligned = aligned.collect::<Result<Vec<_>>>()?;
    arrow::compute::concat_batches(&schema, &aligned).map_err(|e| Error::Protocol(e.to_string()))
}

fn empty_yields() -> RecordBatch {
    let schema = Schema::new(vec![
        Field::new(ROW, DataType::UInt32, false),
        Field::new(INDEX, DataType::UInt32, false),
        Field::new(IDVAL, DataType::Utf8, true),
        Field::new("type", DataType::Utf8, true),
    ]);
    RecordBatch::new_empty(Arc::new(schema))
}
fn stream_body(req: &StreamRequest) -> Result<RecordBatch> {
    let (mut fields, mut cols) = (Vec::new(), Vec::<ArrayRef>::new());
    for (name, b) in [
        ("row", &req.row),
        ("values", &req.values),
        ("resume", &req.resume),
    ] {
        if let Some(b) = b {
            let st = StructArray::from(b.slice(0, 1.min(b.num_rows())));
            fields.push(Field::new(name, st.data_type().clone(), true));
            cols.push(Arc::new(st));
        }
    }
    let one = RecordBatchOptions::new().with_row_count(Some(1));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), cols, &one)
        .map_err(|e| Error::Protocol(e.to_string()))
}

struct GenCall {
    pool: Arc<JobPool>,
    taken: Option<Taken>,
    link: Option<Arc<Peer>>,
    of: JobOp,
    pid: u32,
    worker: String,
    call: u64,
    source: bool,
    result: Option<RecordBatch>,
}

impl GenCall {
    fn end(&mut self) {
        if let Some(t) = self.taken.take() {
            t.proc.feeds.lock().remove(&self.call);
        }
    }

    fn read(&self, max_rows: u32) -> Message {
        Message::Read {
            seq: 0,
            call: self.call,
            param: String::new(),
            pass: 0,
            from: 0,
            max_rows,
        }
    }

    fn chunk(
        &self,
        rows: Option<RecordBatch>,
        errors: Vec<WireError>,
        logs: Vec<LogLine>,
        gpu: f64,
    ) -> YieldChunk {
        let (rows, errors) = (
            rows.unwrap_or_else(empty_yields),
            errors.into_iter().map(row_error).collect(),
        );
        YieldChunk {
            rows,
            errors,
            logs,
            worker: self.worker.clone(),
            gpu_seconds: gpu,
        }
    }
}

impl Drop for GenCall {
    fn drop(&mut self) {
        if let Some(taken) = self.taken.take() {
            taken.proc.feeds.lock().remove(&self.call);
            if let Some(link) = self.link.clone() {
                let (pool, msg, of) = (self.pool.clone(), self.read(0), self.of.clone());
                tokio::spawn(async move {
                    let _ = pool.pull(&taken.proc, &Some(link), msg, &of).await;
                });
            }
        }
    }
}

impl StreamCall for GenCall {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<StreamChunk>>> {
        Box::pin(async move {
            let Some(proc) = self.taken.as_ref().map(|t| t.proc.clone()) else {
                return Ok(None);
            };
            let (reply, logs) = match self
                .pool
                .pull(&proc, &self.link, self.read(256), &self.of)
                .await
            {
                Ok(x) => x,
                Err(e) => {
                    let oom = died_of_oom(&proc, self.pid, &e).await;
                    self.end();
                    return Err(oom.unwrap_or(e));
                }
            };
            match reply.result {
                Message::Yield {
                    errors,
                    positions,
                    gpu_seconds,
                    ..
                } => {
                    let chunk = self.chunk(reply.body, errors, logs, gpu_seconds.unwrap_or(0.0));
                    Ok(Some(StreamChunk {
                        chunk,
                        positions: positions.filter(|_| !self.source),
                    }))
                }
                Message::Return { errors, .. } => {
                    self.result = reply.body;
                    self.end();
                    let chunk = (!errors.is_empty()).then(|| self.chunk(None, errors, logs, 0.0));
                    Ok(chunk.map(|chunk| StreamChunk {
                        chunk,
                        positions: None,
                    }))
                }
                other => {
                    self.end();
                    Err(other.as_error().unwrap_or_else(|| {
                        Error::Protocol(format!("expected Yield, got {}", other.name()))
                    }))
                }
            }
        })
    }

    fn result(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        Box::pin(async move { Ok(self.result.clone()) })
    }
    fn abort(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Some(t) = &self.taken {
                let solo = !t.proc.hand_started && t.proc.running.lock().len() <= 1;
                if solo {
                    t.proc.kill_fast();
                    self.end();
                } else {
                    if let Some(peer) = t.proc.connected() {
                        let _ = peer
                            .send(
                                Frame::new(Message::Cancel {
                                    env: None,
                                    job: t.job.clone(),
                                    calls: t.call.clone().map(|c| vec![c]),
                                    lease: None,
                                }),
                                Lane::Path,
                                None,
                            )
                            .await;
                    }
                    let Some(taken) = self.taken.take() else {
                        return;
                    };
                    let (pool, link, msg, of, call) = (
                        self.pool.clone(),
                        self.link.clone(),
                        self.read(0),
                        self.of.clone(),
                        self.call,
                    );
                    tokio::spawn(async move {
                        let exited = tokio::time::timeout(
                            Duration::from_secs(2),
                            pool.pull(&taken.proc, &link, msg, &of),
                        )
                        .await
                        .is_ok();
                        taken.proc.feeds.lock().remove(&call);
                        if !exited {
                            pool.mark_orphaned(&taken.proc, &taken.job);
                        }
                    });
                }
            }
        })
    }
    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let Some(taken) = self.taken.take() else {
                return;
            };
            let (pool, link, msg, of, call) = (
                self.pool.clone(),
                self.link.clone(),
                self.read(0),
                self.of.clone(),
                self.call,
            );
            tokio::spawn(async move {
                let _ = pool.pull(&taken.proc, &link, msg, &of).await;
                taken.proc.feeds.lock().remove(&call);
            });
        })
    }
}

impl WorkerPool for JobPool {
    fn input_ended(&self, job: &str, op: &str) {
        if let PoolHost::Node(h) = &self.host {
            h.input_ended(job, op)
        }
    }
    fn lease(&self, ctx: &Arc<Ctx>) {
        let PoolHost::InProcess(i) = &self.host else {
            return;
        };
        if let Some(bh) = ctx.lease.caches.get("blobs.lance") {
            let _ = ctx.blobs().set_head(bh, &ctx.body);
        }
        let secrets = unseal_secrets(&ctx.lease, &ctx.body, &i.seal_key).unwrap_or_else(|e| {
            tracing::warn!(job = %ctx.job, "the lease's secrets do not unseal: {e}");
            Default::default()
        });
        {
            // Jobs whose lease ended are dropped here, when the next one comes.
            let mut ctxs = i.ctxs.lock();
            ctxs.retain(|_, c| c.strong_count() > 0);
            i.jobs.lock().retain(|j, _| ctxs.contains_key(j));
            ctxs.insert(ctx.job.clone(), Arc::downgrade(ctx));
        }
        let (cancelled, _) = tokio::sync::watch::channel(*ctx.cancelled.borrow());
        let mut ctx_cancel = ctx.cancelled.clone();
        let (cancel_fwd, me, job_id) = (cancelled.clone(), self.me.clone(), ctx.job.clone());
        tokio::spawn(async move {
            if ctx_cancel.wait_for(|c| *c).await.is_ok() {
                cancel_fwd.send_replace(true);
                if let Some(pool) = me.upgrade() {
                    for p in pool.procs() {
                        if p.runs(&job_id, None)
                            && let Some(peer) = p.connected()
                        {
                            let m = Message::Cancel {
                                env: None,
                                job: job_id.clone(),
                                calls: None,
                                lease: None,
                            };
                            let _ = peer.send(Frame::new(m), Lane::Path, None).await;
                        }
                    }
                    pool.notify().notify_waiters();
                }
            }
        });
        self.hold(Arc::new(JobState {
            project: self.project.clone(),
            job: ctx.job.clone(),
            plan: ctx.plan.clone(),
            graph: ctx.graph.clone(),
            lease: Mutex::new(Some((ctx.lease.clone(), ctx.body.clone()))),
            lease_active: std::sync::atomic::AtomicBool::new(true),
            cancelled,
            specs: fg_protocol::worker_specs(&ctx.graph),
            secrets: Mutex::new(secrets),
            resolved_values: Mutex::new(std::collections::BTreeMap::new()),
            remote: false,
        }));
    }
    fn call_rows(&self, req: RowsRequest) -> BoxFuture<'_, Result<RowsResponse>> {
        Box::pin(async move {
            let job = self.job(&req.job_id)?;
            let n = req.input.num_rows();
            let parts = self.dispatch(&job, req, BatchMode::Rows).await?;
            for (_, r) in parts.iter().filter(|_| parts.len() > 1) {
                if let Ok((
                    BatchReply {
                        body: Some(body), ..
                    },
                    _,
                    process,
                    _,
                )) = r
                {
                    for (h, _) in fg_protocol::split_handles(body).1 {
                        self.discard_to(process, h).await;
                    }
                }
            }
            merge_rows(n, parts)
        })
    }

    fn call_expand(&self, req: RowsRequest) -> BoxFuture<'_, Result<YieldChunk>> {
        Box::pin(async move {
            let job = self.job(&req.job_id)?;
            merge_yields(self.dispatch(&job, req, BatchMode::Expand).await?)
        })
    }

    fn call_costs(&self, req: RowsRequest) -> BoxFuture<'_, Result<Vec<f64>>> {
        Box::pin(async move {
            let job = self.job(&req.job_id)?;
            let mut costs = vec![0.0; req.input.num_rows()];
            for (idx, r) in self.dispatch(&job, req, BatchMode::Costs).await? {
                let (reply, _, _, _) = r?;
                reply_errors(&reply)?;
                let col = reply.body.as_ref().and_then(|b| b.column_by_name("cost"));
                let col = col.and_then(|c| c.as_any().downcast_ref::<Float64Array>().cloned());
                let col =
                    col.ok_or_else(|| Error::Protocol("costs reply without a cost column".into()))?;
                for (k, i) in idx.iter().enumerate() {
                    costs[*i as usize] = col.value(k);
                }
            }
            Ok(costs)
        })
    }

    fn start_source(
        &self,
        job: &str,
        node: &str,
        op: &str,
        call_id: &str,
        seed: u64,
    ) -> BoxFuture<'_, Result<Box<dyn StreamCall>>> {
        let (job, node, op, call_id) = (
            job.to_string(),
            node.to_string(),
            op.to_string(),
            call_id.to_string(),
        );
        Box::pin(async move {
            let state = self.job(&job)?;
            let start = StreamStart {
                call_id: call_id.clone(),
                seed,
                starts: vec![],
                rank: 0,
                ranks: 1,
                group: None,
            };
            #[rustfmt::skip]
            let msg = Message::Batch { seq: 0, job, op: op.clone(), node, mode: BatchMode::Source, process: None,
                stream: Some(start), feed: false };
            let call = self
                .start_call(&state, &op, &call_id, &Target::Any, msg, None, None)
                .await?;
            Ok(Box::new(call) as Box<dyn StreamCall>)
        })
    }

    fn start_stream(&self, req: StreamRequest) -> BoxFuture<'_, Result<Box<dyn StreamCall>>> {
        Box::pin(async move {
            let job = self.job(&req.job_id)?;
            let target = self.stream_target(&job, &req)?;
            if let Target::Slot { worker, slot } = &target
                && let PoolHost::Node(host) = &self.host
                && let Some((_, p, _)) = self.slot_of(&job, worker, *slot)
                && !self.here(&p)
            {
                let addr = p.addr.as_deref().ok_or_else(|| {
                    Error::Planning(format!(
                        "process {slot} of worker {worker} is on node {} with no address",
                        p.node
                    ))
                })?;
                let remote = self
                    .start_remote_stream(host, &job, &p.node, addr, req)
                    .await?;
                return Ok(Box::new(remote) as Box<dyn StreamCall>);
            }
            let starts = req
                .starts
                .iter()
                .map(|s| (s.param.clone(), s.pass, s.offset))
                .collect();
            #[rustfmt::skip]
            let start = StreamStart { call_id: req.call_id.clone(), seed: req.seed, starts, rank: req.rank, ranks: req.ranks,
                group: self.rank_place(&job, &req, &target) };
            #[rustfmt::skip]
            let msg = Message::Batch { seq: 0, job: req.job_id.clone(), op: req.op.clone(), node: req.node.clone(),
                mode: BatchMode::Stream, process: None, stream: Some(start), feed: true };
            let body = Some(stream_body(&req)?);
            let call = self
                .start_call(
                    &job,
                    &req.op,
                    &req.call_id,
                    &target,
                    msg,
                    body,
                    Some(&req.feed),
                )
                .await?;
            Ok(Box::new(call) as Box<dyn StreamCall>)
        })
    }

    // plan gap: `&Blobs` cannot `fetch` (needs `&Arc`): the project's `Arc<Blobs>`; none in test mode.
    // plan gap: the trait names no job: peers of every held job with a worker of `op` here.
    fn fetch_blobs<'a>(
        &'a self,
        op: &'a str,
        _blobs: &'a Blobs,
        hashes: &'a [Key],
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if hashes.is_empty() {
                return Ok(());
            }
            match &self.host {
                PoolHost::InProcess(_) => {
                    let Ok(ctx) = self.any_ctx() else {
                        return Ok(());
                    };
                    let blobs = ctx.blobs();
                    let uncached = uncached_hashes(&blobs, hashes).await;
                    if uncached.is_empty() {
                        return Ok(());
                    }
                    if blobs.locate(&uncached).await?.iter().any(Option::is_none) {
                        ensure_ctx_blobs_head(&ctx).await;
                        let _ = blobs.locate(&uncached).await?;
                    }
                    self.fetch_into_cache(blobs, ctx.tables.store().clone(), Vec::new(), &uncached)
                        .await
                }
                PoolHost::Node(host) => {
                    let jobs = host.jobs.all().into_iter();
                    let here = |j: &Arc<JobState>| {
                        let names = workers_of(j, op);
                        j.project == self.project
                            && placement(j)
                                .iter()
                                .any(|p| p.node == host.id && names.contains(&p.worker))
                    };
                    let mut peers: Vec<String> = jobs
                        .filter(here)
                        .flat_map(|j| job_peers(&j, &host.id))
                        .collect();
                    let Some(pn) = host.projects.lock().await.get(&self.project).cloned() else {
                        return Ok(());
                    };
                    let uncached = uncached_hashes(&pn.blobs, hashes).await;
                    if uncached.is_empty() {
                        return Ok(());
                    }
                    if pn.blobs.locate(&uncached).await?.iter().any(Option::is_none) {
                        crate::peers::ensure_blobs_head(&pn).await;
                        let _ = pn.blobs.locate(&uncached).await?;
                    }
                    peers.sort();
                    peers.dedup();
                    self.fetch_into_cache(pn.blobs.clone(), pn.store.clone(), peers, &uncached)
                        .await
                }
            }
        })
    }

    fn discard(&self, producer: &str, handles: ArrayRef) -> BoxFuture<'_, ()> {
        let producer = producer.to_string();
        Box::pin(async move { self.discard_to(&producer, handles).await })
    }
}

async fn uncached_hashes(blobs: &Blobs, hashes: &[Key]) -> Vec<Key> {
    let mut unique: Vec<Key> = hashes.to_vec();
    unique.sort_unstable();
    unique.dedup();
    let mut missing = Vec::with_capacity(unique.len());
    for h in unique {
        if blobs.path(&h).await.is_err() {
            missing.push(h);
        }
    }
    missing
}

async fn ensure_ctx_blobs_head(ctx: &Ctx) {
    let blobs = ctx.blobs();
    let Ok(bh) = ctx.tables.head("blobs.lance").await else {
        return;
    };
    use lance::index::DatasetIndexExt;
    let indexed: HashSet<u64> = bh
        .dataset
        .load_indices()
        .await
        .unwrap_or_default()
        .iter()
        .filter(|m| m.name == "hash_idx")
        .flat_map(|m| m.fragment_bitmap.iter().flat_map(|b| b.iter().map(u64::from)))
        .collect();
    let unindexed: Vec<u64> = bh
        .dataset
        .manifest()
        .fragments
        .iter()
        .map(|f| f.id)
        .filter(|id| !indexed.contains(id))
        .collect();
    let ch = fg_protocol::CacheHead {
        version: bh.version,
        manifest_size: bh.manifest.len() as u64,
        unindexed,
        tail: Vec::new(),
        manifest: None,
    };
    let _ = blobs.set_head(&ch, &fg_protocol::Body::empty());
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result(worker: &str, gpu: Option<f64>, body: RecordBatch) -> BatchReply {
        #[rustfmt::skip]
        let result = Message::Result { seq: 1, errors: vec![], worker: worker.into(), seconds: Some(0.5), gpu_seconds: gpu };
        BatchReply {
            result,
            body: Some(body),
        }
    }

    fn values(v: &[i64]) -> RecordBatch {
        RecordBatch::try_from_iter([(
            "value",
            Arc::new(arrow::array::Int64Array::from(v.to_vec())) as ArrayRef,
        )])
        .unwrap()
    }

    fn yields(rows: &[u32]) -> RecordBatch {
        RecordBatch::try_from_iter([
            (ROW, Arc::new(UInt32Array::from(rows.to_vec())) as ArrayRef),
            (
                INDEX,
                Arc::new(UInt32Array::from(vec![0; rows.len()])) as ArrayRef,
            ),
        ])
        .unwrap()
    }

    fn part(idx: Vec<u32>, reply: BatchReply) -> Part {
        (
            idx,
            Ok((reply, vec![], "p/w/0".into(), Duration::from_millis(5))),
        )
    }

    #[test]
    fn split_values_go_back_in_row_order_and_a_failed_part_fails_its_rows() {
        let parts = vec![
            part(vec![0, 2], result("a@h:1", Some(1.0), values(&[10, 30]))),
            (vec![1, 3], Err(Error::Worker("worker died".into()))),
        ];
        let r = merge_rows(4, parts).unwrap();
        let v = r
            .values
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap();
        assert_eq!(
            (v.value(0), v.is_null(1), v.value(2), v.is_null(3)),
            (10, true, 30, true)
        );
        assert_eq!(
            r.errors.iter().map(|e| e.row).collect::<Vec<_>>(),
            vec![1, 3]
        );
        assert!(
            r.errors
                .iter()
                .all(|e| e.attempt == 1 && e.error_type == "WorkerError")
        );
        assert_eq!((r.worker.as_str(), r.gpu_seconds), ("a@h:1", 1.0));
    }

    #[test]
    fn merged_yields_name_the_first_worker_and_sum_gpu_seconds() {
        let parts = vec![
            part(vec![1], result("a@h:1", Some(0.25), yields(&[0]))),
            part(vec![0, 2], result("b@h:2", Some(0.5), yields(&[0, 1]))),
        ];
        let y = merge_yields(parts).unwrap();
        assert_eq!((y.worker.as_str(), y.gpu_seconds), ("a@h:1", 0.75));
        let rows = y
            .rows
            .column_by_name(ROW)
            .unwrap()
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        assert_eq!(rows.values().to_vec(), vec![1, 0, 2]);
    }

    #[test]
    fn an_out_of_memory_part_marks_its_rows_for_a_split() {
        let e = Error::Worker("OutOfMemory: worker w (memory=1GB) was killed".into());
        assert!(
            failed_rows(&[4, 5], &e)
                .iter()
                .all(|r| r.out_of_memory && r.error_type == "OutOfMemory")
        );
        assert!(oom_log(&e).is_some());
    }

    #[test]
    fn a_batch_slot_is_taken_only_while_the_process_holds_fewer_than_max() {
        #[rustfmt::skip]
        let spec = fg_protocol::WorkerSpec { name: "w".into(), ops: vec![], env: None, cpu: 1.0, gpu: 0.0,
            memory: "1GB".into(), count: 1, hosts: vec![], fused: false };
        let p = Proc::new("p/w/0".into(), "p", spec, String::new(), false);
        assert!(try_claim(&p, "j", 2));
        p.begin("j", Some("gen"));
        assert!(try_claim(&p, "j", 2));
        assert!(!try_claim(&p, "j", 2));
        p.end("j", None);
        assert!(try_claim(&p, "j", 2));
    }

    #[test]
    fn set_seq_numbers_batches_and_reads_only() {
        let mut m = Message::Read {
            seq: 0,
            call: 3,
            param: String::new(),
            pass: 0,
            from: 0,
            max_rows: 1,
        };
        set_seq(&mut m, 9);
        assert!(matches!(m, Message::Read { seq: 9, .. }));
    }
}
