//! `fg node`: join, the coordinator link, node control, progress, store watching, update, disk.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use fg_core::{Error, Key, Result};
use fg_protocol::transport::tls::{ClientAuth, Identity, client_config, hostname, server_config};
use fg_protocol::transport::{Lane, Listener, Peer, Sessions, dial, identity_from};
use fg_protocol::{
    AckCredit, Body, CONTROL_FLOOR, Committed, ControlPlane, Env, Frame, GraphSpec, IndexPages,
    InputHead, JobPlan, LeaseReport, LeaseSpec, Message, Notice, PROTOCOL, Pipe, PipeBudget,
    PipeOpts, PipeRecv, PipeSend, Progress, Publish, PublishAck, Retry, VersionRef, Window,
    WireError, parse_args, to_raw, worker_specs,
};
use fg_store::auth::policy::Policy;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::sync::{Notify, broadcast, mpsc, oneshot, watch};

use crate::execution::{
    Dial, LeaseEnd, NodeRuntime, PublishLink, PublishReq, PublishTo, WorkerPool,
};
use crate::launch::Mode;

const UPDATE_POLL: Duration = Duration::from_secs(5);
const UPDATE_RETRY: Duration = Duration::from_secs(600);
const STORE_PROBE_MS: u64 = 2000;
const SWEEP_EVERY: Duration = Duration::from_secs(60);
const DISK_CACHE: u64 = 64 << 30;
const PROGRESS_EVERY: Duration = Duration::from_secs(1);
/// Lance `ObjectWriter` part size and write tasks per process (spec 3.16).
const LANCE_PART: usize = 8 << 20;
const LANCE_WRITERS: usize = 2;

pub struct NodeOptions {
    pub coordinator: fg_protocol::transport::Address,
    pub mode: Mode,
    pub host: String,
    pub labels: Vec<String>,
    pub listen: String,
    pub run_dir: PathBuf,
    pub cache_root: PathBuf,
    pub python: PathBuf,
    pub ca_pem: String,
    pub token: Option<String>,
    pub policy: Option<Policy>,
    pub resources: fg_protocol::Resources,
    pub config: fg_core::Config,
    pub worker_idle: Duration,
}

/// Bounded queue capacity between the coordinator `incoming` loop and sequential control execution.
/// Matches the coordinator's `push_tx` bound so slow WAN I/O in `on_lease` / `on_committed`
/// never stalls `Message::Ack` or `Message::Published` delivery while bounding queued frames.
const CONTROL_QUEUE_CAP: usize = 256;

enum ControlWork {
    Control {
        epoch: u64,
        frame: Box<Frame>,
    },
    IndexPages {
        project: String,
        table: String,
        pages: IndexPages,
        body: Body,
    },
}

pub struct NodeHost {
    pub(crate) opts: NodeOptions,
    pub(crate) id: String,
    /// None: an operator node, which serves every organization.
    pub(crate) org: Option<String>,
    pub(crate) identity: Identity,
    pub(crate) seal_key: Mutex<[u8; 32]>,
    pub(crate) link: Arc<NodeLink>,
    control_tx: mpsc::Sender<ControlWork>,
    control_epoch: AtomicU64,
    pub(crate) projects: tokio::sync::Mutex<HashMap<String, Arc<ProjectNode>>>,
    pub(crate) jobs: Arc<Jobs>,
    pub(crate) graphs: Mutex<HashMap<Key, Arc<GraphSpec>>>,
    pub(crate) stores: tokio::sync::Mutex<BTreeMap<String, Value>>,
    pub(crate) store_creds: Arc<Mutex<BTreeMap<String, BTreeMap<String, String>>>>,
    pub(crate) cache: Arc<fg_store::BlockCache>,
    pub(crate) memory: fg_core::Budget,
    pub(crate) lance: Arc<LanceWriters>,
    pub(crate) pushes: crate::peers::PushStreams,
    pub(crate) peers: tokio::sync::Mutex<HashMap<String, Arc<Peer>>>,
    pub(crate) procs: Mutex<BTreeMap<String, Arc<crate::processes::Proc>>>,
    pub(crate) notify: Notify,
    pub(crate) slice: Option<String>,
    pub(crate) socket: PathBuf,
    pub(crate) overlay: Vec<PathBuf>,
    pub(crate) python: String,
    pub(crate) worker_rows: mpsc::UnboundedSender<Value>,
    pub(crate) listen: std::sync::OnceLock<String>,
    // plan gap: the data port's `Sessions` (spec 3.9) has no field in the signature.
    pub(crate) sessions: Sessions,
    pub(crate) remote_feeds:
        Arc<Mutex<HashMap<u64, Arc<dyn crate::execution::StreamFeed>>>>,
    pub(crate) remote_calls: Mutex<
        HashMap<u64, (String, Arc<tokio::sync::Mutex<Box<dyn crate::execution::StreamCall>>>)>,
    >,
}

/// One project this node serves; no `Catalog` (spec 7.2).
pub(crate) struct ProjectNode {
    pub name: String,
    pub store: Arc<fg_store::Store>,
    pub tables: Arc<fg_store::Tables>,
    pub blobs: Arc<fg_store::Blobs>,
    pub blobs_version: AtomicU64,
    pub blobs_refreshing: std::sync::atomic::AtomicBool,
    pub blobs_refresh_dirty: std::sync::atomic::AtomicBool,
    pub sql: Arc<fg_store::SqlEngine>,
    pub link: Arc<CoordLink>,
    pub runtime: Arc<NodeRuntime>,
    pub pool: Arc<crate::pool::JobPool>,
    pub actors: Arc<crate::execution::Actors>,
    pub refs: Arc<crate::peers::JobRefs>,
    pub disk_cached: Arc<Mutex<HashSet<String>>>,
    /// Per-table coalesced background `sync_disk_cache`: key present means a sync task is
    /// running for that table, value is the newest queued version to re-sync after it finishes.
    pub disk_sync: Arc<Mutex<HashMap<String, Option<u64>>>>,
}

pub(crate) struct JobState {
    pub project: String,
    pub job: String,
    pub plan: Arc<JobPlan>,
    pub graph: Arc<GraphSpec>,
    pub lease: Mutex<Option<(Arc<LeaseSpec>, Arc<Body>)>>,
    /// True while this node's own lease is running; false after `LeaseEnd::Done` while
    /// `lease` stays readable for peer `remote_batch` / `remote_stream` calls until `JobDone`.
    pub lease_active: std::sync::atomic::AtomicBool,
    pub cancelled: watch::Sender<bool>,
    pub specs: Vec<fg_protocol::WorkerSpec>,
    /// Unsealed at `Lease`; None = revoked (spec 7.7).
    pub secrets: Mutex<BTreeMap<String, Option<String>>>,
    /// Dynamically resolved `Value` blobs produced during this job (local or remote).
    pub resolved_values: Mutex<BTreeMap<String, Key>>,
    /// True when registered on demand for a remote stream call (no coordinator lease here).
    pub remote: bool,
}

#[derive(Default)]
pub(crate) struct Jobs {
    map: Mutex<HashMap<String, Arc<JobState>>>,
    last_gen: Mutex<HashMap<String, u64>>,
    added: Notify,
}

impl Jobs {
    pub fn get(&self, job: &str) -> Option<Arc<JobState>> {
        self.map.lock().get(job).cloned()
    }

    /// The job, waiting up to 30 s for its `Lease` (an edge push or actor call may come first).
    pub async fn wait(&self, job: &str) -> Result<Arc<JobState>> {
        let j = wait_until(&self.added, Duration::from_secs(30), || self.get(job)).await;
        j.ok_or_else(|| Error::NotFound(format!("job {job} has no lease on this node")))
    }

    // plan gap: `graph` is an added parameter: `JobState.graph`, `worker_specs` and the policy
    // check need it, and JobPlan holds no graph.
    #[allow(clippy::too_many_arguments)]
    pub fn register(
        &self,
        project: &str,
        plan: Arc<JobPlan>,
        spec: Arc<LeaseSpec>,
        body: Arc<Body>,
        graph: Arc<GraphSpec>,
        seal_key: &[u8; 32],
        policy: Option<&Policy>,
        node: &str,
    ) -> Result<Arc<JobState>> {
        let secrets = unseal_secrets(&spec, &body, seal_key)?;
        let specs = worker_specs(&graph);
        if let Some(policy) = policy {
            let mine = spec
                .placement
                .iter()
                .filter(|p| p.node == node && p.count > 0);
            for w in mine.filter_map(|p| specs.iter().find(|s| s.name == p.worker)) {
                let key = |op: &str| graph.op(op).map(|o| o.op_key.to_hex()).unwrap_or_default();
                let why = policy
                    .rejects_env(w.env.as_deref())
                    .or_else(|| w.ops.iter().find_map(|op| policy.rejects_op(op, &key(op))));
                if let Some(why) = why {
                    return Err(Error::PermissionDenied(format!(
                        "host policy rejects worker {:?} of {}: {why}",
                        w.name, spec.job
                    )));
                }
            }
        }
        let mut map = self.map.lock();
        if let Some(j) = map.get(&spec.job).filter(|j| !j.remote).cloned() {
            let mut slot = j.lease.lock();
            if slot
                .as_ref()
                .is_some_and(|(held, _)| held.generation > spec.generation)
            {
                return Err(Error::Fenced);
            }
            let gen_num = spec.generation;
            let job_id = spec.job.clone();
            *slot = Some((spec, body));
            j.lease_active.store(true, Ordering::SeqCst);
            // A prior generation may have received `Cancel { lease: Some(old) }` on reconnect
            // before this newer generation arrived; clear the shared flag so the new lease runs.
            j.cancelled.send_replace(false);
            drop(slot);
            drop(map);
            self.record_generation(&job_id, gen_num);
            j.secrets.lock().extend(secrets);
            return Ok(j);
        }
        let gen_num = spec.generation;
        let job_id = spec.job.clone();
        let job = Arc::new(JobState {
            project: project.to_string(),
            job: spec.job.clone(),
            plan,
            graph,
            lease: Mutex::new(Some((spec.clone(), body))),
            lease_active: std::sync::atomic::AtomicBool::new(true),
            cancelled: watch::channel(false).0,
            specs,
            secrets: Mutex::new(secrets),
            resolved_values: Mutex::new(BTreeMap::new()),
            remote: false,
        });
        map.insert(spec.job.clone(), job.clone());
        drop(map);
        self.record_generation(&job_id, gen_num);
        self.added.notify_waiters();
        Ok(job)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn register_remote(
        &self,
        project: &str,
        plan: Arc<JobPlan>,
        spec: Arc<LeaseSpec>,
        graph: Arc<GraphSpec>,
        secrets: BTreeMap<String, Option<String>>,
        policy: Option<&Policy>,
        node: &str,
    ) -> Result<(Arc<JobState>, bool)> {
        let specs = worker_specs(&graph);
        if let Some(policy) = policy {
            let mine = spec
                .placement
                .iter()
                .filter(|p| p.node == node && p.count > 0);
            for w in mine.filter_map(|p| specs.iter().find(|s| s.name == p.worker)) {
                let key = |op: &str| graph.op(op).map(|o| o.op_key.to_hex()).unwrap_or_default();
                let why = policy
                    .rejects_env(w.env.as_deref())
                    .or_else(|| w.ops.iter().find_map(|op| policy.rejects_op(op, &key(op))));
                if let Some(why) = why {
                    return Err(Error::PermissionDenied(format!(
                        "host policy rejects worker {:?} of {}: {why}",
                        w.name, spec.job
                    )));
                }
            }
        }
        let mut map = self.map.lock();
        if let Some(j) = map.get(&spec.job).cloned() {
            return Ok((j, false));
        }
        let gen_num = spec.generation;
        let job_id = spec.job.clone();
        let job = Arc::new(JobState {
            project: project.to_string(),
            job: spec.job.clone(),
            plan,
            graph,
            lease: Mutex::new(Some((spec.clone(), Arc::new(Body::empty())))),
            lease_active: std::sync::atomic::AtomicBool::new(true),
            cancelled: watch::channel(false).0,
            specs,
            secrets: Mutex::new(secrets),
            resolved_values: Mutex::new(BTreeMap::new()),
            remote: true,
        });
        map.insert(spec.job.clone(), job.clone());
        drop(map);
        self.record_generation(&job_id, gen_num);
        self.added.notify_waiters();
        Ok((job, true))
    }

    fn record_generation(&self, job: &str, generation: u64) {
        self.last_gen
            .lock()
            .entry(job.to_string())
            .and_modify(|g| *g = (*g).max(generation))
            .or_insert(generation);
    }

    pub(crate) fn expects_generation(&self, job: &str, generation: u64) -> bool {
        let Some(j) = self.get(job) else {
            return false;
        };
        let slot = j.lease.lock();
        if j.lease_active.load(Ordering::SeqCst)
            && let Some((s, _)) = slot.as_ref()
        {
            return s.generation == generation
                || s.routes.iter().any(|r| r.generation == generation);
        }
        generation > self.last_gen.lock().get(job).copied().unwrap_or(0)
    }

    pub fn remove(&self, job: &str) -> Option<Arc<JobState>> {
        self.last_gen.lock().remove(job);
        self.map.lock().remove(job)
    }

    pub fn reports(&self) -> Vec<LeaseReport> {
        let map = self.map.lock();
        map.values()
            .filter(|j| !j.remote)
            .filter_map(|j| {
                Some(LeaseReport {
                    job: j.job.clone(),
                    generation: j.generation()?,
                })
            })
            .collect()
    }

    pub fn project_idle(&self, project: &str) -> bool {
        !self.map.lock().values().any(|j| j.project == project)
    }

    pub(crate) fn all(&self) -> Vec<Arc<JobState>> {
        self.map.lock().values().cloned().collect()
    }
}

/// The lease's secrets, unsealed with the node's `seal_key` (spec 6.47).
pub(crate) fn unseal_secrets(
    spec: &LeaseSpec,
    body: &Body,
    seal_key: &[u8; 32],
) -> Result<BTreeMap<String, Option<String>>> {
    let mut secrets = BTreeMap::new();
    for (name, sealed) in &spec.secrets {
        let text = std::str::from_utf8(body.get(sealed.0)?).map_err(Error::protocol)?;
        secrets.insert(name.clone(), Some(fg_core::unseal(seal_key, name, text)?));
    }
    Ok(secrets)
}

impl JobState {
    /// The held lease's generation, 0 before one.
    pub(crate) fn generation_or_0(&self) -> u64 {
        self.generation().unwrap_or(0)
    }

    pub fn secret(&self, name: &str) -> Result<String> {
        match self.secrets.lock().get(name) {
            None => Err(Error::NotFound(format!("secret {name} not granted"))),
            Some(None) => Err(Error::NotFound(format!("secret {name} is not set"))),
            Some(Some(v)) => Ok(v.clone()),
        }
    }

    pub fn value(&self, name: &str) -> Result<Key> {
        if let Some(&k) = self.resolved_values.lock().get(name) {
            return Ok(k);
        }
        let lease = self.lease.lock().as_ref().map(|(s, _)| s.clone());
        let v = lease.and_then(|s| s.values.get(name).copied());
        v.ok_or_else(|| Error::NotFound(format!("value {name} of job {}", self.job)))
    }

    pub fn record_value(&self, name: &str, key: Key) {
        self.resolved_values.lock().insert(name.to_string(), key);
    }

    pub(crate) fn generation(&self) -> Option<u64> {
        if !self.lease_active.load(Ordering::SeqCst) {
            return None;
        }
        self.lease.lock().as_ref().map(|(s, _)| s.generation)
    }
}

pub(crate) struct NodeLink {
    pub(crate) process_start: u64,
    peer: Mutex<Arc<Peer>>,
    replaced: Notify,
    control: Pipe<Control>,
    uplink: Pipe<Uplink>,
    recv: Mutex<Option<(u64, PipeRecv<Frame>)>>,
    coordinator_start: AtomicU64,
    // plan gap: fields the signature lacks: the process `PipeBudget` whose publish holder
    // every lease's pipe shares (spec 3.4), the queue `up` feeds, and the live `PublishLink`s
    // by pipe id (`Published` is not a reply, so `on_frame` routes it, see publish.rs).
    pub(crate) budget: Arc<PipeBudget>,
    up_tx: mpsc::UnboundedSender<(Message, Option<oneshot::Sender<()>>)>,
    pub(crate) publish_links: Mutex<HashMap<u64, Weak<PublishLink>>>,
}

/// A `Pipe` whose connect closure takes the link's current open peer.
fn link_pipe<S: PipeSend + 'static, F>(w: Weak<NodeLink>, opts: PipeOpts, make: F) -> Pipe<S>
where
    F: Fn(Arc<Peer>) -> S + Send + Sync + 'static,
{
    let make = Arc::new(make);
    let connect = move || {
        let (w, make) = (w.clone(), make.clone());
        async move {
            Ok(Arc::new(make(
                w.upgrade().ok_or(Error::Cancelled)?.open_peer().await?,
            )))
        }
        .boxed()
    };
    Pipe::new(Arc::new(connect), opts)
}

fn opts(window: Window, retry: Retry, link: &'static str) -> PipeOpts {
    PipeOpts {
        window,
        retry,
        start: None,
        stripe: false,
        link,
    }
}

impl NodeLink {
    fn new(process_start: u64, peer: Arc<Peer>, coordinator_start: u64) -> Arc<NodeLink> {
        let (up_tx, mut up_rx) =
            mpsc::unbounded_channel::<(Message, Option<oneshot::Sender<()>>)>();
        let bytes = Window::Bytes {
            floor: CONTROL_FLOOR,
            cap: u64::MAX,
        };
        let uplink_pipe = random_u64();
        let link = Arc::new_cyclic(|w: &Weak<NodeLink>| NodeLink {
            process_start,
            peer: Mutex::new(peer),
            replaced: Notify::new(),
            recv: Mutex::new(None),
            up_tx,
            control: link_pipe(
                w.clone(),
                opts(Window::Count(64), Retry::EDGE, "Control"),
                |peer| Control { peer },
            ),
            uplink: link_pipe(
                w.clone(),
                opts(bytes, Retry::PUBLISH, "Uplink"),
                move |peer| Uplink {
                    peer,
                    pipe: uplink_pipe,
                },
            ),
            coordinator_start: AtomicU64::new(coordinator_start),
            budget: PipeBudget::new(fg_core::link_speed()),
            publish_links: Mutex::default(),
        });
        let l = link.clone();
        tokio::spawn(async move {
            while let Some((m, done)) = up_rx.recv().await {
                if let Err(e) = l.uplink.call(m).await {
                    tracing::debug!("uplink: {e}");
                }
                if let Some(tx) = done {
                    let _ = tx.send(());
                }
            }
        });
        // The node-control Ack also when no later frame comes (spec 3.19, 6.26).
        let l = link.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let now = Instant::now();
                let due =
                    l.recv.lock().as_mut().and_then(|(p, r)| {
                        Some((*p, r.ack_due(AckCredit::Every100ms, true, now)?))
                    });
                if let Some((pipe, key)) = due {
                    let _ = l.current().send_message(Message::Ack { pipe, key }).await;
                }
            }
        });
        link
    }

    fn current(&self) -> Arc<Peer> {
        self.peer.lock().clone()
    }

    /// The current peer once open, waiting up to 10 s for a rejoin to swap one in.
    async fn open_peer(&self) -> Result<Arc<Peer>> {
        let p = wait_until(&self.replaced, Duration::from_secs(10), || {
            Some(self.current()).filter(|p| !p.is_closed())
        })
        .await;
        p.ok_or_else(|| Error::transient(None, "coordinator connection is down"))
    }

    /// Swaps the peer in; true when the coordinator process changed (spec 3.20).
    fn replace(&self, peer: Arc<Peer>, coordinator_start: u64) -> bool {
        *self.peer.lock() = peer;
        let restarted = self
            .coordinator_start
            .swap(coordinator_start, Ordering::SeqCst)
            != coordinator_start;
        if restarted {
            *self.recv.lock() = None;
        }
        self.replaced.notify_waiters();
        restarted
    }

    pub async fn call(
        &self,
        method: &str,
        args: Value,
        body: Option<Body>,
    ) -> Result<(Value, Option<Body>)> {
        self.control
            .call(ControlReq {
                method: method.to_string(),
                args,
                body,
            })
            .await
    }

    pub fn up(&self, msg: Message) {
        let _ = self.up_tx.send((msg, None));
    }

    pub async fn up_sync(&self, msg: Message) {
        let (tx, rx) = oneshot::channel();
        if self.up_tx.send((msg, Some(tx))).is_ok() {
            let _ = rx.await;
        }
    }

    fn accept(&self, env: Env, frame: Frame, bytes: u64) -> Vec<Frame> {
        let mut recv = self.recv.lock();
        if recv.as_ref().is_none_or(|(pipe, _)| *pipe != env.pipe) {
            *recv = Some((env.pipe, PipeRecv::new()));
        }
        let (_, r) = recv.as_mut().expect("set above");
        let out = r.accept(env.key, env.from, frame, bytes);
        if let Some(key) = r.ack_due(AckCredit::Every100ms, false, Instant::now()) {
            let peer = self.current();
            tokio::spawn(async move {
                peer.send_message(Message::Ack {
                    pipe: env.pipe,
                    key,
                })
                .await
            });
        }
        out
    }
}

pub(crate) struct Control {
    peer: Arc<Peer>,
}

#[derive(Clone)]
pub(crate) struct ControlReq {
    pub method: String,
    pub args: Value,
    pub body: Option<Body>,
}

impl PipeSend for Control {
    type Req = ControlReq;
    type Resp = (Value, Option<Body>);

    fn bytes(&self, req: &ControlReq) -> u64 {
        let body = req
            .body
            .as_ref()
            .map_or(0, |b| b.clone().into_batch().get_array_memory_size());
        (req.args.to_string().len() + body) as u64
    }

    fn send<'a>(
        &'a self,
        _key: u64,
        req: &'a ControlReq,
    ) -> BoxFuture<'a, Result<(Value, Option<Body>)>> {
        async move {
            let (seq, method, args) = (self.peer.seq(), req.method.clone(), to_raw(&req.args)?);
            let frame = Frame {
                message: Message::Request {
                    seq,
                    method,
                    args,
                    env: None,
                },
                body: req.body.clone().map(Body::into_batch),
            };
            let reply = self.peer.request(frame).await?;
            if let Some(e) = reply.message.as_error() {
                return Err(e);
            }
            let Message::Reply { value, .. } = reply.message else {
                return Err(Error::Protocol(format!(
                    "{}: unexpected {}",
                    req.method,
                    reply.message.name()
                )));
            };
            Ok((
                parse_args(&value)?,
                reply.body.map(Body::from_batch).transpose()?,
            ))
        }
        .boxed()
    }
}

/// The node uplink stream (`Progress`).
// plan gap: `pipe` is an added field: the stream needs its id for `env` (spec 3.18).
pub(crate) struct Uplink {
    peer: Arc<Peer>,
    pipe: u64,
}

impl PipeSend for Uplink {
    type Req = Message;
    type Resp = ();

    fn bytes(&self, req: &Message) -> u64 {
        serde_json::to_vec(req).map_or(256, |v| v.len() as u64)
    }

    fn send<'a>(&'a self, key: u64, req: &'a Message) -> BoxFuture<'a, Result<()>> {
        async move {
            let mut acked = self.peer.acked(self.pipe);
            let env = Env {
                pipe: self.pipe,
                key,
                from: *acked.borrow() + 1,
            };
            let mut m = req.clone();
            if let Message::Progress { env: e, .. } = &mut m {
                *e = env;
            }
            loop {
                let mut drops = self.peer.socket_drops();
                if let Err(e) = self.peer.send(Frame::new(m.clone()), Lane::Path, Some(env)).await {
                    if e.is_transient() && !self.peer.is_closed() {
                        tokio::select! {
                            biased;
                            r = acked.wait_for(|k| *k >= key) => {
                                r.map_err(|_| Error::transient(None, "coordinator closed"))?;
                                return Ok(());
                            }
                            _ = tokio::time::sleep(Duration::from_millis(50)) => continue,
                        }
                    }
                    return Err(e);
                }
                tokio::select! {
                    biased;
                    r = acked.wait_for(|k| *k >= key) => {
                        r.map_err(|_| Error::transient(None, "coordinator closed"))?;
                        return Ok(());
                    }
                    r = drops.changed() => {
                        if r.is_err() {
                            return Err(Error::transient(None, "coordinator closed"));
                        }
                        tracing::debug!(
                            pipe = self.pipe,
                            key,
                            "peer socket dropped while uplink in flight; resending"
                        );
                    }
                }
            }
        }
        .boxed()
    }
}

/// The coordinator link of one project on this node: the cluster's `ControlPlane`.
pub struct CoordLink {
    project: String,
    link: Arc<NodeLink>,
    jobs: Arc<Jobs>,
    publishes: Mutex<HashMap<(String, u64), Arc<Pipe<PublishLink>>>>,
    committed: broadcast::Sender<Notice>,
    progress: Mutex<BTreeMap<(String, u64), BTreeMap<String, Progress>>>,
}

impl CoordLink {
    pub(crate) fn new(project: &str, link: Arc<NodeLink>, jobs: Arc<Jobs>) -> Arc<Self> {
        let (committed, progress, publishes) = (
            broadcast::channel(1024).0,
            Mutex::default(),
            Mutex::default(),
        );
        Arc::new(CoordLink {
            project: project.to_string(),
            link,
            jobs,
            publishes,
            committed,
            progress,
        })
    }

    pub(crate) fn project(&self) -> &str {
        &self.project
    }

    pub(crate) fn node_link(&self) -> &Arc<NodeLink> {
        &self.link
    }

    /// The publish stream of lease (job, generation), opened on first use (spec 3.8).
    pub(crate) fn lease_pipe(&self, job: &str, generation: u64) -> Arc<Pipe<PublishLink>> {
        let mut pipes = self.publishes.lock();
        let w = Arc::downgrade(&self.link);
        let pipe = pipes
            .entry((job.to_string(), generation))
            .or_insert_with(|| {
                let pipe_id = random_u64();
                let connect = move || {
                    let w = w.clone();
                    async move {
                        let l = w.upgrade().ok_or(Error::Cancelled)?;
                        let p = Arc::new(PublishLink::with_pipe(l.open_peer().await?, pipe_id));
                        let mut links = l.publish_links.lock();
                        links.retain(|_, w| w.strong_count() > 0);
                        links.insert(p.pipe_id(), Arc::downgrade(&p));
                        Ok(p)
                    }
                    .boxed()
                };
                let window = Window::Bytes {
                    floor: CONTROL_FLOOR,
                    cap: u64::MAX,
                };
                let pipe = Pipe::new(
                    Arc::new(connect),
                    opts(window, Retry::PUBLISH, "PublishLink"),
                );
                Arc::new(pipe.with_shared(self.link.budget.publish_holder()))
            });
        pipe.clone()
    }

    pub(crate) fn end_lease(&self, job: &str, generation: u64) {
        let key = (job.to_string(), generation);
        if let Some(pipe) = self.publishes.lock().remove(&key) {
            pipe.close();
        }
        self.progress.lock().remove(&key);
    }

    /// Coordinator restart (spec 3.20).
    pub(crate) fn end_all(&self) {
        let pipes: Vec<_> = self.publishes.lock().drain().map(|(_, p)| p).collect();
        for pipe in pipes {
            pipe.close();
        }
        self.progress.lock().clear();
    }

    fn latest_progress(&self, job: &str, generation: u64) -> BTreeMap<String, Progress> {
        self.progress
            .lock()
            .get(&(job.to_string(), generation))
            .cloned()
            .unwrap_or_default()
    }

    pub(crate) async fn flush_progress(&self, job: &str, generation: u64, node: &str) {
        let ops = self.latest_progress(job, generation);
        if ops.is_empty() {
            return;
        }
        self.link
            .up_sync(Message::Progress {
                env: Env {
                    pipe: 0,
                    key: 0,
                    from: 0,
                },
                job: job.to_string(),
                generation,
                node: node.to_string(),
                ops,
                edges_down: Vec::new(),
                units_left: BTreeMap::new(),
            })
            .await;
    }

    pub(crate) fn notify_committed(&self, n: Notice) {
        let _ = self.committed.send(n);
    }
}

impl ControlPlane for CoordLink {
    fn publish(
        &self,
        p: Publish,
        inline: Vec<Option<RecordBatch>>,
        body: Body,
    ) -> BoxFuture<'_, Result<PublishAck>> {
        let pipe = self.lease_pipe(&p.job, p.generation);
        let final_progress = if p.lease_done || p.error.is_some() {
            let ops = self.latest_progress(&p.job, p.generation);
            (!ops.is_empty()).then(|| Message::Progress {
                env: Env {
                    pipe: 0,
                    key: 0,
                    from: 0,
                },
                job: p.job.clone(),
                generation: p.generation,
                node: p.node.clone(),
                ops,
                edges_down: Vec::new(),
                units_left: BTreeMap::new(),
            })
        } else {
            None
        };
        let link = self.link.clone();
        let req = PublishReq {
            publish: p,
            inline: Arc::new(inline),
            body: Arc::new(body),
            spilled: None,
        };
        async move {
            if let Some(msg) = final_progress {
                link.up_sync(msg).await;
            }
            pipe.call(req).await
        }
        .boxed()
    }

    fn progress(&self, job: &str, generation: u64, op: &str, p: Progress) {
        self.progress
            .lock()
            .entry((job.to_string(), generation))
            .or_default()
            .insert(op.to_string(), p);
    }

    fn committed(&self) -> broadcast::Receiver<Notice> {
        self.committed.subscribe()
    }

    fn head(
        &self,
        table: &str,
        at: Option<&VersionRef>,
    ) -> BoxFuture<'_, Result<(InputHead, Body)>> {
        let args = json!({"project": self.project, "table": table, "at": at});
        async move {
            let (v, body) = self.link.call("head", args, None).await?;
            Ok((
                serde_json::from_value(v).map_err(Error::protocol)?,
                body.unwrap_or_else(Body::empty),
            ))
        }
        .boxed()
    }

    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>> {
        let args = json!({"project": self.project, "job": job});
        async move {
            serde_json::from_value(self.link.call("job_status", args, None).await?.0)
                .map_err(Error::protocol)
        }
        .boxed()
    }

    fn job_call_blob(&self, job: &str, op: &str) -> BoxFuture<'_, Result<Option<Key>>> {
        let args = json!({"project": self.project, "job": job, "op": op});
        async move {
            let h: Option<String> =
                serde_json::from_value(self.link.call("job_call_blob", args, None).await?.0)
                    .map_err(Error::protocol)?;
            Ok(h.as_deref().and_then(Key::from_hex))
        }
        .boxed()
    }

    fn job_call_done(&self, job: &str, op: &str) -> BoxFuture<'_, Result<bool>> {
        let args = json!({"project": self.project, "job": job, "op": op});
        async move {
            serde_json::from_value(self.link.call("job_call_done", args, None).await?.0)
                .map_err(Error::protocol)
        }
        .boxed()
    }

    fn is_cancelled(&self, job: &str) -> watch::Receiver<bool> {
        self.jobs
            .get(job)
            .map_or_else(|| watch::channel(false).1, |j| j.cancelled.subscribe())
    }
}

/// The Lance writer reservation (spec 3.16).
pub struct LanceWriters {
    permits: tokio::sync::Semaphore,
    budget: fg_core::Budget,
    bytes: usize,
}

impl LanceWriters {
    pub fn new(budget: fg_core::Budget, upload_concurrency: usize) -> Arc<Self> {
        let permits = tokio::sync::Semaphore::new(LANCE_WRITERS);
        Arc::new(LanceWriters {
            permits,
            budget,
            bytes: upload_concurrency.max(1) * LANCE_PART,
        })
    }

    pub async fn acquire(&self) -> (tokio::sync::SemaphorePermit<'_>, fg_core::Holder) {
        let permit = self
            .permits
            .acquire()
            .await
            .expect("the semaphore is never closed");
        let holder = self.budget.holder();
        loop {
            let room = holder.room();
            if holder.try_take(self.bytes) {
                drop(room);
                return (permit, holder);
            }
            room.await;
        }
    }
}

/// Sets the Lance env before any Lance call (spec 3.16); returns LANCE_UPLOAD_CONCURRENCY.
#[allow(unsafe_code)]
fn set_lance_env(run_dir: &Path) -> usize {
    let mut k = 1;
    for (name, value) in fg_core::lance_settings(run_dir) {
        if name == "LANCE_UPLOAD_CONCURRENCY" {
            k = value.parse().unwrap_or(1);
        }
        // SAFETY: first thing `NodeHost::run` does, before any other thread reads the env.
        unsafe { std::env::set_var(name, value) };
    }
    k
}

/// Credentials of a client-owned or per-URI store: initial options first, then `store_credentials`.
struct LeasedCredentials {
    link: Arc<NodeLink>,
    project: String,
    uri: Option<String>,
    first: Mutex<Option<fg_store::credentials::StoreOptions>>,
}

impl std::fmt::Debug for LeasedCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LeasedCredentials({}, {:?})", self.project, self.uri)
    }
}

impl fg_store::credentials::CredentialSource for LeasedCredentials {
    fn fetch(&self) -> BoxFuture<'_, Result<fg_store::credentials::StoreOptions>> {
        async move {
            if let Some(o) = self.first.lock().take() {
                return Ok(o);
            }
            let args = match &self.uri {
                Some(u) => json!({"project": self.project, "uri": u}),
                None => json!({"project": self.project}),
            };
            let (v, _) = self.link.call("store_credentials", args, None).await?;
            serde_json::from_value(v).map_err(Error::protocol)
        }
        .boxed()
    }
}

/// Resolves per-URI credentials on a node from cached lease/probe credentials or coordinator RPC.
struct NodeStoreResolver {
    link: Arc<NodeLink>,
    project: String,
    cached: Arc<Mutex<BTreeMap<String, BTreeMap<String, String>>>>,
}

impl std::fmt::Debug for NodeStoreResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NodeStoreResolver({})", self.project)
    }
}

impl fg_store::credentials::StoreResolver for NodeStoreResolver {
    fn credentials_for(
        &self,
        uri: &str,
    ) -> BoxFuture<'_, Result<Option<fg_store::Credentials>>> {
        let uri = uri.to_string();
        async move {
            let trimmed = uri.trim_end_matches('/').to_string();
            let hit = self.cached.lock().get(&trimmed).cloned();
            let opts = match hit {
                Some(o) => Some(o),
                None => {
                    let (v, _) = self
                        .link
                        .call(
                            "store_credentials",
                            json!({"project": self.project, "uri": trimmed}),
                            None,
                        )
                        .await?;
                    let parsed: Option<BTreeMap<String, String>> =
                        serde_json::from_value(v).map_err(Error::protocol)?;
                    if let Some(ref o) = parsed {
                        self.cached.lock().insert(trimmed.clone(), o.clone());
                    }
                    parsed
                }
            };
            Ok(opts.map(|first| {
                fg_store::Credentials::new(Arc::new(LeasedCredentials {
                    link: self.link.clone(),
                    project: self.project.clone(),
                    uri: Some(trimmed),
                    first: Mutex::new(Some(first)),
                }))
            }))
        }
        .boxed()
    }
}

/// The other projects of one organization, for `project.table` reads in SQL.
struct Siblings {
    node: Weak<NodeHost>,
    org: String,
}

impl fg_store::sql::engine::Projects for Siblings {
    fn engine<'a>(&'a self, project: &'a str) -> BoxFuture<'a, Result<Arc<fg_store::SqlEngine>>> {
        async move {
            let node = self.node.upgrade().ok_or(Error::Cancelled)?;
            let project = if project.contains('.') {
                project.to_string()
            } else {
                format!("{}.{project}", self.org)
            };
            // The coordinator checks every read: a share can be revoked.
            let (v, _) = node
                .link
                .call(
                    "project_store",
                    json!({"project": project, "for": self.org}),
                    None,
                )
                .await?;
            let credentials = serde_json::from_value(v["credentials"].clone()).unwrap_or_default();
            let pn = node
                .project(
                    &project,
                    v["store"].as_str().unwrap_or_default(),
                    credentials,
                )
                .await?;
            if fg_store::auth::registry::org_of(&project) == self.org {
                return Ok(pn.sql.clone());
            }
            let catalog = Arc::new(crate::peers::NodeCatalog {
                refs: pn.refs.clone(),
                tables: pn.tables.clone(),
                link: pn.link.clone(),
                reader: Some(self.org.clone()),
            });
            let sql_memory = std::env::var("FG_SQL_MEMORY")
                .ok()
                .and_then(|v| fg_core::parse_size(&v).ok())
                .map_or(node.memory.limit() / 4, |b| b as usize);
            let sql = fg_store::SqlEngine::new(pn.tables.clone(), catalog, &project)
                .with_memory(sql_memory, node.cache.dir("spill"));
            Ok(Arc::new(sql))
        }
        .boxed()
    }
}

/// The `join` reply (spec 3.33, 6.47).
struct Joined {
    node: String,
    org: Option<String>,
    labels: Vec<String>,
    stores: Vec<String>,
    identity: Identity,
    seal_key: [u8; 32],
}

impl NodeHost {
    pub async fn run(
        opts: NodeOptions,
        ready: tokio::sync::oneshot::Sender<SocketAddr>,
    ) -> Result<()> {
        std::fs::create_dir_all(&opts.run_dir)?;
        let k = set_lance_env(&opts.run_dir);
        lower_oom_score();
        if let Err(e) = fg_protocol::transport::raise_nofile() {
            tracing::warn!("raising the open-file limit: {e}");
        }
        let (overlay, python) = overlay_paths(&opts.python)?;
        // plan gap: the plan names no root for the node's BlockCache: run_dir/cache.
        let cache = fg_store::BlockCache::open(&opts.run_dir.join("cache"), disk_cache_limit()?)?;
        let _ = std::fs::remove_dir_all(cache.dir("spill"));
        cache.dir("spill");
        crate::processes::kill_orphans(&opts.run_dir);
        let process_start = random_u64();
        let saved = saved_join(&opts.run_dir).and_then(|v| v["node"].as_str().map(str::to_string));
        let graphs = cached_graphs(&cache);
        let (peer, mut incoming, joined) =
            Self::join(&opts, process_start, saved.as_deref(), vec![], graphs).await?;
        if joined.org.is_none() && opts.mode == Mode::Process && opts.policy.is_none() {
            return Err(Error::Definition(
                "an operator node serves every organization, and its process workers would run as this node's user, beside its credentials and the other organizations' files: start it with --runtime docker or k3s, or with --policy F".into(),
            ));
        }
        save_identity(&opts.run_dir, &joined.node, &joined.identity)?;
        let slice = match opts.mode {
            Mode::Process => crate::launch::node_slice(opts.resources.memory_bytes)?,
            _ => None,
        };
        let link = NodeLink::new(process_start, peer.clone(), coordinator_start(&peer));
        let (worker_rows, mut rows) = mpsc::unbounded_channel::<Value>();
        let reporting = link.clone();
        tokio::spawn(async move {
            while let Some(args) = rows.recv().await {
                if let Err(e) = reporting.call("worker", args, None).await {
                    tracing::warn!("reporting a worker: {e}");
                }
            }
        });
        let (control_tx, mut control_rx) = mpsc::channel::<ControlWork>(CONTROL_QUEUE_CAP);
        let memory = fg_core::Budget::new(buffers(opts.resources.memory_bytes, 0) as usize);
        let node = Arc::new(NodeHost {
            id: joined.node.clone(),
            org: joined.org.clone(),
            identity: joined.identity.clone(),
            seal_key: Mutex::new(joined.seal_key),
            link,
            control_tx,
            control_epoch: AtomicU64::new(0),
            cache,
            slice,
            overlay,
            python,
            worker_rows,
            projects: Default::default(),
            jobs: Arc::default(),
            graphs: Mutex::default(),
            stores: Default::default(),
            store_creds: Arc::new(Mutex::new(BTreeMap::new())),
            lance: LanceWriters::new(memory.clone(), k),
            memory,
            pushes: Default::default(),
            peers: Default::default(),
            procs: Mutex::default(),
            notify: Notify::new(),
            socket: opts.run_dir.join("node.sock"),
            listen: std::sync::OnceLock::new(),
            sessions: Sessions::default(),
            remote_feeds: Arc::default(),
            remote_calls: Mutex::default(),
            opts,
        });
        let ctrl_node = node.clone();
        tokio::spawn(async move {
            while let Some(item) = control_rx.recv().await {
                match item {
                    ControlWork::Control { epoch, frame } => {
                        if epoch == ctrl_node.control_epoch.load(Ordering::Acquire) {
                            ctrl_node.on_control(*frame).await;
                        }
                    }
                    ControlWork::IndexPages {
                        project,
                        table,
                        pages,
                        body,
                    } => {
                        ctrl_node
                            .on_index_pages(&project, &table, pages, body)
                            .await;
                    }
                }
            }
        });
        let me = node.clone();
        let h = hello(&node.opts, process_start, None, None, vec![], vec![]);
        Listener::unix(node.socket.clone())?.serve(h, move |incoming| {
            let me = me.clone();
            async move {
                if let Ok((c, h)) = incoming.accept().await {
                    me.worker_connection(c, h).await
                }
            }
        });
        let tls = server_config(&node.identity, ClientAuth::Optional(&node.opts.ca_pem))?;
        let data = Listener::tcp(&node.opts.listen, tls).await?;
        let Listener::Tcp(l, _) = &data else {
            unreachable!("a TCP listener")
        };
        let local = l.local_addr()?;
        let addr = data.address(&public_host(&node.opts.listen)?)?.to_string();
        let _ = node.listen.set(addr.clone());
        let me = node.clone();
        data.serve(
            hello(
                &node.opts,
                process_start,
                Some(addr.clone()),
                None,
                vec![],
                vec![],
            ),
            move |incoming| {
                let me = me.clone();
                async move { me.peer_connection(incoming).await }
            },
        );
        node.link
            .call("ready", json!({"node": node.id, "listen": addr}), None)
            .await?;
        println!(
            "fg node {} on {} ({}): workers connect to unix://{}, peers to {addr}, labels {}",
            node.id,
            node.opts.host,
            node.opts.mode.as_str(),
            node.socket.display(),
            joined.labels.join(",")
        );
        let _ = ready.send(local);
        node.clone().watch_stores(joined.stores);
        node.clone().follow_version();
        node.clone().sweep_disk_every();
        node.clone().progress_every();
        loop {
            while let Some(frame) = incoming.recv().await {
                node.on_frame(frame).await;
            }
            // Leased work goes on while the coordinator is away (UC021).
            tracing::warn!("coordinator connection lost; reconnecting");
            incoming = node.rejoin().await;
        }
    }

    async fn join(
        opts: &NodeOptions,
        process_start: u64,
        node: Option<&str>,
        leases: Vec<LeaseReport>,
        graphs: Vec<Key>,
    ) -> Result<(Arc<Peer>, mpsc::Receiver<Frame>, Joined)> {
        let saved = saved_join(&opts.run_dir).and_then(|v| identity_from(&v).ok());
        let tls = client_config(&opts.ca_pem, saved.as_ref())?;
        let mut resources = opts.resources.clone();
        resources.gpus = gpus();
        let mut h = hello(
            opts,
            process_start,
            None,
            opts.token.clone(),
            leases,
            graphs,
        );
        if let Message::Hello { resources: r, .. } = &mut h {
            *r = resources.clone();
        }
        let (conn, coord_hello) = dial(&opts.coordinator, h.clone(), Some(tls.clone())).await?;
        let (coord, incoming) = Peer::start(vec![conn], coord_hello.clone());
        if let Message::Hello {
            session: Some(sid), ..
        } = &coord_hello
        {
            spawn_session_conns(
                &coord,
                opts.coordinator.clone(),
                tls,
                h,
                sid.clone(),
                fg_protocol::PATH_CONNS - 1,
                2,
            );
        }
        let args = json!({
            "host": opts.host, "labels": opts.labels, "resources": resources, "policy": opts.policy, "node": node,
            "names": [public_host(&opts.listen)?], "memory": fg_core::machine_memory() as u64,
            "version": fg_core::update::VERSION,
        });
        let v: Value = coord.call("join", &args).await?;
        let seal_key = v["seal_key"]
            .as_str()
            .and_then(Key::from_hex)
            .ok_or_else(|| Error::Protocol("join: bad seal_key".into()))?;
        let list = |k: &str| serde_json::from_value(v[k].clone()).unwrap_or_default();
        let (node, org) = (
            v["node"].as_str().unwrap_or_default().to_string(),
            v["org"].as_str().map(str::to_string),
        );
        let joined = Joined {
            node,
            org,
            labels: list("labels"),
            stores: list("stores"),
            identity: identity_from(&v)?,
            seal_key: seal_key.0,
        };
        Ok((coord, incoming, joined))
    }

    /// Dials until the coordinator answers; a restarted coordinator ends every lease (3.20).
    async fn rejoin(self: &Arc<Self>) -> mpsc::Receiver<Frame> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let (reports, graphs) = (self.jobs.reports(), cached_graphs(&self.cache));
            let ready = async {
                let (peer, incoming, joined) = Self::join(
                    &self.opts,
                    self.link.process_start,
                    Some(&self.id),
                    reports,
                    graphs,
                )
                .await?;
                let listen = self.listen.get().cloned().unwrap_or_default();
                peer.call::<_, Value>("ready", &json!({"node": self.id, "listen": listen}))
                    .await?;
                Ok::<_, Error>((peer, incoming, joined))
            };
            match ready.await {
                Ok((peer, incoming, joined)) => {
                    *self.seal_key.lock() = joined.seal_key;
                    if self.link.replace(peer.clone(), coordinator_start(&peer)) {
                        self.control_epoch.fetch_add(1, Ordering::AcqRel);
                        tracing::warn!("the coordinator restarted: ending every lease here");
                        for pn in self.projects.lock().await.values() {
                            pn.runtime.stop(None);
                            pn.link.end_all();
                        }
                        for j in self.jobs.all() {
                            self.jobs.remove(&j.job);
                            self.clone()
                                .reap_later(j.project.clone(), self.idle_after(&j.graph));
                        }
                    }
                    return incoming;
                }
                Err(e) => tracing::debug!("coordinator not back yet: {e}"),
            }
            tokio::time::sleep(Retry::PUBLISH.delay(attempt)).await;
        }
    }

    async fn on_frame(self: &Arc<Self>, frame: Frame) {
        let epoch = self.control_epoch.load(Ordering::Acquire);
        dispatch_incoming_frame(
            &self.link,
            &self.control_tx,
            epoch,
            frame,
            |seq, method, args| {
                let me = self.clone();
                tokio::spawn(async move {
                    let project = args["project"].as_str().unwrap_or_default();
                    let worker = args["worker"].as_str().unwrap_or_default();
                    let r = match method.as_str() {
                        "probe_stores" => Ok(me
                            .probe_stores(
                                serde_json::from_value(args["uris"].clone()).unwrap_or_default(),
                                serde_json::from_value(args["credentials"].clone())
                                    .unwrap_or_default(),
                            )
                            .await),
                        "worker_jobs" => Ok(json!(me.worker_jobs(project, worker))),
                        "stop_worker" => match me.worker_jobs(project, worker) {
                            held if held.is_empty() => Ok(json!(me.stop_worker(project, worker))),
                            held => Err(Error::Worker(format!(
                                "worker {worker} runs jobs {}",
                                held.join(", ")
                            ))),
                        },
                        other => Err(Error::Protocol(format!("unknown node request {other:?}"))),
                    };
                    let _ = me.link.current().reply(seq, r).await;
                });
            },
        )
        .await;
    }

    async fn on_control(self: &Arc<Self>, frame: Frame) {
        let body = match frame.body.map(Body::from_batch).transpose() {
            Ok(b) => b,
            Err(e) => return tracing::warn!("node control body: {e}"),
        };
        match frame.message {
            Message::Lease { lease, .. } => {
                self.on_lease(*lease, body.unwrap_or_else(Body::empty))
                    .await
            }
            Message::Peers { peers, .. } => {
                if let Some(j) = self.jobs.get(&peers.job)
                    && let Some(pn) = self.opened(&j.project).await
                {
                    pn.runtime.repoint(peers);
                }
            }
            Message::Cancel {
                job, calls, lease, ..
            } => self.on_cancel(&job, calls, lease).await,
            Message::JobDone { job, .. } => self.on_job_done(&job),
            Message::Committed { committed, .. } => self.on_committed(committed, body).await,
            Message::SecretRevoked { project, name, .. } => self.on_secret_revoked(&project, &name),
            Message::Shrink {
                job,
                generation,
                set,
                give,
                ..
            } => self.on_shrink(&job, generation, &set, give).await,
            _ => {}
        }
    }

    /// A `Lease`: project, graph, registration in control order, then `run_lease` (spec 3.19).
    async fn on_lease(self: &Arc<Self>, lease: LeaseSpec, body: Body) {
        let (lease, body) = (Arc::new(lease), Arc::new(body));
        let pn = match self
            .project(&lease.project, &lease.store, lease.credentials.clone())
            .await
        {
            Ok(pn) => pn,
            Err(e) => {
                let link = CoordLink::new(&lease.project, self.link.clone(), self.jobs.clone());
                let me = self.clone();
                tokio::spawn(async move { me.fail_lease(&link, &lease, e).await });
                return;
            }
        };
        if !lease.store_credentials.is_empty() {
            let mut cache = self.store_creds.lock();
            for (u, opts) in &lease.store_credentials {
                cache.insert(u.trim_end_matches('/').to_string(), opts.clone());
            }
        }
        if !lease.plan.stores.is_empty() {
            let locs: Vec<(String, String)> = lease
                .plan
                .stores
                .iter()
                .flat_map(|(uri, u)| u.datasets.iter().map(move |ds| (ds.clone(), uri.clone())))
                .collect();
            if let Err(e) = pn.tables.place_uris(&locs).await {
                let me = self.clone();
                tokio::spawn(async move { me.fail_lease(&pn.link, &lease, e).await });
                return;
            }
        }
        if let Some(bh) = lease.caches.get("blobs.lance") {
            let cur = pn.blobs_version.load(Ordering::Acquire);
            let has_unindexed = !bh.unindexed.is_empty() || !bh.tail.is_empty();
            if (bh.version > cur || has_unindexed) && pn.blobs.set_head(bh, &body).is_ok() {
                if has_unindexed {
                    pn.blobs_version.fetch_max(bh.version, Ordering::Release);
                }
            }
        } else {
            crate::peers::ensure_blobs_head(&pn).await;
        }
        if let (Some(idx), Some(key)) = (
            lease.entry,
            lease.plan.code.as_ref().and_then(|c| Key::from_hex(&c.entry)),
        ) && let Ok(bytes) = body.get(idx)
        {
            let _ = pn.blobs.cache(&key, bytes).await;
        }
        let registered = self.graph_for(&lease, &body).and_then(|graph| {
            if let Ok(index) = fg_graph::GraphIndex::new(&graph) {
                let dc = index.disk_cached();
                if !dc.is_empty() {
                    let prefixes: Vec<String> = dc
                        .iter()
                        .map(|t| {
                            let rel = if let Some(op) = t.strip_prefix("cache:") {
                                format!("cache/{op}.lance")
                            } else {
                                format!("tables/{t}.lance")
                            };
                            format!("{}/", pn.store.path(&rel))
                        })
                        .collect();
                    pn.store.cache.add_priority(prefixes);
                    pn.disk_cached
                        .lock()
                        .extend(dc.into_iter().filter(|t| !t.starts_with("cache:")));
                }
            }
            let mut kept = vec![lease.plan.bundle];
            kept.extend(lease.values.values().copied());
            pn.blobs.keep(&kept);
            let (key, plan, policy) = (
                *self.seal_key.lock(),
                Arc::new((*lease.plan).clone()),
                self.opts.policy.as_ref(),
            );
            self.jobs.register(
                &lease.project,
                plan,
                lease.clone(),
                body.clone(),
                graph,
                &key,
                policy,
                &self.id,
            )
        });
        match registered {
            Ok(job) => drop(tokio::spawn(self.clone().run_lease(pn, job, lease, body))),
            Err(Error::Fenced) => {
                tracing::warn!("stale lease {} of {} refused", lease.generation, lease.job)
            }
            Err(e) => {
                let me = self.clone();
                tokio::spawn(async move { me.fail_lease(&pn.link, &lease, e).await });
            }
        }
    }

    /// The node's one graph cache (spec 6.37): `lease.graph` when sent, else memory, else disk.
    fn graph_for(&self, lease: &LeaseSpec, _body: &Body) -> Result<Arc<GraphSpec>> {
        let path = self
            .cache
            .dir("graphs")
            .join(format!("{}.json", lease.graph_hash.to_hex()));
        let graph = match &lease.graph {
            Some(g) => {
                if let Err(e) = std::fs::write(&path, serde_json::to_vec(&**g).unwrap_or_default())
                {
                    tracing::warn!("caching graph {}: {e}", lease.graph_hash);
                }
                Arc::new((**g).clone())
            }
            None => {
                if let Some(g) = self.graphs.lock().get(&lease.graph_hash) {
                    return Ok(g.clone());
                }
                let g = std::fs::read(&path)
                    .ok()
                    .and_then(|b| serde_json::from_slice(&b).ok());
                Arc::new(g.ok_or_else(|| {
                    Error::NotFound(format!(
                        "graph {} is not cached on this node",
                        lease.graph_hash
                    ))
                })?)
            }
        };
        self.graphs.lock().insert(lease.graph_hash, graph.clone());
        Ok(graph)
    }

    /// This node's share of workers ∥ the runtime (spec 7.21); a panic fails the lease (7.25).
    async fn run_lease(
        self: Arc<Self>,
        pn: Arc<ProjectNode>,
        job: Arc<JobState>,
        lease: Arc<LeaseSpec>,
        body: Arc<Body>,
    ) {
        let generation = lease.generation;
        if pn.runtime.displace(&job.job, generation).await.is_err() {
            let mut slot = job.lease.lock();
            if slot
                .as_ref()
                .is_some_and(|(s, _)| s.generation == generation)
            {
                *slot = None;
            }
            drop(slot);
            pn.link.end_lease(&job.job, generation);
            return;
        }
        {
            let procs = self.procs.lock();
            for p in procs.values().filter(|p| p.project == job.project) {
                p.assigned.lock().retain(|(j, _)| j != &job.job);
                p.ended.lock().retain(|(j, _)| j != &job.job);
            }
        }
        self.notify.notify_waiters();
        let (me, pn2, job2, lease2) = (self.clone(), pn.clone(), job.clone(), lease.clone());
        let starter = tokio::spawn(async move {
            if let Err(e) = me.start_share(&pn2, &job2).await {
                me.fail_lease(&pn2.link, &lease2, e).await;
                pn2.runtime.stop(Some(&job2.job));
            }
        });
        let to = PublishTo::Pipe(pn.link.lease_pipe(&job.job, generation));
        let (pn2, graph, lease2) = (pn.clone(), job.graph.clone(), lease.clone());
        let control: Arc<dyn ControlPlane> = pn.link.clone();
        let end =
            match tokio::spawn(
                async move { pn2.runtime.run(lease2, body, graph, control, to).await },
            )
            .await
            {
                Ok(Ok(end)) => end,
                // The runtime sent the error as the lease's last publish.
                Ok(Err(_)) => LeaseEnd::Done,
                Err(e) => {
                    self.fail_lease(&pn.link, &lease, Error::Worker(e.to_string()))
                        .await;
                    LeaseEnd::Done
                }
            };
        starter.abort();
        let _ = starter.await;
        let still_current = {
            let slot = job.lease.lock();
            if slot
                .as_ref()
                .is_some_and(|(s, _)| s.generation == generation)
            {
                job.lease_active.store(false, Ordering::SeqCst);
                true
            } else {
                false
            }
        };
        pn.link.end_lease(&job.job, generation);
        if end == LeaseEnd::Cancelled && still_current {
            self.jobs.remove(&job.job);
            self.clone()
                .reap_later(job.project.clone(), self.idle_after(&job.graph));
        }
    }

    async fn fail_lease(&self, link: &CoordLink, lease: &LeaseSpec, e: Error) {
        tracing::error!("lease {} of {} failed: {e}", lease.generation, lease.job);
        let p = Publish {
            job: lease.job.clone(),
            generation: lease.generation,
            node: self.id.clone(),
            parts: vec![],
            ranges: vec![],
            calls: vec![],
            covered: vec![],
            lease_done: true,
            now: true,
            error: Some(WireError::from(&e)),
            first_errors: vec![],
            shrunk: None,
        };
        if let Err(e) = link.publish(p, vec![], Body::empty()).await {
            tracing::warn!("publishing the failure of lease {}: {e}", lease.generation);
        }
    }

    async fn on_cancel(&self, job: &str, calls: Option<Vec<String>>, lease: Option<u64>) {
        let Some(j) = self.jobs.get(job) else { return };
        if lease.is_some_and(|g| j.generation() != Some(g)) {
            return;
        }
        // Kill solo workers while `p.running` still lists `job`, before waking stage tasks.
        self.cancel(job, calls.as_deref()).await;
        if calls.is_none() {
            j.cancelled.send_replace(true);
        }
    }

    /// `JobDone`: a still-running (fenced) lease ends `Moved`; warm workers stay `worker_idle`.
    fn on_job_done(self: &Arc<Self>, job: &str) {
        let Some(j) = self.jobs.remove(job) else {
            return;
        };
        let me = self.clone();
        tokio::spawn(async move {
            let pn = me.opened(&j.project).await;
            if j.generation().is_some()
                && let Some(pn) = &pn
            {
                pn.runtime.stop(Some(&j.job));
            }
            if me.jobs.project_idle(&j.project)
                && let Some(pn) = &pn
            {
                if let Ok(index) = fg_graph::GraphIndex::new(&j.graph) {
                    for t in index.disk_cached() {
                        sync_disk_cache(&pn.store, &pn.tables, &pn.blobs, &pn.link, &t, None).await;
                    }
                    let has_value = j.plan.listed.iter().any(|id| {
                        matches!(
                            index.try_node(id).map(|n| &n.kind),
                            Ok(fg_protocol::NodeKind::Call {
                                shape: fg_protocol::Shape::Value | fg_protocol::Shape::Reduce,
                                ..
                            })
                        )
                    });
                    if has_value {
                        keep_cached_value_blobs(&pn.store, &pn.blobs);
                    }
                }
                if let Err(e) = pn.blobs.release_transient() {
                    tracing::warn!("releasing transient blobs of {}: {e}", j.project);
                }
            }
            let after = me.idle_after(&j.graph);
            me.reap_later(j.project.clone(), after);
        });
    }

    async fn on_committed(&self, c: Committed, body: Option<Body>) {
        let Some(pn) = self.opened(&c.project).await else {
            return;
        };
        if let Some(held) = pn.tables.held(&c.table)
            && held.version < c.version
        {
            let delta = c
                .fragments
                .zip(body.as_ref())
                .and_then(|(i, b)| b.get(i).ok());
            match delta {
                Some(d) => match pn.tables.apply_delta(&held, c.version, d).await {
                    Ok(head) => pn.tables.set_head(&c.table, head),
                    Err(_) => pn.tables.forget_head(&c.table),
                },
                None => pn.tables.forget_head(&c.table),
            }
        }
        if c.table == "blobs.lance" && c.version > pn.blobs_version.load(Ordering::Acquire) {
            crate::peers::schedule_blobs_head(&pn);
        }
        if pn.disk_cached.lock().contains(&c.table) {
            schedule_disk_sync(&pn, c.table.clone(), c.version);
        }
        pn.refs.committed(&c);
        // plan gap: `NodePublisher::schema_changed` must see `c.schema`, but the publishers
        // live in `NodeRuntime`, which has no method for it; it can read this notice.
        pn.link.notify_committed(Arc::new((c, body)));
    }

    fn on_secret_revoked(&self, project: &str, name: &str) {
        for j in self.jobs.all().into_iter().filter(|j| j.project == project) {
            if let Some(s) = j.secrets.lock().get_mut(name) {
                *s = None;
            }
        }
    }

    async fn on_shrink(&self, job: &str, generation: u64, set: &str, give: u32) {
        if let Some(j) = self.jobs.get(job)
            && let Some(pn) = self.opened(&j.project).await
        {
            pn.runtime.shrink(job, generation, set, give).await;
        }
    }

    /// The coordinator sends the `page_lookup.lance` bytes as body row 0 (fg-store `index_delta`).
    async fn on_index_pages(&self, project: &str, table: &str, pages: IndexPages, body: Body) {
        let Some(pn) = self.opened(project).await else {
            return;
        };
        let path = pn.store.page_lookup_path(table, &pages.segment);
        if let Err(e) = body
            .get(pages.lookup)
            .and_then(|b| self.cache.put_range(path.as_ref(), 0, b))
        {
            tracing::warn!("index pages of {table}/{}: {e}", pages.segment);
        }
    }

    pub(crate) async fn opened(&self, name: &str) -> Option<Arc<ProjectNode>> {
        self.projects.lock().await.get(name).cloned()
    }

    pub(crate) async fn project(
        self: &Arc<Self>,
        name: &str,
        store: &str,
        credentials: Option<BTreeMap<String, String>>,
    ) -> Result<Arc<ProjectNode>> {
        let mut projects = self.projects.lock().await;
        if let Some(p) = projects.get(name) {
            return Ok(p.clone());
        }
        let creds = credentials.map(|first| {
            let (link, project, first) =
                (self.link.clone(), name.to_string(), Mutex::new(Some(first)));
            fg_store::Credentials::new(Arc::new(LeasedCredentials {
                link,
                project,
                uri: None,
                first,
            }))
        });
        let cache = fg_store::BlockCache::open(
            &self.opts.run_dir.join("cache").join(name),
            disk_cache_limit()?,
        )?;
        let store = Arc::new(fg_store::Store::open(store, creds.as_ref(), cache.clone()).await?);
        store.lance.name_versions(store.cache.clone());
        let tables = Arc::new(fg_store::Tables::new(store.clone()));
        tables.set_resolver(Arc::new(NodeStoreResolver {
            link: self.link.clone(),
            project: name.to_string(),
            cached: self.store_creds.clone(),
        }));
        let peer: Arc<dyn fg_store::blobs::BlobPeer> = Arc::new(crate::peers::PeerBlobs {
            node: Arc::downgrade(self),
            job: String::new(),
        });
        let blobs = Arc::new(fg_store::Blobs::new(store.clone(), Some(peer)));
        let link = CoordLink::new(name, self.link.clone(), self.jobs.clone());
        let refs = Arc::new(crate::peers::JobRefs::default());
        let catalog = Arc::new(crate::peers::NodeCatalog {
            refs: refs.clone(),
            tables: tables.clone(),
            link: link.clone(),
            reader: None,
        });
        // plan gap: FG_SQL_MEMORY has no default in the plan: a quarter of the node budget.
        let sql_memory = std::env::var("FG_SQL_MEMORY")
            .ok()
            .and_then(|v| fg_core::parse_size(&v).ok());
        let sql_memory = sql_memory.map_or(self.memory.limit() / 4, |b| b as usize);
        let mut sql = fg_store::SqlEngine::new(tables.clone(), catalog, name)
            .with_memory(sql_memory, cache.dir("spill"));
        let org = fg_store::auth::registry::org_of(name).to_string();
        sql.serve_projects(Arc::new(Siblings {
            node: Arc::downgrade(self),
            org,
        }));
        let sql = Arc::new(sql);
        let pool = crate::pool::JobPool::new(self.clone(), name);
        let (dial, workers): (Arc<dyn Dial>, Arc<dyn WorkerPool>) = (self.clone(), pool.clone());
        let runtime = NodeRuntime::new(
            tables.clone(),
            sql.clone(),
            workers,
            self.memory.clone(),
            self.opts.config.clone(),
            dial,
        );
        runtime.join(self.id.clone());
        let disk_cached: Arc<Mutex<HashSet<String>>> = Arc::default();
        let (be_link, be_store, be_tables, be_blobs, be_dc) = (
            link.clone(),
            store.clone(),
            tables.clone(),
            blobs.clone(),
            disk_cached.clone(),
        );
        runtime.set_before_end(Arc::new(move |job, generation, node| {
            let (link, store, tables, blobs, dc) = (
                be_link.clone(),
                be_store.clone(),
                be_tables.clone(),
                be_blobs.clone(),
                be_dc.clone(),
            );
            async move {
                link.flush_progress(&job, generation, &node).await;
                let kept_tables: Vec<String> = dc.lock().iter().cloned().collect();
                for t in kept_tables {
                    sync_disk_cache(&store, &tables, &blobs, &link, &t, None).await;
                }
            }
            .boxed()
        }));
        let actors = runtime.actors().clone();
        let p = Arc::new(ProjectNode {
            name: name.to_string(),
            store,
            tables,
            blobs,
            blobs_version: AtomicU64::new(0),
            blobs_refreshing: std::sync::atomic::AtomicBool::new(false),
            blobs_refresh_dirty: std::sync::atomic::AtomicBool::new(false),
            sql,
            link,
            runtime,
            pool,
            actors,
            refs,
            disk_cached,
            disk_sync: Arc::default(),
        });
        projects.insert(name.to_string(), p.clone());
        Ok(p)
    }

    /// Every second, per held lease, `Progress` on the uplink; also the liveness signal.
    fn progress_every(self: Arc<Self>) {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(PROGRESS_EVERY).await;
                let projects: Vec<Arc<ProjectNode>> =
                    self.projects.lock().await.values().cloned().collect();
                for j in self.jobs.all() {
                    if j.remote {
                        continue;
                    }
                    // Keep sending liveness Progress until `JobDone` removes `j`, even after
                    // `lease_active` turns false while the coordinator commits the final Publish.
                    let gen_id = j
                        .generation()
                        .or_else(|| j.lease.lock().as_ref().map(|(s, _)| s.generation));
                    let (Some(generation), Some(pn)) = (
                        gen_id,
                        projects.iter().find(|p| p.name == j.project),
                    ) else {
                        continue;
                    };
                    self.link.up(Message::Progress {
                        env: Env {
                            pipe: 0,
                            key: 0,
                            from: 0,
                        },
                        job: j.job.clone(),
                        generation,
                        node: self.id.clone(),
                        ops: pn.link.latest_progress(&j.job, generation),
                        edges_down: pn.runtime.edges_down(&j.job, generation),
                        units_left: pn.runtime.units_left(&j.job, generation),
                    });
                }
            }
        });
    }

    /// Probes the roots asked about each `FG_STORE_PROBE_MS`, reporting changes.
    fn watch_stores(self: Arc<Self>, uris: Vec<String>) {
        let ms = std::env::var("FG_STORE_PROBE_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(STORE_PROBE_MS);
        tokio::spawn(async move {
            self.stores
                .lock()
                .await
                .extend(uris.into_iter().map(|u| (u, Value::Null)));
            loop {
                let uris: Vec<String> = self.stores.lock().await.keys().cloned().collect();
                let mut changed = serde_json::Map::new();
                for u in uris {
                    let seen = self.see_store(&u).await;
                    if self
                        .stores
                        .lock()
                        .await
                        .insert(u.clone(), seen.clone())
                        .as_ref()
                        != Some(&seen)
                    {
                        changed.insert(u, seen);
                    }
                }
                if !changed.is_empty()
                    && let Err(e) = self
                        .link
                        .call("stores", json!({"node": self.id, "seen": changed}), None)
                        .await
                {
                    tracing::warn!("reporting store roots: {e}");
                }
                tokio::time::sleep(Duration::from_millis(ms)).await;
            }
        });
    }

    async fn probe_stores(
        &self,
        uris: Vec<String>,
        credentials: BTreeMap<String, BTreeMap<String, String>>,
    ) -> Value {
        if !credentials.is_empty() {
            let mut cache = self.store_creds.lock();
            for (u, opts) in credentials {
                cache.insert(u.trim_end_matches('/').to_string(), opts);
            }
        }
        let mut out = serde_json::Map::new();
        for u in uris {
            let seen = self.see_store(&u).await;
            self.stores.lock().await.insert(u.clone(), seen.clone());
            out.insert(u, seen);
        }
        Value::Object(out)
    }

    /// `{"id": store_id}` or `{"unseen": why}`.
    // plan gap: fg-store has no `Store::see`: this opens the root and reads its `store_id`;
    // a local root that does not exist is unseen (`Store::open` would create it).
    async fn see_store(&self, uri: &str) -> Value {
        let local = !uri.contains("://") || uri.starts_with("file://");
        if local && !Path::new(uri.trim_start_matches("file://")).exists() {
            return json!({"unseen": format!("{uri} does not exist on this machine")});
        }
        let creds = self
            .store_creds
            .lock()
            .get(uri.trim_end_matches('/'))
            .cloned()
            .map(|opts| fg_store::Credentials::new(Arc::new(fg_store::credentials::Fixed(opts))));
        match async {
            fg_store::Store::open(uri, creds.as_ref(), self.cache.clone())
                .await?
                .store_id()
                .await
        }
        .await
        {
            Ok(id) => json!({"id": id}),
            Err(why) => json!({"unseen": why.to_string()}),
        }
    }

    fn follow_version(self: Arc<Self>) {
        use fg_core::update::{VERSION, update_to};
        tokio::spawn(async move {
            let mut failed: Option<(String, Instant)> = None;
            loop {
                tokio::time::sleep(UPDATE_POLL).await;
                let Ok((r, _)) = self
                    .link
                    .call("update", json!({"node": self.id}), None)
                    .await
                else {
                    continue;
                };
                let Some(v) = r["version"]
                    .as_str()
                    .filter(|v| *v != VERSION)
                    .map(str::to_string)
                else {
                    continue;
                };
                let retry = failed
                    .as_ref()
                    .is_none_or(|(f, at)| *f != v || at.elapsed() >= UPDATE_RETRY);
                if !retry || r["now"] != true || !self.jobs.all().is_empty() {
                    continue;
                }
                tracing::info!("the cluster runs fieldgraph {v}, this node {VERSION}: updating");
                self.stop_idle_processes();
                let version = v.clone();
                let e = match tokio::task::spawn_blocking(move || update_to(&version)).await {
                    Ok(Ok(never)) => match never {},
                    Ok(Err(e)) => e,
                    Err(e) => Error::Worker(e.to_string()),
                };
                tracing::error!("staying on fieldgraph {VERSION}: {e}");
                failed = Some((v, Instant::now()));
            }
        });
    }

    fn sweep_disk_every(self: Arc<Self>) {
        tokio::spawn(async move {
            loop {
                if let Err(e) = self.cache.sweep().await {
                    tracing::warn!("disk cache sweep: {e}");
                }
                let projects: Vec<Arc<ProjectNode>> =
                    self.projects.lock().await.values().cloned().collect();
                for pn in projects {
                    if let Err(e) = pn.store.cache.sweep().await {
                        tracing::warn!("disk cache sweep of {}: {e}", pn.name);
                    }
                }
                let (units, root) = (self.machine_units(), self.opts.cache_root.clone());
                let _ = tokio::task::spawn_blocking(move || {
                    match crate::budget::disk_shortfall(&root) {
                        0 => Vec::new(),
                        need => crate::budget::free_up(units, need, std::time::SystemTime::now()),
                    }
                })
                .await;
                tokio::time::sleep(SWEEP_EVERY).await;
            }
        });
    }

    /// Envs, images and unpacked bundles, with what holds them (kept N/node/disk.rs:84-158).
    fn machine_units(&self) -> Vec<crate::budget::Unit> {
        use crate::budget::{Hold, Unit, entries, touch, used};
        let in_use: Vec<PathBuf> = self
            .procs
            .lock()
            .values()
            .flat_map(|p| p.uses.lock().clone())
            .collect();
        let bundles: HashSet<String> = self
            .jobs
            .all()
            .iter()
            .map(|j| j.plan.bundle.to_hex())
            .collect();
        // The machine cache is shared by every node of the machine: mark what is used now.
        in_use.iter().for_each(|u| touch(u));
        let root = &self.opts.cache_root;
        let mut paths = entries(&self.opts.run_dir.join("bundles"));
        paths.extend(
            entries(&root.join("envs"))
                .into_iter()
                .chain(entries(&root.join("images"))),
        );
        paths.extend(
            entries(&root.join("projects"))
                .iter()
                .flat_map(|p| entries(&p.join("envs"))),
        );
        // An env or image still being built has no ready marker yet.
        let building = |p: &Path| {
            p.starts_with(root) && !p.join(".fg-ready").exists() && !p.join("rootfs").exists()
        };
        let running = |p: &Path| {
            p.file_name()
                .is_some_and(|n| bundles.contains(&*n.to_string_lossy()))
        };
        let pinned =
            |p: &Path| in_use.iter().any(|u| u.starts_with(p)) || running(p) || building(p);
        paths
            .into_iter()
            .map(|path| Unit {
                used: used(&path),
                hold: if pinned(&path) {
                    Hold::Pinned
                } else {
                    Hold::Cache
                },
                path,
            })
            .collect()
    }

    /// How long a project's processes stay after a job ends: none after an actor's job.
    pub(crate) fn idle_after(&self, graph: &GraphSpec) -> Duration {
        if graph.actor().is_some() {
            Duration::ZERO
        } else {
            self.opts.worker_idle
        }
    }
}

/// Opens `path_extra` path and `bulk_extra` bulk TCP connections into an existing session
/// in the background so multi-chunk frames and high-BDP streams bypass TCP IW10 slow start.
pub(crate) fn spawn_session_conns(
    peer: &Arc<Peer>,
    addr: fg_protocol::transport::Address,
    tls: Arc<rustls::ClientConfig>,
    base_hello: Message,
    session: String,
    path_extra: usize,
    bulk_extra: usize,
) {
    if peer.kind != fg_protocol::transport::TransportKind::Tcp {
        return;
    }
    let dials: Vec<(bool, Message)> = std::iter::repeat_n(false, path_extra)
        .chain(std::iter::repeat_n(true, bulk_extra))
        .map(|is_bulk| {
            let mut h = base_hello.clone();
            if let Message::Hello {
                session: s, bulk, ..
            } = &mut h
            {
                *s = Some(session.clone());
                *bulk = is_bulk;
            }
            (is_bulk, h)
        })
        .collect();
    if dials.is_empty() {
        return;
    }
    let weak = Arc::downgrade(peer);
    tokio::spawn(async move {
        use futures::StreamExt;
        let mut opening = futures::stream::iter(dials)
            .map(|(is_bulk, h)| {
                let (addr, tls, weak) = (addr.clone(), tls.clone(), weak.clone());
                async move {
                    if weak.upgrade().is_none_or(|p| p.is_closed()) {
                        return None;
                    }
                    Some((is_bulk, dial(&addr, h, Some(tls)).await))
                }
            })
            .buffer_unordered(32);
        let mut failures = 0usize;
        while let Some(item) = opening.next().await {
            let Some((is_bulk, r)) = item else {
                return;
            };
            let Some(peer) = weak.upgrade().filter(|p| !p.is_closed()) else {
                return;
            };
            match r {
                Ok((conn, _)) => {
                    failures = 0;
                    if is_bulk {
                        peer.add_bulk(conn);
                    } else {
                        peer.add_path(conn);
                    }
                }
                Err(_) => {
                    failures += 1;
                    if failures >= 4 {
                        return;
                    }
                }
            }
        }
    });
}

pub(crate) fn hello(
    opts: &NodeOptions,
    process_start: u64,
    listen: Option<String>,
    token: Option<String>,
    leases: Vec<LeaseReport>,
    graphs: Vec<Key>,
) -> Message {
    Message::Hello {
        process: std::process::id().to_string(),
        role: "node".into(),
        project: String::new(),
        worker: None,
        ops: vec![],
        language: "rust".into(),
        resources: opts.resources.clone(),
        transports: vec![],
        host: opts.host.clone(),
        labels: opts.labels.clone(),
        listen,
        token,
        code: Default::default(),
        graphs,
        protocol: PROTOCOL,
        process_start,
        leases,
        session: None,
        bulk: false,
    }
}

/// Per GPU `{index, memory_total, memory_free}` from one nvidia-smi run; empty without it.
fn gpus() -> Vec<fg_protocol::GpuDevice> {
    let args = [
        "--query-gpu=index,memory.total,memory.free",
        "--format=csv,noheader,nounits",
    ];
    let Ok(out) = std::process::Command::new("nvidia-smi").args(args).output() else {
        return vec![];
    };
    let gpu = |l: &str| {
        let mut f = l.split(',').map(|s| s.trim().parse::<u64>().ok());
        let (index, total, free) = (f.next()??, f.next()??, f.next()??);
        Some(fg_protocol::GpuDevice {
            index: index as u32,
            memory_total: total << 20,
            memory_free: free << 20,
        })
    };
    if out.status.success() {
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter_map(gpu)
            .collect()
    } else {
        vec![]
    }
}

/// The Python version and the `sys.path` overlay of `python`.
fn overlay_paths(python: &Path) -> Result<(Vec<PathBuf>, String)> {
    let code = "import os, sys, fieldgraph, pyarrow\nprint('%d.%d' % sys.version_info[:2])\nprint(os.path.dirname(os.path.dirname(fieldgraph.__file__)))\nprint(os.path.dirname(os.path.dirname(pyarrow.__file__)))";
    let out = std::process::Command::new(python)
        .args(["-c", code])
        .output()?;
    if !out.status.success() {
        let why = String::from_utf8_lossy(&out.stderr);
        let p = python.display();
        return Err(Error::Worker(format!(
            "{p} cannot import fieldgraph (set FG_PYTHON to the Python that has it): {why}"
        )));
    }
    let out = String::from_utf8_lossy(&out.stdout);
    let mut lines = out.lines();
    let version = lines.next().unwrap_or_default().to_string();
    Ok((lines.map(PathBuf::from).collect(), version))
}

/// The name peers dial this node's data port by: the bound address, or the host name.
fn public_host(listen: &str) -> Result<String> {
    let host = listen
        .rsplit_once(':')
        .map_or(listen, |(h, _)| h)
        .trim_start_matches('[')
        .trim_end_matches(']');
    match host.parse::<std::net::IpAddr>() {
        Ok(ip) if ip.is_unspecified() => hostname(),
        _ => Ok(host.to_string()),
    }
}

/// `f()` once it is Some, checked again on each `notify` wake, for up to `timeout`.
async fn wait_until<T>(notify: &Notify, timeout: Duration, f: impl Fn() -> Option<T>) -> Option<T> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let wake = notify.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        if let Some(v) = f() {
            return Some(v);
        }
        tokio::time::timeout_at(deadline, wake).await.ok()?;
    }
}

fn saved_join(run_dir: &Path) -> Option<Value> {
    serde_json::from_slice(&std::fs::read(run_dir.join("identity.json")).ok()?).ok()
}

fn save_identity(run_dir: &Path, node: &str, id: &Identity) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let path = run_dir.join("identity.json");
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    let text = json!({"node": node, "cert": id.cert_pem, "key": id.key_pem}).to_string();
    Ok(std::io::Write::write_all(&mut f, text.as_bytes())?)
}

/// Make this process the kernel's last choice under memory pressure.
fn lower_oom_score() {
    let _ = ["-800", "0"]
        .iter()
        .any(|s| std::fs::write("/proc/self/oom_score_adj", s).is_ok());
}

pub(crate) fn buffers(limit: u64, workers: u64) -> u64 {
    let headroom = fg_core::headroom(limit as usize) as u64;
    limit
        .saturating_sub(workers)
        .saturating_sub(headroom)
        .max(fg_core::MIN_BUFFERS)
}

fn disk_cache_limit() -> Result<u64> {
    std::env::var("FG_DISK_CACHE").map_or(Ok(DISK_CACHE), |v| fg_core::parse_size(&v))
}

/// The graph hashes cached on disk, for `Hello.graphs` (spec 6.37).
fn cached_graphs(cache: &fg_store::BlockCache) -> Vec<Key> {
    let Ok(dir) = std::fs::read_dir(cache.dir("graphs")) else {
        return vec![];
    };
    dir.flatten()
        .filter_map(|e| Key::from_hex(e.file_name().to_string_lossy().strip_suffix(".json")?))
        .collect()
}

fn coordinator_start(peer: &Peer) -> u64 {
    match &peer.hello {
        Message::Hello { process_start, .. } => *process_start,
        _ => 0,
    }
}

/// fg-protocol's `random_u64` is crate-private.
pub(crate) fn random_u64() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos()),
    );
    h.finish()
}

/// Ensures every data file of `table` (`disk_cache=True`) is in the local `BlockCache` and
/// Coalesces `sync_disk_cache` per table off the coordinator control loop so R2 scans never
/// stall incoming control frames or heartbeat acks.
fn schedule_disk_sync(pn: &Arc<ProjectNode>, table: String, version: u64) {
    {
        let mut sync = pn.disk_sync.lock();
        if let Some(pending) = sync.get_mut(&table) {
            *pending = Some(pending.map_or(version, |v| v.max(version)));
            return;
        }
        sync.insert(table.clone(), None);
    }
    let pn = pn.clone();
    tokio::spawn(async move {
        let mut cur = version;
        loop {
            sync_disk_cache(&pn.store, &pn.tables, &pn.blobs, &pn.link, &table, Some(cur)).await;
            let next = {
                let mut sync = pn.disk_sync.lock();
                match sync.get_mut(&table).and_then(Option::take) {
                    Some(v) => Some(v),
                    None => {
                        sync.remove(&table);
                        None
                    }
                }
            };
            match next {
                Some(v) => cur = v,
                None => break,
            }
        }
    });
}

/// Fills the local disk cache with all data files of a `disk_cache=True` table and
/// marks any blob hashes its rows reference as kept across jobs.
async fn sync_disk_cache(
    store: &fg_store::Store,
    tables: &fg_store::Tables,
    blobs: &fg_store::Blobs,
    link: &CoordLink,
    table: &str,
    version: Option<u64>,
) {
    use futures::TryStreamExt;

    if table.starts_with("cache:") {
        return;
    }

    let ds = if let Some(v) = version
        && let Some(h) = tables.held(table).filter(|h| h.version == v)
    {
        h.dataset
    } else {
        let at = version.map(VersionRef::Version);
        let Ok((head, body)) = ControlPlane::head(link, table, at.as_ref()).await else {
            return;
        };
        if head.version == 0 {
            return;
        }
        let Ok(ds) = tables.open(table, &head, &body).await else {
            return;
        };
        ds
    };
    let rel = if let Some(op) = table.strip_prefix("cache:") {
        format!("cache/{op}.lance")
    } else {
        format!("tables/{table}.lance")
    };
    if store.local.is_none() {
        let block = fg_store::disk::BLOCK;
        for frag in ds.manifest().fragments.iter() {
            for df in &frag.files {
                let size = df.file_size_bytes.get().map(|n| n.get()).unwrap_or(0);
                if size == 0 {
                    continue;
                }
                let obj = store.path(&format!("{rel}/data/{}", df.path));
                if store.cache.has_range(obj.as_ref(), &(0..size)) {
                    continue;
                }
                store.cache.know_size(obj.as_ref(), size);
                let mut at = 0u64;
                while at < size {
                    let end = (at + block).min(size);
                    if let Err(e) = store.get_range(&obj, at..end).await {
                        tracing::debug!("disk cache fill {obj}: {e}");
                        break;
                    }
                    at = end;
                }
            }
        }
    }
    let arrow_schema = arrow::datatypes::Schema::from(ds.schema());
    let blob_cols: Vec<String> = arrow_schema
        .fields()
        .iter()
        .filter(|f| !f.name().starts_with('_') && fg_store::refs::has_blob_fields(f))
        .map(|f| f.name().clone())
        .collect();
    if blob_cols.is_empty() {
        return;
    }
    let mut scan = ds.scan();
    if scan.project(&blob_cols).is_err() {
        return;
    }
    let Ok(mut stream) = scan.try_into_stream().await else {
        return;
    };
    let mut keys = Vec::new();
    while let Ok(Some(batch)) = stream.try_next().await {
        fg_store::refs::batch_blobs(&batch, &mut keys);
    }
    if !keys.is_empty() {
        blobs.keep(&keys);
    }
}

/// Marks cached call-value IPC blobs (`Value` / `Reduce` outputs) and any blobs they
/// reference as kept across jobs so `release_transient` never drops them.
fn keep_cached_value_blobs(store: &fg_store::Store, blobs: &fg_store::Blobs) {
    use std::io::Read;

    let graphs = store.cache.dir("graphs");
    let dir = graphs
        .parent()
        .map(|p| p.join("blobs"))
        .unwrap_or_else(|| graphs.join("blobs"));
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return;
    };
    let mut keep = Vec::new();
    for e in entries.flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') {
            continue;
        }
        let Some(key) = Key::from_hex(&name) else {
            continue;
        };
        let Ok(meta) = e.metadata() else { continue };
        if !meta.is_file() || meta.len() < 8 || meta.len() > fg_store::blobs::INLINE_BLOB {
            continue;
        }
        let path = e.path();
        let Ok(mut f) = std::fs::File::open(&path) else {
            continue;
        };
        let mut magic = [0u8; 4];
        if f.read_exact(&mut magic).is_err() || magic != [0xff, 0xff, 0xff, 0xff] {
            continue;
        }
        let Ok(bytes) = std::fs::read(&path) else {
            continue;
        };
        if let Ok(batch) = fg_protocol::ipc_decode(arrow::buffer::Buffer::from_vec(bytes))
            && batch.num_rows() == 1
            && batch.num_columns() == 1
            && batch.schema().field(0).name() == "value"
        {
            keep.push(key);
            fg_store::refs::batch_blobs(&batch, &mut keep);
        }
    }
    if !keep.is_empty() {
        blobs.keep(&keep);
    }
}

/// Routes one frame from the coordinator `incoming` loop without awaiting control handlers inline:
/// `NodeLink::accept` (which triggers `Message::Ack`) and `Message::Published` run immediately,
/// while control work is queued onto the bounded `control_tx` to execute sequentially in FIFO order.
async fn dispatch_incoming_frame(
    link: &NodeLink,
    control_tx: &mpsc::Sender<ControlWork>,
    epoch: u64,
    frame: Frame,
    on_request: impl FnOnce(u64, String, Value),
) {
    match &frame.message {
        Message::Cancel { env: None, .. } => {
            let _ = control_tx
                .send(ControlWork::Control {
                    epoch,
                    frame: Box::new(frame),
                })
                .await;
        }
        m @ (Message::Lease { .. }
        | Message::Peers { .. }
        | Message::Cancel { .. }
        | Message::JobDone { .. }
        | Message::Committed { .. }
        | Message::SecretRevoked { .. }
        | Message::Shrink { .. }) => {
            let env = m.env().expect("node-control messages have an env");
            let bytes = frame
                .body
                .as_ref()
                .map_or(0, |b| b.get_array_memory_size() as u64);
            for f in link.accept(env, frame, bytes) {
                let _ = control_tx
                    .send(ControlWork::Control {
                        epoch,
                        frame: Box::new(f),
                    })
                    .await;
            }
        }
        Message::IndexPages {
            project,
            table,
            pages,
        } => match frame.body.clone().map(Body::from_batch).transpose() {
            Ok(b) => {
                // Advisory cache pre-warm: drop if the bounded control queue is full rather than
                // stalling ACKs or Published delivery.
                let _ = control_tx.try_send(ControlWork::IndexPages {
                    project: project.clone(),
                    table: table.clone(),
                    pages: pages.clone(),
                    body: b.unwrap_or_else(Body::empty),
                });
            }
            Err(e) => tracing::warn!("IndexPages: {e}"),
        },
        Message::Published { pipe, key, ack } => {
            if let Some(l) = link
                .publish_links
                .lock()
                .get(pipe)
                .and_then(Weak::upgrade)
            {
                l.published(*key, Ok(ack.clone()));
            }
        }
        Message::Error {
            seq: 0,
            ids: Some(ids),
            ..
        } if ids.len() >= 2 => {
            if let (Ok(pipe), Ok(key), Some(err)) = (
                ids[0].parse::<u64>(),
                ids[1].parse::<u64>(),
                frame.message.as_error(),
            ) && let Some(l) = link
                .publish_links
                .lock()
                .get(&pipe)
                .and_then(Weak::upgrade)
            {
                l.published(key, Err(err));
            }
        }
        Message::Request {
            seq, method, args, ..
        } => {
            let (seq, method, args) = (
                *seq,
                method.clone(),
                parse_args::<Value>(args).unwrap_or_default(),
            );
            on_request(seq, method, args);
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peers_dial_the_bound_address_or_the_host_name() {
        assert_eq!(public_host("10.0.0.7:0").unwrap(), "10.0.0.7");
        assert_eq!(public_host("[fd00::7]:9000").unwrap(), "fd00::7");
        assert_eq!(public_host("gpu-3:0").unwrap(), "gpu-3");
        assert_eq!(public_host("0.0.0.0:0").unwrap(), hostname().unwrap());
        assert_eq!(public_host("[::]:0").unwrap(), hostname().unwrap());
    }

    #[test]
    fn buffers_never_drop_under_the_floor() {
        assert_eq!(buffers(0, 0), fg_core::MIN_BUFFERS);
        assert!(buffers(64 << 30, 1 << 30) < 64 << 30);
    }

    #[test]
    fn a_revoked_secret_is_not_set_and_an_ungranted_one_not_granted() {
        let plan = json!({
            "job_id": "job-1", "listed": [], "live_tables": [], "fixed": {}, "recipes": {},
            "refresh": [], "limit": null, "follow": false, "bundle": "00".repeat(32)
        });
        let j = JobState {
            project: "o.p".into(),
            job: "job-1".into(),
            plan: Arc::new(serde_json::from_value(plan).unwrap()),
            graph: Arc::new(GraphSpec {
                ops: vec![],
                nodes: vec![],
                tables: vec![],
                workers: vec![],
            }),
            lease: Mutex::new(None),
            lease_active: std::sync::atomic::AtomicBool::new(false),
            cancelled: watch::channel(false).0,
            specs: vec![],
            secrets: Mutex::new(BTreeMap::from([
                ("HF".to_string(), None),
                ("K".to_string(), Some("v".into())),
            ])),
            resolved_values: Mutex::new(BTreeMap::new()),
            remote: false,
        };
        assert_eq!(j.secret("K").unwrap(), "v");
        assert!(
            j.secret("HF")
                .unwrap_err()
                .to_string()
                .contains("is not set")
        );
        assert!(
            j.secret("X")
                .unwrap_err()
                .to_string()
                .contains("not granted")
        );
    }

    #[tokio::test]
    async fn slow_control_handling_preserves_order_without_blocking_ack_or_published() {
        use fg_protocol::transport::{Conn, TransportKind};
        use fg_protocol::{Env, Message, PipeSend, Publish, PublishAck};

        let hello = Message::Hello {
            process: "test".into(),
            role: "node".into(),
            project: String::new(),
            worker: None,
            ops: vec![],
            language: "rust".into(),
            resources: fg_protocol::Resources::default(),
            transports: vec![],
            host: String::new(),
            labels: vec![],
            listen: None,
            token: None,
            code: Default::default(),
            graphs: vec![],
            protocol: fg_protocol::PROTOCOL,
            process_start: 1,
            leases: vec![],
            session: None,
            bulk: false,
        };
        let (c, s) = tokio::io::duplex(256 << 10);
        let (coord_peer, mut coord_in) = Peer::start(
            vec![Conn::over_stream(s, TransportKind::Tcp)],
            hello.clone(),
        );
        let (node_peer, mut node_in) =
            Peer::start(vec![Conn::over_stream(c, TransportKind::Tcp)], hello);

        let link = NodeLink::new(1, node_peer.clone(), 1);
        let pub_pipe_id = 77u64;
        let pub_link = Arc::new(PublishLink::with_pipe(node_peer.clone(), pub_pipe_id));
        link.publish_links
            .lock()
            .insert(pub_pipe_id, Arc::downgrade(&pub_link));

        let (control_tx, mut control_rx) = mpsc::channel::<ControlWork>(CONTROL_QUEUE_CAP);
        assert_eq!(control_tx.capacity(), CONTROL_QUEUE_CAP);
        let first_started = Arc::new(Notify::new());
        let release_first = Arc::new(Notify::new());
        let all_done = Arc::new(Notify::new());
        let processed: Arc<Mutex<Vec<u64>>> = Arc::default();

        let (fs, rf, done_n, proc_log) = (
            first_started.clone(),
            release_first.clone(),
            all_done.clone(),
            processed.clone(),
        );
        let ctrl_task = tokio::spawn(async move {
            while let Some(item) = control_rx.recv().await {
                if let ControlWork::Control { frame, .. } = item {
                    let key = frame.message.env().map_or(0, |e| e.key);
                    if key == 1 {
                        fs.notify_one();
                        rf.notified().await;
                    }
                    let mut log = proc_log.lock();
                    log.push(key);
                    if log.len() == 3 {
                        done_n.notify_one();
                    }
                }
            }
        });

        let link_in = link.clone();
        let ctx_in = control_tx.clone();
        let recv_task = tokio::spawn(async move {
            while let Some(frame) = node_in.recv().await {
                dispatch_incoming_frame(&link_in, &ctx_in, 0, frame, |_, _, _| {}).await;
            }
        });

        let ctrl_pipe = 55u64;
        let mut acked = coord_peer.acked(ctrl_pipe);
        for key in 1..=3u64 {
            coord_peer
                .send_message(Message::JobDone {
                    env: Env {
                        pipe: ctrl_pipe,
                        key,
                        from: 1,
                    },
                    job: format!("job-{key}"),
                })
                .await
                .unwrap();
        }
        tokio::time::timeout(Duration::from_secs(2), first_started.notified())
            .await
            .expect("first control frame must start");

        // While control frame 1 is blocked, frames 2 & 3 must still be ACKed promptly.
        tokio::time::timeout(Duration::from_secs(2), acked.wait_for(|&k| k >= 3))
            .await
            .expect("control ACKs must not block behind slow control handling")
            .unwrap();

        // While control frame 1 is still blocked, Message::Published must still deliver immediately.
        let req = crate::execution::publish::PublishReq {
            publish: Publish {
                job: "job-pub".into(),
                generation: 1,
                node: "n".into(),
                parts: vec![],
                ranges: vec![],
                calls: vec![],
                covered: vec![],
                first_errors: vec![],
                lease_done: false,
                now: true,
                error: None,
                shrunk: None,
            },
            inline: Arc::new(vec![]),
            body: Arc::new(Body::empty()),
            spilled: None,
        };
        let pl = pub_link.clone();
        let send_fut = tokio::spawn(async move { pl.send(42, &req).await });
        let got = tokio::time::timeout(Duration::from_secs(2), coord_in.recv())
            .await
            .expect("coordinator must receive Publish")
            .expect("coord incoming open");
        let Message::Publish { env, .. } = got.message else {
            panic!("expected Publish");
        };
        assert_eq!((env.pipe, env.key), (pub_pipe_id, 42));
        coord_peer
            .send_message(Message::Published {
                pipe: env.pipe,
                key: env.key,
                ack: PublishAck {
                    versions: vec![Some(7)],
                    budget_full: false,
                    errors: vec![None],
                },
            })
            .await
            .unwrap();
        let ack = tokio::time::timeout(Duration::from_secs(2), send_fut)
            .await
            .expect("Published reply must not block behind slow control handling")
            .unwrap()
            .unwrap();
        assert_eq!(ack.versions, vec![Some(7)]);

        // Control frames 2 & 3 must not have run out of order before frame 1 finished.
        assert!(
            processed.lock().is_empty(),
            "control frames must stay strictly ordered behind frame 1"
        );

        release_first.notify_one();
        tokio::time::timeout(Duration::from_secs(2), all_done.notified())
            .await
            .expect("all control frames must drain");
        assert_eq!(*processed.lock(), vec![1, 2, 3]);

        drop(control_tx);
        coord_peer.close().await;
        node_peer.close().await;
        let _ = recv_task.await;
        let _ = ctrl_task.await;
    }
}
