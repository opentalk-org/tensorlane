//! `fg node`: one node runtime per machine. It joins the coordinator, starts the worker
//! processes placed on this machine (in its deployment mode) and restarts crashed ones,
//! runs the jobs leased to it with `fg-execution`, and relays batches for peers whose
//! jobs use workers placed here.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fg_auth::Policy;
use fg_catalog::{Catalog, WorkerRow, WorkerStatus, now_micros};
use fg_core::{Config, Error, PartitionRange, Result};
use fg_execution::{Inbox, LogLine, Msg, NodeRuntime, Outlet, SplitSide, StreamFeed};
use fg_jobs::{DEFAULT_WORKER, identity_from, parse_memory, policy_rejects, worker_specs};
use fg_protocol::{
    CallRecord, CodeRef, CommitRecord, ControlPlane, Frame, JobPlan, Message, Placement, Progress,
    Resources, WorkerSpec,
};
use fg_sql::SqlEngine;
use fg_store::{CredentialSource, Credentials, Store, StoreOptions};
use fg_tables::{DIFF_ROWS, Diff, Tables};
use fg_transport::tls::{ClientAuth, Identity, client_config, hostname, server_config};
use fg_transport::{Address, Conn, Incoming, Listener, Peer, dial};
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::commit_log::{JobLog, LeaseEnd, NodeLog};
use crate::launch::{
    Launch, Mode, cgroup_wrapper, docker_create, docker_image, k3s_pod, oom_score_wrapper,
};
use crate::pool::JobPool;
use crate::{bundle, env};

mod actors;

/// How often a node asks the coordinator whether to update, and how long it waits before
/// trying a failed update again.
const UPDATE_POLL: Duration = Duration::from_secs(5);
const UPDATE_RETRY: Duration = Duration::from_secs(600);

/// How long a stopped worker process has to run its instances' `close()` and exit.
const STOP_GRACE: Duration = Duration::from_secs(30);
/// Requests and fetches of one worker connection answered at once; past it, the connection
/// stops reading its frames.
const WORKER_REQUESTS: usize = 64;

/// The variables that size BLAS, OpenMP (torch), Rayon (tokenizers) and polars thread pools.
const THREAD_VARS: [&str; 7] = [
    "OMP_NUM_THREADS",
    "MKL_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    "NUMEXPR_NUM_THREADS",
    "VECLIB_MAXIMUM_THREADS",
    "RAYON_NUM_THREADS",
    "POLARS_MAX_THREADS",
];

pub struct NodeOptions {
    pub coordinator: Address,
    pub mode: Mode,
    /// This machine's host id: workers on the same host id use local transports.
    pub host: String,
    pub labels: Vec<String>,
    /// Bind address of the data port peers dial (TCP with mutual TLS).
    pub listen: String,
    /// Sockets, unpacked bundles, spill files.
    pub run_dir: PathBuf,
    pub cache_root: PathBuf,
    /// The Python with `fieldgraph` installed; workers without an env run it.
    pub python: PathBuf,
    pub ca_pem: String,
    pub token: Option<String>,
    /// What this host accepts (`fg node --policy`): its workers then run code from the
    /// node's own env only, never from a client's bundle.
    pub policy: Option<Policy>,
    pub resources: Resources,
    pub config: Config,
    /// Worker processes of a project with no job here stop after this long.
    pub worker_idle: Duration,
}

/// A job id and an op name.
pub(crate) type JobOp = (String, String);

/// One worker process slot: `index` of worker `worker` of `project` on this machine.
pub(crate) struct Proc {
    pub id: String,
    pub project: String,
    pub worker: String,
    pub spec: Mutex<WorkerSpec>,
    pub token: String,
    pub pid: AtomicU32,
    pub peer: Mutex<Option<Arc<Peer>>>,
    pub busy: AtomicBool,
    /// Lines the process logged, by job and op, until a request of that op takes them.
    pub logs: Arc<Mutex<Vec<(JobOp, LogLine)>>>,
    /// Jobs this process received `Assign` for.
    pub assigned: Mutex<HashSet<String>>,
    /// Still wanted: a crash restarts it.
    pub wanted: AtomicBool,
    pub hand_started: bool,
    /// Bytes of the node limit this process holds while it runs (its `memory=`).
    pub admitted: AtomicU64,
    /// The jobs of the calls running here, one entry per call: a batch until its reply, a
    /// generator call until it ends. A cancel of one of them stops the process.
    pub running: Mutex<Vec<String>>,
    /// How the last process of this slot ended: its pid, and its peak memory when its scope
    /// was killed by the memory limit. Set by the supervisor before the slot restarts.
    pub exit: tokio::sync::watch::Sender<Option<(u32, Option<u64>)>>,
    /// Stream parameters of the calls running here, by call (the `seq` of their `Batch`).
    pub feeds: Mutex<HashMap<u64, Arc<dyn StreamFeed>>>,
    /// Generator calls running in this process.
    pub calls: AtomicU32,
    /// What the process announced in `Hello`: the ops it serves, if it named them (a worker
    /// in another language), and the version of the code serving each.
    pub declared: Mutex<Declared>,
    /// It ran a call of a class op: it holds a loaded instance until it exits.
    pub holds_instance: AtomicBool,
}

#[derive(Clone, Default)]
pub(crate) struct Declared {
    pub ops: Vec<String>,
    pub code: std::collections::BTreeMap<String, String>,
}

impl Declared {
    /// The code version the process runs `op` with, if it runs `op`: a Python process (no
    /// `ops`) runs each op of its worker with none.
    pub fn runs(&self, op: &str) -> Option<Option<&str>> {
        if self.ops.is_empty() {
            return Some(None);
        }
        self.ops
            .iter()
            .any(|o| o == op)
            .then(|| self.code.get(op).map(String::as_str))
    }
}

impl Proc {
    /// A call of `job` starts here.
    pub fn begin(&self, job: &str) {
        self.running.lock().unwrap().push(job.to_string());
    }

    /// A call of `job` that ran here ended.
    pub fn end(&self, job: &str) {
        let mut running = self.running.lock().unwrap();
        if let Some(i) = running.iter().position(|j| j == job) {
            running.swap_remove(i);
        }
    }

    pub fn runs_job(&self, job: &str) -> bool {
        self.running.lock().unwrap().iter().any(|j| j == job)
    }

    pub fn connected(&self) -> Option<Arc<Peer>> {
        self.peer.lock().unwrap().clone().filter(|p| !p.is_closed())
    }

    /// The lines logged so far by calls of op `of.1` in job `of.0`.
    pub fn take_logs(&self, of: &JobOp) -> Vec<LogLine> {
        let mut all = self.logs.lock().unwrap();
        let (mine, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut *all)
            .into_iter()
            .partition(|(k, _)| k == of);
        *all = rest;
        mine.into_iter().map(|(_, l)| l).collect()
    }
}

/// A job this node takes part in.
pub(crate) struct JobState {
    pub project: String,
    pub plan: JobPlan,
    pub generation: AtomicU64,
    /// It runs on this node whole (its home node, not split, no partition leases): the job
    /// a rejoin after a coordinator restart reports. A restarted coordinator does not know
    /// the leases of split and partitioned jobs and leases those again.
    whole: AtomicBool,
    /// This node asks the coordinator for partition leases of it. The loop ends when the
    /// coordinator has none left for it, or when a restarted coordinator no longer knows
    /// them; a lease of the job after that starts the loop again.
    leasing: AtomicBool,
    /// Where its workers run; the coordinator sends a new one when a machine holding some
    /// is lost.
    placement: Mutex<Vec<Placement>>,
    pub specs: Vec<WorkerSpec>,
    pub cancelled: AtomicBool,
    /// On the home node of a split job: the rows its partition leases push here.
    inbox: Option<Arc<Inbox>>,
    /// The code version each op is keyed by (`None`: none declared), fixed when the job
    /// first asks: only processes declaring it run the op's batches, so a worker that
    /// connects later never computes cells under another code's key.
    code: Mutex<HashMap<String, Option<String>>>,
}

impl JobState {
    pub fn placement(&self) -> Vec<Placement> {
        self.placement.lock().unwrap().clone()
    }

    /// The code version `op` is keyed by in this job, fixed at the first call from the
    /// processes connected then.
    pub fn code(&self, node: &NodeHost, op: &str) -> Result<Option<String>> {
        let mut code = self.code.lock().unwrap();
        if let Some(c) = code.get(op) {
            return Ok(c.clone());
        }
        let procs: Vec<Arc<Proc>> = node.procs.lock().unwrap().values().cloned().collect();
        let mut versions: Vec<String> = procs
            .iter()
            .filter(|p| p.project == self.project && p.connected().is_some())
            .filter_map(|p| {
                p.declared
                    .lock()
                    .unwrap()
                    .runs(op)
                    .flatten()
                    .map(str::to_string)
            })
            .collect();
        versions.sort();
        versions.dedup();
        if versions.len() > 1 {
            return Err(Error::Planning(format!(
                "op {op:?}: its workers declare different code versions {versions:?}; its key would depend on routing"
            )));
        }
        let c = versions.pop();
        code.insert(op.to_string(), c.clone());
        Ok(c)
    }

    /// Worker definitions that serve an op.
    pub fn workers_of(&self, op: &str) -> Vec<String> {
        self.specs
            .iter()
            .filter(|w| w.ops.iter().any(|o| o == op))
            .map(|w| w.name.clone())
            .collect()
    }
}

struct ProjectNode {
    tables: Arc<Tables>,
    catalog: Catalog,
    sql: Arc<SqlEngine>,
    store: Store,
    log: Arc<NodeLog>,
    /// The project's actors running here: where their calls go (design §3.11).
    actors: Arc<fg_execution::Actors>,
}

pub struct NodeHost {
    pub(crate) opts: NodeOptions,
    /// The organization it serves; `None` for an operator node, which serves every one.
    org: Option<String>,
    /// Memory for the buffered batches of every job on this node: the node limit less its
    /// worker processes' `memory=` and headroom (`rebudget`).
    memory: fg_core::Budget,
    /// The parent cgroup of its process workers (`launch::node_slice`).
    slice: Option<String>,
    pub(crate) id: String,
    identity: Identity,
    pub(crate) coord: Arc<CoordLink>,
    socket: PathBuf,
    projects: tokio::sync::Mutex<HashMap<String, Arc<ProjectNode>>>,
    /// Store roots the coordinator asked about, by URI, with what this node last saw
    /// there (`{"id": …}` or `{"unseen": why}`); probed again every `FG_STORE_PROBE_MS`.
    stores: tokio::sync::Mutex<BTreeMap<String, Value>>,
    pub(crate) procs: Mutex<BTreeMap<String, Arc<Proc>>>,
    pub(crate) jobs: Mutex<HashMap<String, Arc<JobState>>>,
    /// Woken when a job's lease arrives: a peer may relay its rows here first.
    job_added: Notify,
    pub(crate) peers: tokio::sync::Mutex<HashMap<String, Arc<Peer>>>,
    /// Woken when a worker process connects or becomes free.
    pub(crate) notify: Notify,
    overlay: Vec<PathBuf>,
    /// The version of `opts.python` (`3.12`).
    python: String,
    /// Calls relayed for peers: (peer, call) → the local process running it and its call.
    relayed: Mutex<HashMap<(String, u64), Relayed>>,
    /// Stream parameters of calls running on peers' processes, by (peer node, call): the
    /// peers read them over the connection this node dialed.
    pub(crate) peer_feeds: PeerFeeds,
    /// Per project, the hosts of peer nodes that sent batches here or answered ours: a blob
    /// those name is fetched from them before the object store (design §6).
    announcers: Mutex<HashMap<String, BTreeSet<String>>>,
}

pub(crate) type PeerFeeds = Arc<Mutex<HashMap<(String, u64), Arc<dyn StreamFeed>>>>;

/// A call a peer runs on a local process.
#[derive(Clone)]
struct Relayed {
    proc: Arc<Proc>,
    /// The call's seq on the process connection.
    call: u64,
    of: JobOp,
    hold: Hold,
}

/// Which of a project's processes `reap_later` stops.
#[derive(Clone, Copy)]
enum Reap {
    /// Those holding no class instance and running no call.
    Plain,
    All,
}

/// How a relayed call holds its process.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Hold {
    /// The process is busy until the call ends (a source).
    Busy,
    /// The process runs other calls alongside (a call that reads streams).
    Shared,
}

impl Relayed {
    fn release(&self, node: &NodeHost) {
        match self.hold {
            Hold::Busy => self.proc.busy.store(false, Ordering::SeqCst),
            Hold::Shared => {
                self.proc.calls.fetch_sub(1, Ordering::SeqCst);
                self.proc.end(&self.of.0);
                self.proc.feeds.lock().unwrap().remove(&self.call);
            }
        }
        node.notify.notify_waiters();
    }
}

/// The connection to the coordinator. While the coordinator is down, calls wait for the
/// node runtime to reconnect instead of failing: leased work goes on, and lease clocks
/// pause (design §7, coordinator outage).
pub(crate) struct CoordLink {
    peer: Mutex<Arc<Peer>>,
    replaced: Notify,
}

impl CoordLink {
    fn current(&self) -> Arc<Peer> {
        self.peer.lock().unwrap().clone()
    }

    fn replace(&self, peer: Arc<Peer>) {
        *self.peer.lock().unwrap() = peer;
        self.replaced.notify_waiters();
    }

    async fn reconnected(&self, old: &Arc<Peer>) {
        loop {
            let wake = self.replaced.notified();
            if !Arc::ptr_eq(&self.current(), old) {
                return;
            }
            wake.await;
        }
    }

    /// A request with a body, sent once: a commit that is not idempotent fails, rather
    /// than repeating, when the connection drops.
    pub(crate) async fn call_once(
        &self,
        method: &str,
        args: Value,
        body: Option<arrow::array::RecordBatch>,
    ) -> Result<Value> {
        let f = self.current().call_frame(method, args, body).await?;
        match f.message {
            Message::Reply { value, .. } => Ok(value),
            other => Err(Error::Protocol(format!(
                "{method}: unexpected {}",
                other.name()
            ))),
        }
    }

    /// A request to the coordinator; retried on the next connection when this one drops.
    /// Every coordinator call is idempotent (records are upserts, commits keyed by version).
    pub(crate) async fn call(&self, method: &str, args: Value) -> Result<Value> {
        loop {
            let peer = self.current();
            match peer.call(method, args.clone()).await {
                Err(_) if peer.is_closed() => self.reconnected(&peer).await,
                r => return r,
            }
        }
    }
}

/// The node's `Hello`. Only the coordinator, which checks it, ever gets the node's token.
fn hello(opts: &NodeOptions, listen: Option<String>, token: Option<String>) -> Message {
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
    }
}

/// Paths a worker in a uv env appends to `sys.path` to find the `fieldgraph` package and
/// its runtime dependencies from the node's own Python (the env's packages come first).
/// Dial the coordinator and join; a rejoin names the node's id and the jobs it runs.
async fn join_coordinator(
    opts: &NodeOptions,
    node: Option<&str>,
    jobs: Vec<(String, u64)>,
) -> Result<(Arc<Peer>, tokio::sync::mpsc::Receiver<Frame>, Value)> {
    let tls = client_config(&opts.ca_pem, saved_identity(&opts.run_dir).as_ref())?;
    let (conn, coord_hello) = dial(
        &opts.coordinator,
        hello(opts, None, opts.token.clone()),
        Some(tls),
    )
    .await?;
    let (coord, incoming) = Peer::start(conn, coord_hello);
    let joined = coord
        .call(
            "join",
            json!({
                "host": opts.host,
                "labels": opts.labels,
                "resources": opts.resources,
                "policy": opts.policy,
                "node": node,
                "jobs": jobs,
                "names": [public_host(&opts.listen)?],
                "memory": fg_core::machine_memory() as u64,
                "version": fg_jobs::update::VERSION,
            }),
        )
        .await?;
    Ok((coord, incoming, joined))
}

fn overlay_paths(python: &Path) -> Result<(Vec<PathBuf>, String)> {
    let out = std::process::Command::new(python)
        .args([
            "-c",
            "import os, sys, fieldgraph, pyarrow\nprint('%d.%d' % sys.version_info[:2])\nprint(os.path.dirname(os.path.dirname(fieldgraph.__file__)))\nprint(os.path.dirname(os.path.dirname(pyarrow.__file__)))",
        ])
        .output()
        .map_err(|e| Error::Worker(format!("running {}: {e}", python.display())))?;
    if !out.status.success() {
        return Err(Error::Worker(format!(
            "{} cannot import fieldgraph (set FG_PYTHON to the Python that has it): {}",
            python.display(),
            String::from_utf8_lossy(&out.stderr)
        )));
    }
    let out = String::from_utf8_lossy(&out.stdout);
    let mut lines = out.lines();
    let version = lines.next().unwrap_or_default().to_string();
    Ok((lines.map(PathBuf::from).collect(), version))
}

/// The name peers dial this node's data port by, and its certificate is valid for: the
/// address it binds, or the machine's host name when it binds every address.
fn public_host(listen: &str) -> Result<String> {
    let host = listen.rsplit_once(':').map_or(listen, |(h, _)| h);
    let host = host.trim_start_matches('[').trim_end_matches(']');
    match host.parse::<std::net::IpAddr>() {
        Ok(ip) if ip.is_unspecified() => hostname(),
        _ => Ok(host.to_string()),
    }
}

/// The certificate a node got when it last joined, kept in its run directory: it presents
/// it to the coordinator again, which checks it was issued to the node's token.
fn saved_identity(run_dir: &Path) -> Option<Identity> {
    identity_from(&saved_join(run_dir)?).ok()
}

/// The id the node last joined under: a restarted node joins under it again.
fn saved_node(run_dir: &Path) -> Option<String> {
    saved_join(run_dir)?["node"].as_str().map(str::to_string)
}

fn saved_join(run_dir: &Path) -> Option<Value> {
    serde_json::from_slice(&std::fs::read(run_dir.join("identity.json")).ok()?).ok()
}

fn save_identity(run_dir: &Path, node: &str, id: &Identity) -> Result<()> {
    let path = run_dir.join("identity.json");
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    std::io::Write::write_all(
        &mut opts.open(&path)?,
        json!({"node": node, "cert": id.cert_pem, "key": id.key_pem})
            .to_string()
            .as_bytes(),
    )?;
    Ok(())
}

/// Credentials of a client-owned store on a node: first the lease's, then fresh ones from
/// the coordinator (`store_credentials`) shortly before they expire.
struct LeasedCredentials {
    coord: Arc<CoordLink>,
    project: String,
    first: Mutex<Option<StoreOptions>>,
}

impl std::fmt::Debug for LeasedCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LeasedCredentials({})", self.project)
    }
}

impl CredentialSource for LeasedCredentials {
    fn fetch(&self) -> BoxFuture<'_, Result<StoreOptions>> {
        Box::pin(async move {
            if let Some(o) = self.first.lock().unwrap().take() {
                return Ok(o);
            }
            let v = self
                .coord
                .call("store_credentials", json!({"project": self.project}))
                .await?;
            serde_json::from_value(v).map_err(Error::protocol)
        })
    }
}

/// The projects SQL of one organization reads, opened on this node.
struct Siblings {
    node: std::sync::Weak<NodeHost>,
    org: String,
}

impl fg_sql::Projects for Siblings {
    fn engine<'a>(
        &'a self,
        project: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, Result<Arc<SqlEngine>>> {
        Box::pin(async move {
            let node = self.node.upgrade().ok_or(Error::Cancelled)?;
            let project = match project.contains('.') {
                true => project.to_string(),
                false => format!("{}.{project}", self.org),
            };
            // The coordinator checks every read: a share can be revoked.
            let args = json!({"project": project, "table": table, "for": self.org});
            let v = node.coord.call("project_store", args).await?;
            if let Some(p) = node.projects.lock().await.get(&project) {
                return Ok(p.sql.clone());
            }
            let store = v["store"].as_str().unwrap_or_default().to_string();
            let credentials: Option<StoreOptions> =
                serde_json::from_value(v["credentials"].clone()).unwrap_or_default();
            let catalog = v["catalog"].as_str().unwrap_or_default();
            Ok(node
                .project(&project, (store, credentials), catalog)
                .await?
                .sql
                .clone())
        })
    }
}

/// The variables that hand a process the node's cloud credentials: its store's, and every
/// bucket's they open.
fn is_cloud_credential(name: &str) -> bool {
    const NAMES: [&str; 9] = [
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_SECURITY_TOKEN",
        "AWS_PROFILE",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        "GOOGLE_APPLICATION_CREDENTIALS",
    ];
    NAMES.contains(&name) || name.starts_with("AZURE_")
}

/// Make this process the kernel's last choice under memory pressure: -800, or as low as an
/// unprivileged process may set it (its current value).
fn lower_oom_score() {
    for score in [-800, 0] {
        if std::fs::write("/proc/self/oom_score_adj", score.to_string()).is_ok() {
            tracing::info!(score, "node runtime oom_score_adj");
            return;
        }
    }
}

impl NodeHost {
    /// Join the coordinator and serve until it goes away. `ready` gets one line saying
    /// where workers and peers connect, once both listen.
    pub async fn run(opts: NodeOptions, ready: impl FnOnce(&str)) -> Result<()> {
        lower_oom_score();
        let (overlay, python) = overlay_paths(&opts.python)?;
        std::fs::create_dir_all(&opts.run_dir)?;
        let saved = saved_node(&opts.run_dir);
        let (coord, mut incoming, joined) =
            join_coordinator(&opts, saved.as_deref(), vec![]).await?;
        let id = joined["node"].as_str().unwrap_or_default().to_string();
        let org = joined["org"].as_str().map(str::to_string);
        if org.is_none() && opts.mode == Mode::Process && opts.policy.is_none() {
            return Err(Error::Definition(
                "an operator node serves every organization, and its process workers would run as this node's user, beside its credentials and the other organizations' files: start it with --runtime docker or k3s, or with --policy F".into(),
            ));
        }
        let identity = identity_from(&joined)?;
        save_identity(&opts.run_dir, &id, &identity)?;
        let labels: Vec<String> =
            serde_json::from_value(joined["labels"].clone()).unwrap_or_default();
        let socket = opts.run_dir.join("node.sock");
        let slice = match opts.mode {
            Mode::Process => crate::launch::node_slice(opts.resources.memory_bytes)?,
            _ => None,
        };
        let node = Arc::new(NodeHost {
            org,
            id,
            identity,
            coord: Arc::new(CoordLink {
                peer: Mutex::new(coord),
                replaced: Notify::new(),
            }),
            socket: socket.clone(),
            projects: Default::default(),
            stores: Default::default(),
            procs: Mutex::default(),
            jobs: Mutex::default(),
            job_added: Notify::new(),
            peers: Default::default(),
            notify: Notify::new(),
            overlay,
            python,
            relayed: Mutex::default(),
            peer_feeds: PeerFeeds::default(),
            announcers: Mutex::default(),
            memory: fg_core::Budget::new(buffers(opts.resources.memory_bytes, 0) as usize),
            slice,
            opts,
        });

        // Workers dial the Unix socket; peers, and workers started by hand on other
        // machines, dial the data port.
        let me = node.clone();
        Listener::unix(socket)?.serve(hello(&node.opts, None, None), move |incoming| {
            let me = me.clone();
            async move {
                if let Ok((c, h)) = incoming.accept().await {
                    me.worker_connection(c, h).await
                }
            }
        });
        let data = Listener::tcp(
            &node.opts.listen,
            // Peers present node certificates; clients present a data ticket instead.
            server_config(&node.identity, ClientAuth::Optional(&node.opts.ca_pem))?,
        )
        .await?;
        let addr = data.address(&public_host(&node.opts.listen)?)?.to_string();
        let me = node.clone();
        data.serve(
            hello(&node.opts, Some(addr.clone()), None),
            move |incoming| {
                let me = me.clone();
                async move { me.peer_connection(incoming).await }
            },
        );
        node.coord
            .call("ready", json!({"node": node.id, "listen": addr}))
            .await?;
        ready(&format!(
            "fg node {} on {} ({}): workers connect to unix://{}, peers to {addr}, labels {}",
            node.id,
            node.opts.host,
            node.opts.mode.as_str(),
            node.socket.display(),
            labels.join(",")
        ));

        let first: Vec<String> =
            serde_json::from_value(joined["stores"].clone()).unwrap_or_default();
        node.clone().watch_stores(first);
        node.clone().follow_version();
        loop {
            while let Some(frame) = incoming.recv().await {
                node.clone().handle_coordinator(frame).await;
            }
            // The coordinator went away: keep running leased work and rejoin when it is back.
            tracing::warn!("coordinator connection lost; reconnecting");
            incoming = node.rejoin(&addr).await;
        }
    }

    /// What this node sees at a store root: its store_id after a probe write, or why not.
    async fn see_store(uri: &str) -> Value {
        match fg_store::Store::see(uri).await {
            Ok(id) => json!({"id": id}),
            Err(why) => json!({"unseen": why.to_string()}),
        }
    }

    /// Probe `uris` and keep probing every store root asked about, reporting each change
    /// to the coordinator (design §7: a node that loses a store stops reporting it).
    fn watch_stores(self: Arc<Self>, uris: Vec<String>) {
        let every = Duration::from_millis(
            std::env::var("FG_STORE_PROBE_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(2000),
        );
        tokio::spawn(async move {
            {
                let mut stores = self.stores.lock().await;
                for u in uris {
                    stores.entry(u).or_insert(Value::Null);
                }
            }
            loop {
                let uris: Vec<String> = self.stores.lock().await.keys().cloned().collect();
                let mut changed = serde_json::Map::new();
                for u in uris {
                    let seen = NodeHost::see_store(&u).await;
                    let mut stores = self.stores.lock().await;
                    if stores.get(&u) != Some(&seen) {
                        stores.insert(u.clone(), seen.clone());
                        changed.insert(u, seen);
                    }
                }
                if !changed.is_empty() {
                    let report = json!({"node": self.id, "seen": changed});
                    if let Err(e) = self.coord.call("stores", report).await {
                        tracing::warn!("reporting store roots: {e}");
                    }
                }
                tokio::time::sleep(every).await;
            }
        });
    }

    /// Ask the coordinator every `UPDATE_POLL` which fieldgraph version the cluster runs
    /// (`fg update`); on another one, once this node holds no work, stop its workers,
    /// install that version and restart on it. A failed update is tried again after
    /// `UPDATE_RETRY`.
    fn follow_version(self: Arc<Self>) {
        use fg_jobs::update::{VERSION, update_to};
        tokio::spawn(async move {
            let mut failed: Option<(String, std::time::Instant)> = None;
            loop {
                tokio::time::sleep(UPDATE_POLL).await;
                let Ok(r) = self.coord.call("update", json!({"node": self.id})).await else {
                    continue;
                };
                let Some(v) = r["version"].as_str().filter(|v| *v != VERSION) else {
                    continue;
                };
                let retry = failed
                    .as_ref()
                    .is_none_or(|(f, at)| f != v || at.elapsed() >= UPDATE_RETRY);
                if !retry || r["now"] != true || !self.jobs.lock().unwrap().is_empty() {
                    continue;
                }
                tracing::info!("the cluster runs fieldgraph {v}, this node {VERSION}: updating");
                self.stop_idle_processes();
                let version = v.to_string();
                let e = match tokio::task::spawn_blocking(move || update_to(&version)).await {
                    Ok(Ok(never)) => match never {},
                    Ok(Err(e)) => e,
                    Err(e) => Error::Worker(e.to_string()),
                };
                tracing::error!("staying on fieldgraph {VERSION}: {e}");
                failed = Some((v.to_string(), std::time::Instant::now()));
            }
        });
    }

    /// The coordinator asks what this node sees at store roots: probed now, and watched
    /// from now on.
    async fn probe_stores(&self, uris: Vec<String>) -> Value {
        let mut out = serde_json::Map::new();
        for u in uris {
            let seen = NodeHost::see_store(&u).await;
            self.stores.lock().await.insert(u.clone(), seen.clone());
            out.insert(u, seen);
        }
        Value::Object(out)
    }

    /// Dial the coordinator until it answers, rejoin under this node's id with the jobs it
    /// runs, and swap the connection in.
    async fn rejoin(&self, addr: &str) -> tokio::sync::mpsc::Receiver<Frame> {
        let mut delay = Duration::from_millis(100);
        loop {
            let jobs: Vec<(String, u64)> = self
                .jobs
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, j)| j.whole.load(Ordering::SeqCst))
                .map(|(id, j)| (id.clone(), j.generation.load(Ordering::SeqCst)))
                .collect();
            match join_coordinator(&self.opts, Some(&self.id), jobs).await {
                Ok((peer, incoming, _)) => {
                    match peer
                        .call("ready", json!({"node": self.id, "listen": addr}))
                        .await
                    {
                        Ok(_) => {
                            self.coord.replace(peer);
                            tracing::info!(node = %self.id, "rejoined the coordinator");
                            if let Err(e) = self.catch_up_edits().await {
                                tracing::warn!("catching up live tables after rejoin: {e}");
                            }
                            return incoming;
                        }
                        Err(e) => tracing::warn!("rejoining: {e}"),
                    }
                }
                Err(e) => tracing::debug!("coordinator not back yet: {e}"),
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(2));
        }
    }

    /// Edits of live tables made while the coordinator could not forward them: the
    /// difference between the version each running job last saw and the store's latest.
    async fn catch_up_edits(&self) -> Result<()> {
        let live: Vec<(String, String)> = self
            .jobs
            .lock()
            .unwrap()
            .values()
            .flat_map(|j| {
                j.plan
                    .live_tables
                    .iter()
                    .map(|t| (j.project.clone(), t.clone()))
            })
            .collect();
        for (project, table) in live {
            let Some(pn) = self.projects.lock().await.get(&project).cloned() else {
                continue;
            };
            let seen = *pn.tables.subscribe(&table).borrow();
            let Some(latest) = pn.tables.latest_version(&table).await? else {
                continue;
            };
            if latest <= seen || seen == 0 {
                continue;
            }
            let old = pn.tables.at(&table, seen).await?;
            let new = pn.tables.at(&table, latest).await?;
            match fg_tables::diff_versions(&old, &new, fg_cache::hash_row_values, DIFF_ROWS).await?
            {
                Diff::Rows(d) => pn.tables.record_edit(&table, latest, d.changed, d.deleted),
                Diff::TooLarge => pn.tables.record_reset(&table, latest),
            }
        }
        Ok(())
    }

    async fn handle_coordinator(self: Arc<Self>, frame: Frame) {
        let node = self;
        {
            match frame.message {
                Message::Lease {
                    project,
                    store,
                    catalog,
                    home,
                    placement,
                    plan,
                    generation,
                    credentials,
                    chunked,
                } => {
                    // Registered in frame order, so a `Cancel` sent after the lease finds it.
                    let whole = home == node.id && !chunked && plan.split.is_none();
                    let registered =
                        node.register(&project, &plan, placement, generation, whole, chunked);
                    let me = node.clone();
                    tokio::spawn(async move {
                        let (p, job) = (project.clone(), plan.job_id.clone());
                        let lease = Leased {
                            project,
                            store,
                            credentials,
                            catalog,
                            home,
                            chunked,
                        };
                        let leased = match registered {
                            Ok(r) => me.clone().lease(lease, r, *plan).await,
                            Err(e) => Err(e),
                        };
                        if let Err(e) = leased {
                            // A job this node cannot take (its workers' env does not build,
                            // its policy rejects a step) fails instead of waiting.
                            tracing::error!("lease of {job} failed: {e}");
                            me.jobs.lock().unwrap().remove(&job);
                            let _ = me
                                .coord
                                .call(
                                    "finished",
                                    json!({
                                        "project": p,
                                        "job": job,
                                        "generation": generation,
                                        "status": "failed",
                                        "error": e.to_string(),
                                        // No steps ran to record why in `fg.errors`.
                                        "unrecorded": e.kind(),
                                    }),
                                )
                                .await;
                        }
                    });
                }
                Message::Cancel { job } => node.cancel(&job).await,
                Message::Request { seq, method, args } if method == "probe_stores" => {
                    let me = node.clone();
                    tokio::spawn(async move {
                        let uris = serde_json::from_value(args["uris"].clone()).unwrap_or_default();
                        let seen = me.probe_stores(uris).await;
                        let _ = me.coord.current().reply(seq, Ok(seen)).await;
                    });
                }
                Message::Request { seq, method, args }
                    if method == "worker_jobs" || method == "stop_worker" =>
                {
                    let project = args["project"].as_str().unwrap_or_default();
                    let worker = args["worker"].as_str().unwrap_or_default();
                    let held = node.worker_jobs(project, worker);
                    let v = match method.as_str() {
                        "stop_worker" if held.is_empty() => {
                            Ok(json!(node.stop_worker(project, worker)))
                        }
                        "stop_worker" => Err(Error::Worker(format!(
                            "worker {worker} runs jobs {}",
                            held.join(", ")
                        ))),
                        _ => Ok(json!(held)),
                    };
                    let _ = node.coord.current().reply(seq, v).await;
                }
                Message::Request { method, args, .. } if method == "job_done" => {
                    let job = args["job"].as_str().unwrap_or_default().to_string();
                    let gone = node.jobs.lock().unwrap().remove(&job);
                    if let Some(j) = gone {
                        node.clone().job_ended(j.project.clone(), &j.plan);
                    }
                }
                Message::Request { method, args, .. } if method == "edit" => {
                    let project = args["project"].as_str().unwrap_or_default();
                    if let Some(pn) = node.projects.lock().await.get(project) {
                        let ids = |k: &str| -> Vec<String> {
                            serde_json::from_value(args[k].clone()).unwrap_or_default()
                        };
                        pn.tables.record_edit(
                            args["table"].as_str().unwrap_or_default(),
                            args["version"].as_u64().unwrap_or(0),
                            ids("written"),
                            ids("deleted"),
                        );
                    }
                }
                _ => {}
            }
        }
    }

    async fn project(
        self: &Arc<Self>,
        name: &str,
        (store, credentials): (String, Option<StoreOptions>),
        catalog: &str,
    ) -> Result<Arc<ProjectNode>> {
        let mut projects = self.projects.lock().await;
        if let Some(p) = projects.get(name) {
            return Ok(p.clone());
        }
        let cache = self.opts.run_dir.join("cache").join(name);
        let credentials = credentials.map(|first| {
            Arc::new(Credentials::new(Arc::new(LeasedCredentials {
                coord: self.coord.clone(),
                project: name.to_string(),
                first: Mutex::new(Some(first)),
            })))
        });
        let store = Store::open_with(&store, &cache, credentials).await?;
        let cat = Catalog::open(catalog, name, store.uri()).await?;
        let tables = Arc::new(Tables::new(store.clone()));
        tables.load_placement(&cat).await?;
        let sql = Arc::new(SqlEngine::new(
            tables.clone(),
            cat.clone(),
            self.memory.clone(),
        ));
        sql.serve_fleet(Arc::new(CoordFleet {
            coord: self.coord.clone(),
            project: name.to_string(),
        }));
        sql.serve_projects(Arc::new(Siblings {
            node: Arc::downgrade(self),
            org: fg_auth::org_of(name).to_string(),
        }));
        let log = NodeLog::start(
            name.to_string(),
            self.id.clone(),
            store.clone(),
            tables.clone(),
            self.coord.clone(),
            self.opts.config.commit_interval,
            self.opts.config.commit_bytes,
            &self.memory,
        );
        let p = Arc::new(ProjectNode {
            tables,
            catalog: cat,
            sql,
            store,
            log,
            actors: Arc::default(),
        });
        projects.insert(name.to_string(), p.clone());
        Ok(p)
    }

    /// Start this machine's share of a job's workers.
    async fn start_share(self: &Arc<Self>, job: &Arc<JobState>, pn: &ProjectNode) -> Result<()> {
        for p in job.placement().iter().filter(|p| p.node == self.id) {
            let spec = job
                .specs
                .iter()
                .find(|s| s.name == p.worker)
                .cloned()
                .ok_or_else(|| {
                    Error::Planning(format!("placement names unknown worker {}", p.worker))
                })?;
            self.ensure_workers(&job.project, &spec, p.count, pn, &job.plan)
                .await?;
        }
        self.assign_all(job).await;
        Ok(())
    }

    /// Take a leased job into `jobs`: a new one, or one this node runs already (a re-lease
    /// moves its generation and placement).
    fn register(
        &self,
        project: &str,
        plan: &JobPlan,
        placement: Vec<Placement>,
        generation: u64,
        whole: bool,
        chunked: bool,
    ) -> Result<Registered> {
        let job_id = &plan.job_id;
        let mut jobs = self.jobs.lock().unwrap();
        if let Some(j) = jobs.get(job_id) {
            j.generation.store(generation, Ordering::SeqCst);
            j.whole.store(whole, Ordering::SeqCst);
            *j.placement.lock().unwrap() = placement;
            if chunked && !j.leasing.swap(true, Ordering::SeqCst) {
                return Ok(Registered::Leasing(j.clone()));
            }
            return Ok(Registered::Running(j.clone()));
        }
        let specs = worker_specs(plan);
        if let Some(policy) = &self.opts.policy {
            for p in placement.iter().filter(|p| p.node == self.id) {
                if let Some(spec) = specs.iter().find(|s| s.name == p.worker)
                    && let Some(why) = policy_rejects(&Some(policy.clone()), spec, plan)
                {
                    return Err(Error::PermissionDenied(format!(
                        "host policy rejects worker {:?} of {job_id}: {why}",
                        spec.name
                    )));
                }
            }
        }
        let job = Arc::new(JobState {
            project: project.to_string(),
            plan: plan.clone(),
            generation: AtomicU64::new(generation),
            whole: AtomicBool::new(whole),
            leasing: AtomicBool::new(chunked),
            placement: Mutex::new(placement),
            specs,
            cancelled: AtomicBool::new(false),
            inbox: plan
                .split
                .as_ref()
                .filter(|s| s.home == self.id)
                .map(|_| Arc::new(Inbox::new(&self.memory))),
            code: Mutex::default(),
        });
        jobs.insert(job_id.clone(), job.clone());
        drop(jobs);
        self.job_added.notify_waiters();
        Ok(Registered::New(job))
    }

    async fn lease(
        self: Arc<Self>,
        lease: Leased,
        registered: Registered,
        plan: JobPlan,
    ) -> Result<()> {
        let Leased {
            project,
            store,
            credentials,
            catalog,
            home,
            chunked,
        } = lease;
        let store = (store, credentials);
        let job_id = plan.job_id.clone();
        let job = match registered {
            Registered::Running(j) => {
                let pn = self.project(&project, store, &catalog).await?;
                return self.start_share(&j, &pn).await;
            }
            Registered::New(j) | Registered::Leasing(j) => j,
        };
        let pn = self.project(&project, store, &catalog).await?;
        // Where the coordinator placed the plan's datasets as it planned the job.
        pn.tables.load_placement(&pn.catalog).await?;
        // Edits of live tables reach this node from the coordinator from now on; the
        // journal starts at the version the table has now.
        for t in &plan.live_tables {
            if let Some(v) = pn.tables.latest_version(t).await? {
                pn.tables.record_edit(t, v, vec![], vec![]);
            }
        }

        self.start_share(&job, &pn).await?;

        // The home node runs the job's steps (all of them, or a split job's non-per-row
        // ones); partition leases run on every node told so.
        let whole = home == self.id && (!chunked || plan.split.is_some());
        if !whole && !chunked {
            return Ok(());
        }
        // Progress goes to the coordinator, all of it before `finished`.
        let progress = Arc::new(ProgressReports {
            coord: self.coord.clone(),
            project: project.clone(),
            job: job_id.clone(),
            pending: Mutex::default(),
            wake: Notify::new(),
            sending: tokio::sync::Mutex::new(()),
        });
        let reporter = tokio::spawn({
            let progress = progress.clone();
            async move {
                loop {
                    progress.wake.notified().await;
                    progress.send().await;
                }
            }
        });
        let _stop_reporter = AbortOnDrop(reporter);
        let flush = progress.clone();
        let control: Arc<dyn ControlPlane> = Arc::new(RemoteControl {
            node: self.clone(),
            project: project.clone(),
            job: job.clone(),
            progress,
        });
        let runtime = |partitions: Option<PartitionRange>,
                       lease: Option<u64>,
                       split: Option<SplitSide>,
                       end: Option<LeaseEnd>| NodeRuntime {
            tables: pn.tables.clone(),
            sql: pn.sql.clone(),
            workers: Arc::new(JobPool::new(self.clone(), job.clone())),
            config: self.opts.config.clone(),
            memory: self.memory.clone(),
            actors: pn.actors.clone(),
            log: Some(Arc::new(JobLog {
                log: pn.log.clone(),
                job: job.clone(),
                partitions,
                generation: lease,
                end,
            })),
            split,
        };
        let leases = async {
            if !chunked {
                return Ok::<_, Error>(());
            }
            let _done = Leasing(&job);
            // A split job's leases run its per-row part and push its rows to the home node.
            let part = plan.producer_part().unwrap_or_else(|| plan.clone());
            // Partition leases until the coordinator has none left for us. A lease's last
            // writes wait for the node's next tick while the next lease runs; the log goes
            // at once when the coordinator has no next lease for this node, or when three
            // leases ended within one interval.
            let more = Arc::new(AtomicBool::new(true));
            let mut ending: std::collections::VecDeque<AbortOnDrop<Result<()>>> =
                Default::default();
            loop {
                let asked = job.generation.load(Ordering::SeqCst);
                let next = self
                    .coord
                    .call(
                        "next_chunk",
                        json!({"project": project, "job": job_id, "node": self.id}),
                    )
                    .await?;
                // Under the lock `register` takes: a lease of the job after this either
                // finds the loop running or starts it again.
                let over = job.cancelled.load(Ordering::SeqCst)
                    || (next.is_null() && {
                        let _jobs = self.jobs.lock().unwrap();
                        let ended = job.generation.load(Ordering::SeqCst) == asked;
                        if ended {
                            job.leasing.store(false, Ordering::SeqCst);
                        }
                        ended
                    });
                let wait = next["wait"].as_bool() == Some(true);
                if over || wait {
                    end_now(&more, &pn.log, &mut ending).await?;
                    if over {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    continue;
                }
                more.store(true, Ordering::SeqCst);
                let range: PartitionRange =
                    serde_json::from_value(next["range"].clone()).map_err(Error::protocol)?;
                let lease = next["generation"].as_u64().unwrap_or(0);
                let outlet = plan.split.as_ref().map(|split| {
                    Arc::new(PushOutlet {
                        node: self.clone(),
                        job: job.clone(),
                        home: split.home.clone(),
                        home_addr: split.home_addr.clone(),
                        lo: range.lo,
                        generation: lease,
                    })
                });
                let mut run = part.clone();
                run.partition = Some(range);
                let side = outlet
                    .clone()
                    .map(|o| SplitSide::Lease(o as Arc<dyn Outlet>));
                let waiting = Arc::new(Notify::new());
                let end = LeaseEnd {
                    more: more.clone(),
                    waiting: waiting.clone(),
                };
                let rt = runtime(Some(range), Some(lease), side, Some(end));
                let (coord, control, flush) = (self.coord.clone(), control.clone(), flush.clone());
                let split_tables = plan.split.as_ref().map(|s| s.tables.clone());
                let (project, job_id, state) = (project.clone(), job_id.clone(), job.clone());
                let mut task = AbortOnDrop(tokio::spawn(async move {
                    let mut r = rt.run(run, control).await;
                    // Its rows are committed: the home node may count this lease's stream done.
                    if let (Ok(()), Some(o), Some(tables)) = (&r, &outlet, &split_tables) {
                        for t in tables {
                            if let Err(e) = o.push(t, None).await {
                                r = Err(e);
                                break;
                            }
                        }
                    }
                    // Its counters arrive first: the last lease to end may end the job.
                    flush.send().await;
                    let (status, error) = outcome(&r, &state);
                    coord
                        .call(
                            "chunk_done",
                            json!({
                                "project": project,
                                "job": job_id,
                                "generation": lease,
                                "status": status,
                                "error": error,
                            }),
                        )
                        .await?;
                    Ok(())
                }));
                tokio::select! {
                    r = &mut task.0 => r.map_err(|e| Error::Worker(format!("a partition lease panicked: {e}")))??,
                    () = waiting.notified() => ending.push_back(task),
                }
                if ending.len() > 2 {
                    end_now(&more, &pn.log, &mut ending).await?;
                }
            }
            Ok(())
        };
        let steps = async {
            if !whole {
                return Ok::<_, Error>(());
            }
            let side = job.inbox.clone().map(SplitSide::Home);
            let r = runtime(None, None, side, None)
                .run(plan.clone(), control.clone())
                .await;
            flush.send().await;
            let (status, error) = outcome(&r, &job);
            self.coord
                .call(
                    "finished",
                    json!({
                        "project": project,
                        "job": job_id,
                        "generation": job.generation.load(Ordering::SeqCst),
                        "status": status,
                        "error": error,
                    }),
                )
                .await?;
            Ok(())
        };
        let (a, b) = tokio::join!(leases, steps);
        flush.send().await;
        if whole {
            self.jobs.lock().unwrap().remove(&job_id);
            self.clone().job_ended(project.clone(), &job.plan);
        }
        a.and(b)
    }

    /// How long a project's processes stay after this job ends: `worker_idle`, or nothing
    /// after an actor, whose stop frees its processes (design §3.11).
    fn idle_after(&self, plan: &JobPlan) -> Duration {
        match plan.actor() {
            Some(_) => Duration::ZERO,
            None => self.opts.worker_idle,
        }
    }

    /// After a job of `project` ends here: processes that hold no instance of a class op
    /// stop at once, the others after `idle_after` without a job (a loaded model is worth
    /// keeping for the next job; a plain function is not).
    fn job_ended(self: Arc<Self>, project: String, plan: &JobPlan) {
        self.clone()
            .reap_later(project.clone(), Duration::ZERO, Reap::Plain);
        let after = self.idle_after(plan);
        self.reap_later(project, after, Reap::All);
    }

    /// Stop a project's worker processes (`which` of them) once it has had no job here for
    /// `after`. With no job of the project running, its blobs that no `disk_cache=True`
    /// table or call value named go now.
    fn reap_later(self: Arc<Self>, project: String, after: Duration, which: Reap) {
        tokio::spawn(async move {
            let idle = |node: &Self| {
                !node
                    .jobs
                    .lock()
                    .unwrap()
                    .values()
                    .any(|j| j.project == project)
            };
            if idle(&self)
                && let Ok(pn) = self.project_of(&project).await
                && let Err(e) = pn.store.release_disk_cache()
            {
                tracing::warn!("dropping cached blobs of {project}: {e}");
            }
            tokio::time::sleep(after).await;
            if !idle(&self) {
                return;
            }
            let procs: Vec<Arc<Proc>> = {
                let mut all = self.procs.lock().unwrap();
                let ids: Vec<String> = all
                    .values()
                    .filter(|p| p.project == project && !p.hand_started)
                    .filter(|p| match which {
                        Reap::All => true,
                        // One still running a call (a late lease) waits for the idle stop.
                        Reap::Plain => {
                            p.running.lock().unwrap().is_empty()
                                && !p.holds_instance.load(Ordering::SeqCst)
                        }
                    })
                    .map(|p| p.id.clone())
                    .collect();
                ids.iter().filter_map(|id| all.remove(id)).collect()
            };
            stop_processes(procs);
        });
    }

    /// Stop a job here: its stages end, every process running a call of it is killed, and
    /// the processes of its workers that no other job here uses stop for good.
    async fn cancel(&self, job_id: &str) {
        let job = self.jobs.lock().unwrap().get(job_id).cloned();
        if let Some(j) = &job {
            j.cancelled.store(true, Ordering::SeqCst);
        }
        let procs: Vec<Arc<Proc>> = self.procs.lock().unwrap().values().cloned().collect();
        for p in procs.iter().filter(|p| p.runs_job(job_id)) {
            // A process the node started dies at once; one in a container or started by
            // hand exits on `Cancel`.
            if !p.hand_started {
                kill(p.pid.load(Ordering::SeqCst));
            }
            if let Some(peer) = p.connected() {
                let _ = peer
                    .send_message(Message::Cancel {
                        job: job_id.to_string(),
                    })
                    .await;
            }
        }
        if let Some(j) = &job {
            let used: HashSet<String> = self
                .jobs
                .lock()
                .unwrap()
                .values()
                .filter(|o| o.project == j.project && !o.cancelled.load(Ordering::SeqCst))
                .flat_map(|o| o.specs.iter().map(|s| s.name.clone()))
                .collect();
            let unused: Vec<Arc<Proc>> = {
                let mut all = self.procs.lock().unwrap();
                let ids: Vec<String> = all
                    .values()
                    .filter(|p| {
                        p.project == j.project
                            && !p.hand_started
                            && j.specs.iter().any(|s| s.name == p.worker)
                            && !used.contains(&p.worker)
                    })
                    .map(|p| p.id.clone())
                    .collect();
                ids.iter().filter_map(|id| all.remove(id)).collect()
            };
            stop_processes(unused);
            self.rebudget();
        }
        self.notify.notify_waiters();
    }

    // ── worker processes ────────────────────────────────────────────────────

    fn code_dir(&self, code: &CodeRef, bundle: &str) -> PathBuf {
        if code.host == self.opts.host && Path::new(&code.root).is_dir() {
            PathBuf::from(&code.root)
        } else {
            self.opts.run_dir.join("bundles").join(bundle)
        }
    }

    /// The env a worker definition runs in on this machine.
    async fn resolve_env(
        &self,
        project: &str,
        spec: &WorkerSpec,
        pn: &ProjectNode,
        plan: &JobPlan,
    ) -> Result<env::Env> {
        let own = env::Env {
            python: self.opts.python.clone(),
            dir: None,
            rootfs: None,
        };
        if self.opts.mode == Mode::Process
            && let Some(image) = spec.env.as_deref().map(docker_image).transpose()?.flatten()
        {
            return self.image_env(&image).await;
        }
        // On a policy host, code and packages come from the node's own env.
        let Some(code) = plan.code.as_ref().filter(|_| self.opts.policy.is_none()) else {
            return Ok(own);
        };
        let dir = self.code_dir(code, &plan.bundle);
        if !dir.is_dir() || dir.starts_with(self.opts.run_dir.join("bundles")) {
            let archive = pn.store.blobs().path(&plan.bundle).await?;
            let d = dir.clone();
            tokio::task::spawn_blocking(move || bundle::unpack(&archive, &d))
                .await
                .map_err(Error::worker)??;
        }
        let python = if code.python == self.python {
            env::Python::Own(self.opts.python.clone())
        } else {
            env::Python::Version(code.python.clone())
        };
        let root = self.opts.cache_root.clone();
        let project_dir = match &spec.env {
            Some(e) if docker_image(e)?.is_some() => return Ok(own),
            Some(e) => dir.join(e),
            None if dir.join("uv.lock").exists() => dir.clone(),
            None => {
                let env::Python::Version(v) = python else {
                    return Ok(own);
                };
                return tokio::task::spawn_blocking(move || env::bare(&root, &v))
                    .await
                    .map_err(Error::worker)?;
            }
        };
        let project = project.to_string();
        tokio::task::spawn_blocking(move || env::build(&root, &project, &project_dir, &python))
            .await
            .map_err(Error::worker)?
    }

    /// A `docker://` env in `process` mode: the image unpacked on this machine, with the
    /// worker's packages installed for its Python.
    async fn image_env(&self, image: &str) -> Result<env::Env> {
        let (root, config) = crate::image::unpack(&self.opts.cache_root, image).await?;
        let python = crate::image::python_in(&root, &config)?;
        let uv = std::env::var_os("PATH")
            .and_then(|p| {
                std::env::split_paths(&p)
                    .map(|d| d.join("uv"))
                    .find(|u| u.exists())
            })
            .ok_or_else(|| Error::Worker("unpacking a docker:// env needs uv on PATH".into()))?;
        let uv = uv.canonicalize()?;
        let cache = self.opts.cache_root.join("uv");
        let r = root.clone();
        let py =
            tokio::task::spawn_blocking(move || crate::image::worker_env(&r, &python, &uv, &cache))
                .await
                .map_err(Error::worker)??;
        Ok(env::Env {
            python: PathBuf::from(py),
            dir: None,
            rootfs: Some(root),
        })
    }

    async fn ensure_workers(
        self: &Arc<Self>,
        project: &str,
        spec: &WorkerSpec,
        count: u32,
        pn: &ProjectNode,
        plan: &JobPlan,
    ) -> Result<()> {
        let env = self.resolve_env(project, spec, pn, plan).await?;
        for index in 0..count {
            let id = format!("{project}/{}/{index}", spec.name);
            let existing = self.procs.lock().unwrap().get(&id).cloned();
            if let Some(p) = existing {
                let same = {
                    let s = p.spec.lock().unwrap();
                    s.env == spec.env
                        && s.cpu == spec.cpu
                        && s.gpu == spec.gpu
                        && s.memory == spec.memory
                };
                if same {
                    *p.spec.lock().unwrap() = spec.clone();
                    continue;
                }
                p.wanted.store(false, Ordering::SeqCst);
                kill(p.pid.load(Ordering::SeqCst));
            }
            let proc = Arc::new(Proc {
                id: id.clone(),
                project: project.to_string(),
                worker: spec.name.clone(),
                spec: Mutex::new(spec.clone()),
                token: fg_core::new_job_id().replace("job-", "w-"),
                pid: AtomicU32::new(0),
                peer: Mutex::new(None),
                busy: AtomicBool::new(false),
                logs: Arc::default(),
                assigned: Mutex::default(),
                wanted: AtomicBool::new(true),
                hand_started: false,
                running: Mutex::default(),
                exit: tokio::sync::watch::Sender::new(None),
                admitted: AtomicU64::new(0),
                feeds: Mutex::default(),
                calls: AtomicU32::new(0),
                declared: Mutex::default(),
                holds_instance: AtomicBool::new(false),
            });
            self.procs.lock().unwrap().insert(id, proc.clone());
            let launch = self.launch_spec(&proc, spec, index, count, &env)?;
            self.clone().supervise(proc, launch);
        }
        Ok(())
    }

    fn launch_spec(
        &self,
        proc: &Proc,
        spec: &WorkerSpec,
        index: u32,
        count: u32,
        env: &env::Env,
    ) -> Result<Launch> {
        let overlay: Vec<String> = self
            .overlay
            .iter()
            .map(|p| p.display().to_string())
            .collect();
        let boot = format!(
            "import sys; sys.path.extend({}); from fieldgraph.workers.process import main; main()",
            serde_json::to_string(&overlay).unwrap_or_default()
        );
        let mut vars = BTreeMap::new();
        vars.insert("FG_NODE_SOCKET".into(), self.socket.display().to_string());
        vars.insert("FG_PROJECT".into(), proc.project.clone());
        vars.insert("FG_WORKER_NAME".into(), proc.worker.clone());
        vars.insert("FG_WORKER_TOKEN".into(), proc.token.clone());
        vars.insert("FG_WORKER_INDEX".into(), index.to_string());
        vars.insert("FG_WORKER_COUNT".into(), count.to_string());
        vars.insert("FG_HOST_ID".into(), self.opts.host.clone());
        vars.insert("FG_WORKER_ENV".into(), spec.env.clone().unwrap_or_default());
        vars.insert("PYTHONUNBUFFERED".into(), "1".into());
        // Thread pools size to the worker's `cpu=`, not the machine's cores; a variable set
        // on the node wins.
        let threads = (spec.cpu.ceil() as u64).max(1).to_string();
        for k in THREAD_VARS {
            if std::env::var_os(k).is_none() {
                vars.insert(k.into(), threads.clone());
            }
        }
        if self.opts.policy.is_some() {
            vars.insert("FG_HOST_POLICY".into(), "1".into());
        }
        let memory_bytes = parse_memory(&spec.memory)?;
        // For its `Hello`.
        vars.insert(
            "FG_WORKER_OPS".into(),
            serde_json::to_string(&spec.ops).unwrap_or_default(),
        );
        let resources = fg_protocol::Resources {
            cpu: spec.cpu,
            gpu: spec.gpu,
            memory_bytes,
        };
        vars.insert(
            "FG_WORKER_RESOURCES".into(),
            serde_json::to_string(&resources).unwrap_or_default(),
        );
        if memory_bytes > 0 {
            vars.insert("FG_ARENA_BYTES".into(), (memory_bytes / 2).to_string());
        }
        for k in [
            "FG_TRANSPORTS",
            "FG_SHM_DIR",
            "PYTHONPATH",
            "PATH",
            "HOME",
            "XDG_CACHE_HOME",
            "XDG_RUNTIME_DIR",
            "DBUS_SESSION_BUS_ADDRESS",
        ] {
            if let Ok(v) = std::env::var(k) {
                vars.insert(k.into(), v);
            }
        }
        Ok(Launch {
            id: proc.id.replace('/', "-"),
            argv: vec![env.python.display().to_string(), "-c".into(), boot],
            env: vars,
            cpu: spec.cpu,
            gpu: spec.gpu,
            memory_bytes,
            uv_cache: self.opts.cache_root.join("uv"),
            envs: self.opts.cache_root.join("envs"),
            socket_dir: self.opts.run_dir.clone(),
            image: spec.env.as_deref().map(docker_image).transpose()?.flatten(),
            rootfs: env.rootfs.clone(),
            binds: self.image_binds(&overlay),
            slice: self.slice.clone(),
        })
    }

    /// Host paths a worker inside an unpacked image sees: in `process` mode it runs on this
    /// machine's files with the image's userland, so the fieldgraph package and the project
    /// code it imports (under `/home`, `/tmp` or `PYTHONPATH`), this node's sockets and
    /// caches, and `/nix` (uv and the extension's libraries).
    fn image_binds(&self, overlay: &[String]) -> Vec<PathBuf> {
        let mut b: Vec<PathBuf> = overlay.iter().map(PathBuf::from).collect();
        b.extend(["/home", "/tmp"].map(PathBuf::from));
        if let Some(pp) = std::env::var_os("PYTHONPATH") {
            b.extend(std::env::split_paths(&pp));
        }
        b.push(self.opts.run_dir.clone());
        b.push(self.opts.cache_root.clone());
        if let Some(dir) = self.socket.parent() {
            b.push(dir.to_path_buf());
        }
        if let Some(home) = std::env::var_os("HOME") {
            b.push(PathBuf::from(home).join(".cache"));
        }
        b.push(PathBuf::from("/nix"));
        b.retain(|p| p.exists());
        b.sort();
        b.dedup();
        b
    }

    /// Start a worker process and restart it whenever it exits while still wanted.
    fn supervise(self: Arc<Self>, proc: Arc<Proc>, launch: Launch) {
        tokio::spawn(async move {
            let mut backoff = Duration::from_millis(100);
            while proc.wanted.load(Ordering::SeqCst) {
                if !self.admit(&proc, launch.memory_bytes).await {
                    return;
                }
                let started = tokio::time::Instant::now();
                match self.start_process(&launch).await {
                    Ok(Some(mut child)) => {
                        let pid = child.id().unwrap_or(0);
                        proc.pid.store(pid, Ordering::SeqCst);
                        proc.holds_instance.store(false, Ordering::SeqCst);
                        self.report_worker(&proc, "", WorkerStatus::Starting, None)
                            .await;
                        let status = child.wait().await;
                        proc.admitted.store(0, Ordering::SeqCst);
                        self.rebudget();
                        self.notify.notify_waiters();
                        tracing::warn!(worker = %proc.id, ?status, "worker process exited");
                        // Read while the scope still holds its result (`reset_unit` below
                        // clears it; its cgroup and memory.events are already gone).
                        let oom = match self.opts.mode {
                            Mode::Process => crate::launch::oom_killed(&launch).await,
                            _ => None,
                        };
                        proc.exit.send_replace(Some((pid, oom)));
                        if self.opts.mode == Mode::Process {
                            crate::launch::kill_scope(&launch).await;
                        }
                        // A child the process forked may still hold its socket: its
                        // requests fail now, so their batches go to another process.
                        let link = proc.peer.lock().unwrap().clone();
                        if let Some(peer) = link {
                            peer.abort();
                        }
                    }
                    Ok(None) => return,
                    Err(e) => tracing::error!(worker = %proc.id, "cannot start worker: {e}"),
                }
                if started.elapsed() > Duration::from_secs(10) {
                    backoff = Duration::from_millis(100);
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(5));
                if self.opts.mode == Mode::Process {
                    crate::launch::reset_unit(&launch);
                }
            }
        });
    }

    /// Wait until `bytes` of the node limit are free next to the running workers and the
    /// minimum for buffers, then hold them; reports the process as waiting meanwhile.
    /// `false`: the process is no longer wanted.
    async fn admit(&self, proc: &Proc, bytes: u64) -> bool {
        let limit = self.opts.resources.memory_bytes;
        let mut reported = false;
        let mut waiting = crate::wait::LongWait::start();
        loop {
            if !proc.wanted.load(Ordering::SeqCst) {
                return false;
            }
            let notified = self.notify.notified();
            let free = {
                let procs = self.procs.lock().unwrap();
                let held: u64 = procs
                    .values()
                    .map(|p| p.admitted.load(Ordering::SeqCst))
                    .sum();
                limit.saturating_sub(
                    held + fg_core::headroom(limit as usize) as u64 + fg_core::MIN_BUFFERS,
                )
            };
            if bytes <= free {
                proc.admitted.store(bytes.max(1), Ordering::SeqCst);
                self.rebudget();
                return true;
            }
            // Processes of projects with no job here only wait to be reaped: they go first.
            if self.stop_idle_processes() {
                continue;
            }
            if !reported {
                let reason = format!(
                    "memory: needs {}, {} free on {}",
                    fg_system::gigabytes(bytes),
                    fg_system::gigabytes(free),
                    self.opts.host
                );
                self.report_worker(proc, "", WorkerStatus::Waiting, Some(reason))
                    .await;
                reported = true;
            }
            waiting.round(|| {
                format!(
                    "worker process {} waits for memory: needs {}, {} free on {}",
                    proc.id,
                    fg_system::gigabytes(bytes),
                    fg_system::gigabytes(free),
                    self.opts.host
                )
            });
            let _ = tokio::time::timeout(Duration::from_secs(1), notified).await;
        }
    }

    /// The jobs on this node that hold or may soon hold processes of `project`'s worker
    /// `worker`: those that defined it (a process not yet sent `Assign` is theirs too), and
    /// those its processes were assigned to.
    fn worker_jobs(&self, project: &str, worker: &str) -> Vec<String> {
        let jobs = self.jobs.lock().unwrap();
        let mut held: Vec<String> = self
            .procs
            .lock()
            .unwrap()
            .values()
            .filter(|p| p.project == project && p.worker == worker)
            .flat_map(|p| p.assigned.lock().unwrap().clone())
            .filter(|j| jobs.get(j).is_some_and(|j| j.project == project))
            .chain(
                jobs.iter()
                    .filter(|(_, j)| {
                        j.project == project && j.specs.iter().any(|s| s.name == worker)
                    })
                    .map(|(id, _)| id.clone()),
            )
            .collect();
        held.sort();
        held.dedup();
        held
    }

    /// Stop the processes of `project`'s worker `worker` now (`fg worker stop`), those
    /// started by hand too; a later job starts them again. How many stopped.
    fn stop_worker(&self, project: &str, worker: &str) -> usize {
        let procs: Vec<Arc<Proc>> = {
            let mut all = self.procs.lock().unwrap();
            let ids: Vec<String> = all
                .values()
                .filter(|p| p.project == project && p.worker == worker)
                .map(|p| p.id.clone())
                .collect();
            ids.iter().filter_map(|id| all.remove(id)).collect()
        };
        let n = procs.len();
        stop_processes(procs);
        self.rebudget();
        n
    }

    /// Stop the processes of projects that have no job on this node (`reap_later` would stop
    /// them after `worker_idle`). `true` when one held memory.
    fn stop_idle_processes(&self) -> bool {
        let busy: HashSet<String> = self
            .jobs
            .lock()
            .unwrap()
            .values()
            .map(|j| j.project.clone())
            .collect();
        let idle: Vec<Arc<Proc>> = {
            let mut all = self.procs.lock().unwrap();
            let ids: Vec<String> = all
                .values()
                .filter(|p| !busy.contains(&p.project) && !p.hand_started)
                .map(|p| p.id.clone())
                .collect();
            ids.iter().filter_map(|id| all.remove(id)).collect()
        };
        let freed = idle.iter().any(|p| p.admitted.load(Ordering::SeqCst) > 0);
        stop_processes(idle);
        freed
    }

    /// Set the buffer budget from the memory the running workers hold.
    fn rebudget(&self) {
        let held: u64 = self
            .procs
            .lock()
            .unwrap()
            .values()
            .map(|p| p.admitted.load(Ordering::SeqCst))
            .sum();
        self.memory
            .set_limit(buffers(self.opts.resources.memory_bytes, held) as usize);
    }

    /// Launch one process in this machine's mode. Container modes return `None`: the
    /// container runtime owns the process, and its worker dials back like any other.
    async fn start_process(&self, l: &Launch) -> Result<Option<tokio::process::Child>> {
        match self.opts.mode {
            Mode::Process => {
                let mut argv = cgroup_wrapper(l).unwrap_or_default();
                argv.extend(oom_score_wrapper());
                match &l.rootfs {
                    Some(root) => argv.extend(crate::image::chroot_argv(root, &l.binds, &l.argv)),
                    None => argv.extend(l.argv.iter().cloned()),
                }
                let mut cmd = tokio::process::Command::new(&argv[0]);
                // A worker sees the node's environment (`fg.secret` reads it there), less the
                // node's own `FG_*` settings, cloud credentials and memory settings; on a
                // policy host, only the variables the policy names.
                let policy = self.opts.policy.as_ref();
                cmd.args(&argv[1..])
                    .env_clear()
                    .envs(std::env::vars().filter(|(k, v)| match policy {
                        Some(p) => p.variables.contains(k),
                        None => {
                            !k.starts_with("FG_")
                                && !is_cloud_credential(k)
                                && !fg_core::MEMORY_SETTINGS.contains(&(k.as_str(), v.as_str()))
                        }
                    }))
                    .envs(&l.env)
                    .current_dir(&self.opts.run_dir)
                    .kill_on_drop(true);
                Ok(Some(cmd.spawn().map_err(|e| {
                    Error::Worker(format!("starting {}: {e}", argv[0]))
                })?))
            }
            Mode::Docker => {
                crate::docker::run(&docker_create(l)).await?;
                Ok(None)
            }
            Mode::K3s => {
                let node = std::env::var("FG_NODE_NAME").unwrap_or_else(|_| self.opts.host.clone());
                crate::kube::create_pod(&k3s_pod(l, &node, "fieldgraph")).await?;
                Ok(None)
            }
        }
    }

    /// Send `Assign` for every op of `job` a connected local process serves.
    async fn assign_all(&self, job: &Arc<JobState>) {
        let procs: Vec<Arc<Proc>> = self
            .procs
            .lock()
            .unwrap()
            .values()
            .filter(|p| p.project == job.project)
            .cloned()
            .collect();
        for p in procs {
            if let Err(e) = self.assign(&p, job).await {
                tracing::warn!(worker = %p.id, "assign failed: {e}");
            }
        }
        self.notify.notify_waiters();
    }

    async fn assign(&self, p: &Arc<Proc>, job: &JobState) -> Result<()> {
        let Some(peer) = p.connected() else {
            return Ok(());
        };
        let Some(spec) = job.specs.iter().find(|s| s.name == p.worker) else {
            return Ok(());
        };
        if job.cancelled.load(Ordering::SeqCst)
            || p.assigned.lock().unwrap().contains(&job.plan.job_id)
        {
            return Ok(());
        }
        let workdir = job
            .plan
            .code
            .as_ref()
            .filter(|_| self.opts.policy.is_none())
            .map(|c| {
                json!({
                    "root": c.root,
                    "paths": c.paths,
                    "local": c.host == self.opts.host && Path::new(&c.root).is_dir(),
                })
                .to_string()
            });
        for op in &spec.ops {
            let Some(o) = job.plan.graph.op(op) else {
                continue;
            };
            peer.send_message(Message::Assign {
                job: job.plan.job_id.clone(),
                op: op.clone(),
                op_key: o.op_key.to_hex(),
                bundle: job.plan.code.as_ref().map(|_| job.plan.bundle.clone()),
                entry: job
                    .plan
                    .code
                    .as_ref()
                    .map(|c| c.entry.clone())
                    .unwrap_or_default(),
                init: o.init.clone(),
                batch: o.options.batch.clone(),
                workdir: workdir.clone(),
            })
            .await?;
        }
        p.assigned.lock().unwrap().insert(job.plan.job_id.clone());
        Ok(())
    }

    async fn report_worker(
        &self,
        p: &Proc,
        transport: &str,
        status: WorkerStatus,
        reason: Option<String>,
    ) {
        let spec = p.spec.lock().unwrap().clone();
        let row = WorkerRow {
            name: p.worker.clone(),
            process: p.pid.load(Ordering::SeqCst).to_string(),
            host: self.opts.host.clone(),
            env: spec.env.clone(),
            cpu: spec.cpu,
            gpu: spec.gpu,
            memory: spec.memory.clone(),
            ops: serde_json::to_string(&spec.ops).unwrap_or_default(),
            transport: transport.into(),
            started: now_micros(),
            alive: status == WorkerStatus::Running,
            status,
            reason,
        };
        if let Err(e) = self
            .coord
            .call("worker", json!({"project": p.project, "row": row}))
            .await
        {
            tracing::warn!("reporting worker {}: {e}", p.id);
        }
    }

    async fn worker_connection(self: Arc<Self>, conn: Conn, h: Message) {
        let Message::Hello {
            process,
            project,
            worker,
            token,
            ops,
            code,
            language,
            ..
        } = &h
        else {
            return;
        };
        let project = match self.project_key(project) {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!("worker {process}: {e}; closing");
                return;
            }
        };
        let (process, worker, token) = (
            process.clone(),
            worker.clone().unwrap_or_else(|| DEFAULT_WORKER.into()),
            token.clone(),
        );
        let found = self
            .procs
            .lock()
            .unwrap()
            .values()
            .find(|p| Some(&p.token) == token.as_ref())
            .cloned();
        let proc = match found {
            Some(p) => p,
            None => {
                // A worker started by hand (`fg worker start`): it adds a process to its worker.
                let spec = self
                    .jobs
                    .lock()
                    .unwrap()
                    .values()
                    .filter(|j| j.project == project)
                    .find_map(|j| j.specs.iter().find(|s| s.name == worker).cloned())
                    .unwrap_or(WorkerSpec {
                        name: worker.clone(),
                        ops: vec![],
                        env: None,
                        cpu: 1.0,
                        gpu: 0.0,
                        memory: "4GB".into(),
                        count: 1,
                        hosts: vec!["*".into()],
                        fused: false,
                    });
                let p = Arc::new(Proc {
                    id: format!("{project}/{worker}/hand-{process}"),
                    project: project.clone(),
                    worker: worker.clone(),
                    spec: Mutex::new(spec),
                    token: String::new(),
                    pid: AtomicU32::new(process.parse().unwrap_or(0)),
                    peer: Mutex::new(None),
                    busy: AtomicBool::new(false),
                    logs: Arc::default(),
                    assigned: Mutex::default(),
                    wanted: AtomicBool::new(false),
                    hand_started: true,
                    running: Mutex::default(),
                    exit: tokio::sync::watch::Sender::new(None),
                    admitted: AtomicU64::new(0),
                    feeds: Mutex::default(),
                    calls: AtomicU32::new(0),
                    declared: Mutex::default(),
                    holds_instance: AtomicBool::new(false),
                });
                self.procs.lock().unwrap().insert(p.id.clone(), p.clone());
                p
            }
        };
        if let Ok(pid) = process.parse::<u32>() {
            proc.pid.store(pid, Ordering::SeqCst);
        }
        // A Python process serves its worker's ops of each job; its `Hello` lists those
        // it was started with.
        *proc.declared.lock().unwrap() = Declared {
            ops: if language == "python" {
                Vec::new()
            } else {
                ops.clone()
            },
            code: code.clone(),
        };
        // Lines and stream feeds of calls the previous connection never finished; call
        // ids restart with the connection.
        proc.logs.lock().unwrap().clear();
        proc.feeds.lock().unwrap().clear();
        let logs = proc.logs.clone();
        let (peer, mut incoming) = Peer::start_with_tap(
            conn,
            h,
            Arc::new(move |f: &Frame| {
                if let Message::Log {
                    job,
                    op,
                    stream,
                    line,
                } = &f.message
                {
                    logs.lock().unwrap().push((
                        (job.clone(), op.clone()),
                        LogLine {
                            stream: stream.clone(),
                            line: line.clone(),
                        },
                    ));
                }
            }),
        );
        let transport = peer.kind.as_str();
        // A worker on another machine (`fg worker start --connect fg://`) cannot open the node's
        // files: blobs and values travel as bytes both ways.
        let remote = peer.kind == fg_transport::TransportKind::Tcp;
        proc.assigned.lock().unwrap().clear();
        *proc.peer.lock().unwrap() = Some(peer.clone());
        self.report_worker(&proc, transport, WorkerStatus::Running, None)
            .await;
        let jobs: Vec<Arc<JobState>> = self.jobs.lock().unwrap().values().cloned().collect();
        for j in jobs.iter().filter(|j| j.project == proc.project) {
            if let Err(e) = self.assign(&proc, j).await {
                tracing::warn!("assign: {e}");
            }
        }
        self.notify.notify_waiters();

        let requests = Arc::new(tokio::sync::Semaphore::new(WORKER_REQUESTS));
        while let Some(frame) = incoming.recv().await {
            if let Message::Read {
                seq,
                call,
                param,
                pass,
                from,
                ..
            } = &frame.message
            {
                let feed = proc.feeds.lock().unwrap().get(call).cloned();
                let (peer, seq, call, param, pass, from) =
                    (peer.clone(), *seq, *call, param.clone(), *pass, *from);
                tokio::spawn(async move {
                    let _ = peer
                        .send(rows_reply(feed, seq, call, param, pass, from).await)
                        .await;
                });
            } else if matches!(
                frame.message,
                Message::Request { .. } | Message::Fetch { .. }
            ) {
                // Each in a task of its own: a slow one (a large `put_blob`) must not stop
                // this loop, whose queue also carries the log lines that results queue behind.
                let Ok(slot) = requests.clone().acquire_owned().await else {
                    break;
                };
                let (me, proc, peer) = (self.clone(), proc.clone(), peer.clone());
                tokio::spawn(async move {
                    me.worker_frame(&proc, &peer, remote, frame).await;
                    drop(slot);
                });
            }
        }
        {
            // The slot's restarted process may have connected already: leave its link alone.
            let mut link = proc.peer.lock().unwrap();
            if link.as_ref().is_some_and(|l| Arc::ptr_eq(l, &peer)) {
                *link = None;
                proc.busy.store(false, Ordering::SeqCst);
            }
        }
        let reason = match *proc.exit.borrow() {
            Some((_, Some(_))) => "out of memory: killed at its memory= limit",
            _ => "process exited",
        };
        self.report_worker(&proc, transport, WorkerStatus::Exited, Some(reason.into()))
            .await;
        if proc.hand_started {
            self.procs.lock().unwrap().remove(&proc.id);
        }
        self.notify.notify_waiters();
    }

    /// Answer a worker's `Request` or `Fetch`.
    async fn worker_frame(&self, proc: &Proc, peer: &Peer, remote: bool, frame: Frame) {
        if let Message::Request { seq, method, args } = &frame.message {
            let r = match remote {
                false => self
                    .worker_request(proc, method, args)
                    .await
                    .map(|v| (v, None)),
                true => {
                    self.remote_worker_request(proc, method, args, frame.body.as_ref())
                        .await
                }
            };
            let _ = peer.reply_frame(*seq, r).await;
        } else if let Message::Fetch {
            seq,
            hash,
            offset,
            len,
        } = &frame.message
        {
            let r = self.fetch_for_worker(proc, hash).await;
            let reply = match r {
                Ok(path) if remote => {
                    match fg_jobs::read_range(Path::new(&path), *offset, *len).await {
                        Ok(bytes) => Frame::with_body(
                            Message::Blob {
                                seq: *seq,
                                hash: hash.clone(),
                                offset: *offset,
                                path: None,
                            },
                            fg_jobs::bytes_batch(&bytes),
                        ),
                        Err(e) => Frame::new(Message::Error {
                            seq: *seq,
                            kind: "Storage".into(),
                            message: format!("blob {hash}: {e}"),
                        }),
                    }
                }
                Ok(path) => Frame::new(Message::Blob {
                    seq: *seq,
                    hash: hash.clone(),
                    offset: 0,
                    path: Some(path),
                }),
                Err(e) => Frame::new(Message::Error {
                    seq: *seq,
                    kind: e.kind().into(),
                    message: e.text(),
                }),
            };
            let _ = peer.send(reply).await;
        }
    }

    async fn project_of(&self, project: &str) -> Result<Arc<ProjectNode>> {
        self.projects
            .lock()
            .await
            .get(project)
            .cloned()
            .ok_or_else(|| Error::NotFound(format!("project {project} on this node")))
    }

    async fn fetch_for_worker(&self, proc: &Proc, hash: &str) -> Result<String> {
        self.fetch_blob(&proc.project, hash).await
    }

    /// A local path holding blob `hash` of `project`: this machine's disk cache, filled from
    /// a peer that announced the blob, else from the object store.
    pub(crate) async fn fetch_blob(&self, project: &str, hash: &str) -> Result<String> {
        let pn = self.project_of(project).await?;
        let blobs = pn.store.blobs();
        if let Some(p) = blobs.cached(hash) {
            return Ok(p.display().to_string());
        }
        for (node, addr) in self.announcer_addrs(project) {
            let fetched = async {
                let peer = self.peer(&node, &addr).await?;
                blobs
                    .cache_chunks(hash, fg_jobs::fetch_chunks(peer, hash.to_string()))
                    .await
            };
            match fetched.await {
                Ok(p) => {
                    tracing::info!(%hash, peer = %node, "blob from the peer that announced it");
                    return Ok(p.display().to_string());
                }
                Err(e) => tracing::debug!(%hash, peer = %node, "peer fetch: {e}"),
            }
        }
        let p = pn.tables.blob_path(hash).await?;
        tracing::info!(%hash, "blob from the object store");
        Ok(p.display().to_string())
    }

    /// `host`'s node sent or answered a batch of `project`, naming blobs it holds.
    pub(crate) fn announced(&self, project: &str, host: &str) {
        self.announcers
            .lock()
            .unwrap()
            .entry(project.to_string())
            .or_default()
            .insert(host.to_string());
    }

    /// Put the blobs `hashes` of `project` in this machine's disk cache, all at once, from
    /// the peers that announced them first, as a worker's own fetches go.
    pub(crate) async fn fetch_blobs(&self, project: &str, hashes: &[String]) -> Result<()> {
        let announced = self
            .announcers
            .lock()
            .unwrap()
            .get(project)
            .is_some_and(|h| !h.is_empty());
        if announced {
            use futures::{StreamExt, TryStreamExt};
            futures::stream::iter(hashes.iter().cloned())
                .map(|h| async move { self.fetch_blob(project, &h).await })
                .buffer_unordered(fg_store::BLOB_READS)
                .try_collect::<Vec<_>>()
                .await?;
            return Ok(());
        }
        let pn = self.project_of(project).await?;
        let blobs = pn.store.blobs();
        let missing: Vec<String> = hashes
            .iter()
            .filter(|h| blobs.cached(h).is_none())
            .cloned()
            .collect();
        blobs.fetch_many(&missing).await?;
        for hash in &missing {
            tracing::info!(%hash, "blob from the object store");
        }
        Ok(())
    }

    /// Nodes that sent or answered this node's batches of `project` (by host), with their
    /// node ids and addresses.
    fn announcer_addrs(&self, project: &str) -> Vec<(String, String)> {
        let hosts = self
            .announcers
            .lock()
            .unwrap()
            .get(project)
            .cloned()
            .unwrap_or_default();
        let jobs = self.jobs.lock().unwrap();
        hosts
            .into_iter()
            .filter_map(|host| {
                let p = jobs
                    .values()
                    .filter(|j| j.project == project)
                    .flat_map(|j| j.placement())
                    .find(|p| p.host == host && p.addr.is_some())?;
                Some((p.node.clone(), p.addr.clone()?))
            })
            .collect()
    }

    /// `worker_request` for a worker on another machine: `put_blob` carries the file's
    /// bytes, and a `value` reply carries the value's bytes (its path is the node's).
    async fn remote_worker_request(
        &self,
        proc: &Proc,
        method: &str,
        args: &Value,
        body: Option<&arrow_array::RecordBatch>,
    ) -> Result<(Value, Option<arrow_array::RecordBatch>)> {
        match method {
            "put_blob" => {
                let upload = args["upload"].as_str().unwrap_or_default();
                let pn = self.project_of(&proc.project).await?;
                let hash = pn
                    .store
                    .blobs()
                    .upload_part(upload, &fg_jobs::batch_bytes(body)?, args["last"] == true)
                    .await?;
                Ok((json!(hash), None))
            }
            "value" => {
                let v = self.worker_request(proc, method, args).await?;
                match v.as_str() {
                    Some(path) => {
                        let bytes = tokio::fs::read(path).await?;
                        Ok((v.clone(), Some(fg_jobs::bytes_batch(&bytes))))
                    }
                    None => Ok((v, None)),
                }
            }
            _ => Ok((self.worker_request(proc, method, args).await?, None)),
        }
    }

    async fn worker_request(&self, proc: &Proc, method: &str, args: &Value) -> Result<Value> {
        let pn = self.project_of(&proc.project).await?;
        match method {
            "put_blob" => {
                let path = args["path"]
                    .as_str()
                    .ok_or_else(|| Error::Protocol("put_blob needs a path".into()))?;
                Ok(json!(
                    pn.store.blobs().put_file_later(Path::new(path)).await?
                ))
            }
            "value" => {
                let base = args["key_base"].clone();
                let call = self
                    .coord
                    .call(
                        "latest_call",
                        json!({"project": proc.project, "base": base}),
                    )
                    .await?;
                match call["result_blob"].as_str() {
                    Some(h) => Ok(json!(pn.store.blobs().path(h).await?.display().to_string())),
                    None => Ok(Value::Null),
                }
            }
            "secret" => {
                self.coord
                    .call(
                        "secret",
                        json!({"project": proc.project, "name": args["name"]}),
                    )
                    .await
            }
            other => Err(Error::Protocol(format!("unknown worker call {other:?}"))),
        }
    }

    // ── peers ───────────────────────────────────────────────────────────────

    /// A connection to the node runtime `node` at `addr` (mutual TLS), kept open.
    pub(crate) async fn peer(&self, node: &str, addr: &str) -> Result<Arc<Peer>> {
        let mut peers = self.peers.lock().await;
        if let Some(p) = peers.get(node).filter(|p| !p.is_closed()) {
            return Ok(p.clone());
        }
        let tls = client_config(&self.opts.ca_pem, Some(&self.identity))?;
        let (conn, h) = dial(
            &Address::parse(addr)?,
            hello(&self.opts, None, None),
            Some(tls),
        )
        .await?;
        let (peer, mut incoming) = Peer::start(conn, h);
        // The peer reads stream parameters of the calls this node runs on its processes.
        let (feeds, answer, node_id) = (self.peer_feeds.clone(), peer.clone(), node.to_string());
        tokio::spawn(async move {
            while let Some(f) = incoming.recv().await {
                if let Message::Read {
                    seq,
                    call,
                    param,
                    pass,
                    from,
                    ..
                } = f.message
                {
                    let feed = feeds.lock().unwrap().get(&(node_id.clone(), call)).cloned();
                    let answer = answer.clone();
                    tokio::spawn(async move {
                        let _ = answer
                            .send(rows_reply(feed, seq, call, param, pass, from).await)
                            .await;
                    });
                }
            }
        });
        peers.insert(node.to_string(), peer.clone());
        Ok(peer)
    }

    /// Batches from a peer node for workers placed here, or a client's data requests.
    /// A peer is checked before it gets the node's `Hello`: one that fails gets an `Error`.
    async fn peer_connection(self: Arc<Self>, incoming: Incoming) {
        let from = match incoming.hello() {
            Message::Hello { role, .. } if role == "client" => {
                return self.client_connection(incoming).await;
            }
            Message::Hello { host, process, .. } => format!("{host}:{process}"),
            _ => return,
        };
        let (cert, hello) = (incoming.remote().cert.clone(), incoming.hello().clone());
        let serves = match self.check_peer(cert.as_deref(), &hello).await {
            Ok(serves) => serves,
            Err(e) => {
                tracing::warn!("peer {from}: {e}; closing");
                return incoming.refuse(e).await;
            }
        };
        let Ok((conn, h)) = incoming.accept().await else {
            return;
        };
        if let Message::Hello { role, .. } = &h
            && role == "worker"
        {
            return self.worker_connection(conn, h).await;
        }
        let (peer, mut incoming) = Peer::start(conn, h);
        while let Some(frame) = incoming.recv().await {
            let me = self.clone();
            let peer = peer.clone();
            let from = from.clone();
            let serves = serves.clone();
            tokio::spawn(async move {
                let seq = frame.message.request_seq().unwrap_or(0);
                let allowed = match &frame.message {
                    Message::Batch { job, .. } if serves != "*" => me
                        .jobs
                        .lock()
                        .unwrap()
                        .get(job)
                        .is_some_and(|j| fg_auth::org_of(&j.project) == serves),
                    _ => true,
                };
                if let Message::Batch { job, .. } = &frame.message {
                    let project = me.jobs.lock().unwrap().get(job).map(|j| j.project.clone());
                    if let (Some(project), Some((host, _))) = (project, from.rsplit_once(':')) {
                        me.announced(&project, host);
                    }
                }
                let r = if let Message::Fetch {
                    hash, offset, len, ..
                } = &frame.message
                {
                    me.serve_blob(seq, hash, *offset, *len, &serves).await
                } else if let Message::Request { method, args, .. } = &frame.message
                    && method == "push"
                {
                    me.pushed(seq, args, frame.body.clone(), &serves).await
                } else if allowed {
                    me.relay(&from, &peer, frame).await
                } else {
                    Err(Error::PermissionDenied(format!(
                        "peer {from} does not serve this job's project"
                    )))
                };
                let reply = match r {
                    Ok(f) => f,
                    Err(e) => Frame::new(Message::Error {
                        seq,
                        kind: e.kind().into(),
                        message: e.text(),
                    }),
                };
                let _ = peer.send(reply).await;
            });
        }
    }

    /// Mutual TLS: the coordinator says which projects the node behind the peer's
    /// certificate serves (`*` for all); batches of other projects' jobs are refused, and a
    /// worker must serve the project it names.
    async fn check_peer(&self, cert: Option<&[u8]>, hello: &Message) -> Result<String> {
        let Some(cert) = cert else {
            return Err(Error::PermissionDenied("no node certificate".into()));
        };
        let hex: String = cert.iter().map(|b| format!("{b:02x}")).collect();
        let v = self.coord.call("check_peer", json!({"cert": hex})).await?;
        let serves = v["org"].as_str().map(str::to_string).ok_or_else(|| {
            Error::PermissionDenied("the certificate belongs to no node token".into())
        })?;
        if let Message::Hello { role, project, .. } = hello
            && role == "worker"
            && serves != "*"
            && fg_auth::org_of(&self.project_key(project)?) != serves
        {
            return Err(Error::PermissionDenied(format!(
                "the worker's token does not serve project {project}"
            )));
        }
        Ok(serves)
    }

    /// The project key (`org.project`) of a project a worker started by hand names
    /// (`FG_PROJECT`): as named, or in this node's organization.
    fn project_key(&self, project: &str) -> Result<String> {
        match (project.contains('.'), &self.org) {
            (true, _) => Ok(project.to_string()),
            (false, Some(org)) => Ok(format!("{org}.{project}")),
            (false, None) => Err(Error::Definition(format!(
                "this node serves every organization: name the project with its organization, FG_PROJECT=<org>.{project}"
            ))),
        }
    }

    /// A client's data connection (`data_node` on the coordinator): `p.sql`, uploads and
    /// downloads of its project's blobs run here, never on the coordinator. The Hello's token
    /// is the one-time ticket the coordinator gave the client.
    async fn client_connection(self: Arc<Self>, incoming: Incoming) {
        let Message::Hello { token, .. } = incoming.hello() else {
            return;
        };
        let ticket = token.clone().unwrap_or_default();
        let checked = self
            .coord
            .call("check_ticket", json!({"ticket": ticket}))
            .await;
        let pn = match checked {
            Ok(v) => {
                let scope: fg_system::Scope =
                    serde_json::from_value(v["scope"].clone()).unwrap_or_default();
                let project = v["project"].as_str().unwrap_or_default().to_string();
                let store = v["store"].as_str().unwrap_or_default().to_string();
                let credentials: Option<StoreOptions> =
                    serde_json::from_value(v["credentials"].clone()).unwrap_or_default();
                let catalog = v["catalog"].as_str().unwrap_or_default().to_string();
                self.project(&project, (store, credentials), &catalog)
                    .await
                    .map(|pn| (project, pn, scope))
            }
            Err(e) => Err(e),
        };
        let (project, pn, scope) = match pn {
            Ok(x) => x,
            Err(e) => {
                tracing::warn!("client data connection rejected: {e}");
                return incoming.refuse(e).await;
            }
        };
        let Ok((conn, h)) = incoming.accept().await else {
            return;
        };
        let (peer, mut incoming) = Peer::start(conn, h);
        let mut handles = Vec::new();
        // Each query's credit: batches it may send before the client acks more.
        let windows: Arc<Mutex<HashMap<u64, Arc<tokio::sync::Semaphore>>>> = Arc::default();
        while let Some(frame) = incoming.recv().await {
            match &frame.message {
                Message::Request { method, .. } if Self::is_actor_request(method) => {
                    handles.extend(self.client_actor_request(&peer, &project, &frame).await);
                    continue;
                }
                Message::Ack { seq } => {
                    if let Some(w) = windows.lock().unwrap().get(seq) {
                        w.add_permits(1);
                    }
                    continue;
                }
                // The client dropped the query's reader.
                Message::SqlRows { seq, end: true } => {
                    if let Some(w) = windows.lock().unwrap().remove(seq) {
                        w.close();
                    }
                    continue;
                }
                _ => {}
            }
            let seq = frame.message.request_seq().unwrap_or(0);
            let window =
                matches!(&frame.message, Message::Request { method, .. } if method == "sql").then(
                    || {
                        let w = Arc::new(tokio::sync::Semaphore::new(fg_protocol::SQL_WINDOW));
                        windows.lock().unwrap().insert(seq, w.clone());
                        w
                    },
                );
            let (peer, pn, project, windows, coord) = (
                peer.clone(),
                pn.clone(),
                project.clone(),
                windows.clone(),
                self.coord.clone(),
            );
            tokio::spawn(async move {
                let r = match (&frame.message, window) {
                    (Message::Request { args, .. }, Some(w)) => {
                        let r = client_sql(&peer, &pn, seq, args, scope, &w).await;
                        windows.lock().unwrap().remove(&seq);
                        r
                    }
                    _ => client_request(&peer, &pn, &coord, &project, frame).await,
                };
                if let Err(e) = r {
                    let _ = peer.reply(seq, Err(e)).await;
                }
            });
        }
        for w in windows.lock().unwrap().values() {
            w.close();
        }
        self.detach_all(&project, handles).await;
    }

    /// Rows a partition lease of a split job pushed to this, its home node.
    async fn pushed(
        &self,
        seq: u64,
        args: &Value,
        body: Option<arrow::array::RecordBatch>,
        serves: &str,
    ) -> Result<Frame> {
        let job = args["job"].as_str().unwrap_or_default();
        let j = self
            .jobs
            .lock()
            .unwrap()
            .get(job)
            .cloned()
            .filter(|j| serves == "*" || fg_auth::org_of(&j.project) == serves)
            .ok_or_else(|| Error::NotFound(format!("job {job} is not running here")))?;
        let inbox = j
            .inbox
            .clone()
            .ok_or_else(|| Error::Protocol(format!("{job} is not split with this home node")))?;
        let msg = body.map(|b| Msg::rows(b, args["fresh"].as_bool().unwrap_or(true)));
        inbox
            .deliver(
                args["table"].as_str().unwrap_or_default(),
                args["lo"].as_u64().unwrap_or(0) as u32,
                args["generation"].as_u64().unwrap_or(0),
                msg,
            )
            .await?;
        Ok(Frame::new(Message::Reply {
            seq,
            value: Value::Null,
        }))
    }

    /// A blob this node holds, for a peer it announced it to, from the projects that peer
    /// serves. Only the disk cache: a peer that misses goes to the object store itself.
    async fn serve_blob(
        &self,
        seq: u64,
        hash: &str,
        offset: u64,
        len: Option<u64>,
        serves: &str,
    ) -> Result<Frame> {
        let projects: Vec<Arc<ProjectNode>> = self
            .projects
            .lock()
            .await
            .iter()
            .filter(|(name, _)| serves == "*" || fg_auth::org_of(name) == serves)
            .map(|(_, p)| p.clone())
            .collect();
        let path = projects
            .iter()
            .find_map(|p| p.store.blobs().cached(hash))
            .ok_or_else(|| Error::NotFound(format!("blob {hash} is not cached here")))?;
        let bytes = fg_jobs::read_range(&path, offset, len).await?;
        Ok(Frame::with_body(
            Message::Blob {
                seq,
                hash: hash.to_string(),
                offset,
                path: None,
            },
            fg_jobs::bytes_batch(&bytes),
        ))
    }

    /// The job of a relayed `Batch`. Its lease reaches each node on its own, so a peer can
    /// relay rows before this node has the job.
    async fn relayed_job(&self, job: &str) -> Result<Arc<JobState>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let added = self.job_added.notified();
            tokio::pin!(added);
            added.as_mut().enable();
            if let Some(j) = self.jobs.lock().unwrap().get(job).cloned() {
                return Ok(j);
            }
            if tokio::time::timeout_at(deadline, added).await.is_err() {
                return Err(Error::NotFound(format!("relayed job {job}")));
            }
        }
    }

    /// Run a peer's `Batch` / `Read` on a local process, or stop a call it relayed here
    /// (`Request` `abort`); the reply keeps the peer's seq. `back` is the connection the
    /// frame came on: a relayed call reads its stream parameters over it.
    async fn relay(&self, from: &str, back: &Arc<Peer>, frame: Frame) -> Result<Frame> {
        let peer_seq = frame.message.request_seq().unwrap_or(0);
        let (mut reply, project) = match &frame.message {
            Message::Request { method, args, .. } if method == "abort" => {
                let call = args["call"].as_u64().unwrap_or_default();
                let r = self
                    .relayed
                    .lock()
                    .unwrap()
                    .remove(&(from.to_string(), call));
                if let Some(r) = r {
                    kill(r.proc.pid.load(Ordering::SeqCst));
                    r.release(self);
                }
                return Ok(Frame::new(Message::Reply {
                    seq: peer_seq,
                    value: Value::Null,
                }));
            }
            Message::Read { call, max_rows, .. } => {
                let (call, closing) = (*call, *max_rows == 0);
                let r = self
                    .relayed
                    .lock()
                    .unwrap()
                    .get(&(from.to_string(), call))
                    .cloned()
                    .ok_or_else(|| Error::NotFound(format!("relayed call {call}")))?;
                let mut f = frame;
                if let Message::Read { call, seq, .. } = &mut f.message {
                    *call = r.call;
                    *seq = r.proc.connected().map(|p| p.seq()).unwrap_or(0);
                }
                let out = crate::pool::exec_on(&r.proc, None, f).await;
                // Lines of relayed calls do not reach the peer: they are dropped here.
                r.proc.take_logs(&r.of);
                let ends = matches!(&out, Ok(f) if matches!(f.message, Message::Return { .. }));
                if closing || ends || out.is_err() {
                    self.relayed
                        .lock()
                        .unwrap()
                        .remove(&(from.to_string(), call));
                    r.release(self);
                }
                (out?, r.proc.project.clone())
            }
            Message::Batch {
                job,
                op,
                mode,
                process,
                ..
            } => {
                let (op, mode, process) = (op.clone(), *mode, *process);
                let of = (job.clone(), op.clone());
                let job = self.relayed_job(job).await?;
                let (proc, hold) = match (mode, process) {
                    (fg_protocol::BatchMode::Stream | fg_protocol::BatchMode::Source, Some(k)) => {
                        let worker = job
                            .workers_of(&op)
                            .into_iter()
                            .next()
                            .ok_or_else(|| Error::Planning(format!("no worker serves {op}")))?;
                        let p =
                            crate::pool::acquire_local_shared(self, &job, &op, &worker, k).await?;
                        (p, Hold::Shared)
                    }
                    (_, Some(k)) => {
                        let worker = job
                            .specs
                            .iter()
                            .find(|w| w.fused && w.ops.contains(&op))
                            .map(|w| w.name.clone())
                            .ok_or_else(|| {
                                Error::Planning(format!("no fused worker serves {op}"))
                            })?;
                        let p =
                            crate::pool::acquire_local_index(self, &job, &op, &worker, k).await?;
                        (p, Hold::Busy)
                    }
                    (_, None) => (
                        crate::pool::acquire_local(self, &job, &op).await?,
                        Hold::Busy,
                    ),
                };
                let mut f = frame;
                if let Message::Batch { seq, .. } = &mut f.message {
                    *seq = proc.connected().map(|p| p.seq()).unwrap_or(0);
                }
                if let Some(body) = &f.body {
                    let mut keys = Vec::new();
                    fg_store::batch_blobs(body, &mut keys);
                    let hashes: Vec<String> = keys.iter().map(|k| k.to_hex()).collect();
                    if let Err(e) = self.fetch_blobs(&proc.project, &hashes).await {
                        tracing::debug!("fetching blobs ahead of {op}: {e}");
                    }
                }
                let local_seq = f.message.request_seq().unwrap_or(0);
                let relayed = Relayed {
                    proc: proc.clone(),
                    call: local_seq,
                    of,
                    hold,
                };
                if mode == fg_protocol::BatchMode::Stream {
                    proc.feeds.lock().unwrap().insert(
                        local_seq,
                        Arc::new(PeerFeed {
                            peer: back.clone(),
                            call: peer_seq,
                        }),
                    );
                }
                let mut r = crate::pool::exec_on(&proc, Some(&*job), f).await;
                proc.take_logs(&relayed.of);
                // The reply crosses machines: GPU handles stay here, released by their producer.
                if let Ok(reply) = &mut r
                    && let Some(body) = &reply.body
                {
                    let (host_only, handles) = fg_protocol::split_handles(body);
                    if !handles.is_empty() {
                        for (h, _) in handles {
                            crate::pool::send_discard(&proc, h).await;
                        }
                        reply.body = Some(host_only);
                    }
                }
                let lives = matches!(
                    mode,
                    fg_protocol::BatchMode::Source | fg_protocol::BatchMode::Stream
                );
                if lives && r.is_ok() {
                    self.relayed
                        .lock()
                        .unwrap()
                        .insert((from.to_string(), peer_seq), relayed);
                } else {
                    relayed.release(self);
                }
                (r?, proc.project.clone())
            }
            other => {
                return Err(Error::Protocol(format!("peer sent {}", other.name())));
            }
        };
        // The peer commits what this reply names: blobs made here are in the store first.
        self.project_of(&project)
            .await?
            .store
            .blobs()
            .settle()
            .await?;
        set_reply_seq(&mut reply.message, peer_seq);
        Ok(reply)
    }
}

/// A client's query: result batches as DataFusion yields them, at most `SQL_WINDOW` ahead
/// of the client's acks.
async fn client_sql(
    peer: &Peer,
    pn: &ProjectNode,
    seq: u64,
    args: &Value,
    scope: fg_system::Scope,
    window: &tokio::sync::Semaphore,
) -> Result<()> {
    let query = args["query"]
        .as_str()
        .ok_or_else(|| Error::Protocol("sql needs a query".into()))?;
    let params = fg_sql::Params::from_json(args["params"].as_str())?;
    pn.tables.load_placement(&pn.catalog).await?;
    let snap = fg_sql::Snapshot {
        scope,
        ..pn.sql.client_snapshot(args["recipes"].as_str()).await?
    };
    let mut stream = pn.sql.query(query, &params, &snap).await?;
    let mut batch = Some(arrow::array::RecordBatch::new_empty(stream.schema()));
    while let Some(b) = batch {
        window
            .acquire()
            .await
            .map_err(|_| Error::Cancelled)?
            .forget();
        peer.send(Frame::with_body(Message::SqlRows { seq, end: false }, b))
            .await?;
        batch = futures::StreamExt::next(&mut stream)
            .await
            .transpose()
            .map_err(Error::sql)?;
    }
    peer.send_message(Message::SqlRows { seq, end: true }).await
}

/// One request of a client's data connection; replies are sent here, errors by the caller.
async fn client_request(
    peer: &Arc<Peer>,
    pn: &ProjectNode,
    coord: &Arc<CoordLink>,
    project: &str,
    frame: Frame,
) -> Result<()> {
    let blobs = pn.store.blobs();
    match &frame.message {
        Message::Fetch {
            seq,
            hash,
            offset,
            len,
        } => {
            if !pn.tables.blob_exists(hash).await? {
                return Err(Error::PermissionDenied(format!(
                    "blob {hash} is not in project {project:?}"
                )));
            }
            let path = pn.tables.blob_path(hash).await?;
            let bytes = fg_jobs::read_range(&path, *offset, *len).await?;
            peer.send(Frame::with_body(
                Message::Blob {
                    seq: *seq,
                    hash: hash.clone(),
                    offset: *offset,
                    path: None,
                },
                fg_jobs::bytes_batch(&bytes),
            ))
            .await
        }
        Message::Request { seq, method, args } => {
            let seq = *seq;
            let v = match method.as_str() {
                // `fg ui`: sizes from metadata, read here as the store is.
                "sizes" => {
                    let names: Vec<String> =
                        serde_json::from_value(args["tables"].clone()).map_err(Error::protocol)?;
                    pn.tables.sizes(&names).await?
                }
                "storage" => pn.tables.storage().await?,
                "sample" => {
                    let columns: Option<Vec<String>> =
                        serde_json::from_value(args["columns"].clone()).map_err(Error::protocol)?;
                    let table = args["table"].as_str().unwrap_or_default();
                    pn.tables.sample(table, columns).await?
                }
                "has_blob" => json!(
                    blobs
                        .exists(args["hash"].as_str().unwrap_or_default())
                        .await?
                ),
                // Kept in this node's disk cache past the job: a later job here reads the
                // client's uploads (its code bundles first) without fetching them back.
                "put_blob" => {
                    let upload = args["upload"].as_str().unwrap_or_default();
                    let part = fg_jobs::batch_bytes(frame.body.as_ref())?;
                    let hash = blobs
                        .upload_part(upload, &part, args["last"] == true)
                        .await?;
                    blobs.keep(hash.clone());
                    json!(hash)
                }
                // Before the client names its uploads in a job (or an actor call).
                "settle" => {
                    blobs.settle().await?;
                    Value::Null
                }
                // Edits of editable tables: written here, committed by the coordinator.
                "sync_literal" | "append" | "update" | "delete" => {
                    let table = args["table"].as_str().unwrap_or_default();
                    let body = || {
                        frame
                            .body
                            .clone()
                            .ok_or_else(|| Error::Protocol(format!("{method} needs a body")))
                    };
                    let req = match method.as_str() {
                        "sync_literal" => fg_tables::EditRequest::Literal {
                            rows: body()?,
                            hash: args["hash"].as_str().unwrap_or_default().to_string(),
                        },
                        "append" => fg_tables::EditRequest::Append(body()?),
                        "update" => fg_tables::EditRequest::Update(body()?),
                        _ => fg_tables::EditRequest::Delete(
                            args["row_id"].as_str().unwrap_or_default().to_string(),
                        ),
                    };
                    pn.tables.load_placement(&pn.catalog).await?;
                    let batch: Vec<_> = req.batch().into_iter().collect();
                    pn.tables.settle_blobs(table, &batch).await?;
                    let edits = RemoteEdits { coord, project };
                    json!(pn.tables.edit(&edits, table, req).await?)
                }
                other => {
                    return Err(Error::Protocol(format!(
                        "a node runtime serves no client call {other:?}"
                    )));
                }
            };
            peer.reply(seq, Ok(v)).await
        }
        other => Err(Error::Protocol(format!("client sent {}", other.name()))),
    }
}

/// The coordinator's side of a client's edit run on this node.
struct RemoteEdits<'a> {
    coord: &'a CoordLink,
    project: &'a str,
}

impl fg_tables::EditCommitter for RemoteEdits<'_> {
    fn reserve<'a>(&'a self, table: &'a str, n: u64) -> BoxFuture<'a, Result<u64>> {
        Box::pin(async move {
            let args = json!({"project": self.project, "table": table, "n": n});
            let v = self.coord.call("edit_reserve", args).await?;
            v.as_u64()
                .ok_or_else(|| Error::Protocol("edit_reserve: no position".into()))
        })
    }

    fn commit(&self, edit: fg_tables::Edit) -> BoxFuture<'_, Result<fg_tables::Committed>> {
        Box::pin(async move {
            let (wire, body) = edit.into_wire();
            let args = json!({"project": self.project, "edit": wire});
            let v = self.coord.call_once("edit_commit", args, body).await?;
            Ok(match v["stale"].as_bool() {
                Some(true) => fg_tables::Committed::Stale,
                _ => fg_tables::Committed::Version(v["version"].as_u64()),
            })
        })
    }
}

/// The answer to a `Read` of a stream parameter: the next rows from `feed`.
async fn rows_reply(
    feed: Option<Arc<dyn StreamFeed>>,
    seq: u64,
    call: u64,
    param: String,
    pass: u64,
    from: u64,
) -> Frame {
    let reply = match feed {
        None => Err(Error::NotFound(format!("stream of call {call}"))),
        Some(f) => f.read(&param, pass, from).await,
    };
    match reply {
        Ok(rows) => Frame {
            message: Message::Rows {
                seq,
                call,
                param,
                end: rows.is_none(),
            },
            body: rows,
        },
        Err(e) => Frame::new(Message::Error {
            seq,
            kind: e.kind().into(),
            message: e.text(),
        }),
    }
}

/// Stream parameters of a call relayed from a peer: the worker's reads go back to the
/// peer that runs the call's stage, over the connection the call came on.
struct PeerFeed {
    peer: Arc<Peer>,
    call: u64,
}

impl StreamFeed for PeerFeed {
    fn read(
        &self,
        param: &str,
        pass: u64,
        offset: u64,
    ) -> futures::future::BoxFuture<'_, Result<Option<arrow_array::RecordBatch>>> {
        let msg = Message::Read {
            seq: self.peer.seq(),
            call: self.call,
            param: param.to_string(),
            pass,
            from: offset,
            max_rows: 0,
        };
        Box::pin(async move {
            let f = self.peer.request(Frame::new(msg)).await?;
            match f.message {
                Message::Rows { end: true, .. } => Ok(None),
                Message::Rows { .. } => Ok(f.body),
                Message::Error { kind, message, .. } => Err(Error::from_wire(&kind, &message)),
                other => Err(Error::Protocol(format!(
                    "expected Rows, got {}",
                    other.name()
                ))),
            }
        })
    }
}

pub(crate) fn set_reply_seq(m: &mut Message, to: u64) {
    match m {
        Message::Result { seq, .. }
        | Message::Yield { seq, .. }
        | Message::Return { seq, .. }
        | Message::Blob { seq, .. }
        | Message::Ack { seq }
        | Message::Reply { seq, .. }
        | Message::Rows { seq, .. }
        | Message::Error { seq, .. }
        | Message::SqlRows { seq, .. } => *seq = to,
        _ => {}
    }
}

/// Stop processes taken out of the node's slots: a process the node started is killed (and
/// not restarted); one started by hand is told to exit by closing its connection.
fn stop_processes(procs: Vec<Arc<Proc>>) {
    for p in procs {
        p.wanted.store(false, Ordering::SeqCst);
        match (p.hand_started, p.connected()) {
            (true, Some(peer)) => {
                tokio::spawn(async move { peer.close().await });
            }
            (true, None) => {}
            // Closing its connection lets the process call its instances' `close()` and
            // exit; one still alive after `STOP_GRACE` is killed.
            (false, peer) => {
                let pid = p.pid.load(Ordering::SeqCst);
                tokio::spawn(async move {
                    let alive = || pid > 0 && Path::new(&format!("/proc/{pid}")).exists();
                    if let Some(peer) = peer {
                        peer.close().await;
                        let until = tokio::time::Instant::now() + STOP_GRACE;
                        while alive() && tokio::time::Instant::now() < until {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    }
                    if alive() {
                        kill(pid);
                    }
                });
            }
        }
    }
}

pub(crate) fn kill(pid: u32) {
    if pid > 0 {
        let _ = std::process::Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status();
    }
}

/// A job's lease as the coordinator sent it.
/// A leased job as `NodeHost::register` took it.
/// Clears `JobState::leasing` when a node's loop of partition leases ends.
struct Leasing<'a>(&'a JobState);

impl Drop for Leasing<'_> {
    fn drop(&mut self) {
        self.0.leasing.store(false, Ordering::SeqCst);
    }
}

enum Registered {
    New(Arc<JobState>),
    /// A re-lease of a job this node runs: its workers start again where they are missing.
    Running(Arc<JobState>),
    /// A re-lease of a job whose partition leases this node no longer asks for: it asks
    /// again.
    Leasing(Arc<JobState>),
}

struct Leased {
    project: String,
    store: String,
    credentials: Option<StoreOptions>,
    catalog: String,
    home: String,
    chunked: bool,
}

/// Where a partition lease of a split job sends its rows: its home node's inbox, over the
/// node-to-node connection unless the home node is this one.
struct PushOutlet {
    node: Arc<NodeHost>,
    job: Arc<JobState>,
    home: String,
    home_addr: String,
    lo: u32,
    generation: u64,
}

impl Outlet for PushOutlet {
    fn push(&self, table: &str, msg: Option<Msg>) -> BoxFuture<'_, Result<()>> {
        let table = table.to_string();
        Box::pin(async move {
            if let Some(inbox) = &self.job.inbox {
                return inbox.deliver(&table, self.lo, self.generation, msg).await;
            }
            let peer = self.node.peer(&self.home, &self.home_addr).await?;
            let args = json!({
                "job": self.job.plan.job_id,
                "table": table,
                "lo": self.lo,
                "generation": self.generation,
                "fresh": msg.as_ref().is_none_or(|m| m.kind.is_fresh()),
            });
            peer.call_frame("push", args, msg.map(|m| m.batch)).await?;
            Ok(())
        })
    }
}

/// How a run ended, as the coordinator records it.
/// Write the node's log now with the ends of the leases waiting for a tick, and wait for them.
/// With none waiting it writes nothing: the log is the project's, other jobs' writes in it
/// keep their tick.
async fn end_now(
    more: &AtomicBool,
    log: &NodeLog,
    ending: &mut std::collections::VecDeque<AbortOnDrop<Result<()>>>,
) -> Result<()> {
    if ending.is_empty() {
        return Ok(());
    }
    more.store(false, Ordering::SeqCst);
    log.flush().await;
    while let Some(end) = ending.pop_front() {
        end.join().await?;
    }
    Ok(())
}

/// A cancelled job's failure is the cancel's: it killed the processes the job ran on.
fn outcome(r: &Result<()>, job: &JobState) -> (&'static str, Option<String>) {
    match r {
        Ok(()) => ("succeeded", None),
        Err(Error::Cancelled) => ("cancelled", None),
        Err(_) if job.cancelled.load(Ordering::SeqCst) => ("cancelled", None),
        Err(e) => ("failed", Some(e.to_string())),
    }
}

/// The coordinator as the node runtime sees it: every call is an FGP request.
struct RemoteControl {
    node: Arc<NodeHost>,
    project: String,
    job: Arc<JobState>,
    progress: Arc<ProgressReports>,
}

/// The fleet tables of a project's queries here: the coordinator holds them (`fleet`).
struct CoordFleet {
    coord: Arc<CoordLink>,
    project: String,
}

impl CoordFleet {
    async fn ask<T: serde::de::DeserializeOwned>(
        &self,
        table: &str,
        scope: fg_system::Scope,
    ) -> Result<T> {
        let v = self
            .coord
            .call(
                "fleet",
                json!({"project": self.project, "table": table, "scope": scope}),
            )
            .await?;
        serde_json::from_value(v).map_err(Error::protocol)
    }
}

impl fg_system::Fleet for CoordFleet {
    fn projects(
        &self,
        scope: fg_system::Scope,
    ) -> BoxFuture<'_, Result<Vec<fg_system::ProjectRow>>> {
        Box::pin(self.ask("projects", scope))
    }

    fn nodes(&self, scope: fg_system::Scope) -> BoxFuture<'_, Result<Vec<fg_system::NodeRow>>> {
        Box::pin(self.ask("nodes", scope))
    }

    fn running(&self) -> BoxFuture<'_, Result<fg_system::Running>> {
        Box::pin(self.ask("running", fg_system::Scope::Org))
    }
}

/// A job's progress deltas on their way to the coordinator. Deltas of one op add up while a
/// report is in flight, so a slow coordinator holds one entry per op, not one per batch.
struct ProgressReports {
    coord: Arc<CoordLink>,
    project: String,
    job: String,
    pending: Mutex<BTreeMap<String, Progress>>,
    wake: Notify,
    /// Held while reports are sent, so `send` returns after every earlier delta arrived.
    sending: tokio::sync::Mutex<()>,
}

impl ProgressReports {
    fn add(&self, op: &str, d: Progress) {
        let mut pending = self.pending.lock().unwrap();
        let e = pending.entry(op.to_string()).or_default();
        *e += d;
        drop(pending);
        self.wake.notify_one();
    }

    async fn send(&self) {
        let _sending = self.sending.lock().await;
        let pending = std::mem::take(&mut *self.pending.lock().unwrap());
        for (op, delta) in pending {
            let _ = self
                .coord
                .call(
                    "progress",
                    json!({"project": self.project, "job": self.job, "op": op, "delta": delta}),
                )
                .await;
        }
    }
}

struct AbortOnDrop<T = ()>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl AbortOnDrop<Result<()>> {
    async fn join(mut self) -> Result<()> {
        (&mut self.0)
            .await
            .map_err(|e| Error::Worker(format!("a partition lease panicked: {e}")))?
    }
}

impl ControlPlane for RemoteControl {
    fn committed(&self, record: CommitRecord) -> BoxFuture<'_, Result<u64>> {
        Box::pin(async move {
            let v = self
                .node
                .coord
                .call(
                    "committed",
                    json!({
                        "project": self.project,
                        "generation": self.job.generation.load(Ordering::SeqCst),
                        "record": record,
                    }),
                )
                .await?;
            Ok(v.as_u64().unwrap_or(0))
        })
    }

    fn find_call(&self, call_key: fg_core::Key) -> BoxFuture<'_, Result<Option<CallRecord>>> {
        Box::pin(async move {
            let v = self
                .node
                .coord
                .call(
                    "find_call",
                    json!({"project": self.project, "key": call_key}),
                )
                .await?;
            serde_json::from_value(v).map_err(Error::protocol)
        })
    }

    fn latest_call(&self, base: fg_core::Key) -> BoxFuture<'_, Result<Option<CallRecord>>> {
        Box::pin(async move {
            let v = self
                .node
                .coord
                .call(
                    "latest_call",
                    json!({"project": self.project, "base": base}),
                )
                .await?;
            serde_json::from_value(v).map_err(Error::protocol)
        })
    }

    fn record_call(&self, record: CallRecord) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.node
                .coord
                .call(
                    "record_call",
                    json!({"project": self.project, "record": record}),
                )
                .await?;
            Ok(())
        })
    }

    fn progress(&self, _job_id: &str, op: &str, delta: Progress) {
        self.progress.add(op, delta);
    }

    fn is_cancelled(&self, _job_id: &str) -> bool {
        self.job.cancelled.load(Ordering::SeqCst)
    }

    fn index_cache(&self, op: &str) -> BoxFuture<'_, Result<()>> {
        let op = op.to_string();
        Box::pin(async move {
            self.node
                .coord
                .call("index_cache", json!({"project": self.project, "op": op}))
                .await?;
            Ok(())
        })
    }

    fn report_produced(&self, table: &str, version: u64) -> BoxFuture<'_, Result<()>> {
        let table = table.to_string();
        Box::pin(async move {
            self.node
                .coord
                .call(
                    "report_produced",
                    json!({"job": self.job.plan.job_id, "table": table, "version": version}),
                )
                .await?;
            Ok(())
        })
    }

    fn produced(&self, table: &str) -> BoxFuture<'_, Result<Option<u64>>> {
        let table = table.to_string();
        Box::pin(async move {
            let v = self
                .node
                .coord
                .call(
                    "produced",
                    json!({"job": self.job.plan.job_id, "table": table}),
                )
                .await?;
            Ok(v.as_u64())
        })
    }
}

/// The buffer budget of a node: its limit less the memory its workers hold and headroom,
/// never under `fg_core::MIN_BUFFERS`.
fn buffers(limit: u64, workers: u64) -> u64 {
    limit
        .saturating_sub(workers)
        .saturating_sub(fg_core::headroom(limit as usize) as u64)
        .max(fg_core::MIN_BUFFERS)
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
}
