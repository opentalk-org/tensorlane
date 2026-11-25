//! `fg node`: one node runtime per machine. It joins the coordinator, starts the worker
//! processes placed on this machine (in its deployment mode) and restarts crashed ones,
//! runs the jobs leased to it with `fg-node`, and relays batches for peers whose
//! jobs use workers placed here.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::execution::{Inbox, LogLine, Msg, NodeRuntime, Outlet, SplitSide, StreamFeed};
use fg_core::parse_memory;
use fg_core::{Config, Error, PartitionRange, Result};
use fg_protocol::transport::identity_from;
use fg_protocol::transport::tls::{ClientAuth, Identity, client_config, hostname, server_config};
use fg_protocol::transport::{Address, Conn, Incoming, Listener, Peer, dial};
use fg_protocol::{
    CallRecord, CodeRef, CommitRecord, ControlPlane, Frame, JobPlan, Message, Placement, Progress,
    Resources, WorkerSpec,
};
use fg_protocol::{DEFAULT_WORKER, worker_specs};
use fg_store::auth::Policy;
use fg_store::auth::policy_rejects;
use fg_store::catalog::{Catalog, WorkerRow, WorkerStatus, now_micros};
use fg_store::sql::SqlEngine;
use fg_store::tables::{DIFF_ROWS, Diff, Tables};
use fg_store::{CredentialSource, Credentials, Store, StoreOptions};
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::commit_log::{JobLog, LeaseEnd, NodeLog};
use crate::launch::{
    Launch, Mode, cgroup_wrapper, docker_create, docker_image, k3s_pod, oom_score_wrapper,
};
use crate::pool::JobPool;
use crate::{bundle, env};

mod coordinator;
mod disk;
mod leases;
mod peers;
mod processes;
mod worker_link;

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
    /// The GPUs it holds while it runs, each with the fraction of it (`process` mode).
    pub devices: Mutex<Vec<(usize, f64)>>,
    /// The env and image directories it runs from: the disk budget keeps them.
    pub uses: Mutex<Vec<PathBuf>>,
    /// Why it does not run yet (admission's `fg.workers.reason`).
    pub waiting: Mutex<Option<String>>,
    /// In `docker` and `k3s` mode, the container or pod it runs in.
    pub container: Mutex<Option<Container>>,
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
}

#[derive(Clone)]
pub(crate) enum Container {
    Docker(String),
    Pod(String),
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

    /// Kill the process now: its pid, or in `docker` and `k3s` mode its container.
    pub fn kill(&self) {
        kill(self.pid.load(Ordering::SeqCst));
        let container = self.container.lock().unwrap().clone();
        let stopped = async move {
            match container {
                Some(Container::Docker(name)) => crate::docker::kill(&name).await,
                Some(Container::Pod(name)) => crate::kube::delete_pod("fieldgraph", &name).await,
                None => Ok(()),
            }
        };
        tokio::spawn(async move {
            if let Err(e) = stopped.await {
                tracing::warn!("stopping a worker container: {e}");
            }
        });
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
    /// Partition leases the coordinator gave with the job, not started yet: the lease loop
    /// runs them before it asks for more.
    given: Mutex<std::collections::VecDeque<serde_json::Value>>,
    /// Coverage its runs recorded, sent with the next end of a lease or of the job.
    covers: Mutex<Vec<serde_json::Value>>,
    /// Where its workers run; the coordinator sends a new one when a machine holding some
    /// is lost.
    placement: Mutex<Vec<Placement>>,
    pub specs: Vec<WorkerSpec>,
    pub cancelled: AtomicBool,
    /// On the home node of a split job: the rows its partition leases push here.
    inbox: Option<Arc<Inbox>>,
}

impl JobState {
    pub fn take_covers(&self) -> Vec<serde_json::Value> {
        std::mem::take(&mut *self.covers.lock().unwrap())
    }

    pub fn placement(&self) -> Vec<Placement> {
        self.placement.lock().unwrap().clone()
    }

    /// The code version `op` is keyed by in this job (`None`: none declared), fixed when the
    /// job was planned: only processes declaring it run the op's batches.
    pub fn code(&self, op: &str) -> Option<&str> {
        self.plan.declared.get(op).map(String::as_str)
    }

    /// The planning error of an op whose worker no node can hold: it fails once the op has
    /// rows to compute.
    pub fn placed(&self, op: &str) -> fg_core::Result<()> {
        let names = self.workers_of(op);
        match self
            .placement()
            .into_iter()
            .find_map(|p| p.unplaced.filter(|_| names.contains(&p.worker)))
        {
            Some(why) => Err(Error::Planning(why)),
            None => Ok(()),
        }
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
    actors: Arc<crate::execution::Actors>,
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
    /// Worker rows for the coordinator's `fg.workers`, sent in order by one task: no
    /// worker's start waits for its row to be recorded.
    pub(crate) worker_rows: tokio::sync::mpsc::UnboundedSender<Value>,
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
    /// `call` with a body on the first attempt; a retry on the next connection sends `args`
    /// alone, once `stored` has written the body where the coordinator reads it, for a body
    /// whose effect the coordinator may have applied already (a commit log's bytes: a retry
    /// has the coordinator read the log, sealed once built).
    pub(crate) async fn call_with_body(
        &self,
        method: &str,
        args: Value,
        body: arrow_array::RecordBatch,
        stored: impl std::future::Future<Output = Result<()>>,
    ) -> Result<Value> {
        let peer = self.current();
        match peer.call_frame(method, args.clone(), Some(body)).await {
            Err(_) if peer.is_closed() => {
                stored.await?;
                self.reconnected(&peer).await;
                self.call(method, args).await
            }
            Err(e) => Err(e),
            Ok(f) => match f.message {
                Message::Reply { value, .. } => Ok(value),
                other => Err(Error::Protocol(format!(
                    "{method}: unexpected {}",
                    other.name()
                ))),
            },
        }
    }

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
                "version": fg_core::update::VERSION,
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

impl fg_store::sql::Projects for Siblings {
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
        let coord = Arc::new(CoordLink {
            peer: Mutex::new(coord),
            replaced: Notify::new(),
        });
        let (worker_rows, mut rows) = tokio::sync::mpsc::unbounded_channel::<Value>();
        let reporting = coord.clone();
        tokio::spawn(async move {
            while let Some(args) = rows.recv().await {
                if let Err(e) = reporting.call("worker", args).await {
                    tracing::warn!("reporting a worker: {e}");
                }
            }
        });
        let node = Arc::new(NodeHost {
            org,
            id,
            identity,
            coord,
            worker_rows,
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
        node.clone().sweep_disk_every()?;
        loop {
            while let Some(frame) = incoming.recv().await {
                node.clone().handle_coordinator(frame).await;
            }
            // The coordinator went away: keep running leased work and rejoin when it is back.
            tracing::warn!("coordinator connection lost; reconnecting");
            incoming = node.rejoin(&addr).await;
        }
    }

    // ── worker processes ────────────────────────────────────────────────────

    // ── peers ───────────────────────────────────────────────────────────────
}

/// The coordinator's side of a client's edit run on this node.
struct RemoteEdits<'a> {
    coord: &'a CoordLink,
    project: &'a str,
}

impl fg_store::tables::EditCommitter for RemoteEdits<'_> {
    fn reserve<'a>(&'a self, table: &'a str, n: u64) -> BoxFuture<'a, Result<u64>> {
        Box::pin(async move {
            let args = json!({"project": self.project, "table": table, "n": n});
            let v = self.coord.call("edit_reserve", args).await?;
            v.as_u64()
                .ok_or_else(|| Error::Protocol("edit_reserve: no position".into()))
        })
    }

    fn commit(
        &self,
        edit: fg_store::tables::Edit,
    ) -> BoxFuture<'_, Result<fg_store::tables::Committed>> {
        Box::pin(async move {
            let (wire, body) = edit.into_wire();
            let args = json!({"project": self.project, "edit": wire});
            let v = self.coord.call_once("edit_commit", args, body).await?;
            Ok(match v["stale"].as_bool() {
                Some(true) => fg_store::tables::Committed::Stale,
                _ => fg_store::tables::Committed::Version(v["version"].as_u64()),
            })
        })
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
                let contained = p.container.lock().unwrap().is_some();
                tokio::spawn(async move {
                    // A container's process is not visible here: it gets the whole grace.
                    let alive =
                        || contained || pid > 0 && Path::new(&format!("/proc/{pid}")).exists();
                    if let Some(peer) = peer {
                        peer.close().await;
                        let until = tokio::time::Instant::now() + STOP_GRACE;
                        while alive() && tokio::time::Instant::now() < until {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    }
                    if alive() {
                        p.kill();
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
        scope: fg_store::system::Scope,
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

impl fg_store::system::Fleet for CoordFleet {
    fn projects(
        &self,
        scope: fg_store::system::Scope,
    ) -> BoxFuture<'_, Result<Vec<fg_store::system::ProjectRow>>> {
        Box::pin(self.ask("projects", scope))
    }

    fn nodes(
        &self,
        scope: fg_store::system::Scope,
    ) -> BoxFuture<'_, Result<Vec<fg_store::system::NodeRow>>> {
        Box::pin(self.ask("nodes", scope))
    }

    fn running(&self) -> BoxFuture<'_, Result<fg_store::system::Running>> {
        Box::pin(self.ask("running", fg_store::system::Scope::Org))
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

    /// The deltas not sent yet, once every earlier one arrived: a lease's end carries them.
    async fn take(&self) -> BTreeMap<String, Progress> {
        let _sending = self.sending.lock().await;
        std::mem::take(&mut *self.pending.lock().unwrap())
    }

    async fn send(&self) {
        let _sending = self.sending.lock().await;
        let pending = std::mem::take(&mut *self.pending.lock().unwrap());
        // Deltas add up: every op's goes at once, one round trip for all of them.
        futures::future::join_all(pending.into_iter().map(|(op, delta)| {
            self.coord.call(
                "progress",
                json!({"project": self.project, "job": self.job, "op": op, "delta": delta}),
            )
        }))
        .await;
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

    // The coordinator folds a cache's new entries into its key index when it next plans a
    // job over it (`fg_store::cache::snapshot`): the job's end asks nothing.
    fn index_cache(&self, _op: &str) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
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

    fn cover(
        &self,
        _job: &str,
        table: &str,
        read: u64,
        fragments: Vec<u64>,
        consumers: Value,
    ) -> BoxFuture<'_, Result<()>> {
        // It goes with the lease's or job's end (`take_covers`): no request of its own.
        self.job.covers.lock().unwrap().push(json!({
            "generation": self.job.generation.load(Ordering::SeqCst),
            "table": table,
            "read": read,
            "fragments": fragments,
            "consumers": consumers,
        }));
        Box::pin(async { Ok(()) })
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
