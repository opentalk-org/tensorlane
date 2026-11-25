//! `fg server`: the coordinator as a process. Clients define, run and query projects over
//! FGP; node runtimes join, take leases on jobs and report commits and calls back. It
//! holds no row data: rows travel between node runtimes, workers and the store.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use fg_core::{Error, PartitionRange, Result, parse_memory};
use fg_protocol::transport::tls::{Authority, ClientAuth, cert_der, local_names, server_config};
use fg_protocol::transport::{Address, Incoming, Listener, Peer, Remote};
use fg_protocol::{
    CallRecord, CommitRecord, ControlPlane, DEFAULT_WORKER, Frame, JobPlan, Message, Placement,
    Progress, Resources, RunRequest, WorkerSpec, worker_specs,
};
use fg_store::auth::{Access, Grant, Policy, Registry, policy_rejects};
use fg_store::catalog::{WorkerRow, now_micros};
use fg_store::{CredentialSource, Credentials, StoreOptions};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{JobOutcome, ProjectHost};

mod actors;
mod fleet;
pub use fleet::known_stores;

mod calls;
mod leases;
mod nodes;
mod placement;
mod stores;
use stores::{sees, unseen};
mod version;

pub struct ServerOptions {
    /// Root of the object store; each project's store is `<root>/<project>`.
    pub store_root: String,
    /// Catalog URL (`postgres://…`); `None` = SQLite in each project's store.
    pub catalog: Option<String>,
    /// TCP bind address for clients and nodes.
    pub listen: String,
    /// Where the cluster's certificate authority lives.
    pub state_dir: PathBuf,
    pub cache_dir: PathBuf,
}

/// A node runtime that joined.
#[derive(Clone)]
struct NodeEntry {
    id: String,
    host: String,
    labels: Vec<String>,
    resources: Resources,
    addr: Option<String>,
    peer: Arc<Peer>,
    /// Which projects it serves (its token).
    access: Access,
    /// What its host accepts (`fg node --policy`, or its token's policy).
    policy: Option<Policy>,
    /// What it sees at each store root URI it was asked to probe (design §7).
    stores: Arc<Mutex<HashMap<String, Seen>>>,
    /// When it joined.
    started: i64,
    /// Its machine's memory in bytes (`resources` holds its limit).
    memory: u64,
    /// The fieldgraph version it runs (`None` from a version that does not say).
    version: Option<String>,
    /// The blobs its leases carried (`JobPlan::blobs`): it holds them.
    sent_blobs: Arc<Mutex<std::collections::HashSet<String>>>,
}

/// What a node runtime sees at a store root's URI: its store_id, or why it sees none.
#[derive(Clone, Debug, PartialEq)]
enum Seen {
    Id(String),
    Unseen(String),
}

impl Seen {
    fn from_wire(v: &Value) -> Seen {
        match v["id"].as_str() {
            Some(id) => Seen::Id(id.to_string()),
            None => Seen::Unseen(v["unseen"].as_str().unwrap_or("no answer").to_string()),
        }
    }
}

/// How long a node runtime has to answer a probe of store roots.
const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Short-lived credentials for a client-owned store, from the coordinator's role
/// assumption (STS `AssumeRole`).
#[derive(Debug)]
struct AssumedRole {
    role: String,
    session: String,
}

/// How long assumed-role credentials last: `FG_STORE_SESSION_SECONDS` (default an hour).
fn session_length() -> std::time::Duration {
    std::time::Duration::from_secs(
        std::env::var("FG_STORE_SESSION_SECONDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(3600),
    )
}

impl CredentialSource for AssumedRole {
    fn fetch(&self) -> BoxFuture<'_, Result<StoreOptions>> {
        Box::pin(async move {
            Ok(
                fg_store::auth::assume_role(&self.role, &self.session, session_length())
                    .await?
                    .options,
            )
        })
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct JobEntry {
    project: String,
    plan: JobPlan,
    generation: u64,
    #[serde(skip)]
    home: Option<String>,
    /// Some of its work was handed out twice (a re-lease, a moved or requeued partition
    /// lease), so rows it writes may be there already.
    #[serde(default)]
    redone: bool,
    /// A job run in partition leases (design §7); rebuilt when a restart re-leases it.
    #[serde(skip)]
    chunks: Option<Chunks>,
    /// Nodes other than the home node that run its workers (not partition leases).
    #[serde(skip)]
    placed: Vec<String>,
    /// Per table a split job's leases read as it commits (`SplitPlan::tailed`), the version
    /// holding every row its source wrote, once the home node reported it.
    #[serde(default)]
    produced: BTreeMap<String, u64>,
    /// A client cancelled it: kept across coordinator and node restarts, so a lease handed
    /// out again ends it instead of running it.
    #[serde(default)]
    cancelled: bool,
}

/// The partition leases of a job: handed to node runtimes as they ask, moved off slow nodes
/// and back to the queue when a node goes away.
#[derive(Clone, Default)]
struct Chunks {
    queue: std::collections::VecDeque<PartitionRange>,
    running: Vec<ChunkLease>,
    left: usize,
    end: LeasesEnd,
    /// The home node's steps of a split job, which stream from the leases.
    home: HomePart,
}

/// Whether the leases still run: a failed lease wins over a cancel.
#[derive(Clone, Default)]
enum LeasesEnd {
    #[default]
    Open,
    Cancelled,
    Failed(String),
}

#[derive(Clone, Default)]
enum HomePart {
    /// Every listed step runs in the leases.
    #[default]
    None,
    Running,
    Ended(JobOutcome),
}

impl Chunks {
    fn stopping(&self) -> bool {
        !matches!(self.end, LeasesEnd::Open)
    }

    fn cancel(&mut self) {
        if let LeasesEnd::Open = self.end {
            self.end = LeasesEnd::Cancelled;
        }
    }

    /// How the job ended, once its leases and its home node's steps are over: a failed
    /// lease first, then the home node's failure, then a cancel.
    fn outcome(&self) -> Option<JobOutcome> {
        let leases_over = self.left == 0 || (self.stopping() && self.running.is_empty());
        if !leases_over || matches!(self.home, HomePart::Running) {
            return None;
        }
        Some(match (&self.end, &self.home) {
            (LeasesEnd::Failed(e), _) => JobOutcome::Failed(e.clone()),
            (_, HomePart::Ended(o @ (JobOutcome::Failed(_) | JobOutcome::Cancelled))) => o.clone(),
            (LeasesEnd::Cancelled, _) => JobOutcome::Cancelled,
            (LeasesEnd::Open, _) => JobOutcome::Succeeded,
        })
    }
}

#[derive(Clone)]
struct ChunkLease {
    range: PartitionRange,
    node: String,
    generation: u64,
    /// `LeaseClock` time when it was issued, or of the last commit log carrying its writes:
    /// a lease that commits is making progress and is not handed off.
    progressed: std::time::Duration,
    /// How often its range moved to another node by hand-off.
    handoffs: u32,
}

/// The time lease ages are measured in: it advances only while the coordinator runs, so a
/// stopped or overloaded coordinator moves no lease when it resumes (design §7, lease
/// clocks pause during an outage).
struct LeaseClock {
    micros: AtomicU64,
}

impl LeaseClock {
    const TICK: std::time::Duration = std::time::Duration::from_millis(100);

    fn start() -> Arc<LeaseClock> {
        let clock = Arc::new(LeaseClock {
            micros: AtomicU64::new(0),
        });
        let c = clock.clone();
        tokio::spawn(async move {
            let mut last = std::time::Instant::now();
            loop {
                tokio::time::sleep(Self::TICK).await;
                // A gap longer than two ticks is time the process did not run.
                let step = last.elapsed().min(2 * Self::TICK);
                last = std::time::Instant::now();
                c.micros
                    .fetch_add(step.as_micros() as u64, Ordering::Relaxed);
            }
        });
        clock
    }

    fn now(&self) -> std::time::Duration {
        std::time::Duration::from_micros(self.micros.load(Ordering::Relaxed))
    }
}

/// Partition leases per node runtime of a partitioned job: a slow node holds a small share
/// when the queue empties.
const LEASES_PER_NODE: u32 = 4;

/// What `split_part` gives a split job's leases.
#[derive(Default)]
struct Split {
    producers: BTreeSet<String>,
    tables: BTreeSet<String>,
    tailed: BTreeSet<String>,
}

/// What survives a coordinator restart: the jobs not finished yet and the lease generation
/// counter (`<state dir>/jobs.json`). Everything else lives in the catalogs.
#[derive(Default, Serialize, Deserialize)]
struct Durable {
    generation: u64,
    jobs: HashMap<String, JobEntry>,
}

pub struct Server {
    me: std::sync::Weak<Server>,
    opts: ServerOptions,
    authority: Authority,
    registry: Registry,
    projects: tokio::sync::Mutex<HashMap<String, Arc<ProjectHost>>>,
    nodes: Mutex<BTreeMap<String, Arc<NodeEntry>>>,
    jobs: Mutex<HashMap<String, JobEntry>>,
    /// Woken when a lease ends or returns to its job's queue, or a job ends: a node asking
    /// for a lease while every range runs elsewhere waits on it for its answer.
    leases_changed: tokio::sync::Notify,
    /// Per project, the node that last finished each partition range: its disk cache likely
    /// holds that range's data, so its next lease prefers it.
    held: Mutex<HashMap<String, Vec<(PartitionRange, String)>>>,
    generation: AtomicU64,
    next_node: AtomicU64,
    /// Jobs reloaded at start wait this long for the node runtimes still running them to
    /// rejoin before they are leased again.
    rejoin_until: std::time::Instant,
    /// The jobs reloaded at start. A job that loses its node later is leased again at once.
    reloaded: std::collections::HashSet<String>,
    clock: std::sync::OnceLock<Arc<LeaseClock>>,
    /// Data tickets handed to clients (`data_node`, `actor_open`).
    tickets: Mutex<HashMap<String, Ticket>>,
    /// Picks the node runtime of the next client's data connection, in turn.
    next_data_node: AtomicU64,
    /// Every project this coordinator opened (`fg.projects`).
    known: Mutex<BTreeMap<String, fleet::Known>>,
    departed: Mutex<fleet::Departed>,
    /// The fieldgraph version the cluster runs, once `fg update` set one.
    version: Mutex<Option<String>>,
}

/// A client's one-time pass to a node runtime's data port.
struct Ticket {
    project: String,
    /// The data port of the node it is for: a relayed connection goes only there.
    node: String,
    /// What the client's queries of `fg.projects` and `fg.nodes` see.
    scope: fg_store::system::Scope,
    until: std::time::Instant,
}

/// How long a client has to present its data ticket to the node runtime it names.
const TICKET_TTL: std::time::Duration = std::time::Duration::from_secs(60);

/// How long reloaded jobs wait for their node runtimes to rejoin (`FG_REJOIN_GRACE_MS`).
fn rejoin_grace() -> std::time::Duration {
    std::time::Duration::from_millis(
        std::env::var("FG_REJOIN_GRACE_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(10_000),
    )
}

#[derive(Serialize, Deserialize)]
struct Join {
    host: String,
    labels: Vec<String>,
    resources: Resources,
    #[serde(default)]
    policy: Option<Policy>,
    /// Names peers dial the node's data port by.
    names: Vec<String>,
    /// The machine's memory in bytes.
    #[serde(default)]
    memory: u64,
    #[serde(default)]
    version: Option<String>,
}

fn arg<'a>(args: &'a Value, name: &str) -> Result<&'a Value> {
    args.get(name)
        .ok_or_else(|| Error::Protocol(format!("missing argument {name:?}")))
}

fn arg_str<'a>(args: &'a Value, name: &str) -> Result<&'a str> {
    arg(args, name)?
        .as_str()
        .ok_or_else(|| Error::Protocol(format!("argument {name:?} is not a string")))
}

fn parse<T: serde::de::DeserializeOwned>(v: &Value) -> Result<T> {
    serde_json::from_value(v.clone()).map_err(Error::protocol)
}

/// Whether a host with `labels` matches a worker's `hosts=`.
pub(crate) fn host_matches(hosts: &[String], labels: &[String]) -> bool {
    hosts.iter().any(|h| h == "*" || labels.contains(h))
}

/// A node a worker's processes may run on.
struct Candidate<'a> {
    id: &'a str,
    host: &'a str,
    addr: Option<&'a str>,
    resources: &'a Resources,
}

/// The projects of one organization, as the coordinator holds them.
struct Siblings {
    server: std::sync::Weak<Server>,
    org: String,
}

impl fg_store::sql::Projects for Siblings {
    fn engine<'a>(
        &'a self,
        project: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, Result<Arc<fg_store::sql::SqlEngine>>> {
        Box::pin(async move {
            let server = self.server.upgrade().ok_or(Error::Cancelled)?;
            let project = match project.contains('.') {
                true => project.to_string(),
                false => format!("{}.{project}", self.org),
            };
            Ok(server
                .readable(&project, table, &self.org)
                .await?
                .sql
                .clone())
        })
    }
}

impl Server {
    pub fn new(opts: ServerOptions) -> Result<Arc<Server>> {
        let authority = Authority::load_or_create(&opts.state_dir.join("tls"))?;
        let durable: Durable = match std::fs::read(opts.state_dir.join("jobs.json")) {
            Ok(b) => serde_json::from_slice(&b).map_err(Error::protocol)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Durable::default(),
            Err(e) => return Err(e.into()),
        };
        let known = fleet::load_known(&opts.state_dir.join("projects.json"))?;
        let version = version::load(&opts.state_dir)?;
        if !durable.jobs.is_empty() {
            tracing::info!(jobs = durable.jobs.len(), "reloaded unfinished jobs");
        }
        Ok(Arc::new_cyclic(|me| Server {
            me: me.clone(),
            registry: Registry::at(&opts.state_dir),
            opts,
            authority,
            projects: Default::default(),
            nodes: Mutex::default(),
            reloaded: durable.jobs.keys().cloned().collect(),
            jobs: Mutex::new(durable.jobs),
            leases_changed: tokio::sync::Notify::new(),
            held: Mutex::default(),
            generation: AtomicU64::new(durable.generation.max(1)),
            next_node: AtomicU64::new(1),
            rejoin_until: std::time::Instant::now() + rejoin_grace(),
            clock: std::sync::OnceLock::new(),
            tickets: Mutex::default(),
            next_data_node: AtomicU64::new(0),
            known: Mutex::new(known),
            departed: Mutex::default(),
            version: Mutex::new(version),
        }))
    }

    /// Write the unfinished jobs and the generation counter (atomic rename).
    fn save(&self) -> Result<()> {
        let durable = Durable {
            generation: self.generation.load(Ordering::SeqCst),
            jobs: self.jobs.lock().unwrap().clone(),
        };
        let path = self.opts.state_dir.join("jobs.json");
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, serde_json::to_vec(&durable).map_err(Error::protocol)?)?;
        std::fs::rename(tmp, path)?;
        Ok(())
    }

    /// The PEM of the cluster authority (clients and nodes trust it).
    pub fn ca_pem(&self) -> &str {
        &self.authority.cert_pem
    }

    /// Bind the listener and serve until the process ends. Returns the bound address.
    pub async fn start(self: &Arc<Self>) -> Result<String> {
        self.follow_version().await;
        let id = self
            .authority
            .issue("fieldgraph coordinator", &local_names(&[]))?;
        // Nodes that joined before present their certificate; it must be the one issued to
        // their token.
        let listener = Listener::tcp(
            &self.opts.listen,
            server_config(&id, ClientAuth::Optional(&self.authority.cert_pem))?,
        )
        .await?;
        let addr = listener.address("127.0.0.1")?.to_string();
        let me = self.clone();
        listener.serve(self.hello(), move |incoming| {
            let me = me.clone();
            async move { me.connection(incoming).await }
        });
        self.clock.get_or_init(LeaseClock::start);
        let me = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep_until(me.rejoin_until.into()).await;
            me.lease_waiting().await;
        });
        Ok(addr)
    }

    fn hello(&self) -> Message {
        Message::Hello {
            process: std::process::id().to_string(),
            role: "coordinator".into(),
            project: String::new(),
            worker: None,
            ops: vec![],
            language: "rust".into(),
            resources: Resources::default(),
            transports: vec![],
            host: fg_protocol::transport::tls::hostname().unwrap_or_default(),
            labels: vec![],
            listen: None,
            token: None,
            code: Default::default(),
        }
    }

    async fn project(&self, name: &str) -> Result<Arc<ProjectHost>> {
        self.project_in(name, None).await
    }

    /// A project, opened on first use: in the client-owned store registered with
    /// `fg store set` (named by the client in `client_store`), else under the cluster's
    /// store root.
    /// The project `name` (`org.project`); its store is `<store root>/<org>/<project>`, or
    /// `<bucket>/<project>` when its organization has a client-owned store.
    async fn project_in(&self, name: &str, client_store: Option<&str>) -> Result<Arc<ProjectHost>> {
        let (org, project) = (
            fg_store::auth::org_of(name),
            fg_store::auth::project_name(name),
        );
        fg_store::auth::check_name("organization", org)?;
        fg_store::auth::check_name("project", project)?;
        if let Some(uri) = client_store {
            self.registry.set_store_uri(org, uri)?;
        }
        let mut projects = self.projects.lock().await;
        if let Some(p) = projects.get(name) {
            return Ok(p.clone());
        }
        let (store, credentials) = match self.registry.client_store(org)? {
            Some(c) => {
                let uri = c.uri.ok_or_else(|| {
                    Error::PermissionDenied(format!(
                        "organization {org:?} has a client-owned store whose bucket no client named yet (fg.project({project:?}, store=..., cluster=...))"
                    ))
                })?;
                let source = AssumedRole {
                    role: c.role,
                    session: format!("fieldgraph-{org}"),
                };
                (
                    format!("{}/{project}", uri.trim_end_matches('/')),
                    Some(Arc::new(Credentials::new(Arc::new(source)))),
                )
            }
            None => (
                format!(
                    "{}/{org}/{project}",
                    self.opts.store_root.trim_end_matches('/')
                ),
                None,
            ),
        };
        let host = Arc::new(
            ProjectHost::open(
                name,
                &store,
                &self.opts.cache_dir.join(name),
                self.opts.catalog.as_deref(),
                credentials,
                fg_core::Budget::of_machine(),
            )
            .await?,
        );
        // Every commit of the project's tables goes through this process.
        host.store.claim_commits().await?;
        host.store.lance().trust_heads();
        let requested =
            match std::env::var("FG_PARTITIONS") {
                Ok(v) => Some(v.parse().map_err(|_| {
                    Error::Definition(format!("FG_PARTITIONS={v:?} is not a number"))
                })?),
                Err(_) => None,
            };
        host.sql.serve_projects(Arc::new(Siblings {
            server: self.me.clone(),
            org: org.to_string(),
        }));
        host.catalog.partitions(requested).await?;
        host.retain()?;
        let (uri, created) = (host.store.uri().to_string(), host.catalog.created().await?);
        self.record_project(name, |k| {
            k.store = Some(uri);
            k.created = created;
        });
        projects.insert(name.to_string(), host.clone());
        Ok(host)
    }

    /// Who a connection is (design §6): a token holder, or, while the cluster has no token,
    /// a process on this machine.
    /// Its access, and the project key (`org.project`) a client names.
    fn authenticate(
        &self,
        remote: &Remote,
        role: &str,
        project: &str,
        token: Option<&str>,
    ) -> Result<(Access, String)> {
        let access = match token {
            Some(t) => self.registry.verify(t)?,
            None if self.registry.is_open()?
                && remote.addr.is_none_or(|a| a.ip().is_loopback()) =>
            {
                Access::Local
            }
            None => {
                return Err(Error::PermissionDenied(
                    "this cluster needs a token (FG_TOKEN or ~/.fieldgraph/credentials)".into(),
                ));
            }
        };
        access.check_role(role)?;
        // `fg update` connects for no project.
        let project = match role {
            "client" if !project.is_empty() => access.qualify(project)?,
            _ => project.to_string(),
        };
        if let (Some(cert), Some(id)) = (&remote.cert, access.token_id())
            && self.registry.cert_token(cert)?.as_deref() != Some(id)
        {
            return Err(Error::PermissionDenied(
                "the node certificate was not issued to this token".into(),
            ));
        }
        Ok((access, project))
    }

    async fn connection(self: Arc<Self>, incoming: Incoming) {
        let Message::Hello {
            role,
            project,
            token,
            ..
        } = incoming.hello()
        else {
            return;
        };
        let (role, project) = (role.clone(), project.clone());
        if role == "relay" {
            let ticket = token.clone().unwrap_or_default();
            return self.relay(incoming, &project, &ticket).await;
        }
        let auth = self.authenticate(incoming.remote(), &role, &project, token.as_deref());
        let (access, project) = match auth {
            Ok(a) => a,
            Err(e) => {
                tracing::warn!(%role, %project, "rejected: {e}");
                return incoming.refuse(e).await;
            }
        };
        let Ok((conn, hello)) = incoming.accept().await else {
            return;
        };
        let (peer, mut incoming) = Peer::start(conn, hello);
        if role == "client" && !project.is_empty() {
            self.record_project(&project, |k| k.opened = Some(now_micros()));
        }
        let mut node_id = None;
        while let Some(frame) = incoming.recv().await {
            if let Message::Fetch {
                seq,
                hash,
                offset,
                len,
            } = &frame.message
            {
                let _ = hash;
                let e = Error::PermissionDenied(format!(
                    "the coordinator serves no blob bytes ({offset}+{len:?}): a {role} fetches them from a node runtime (`data_node`)"
                ));
                let _ = peer
                    .send(Frame::new(Message::Error {
                        seq: *seq,
                        kind: e.kind().into(),
                        message: e.text(),
                    }))
                    .await;
                continue;
            }
            let Message::Request { seq, method, args } = &frame.message else {
                continue;
            };
            let (seq, method) = (*seq, method.clone());
            let me = self.clone();
            let peer2 = peer.clone();
            if role == "node" && method == "join" {
                let r = self.join(&peer, args, &access).await;
                if let Ok(v) = &r {
                    node_id = v["node"].as_str().map(str::to_string);
                }
                let _ = peer.reply(seq, r).await;
                continue;
            }
            let project = project.clone();
            let role = role.clone();
            let access = access.clone();
            tokio::spawn(async move {
                if role == "client" && method == "sql" {
                    let r = me.catalog_sql(&project, &frame.message_args()).await;
                    let _ = peer2.reply_frame(seq, r).await;
                    return;
                }
                let r = match role.as_str() {
                    "client" => me.client_call(&project, &access, &method, &frame).await,
                    "node" => {
                        me.node_call(&access, &method, &frame.message_args(), frame.body.clone())
                            .await
                    }
                    "worker" if method == "worker_cert" => {
                        me.worker_cert(&access, &frame.message_args())
                    }
                    other => Err(Error::PermissionDenied(format!(
                        "role {other:?} may not call the coordinator"
                    ))),
                };
                let _ = peer2.reply(seq, r).await;
            });
        }
        if let Some(id) = node_id {
            self.node_left(&id).await;
        }
    }

    /// A client that cannot reach a node runtime's data port reaches it through here: the
    /// connection goes to the node its data ticket is for, and its bytes, encrypted end to
    /// end with the node, pass both ways unread. The node checks the ticket as usual.
    async fn relay(&self, incoming: Incoming, project: &str, ticket: &str) {
        let node = self
            .tickets
            .lock()
            .unwrap()
            .get(ticket)
            // The client names its project as it named it; the ticket holds its key.
            .filter(|t| {
                fg_store::auth::project_name(&t.project) == fg_store::auth::project_name(project)
                    && t.until > std::time::Instant::now()
            })
            .map(|t| t.node.clone());
        let Some(node) = node else {
            let e = Error::PermissionDenied("unknown or expired data ticket".into());
            return incoming.refuse(e).await;
        };
        let to = match Address::parse(&node) {
            Ok(a) => a,
            Err(e) => return incoming.refuse(e).await,
        };
        tracing::info!(%project, %to, "relaying a client's data connection");
        if let Err(e) = incoming.pass_through(&to).await {
            tracing::debug!(%to, "relayed connection ended: {e}");
        }
    }

    /// A one-time ticket for a client of `project` to the node runtime at `node`.
    fn ticket(&self, project: &str, node: &str, scope: fg_store::system::Scope) -> Result<String> {
        let ticket = fg_store::auth::random_hex(24)?;
        self.tickets.lock().unwrap().insert(
            ticket.clone(),
            Ticket {
                project: project.to_string(),
                node: node.to_string(),
                scope,
                until: std::time::Instant::now() + TICKET_TTL,
            },
        );
        Ok(ticket)
    }

    // ── nodes ───────────────────────────────────────────────────────────────

    /// A worker started by hand on another machine (`fg worker start --connect fg://`) gets the
    /// certificate it presents to a node's data port, bound to its node token: the only
    /// call a worker makes to the coordinator.
    fn worker_cert(&self, access: &Access, args: &Value) -> Result<Value> {
        let name = arg_str(args, "worker")?;
        let identity = self
            .authority
            .issue(&format!("worker-{name}"), &local_names(&[]))?;
        if let Some(token) = access.token_id() {
            self.registry
                .bind_cert(&cert_der(&identity.cert_pem)?, token)?;
        }
        Ok(json!({
            "cert": identity.cert_pem,
            "key": identity.key_pem,
            "ca": self.authority.cert_pem,
        }))
    }

    // ── clients ─────────────────────────────────────────────────────────────
}

trait MessageArgs {
    fn message_args(&self) -> Value;
}

impl MessageArgs for Frame {
    fn message_args(&self) -> Value {
        match &self.message {
            Message::Request { args, .. } => args.clone(),
            _ => Value::Null,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::placement::deal;
    use super::*;

    fn spec(name: &str, gpu: f64, count: u32) -> WorkerSpec {
        WorkerSpec {
            name: name.into(),
            ops: vec![],
            env: None,
            cpu: 1.0,
            gpu,
            memory: "4GB".into(),
            count,
            hosts: vec!["*".into()],
            fused: false,
        }
    }

    fn counts(out: &[Placement]) -> Vec<(String, u32)> {
        let mut c: Vec<(String, u32)> = out.iter().map(|p| (p.node.clone(), p.count)).collect();
        c.sort();
        c
    }

    #[test]
    fn processes_go_to_free_gpus_and_never_oversubscribe() {
        let res: Vec<Resources> = [1.0, 2.0, 3.0]
            .map(|gpu| Resources {
                cpu: 8.0,
                gpu,
                memory_bytes: 64 << 30,
                gpu_memory: vec![],
            })
            .to_vec();
        let ids = ["a", "b", "c"];
        let candidates: Vec<Candidate<'_>> = ids
            .iter()
            .zip(&res)
            .map(|(id, r)| Candidate {
                id,
                host: id,
                addr: None,
                resources: r,
            })
            .collect();
        let six = spec("asr", 1.0, 6);
        let mut out = Vec::new();
        deal(
            &six,
            &candidates,
            "a",
            &Default::default(),
            std::slice::from_ref(&six),
            &mut out,
        )
        .unwrap();
        assert_eq!(
            counts(&out),
            [("a".into(), 1), ("b".into(), 2), ("c".into(), 3)]
        );
        let seven = spec("asr", 1.0, 7);
        let mut out = Vec::new();
        let e = deal(
            &seven,
            &candidates,
            "a",
            &Default::default(),
            std::slice::from_ref(&seven),
            &mut out,
        );
        assert!(e.unwrap_err().to_string().contains("needs 7 GPUs"));
    }

    #[test]
    fn a_step_goes_next_to_its_producer_when_it_fits() {
        let res = [8.0, 8.0].map(|gpu| Resources {
            cpu: 8.0,
            gpu,
            memory_bytes: 64 << 30,
            gpu_memory: vec![],
        });
        let candidates: Vec<Candidate<'_>> = ["a", "b"]
            .iter()
            .zip(&res)
            .map(|(id, r)| Candidate {
                id,
                host: id,
                addr: None,
                resources: r,
            })
            .collect();
        let cut = spec("cut", 0.0, 1);
        let asr = spec("asr", 1.0, 2);
        let specs = [cut, asr.clone()];
        let mut out = vec![Placement {
            worker: "cut".into(),
            node: "b".into(),
            host: "b".into(),
            addr: None,
            count: 1,
            unplaced: None,
        }];
        let near = ["b".to_string()].into_iter().collect();
        deal(&asr, &candidates, "a", &near, &specs, &mut out).unwrap();
        assert_eq!(out[1].node, "b");
        assert_eq!(out[1].count, 2);
    }
}
