//! `fg server`: the coordinator as a process. Clients define, run and query projects over
//! FGP; node runtimes join, take leases on jobs and report commits and calls back. It
//! holds no row data: rows travel between node runtimes, workers and the store.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{BinaryArray, RecordBatch};
use fg_auth::{Access, Grant, Policy, Registry};
use fg_catalog::WorkerRow;
use fg_core::{Error, Result};
use fg_protocol::{
    CallRecord, CommitRecord, ControlPlane, Frame, JobPlan, Message, Placement, Progress,
    Resources, RunRequest, WorkerSpec,
};
use fg_store::{CredentialSource, Credentials, StoreOptions};
use fg_transport::tls::{Authority, ClientAuth, Identity, cert_der, local_names, server_config};
use fg_transport::{Conn, Listener, Peer, Remote};
use futures::StreamExt;
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{JobOutcome, ProjectHost};

/// The implicit CPU worker serving every op no `p.worker` names (design §3.8).
pub const DEFAULT_WORKER: &str = "default";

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
}

/// Why a node's host policy rejects a worker of `plan`, if it does.
pub fn policy_rejects(
    policy: &Option<Policy>,
    spec: &WorkerSpec,
    plan: &JobPlan,
) -> Option<String> {
    let p = policy.as_ref()?;
    if let Some(r) = p.rejects_env(spec.env.as_deref()) {
        return Some(r);
    }
    spec.ops.iter().find_map(|op| {
        let key = plan
            .graph
            .op(op)
            .map(|o| o.op_key.to_hex())
            .unwrap_or_default();
        p.rejects_op(op, &key)
    })
}

/// The planning error for a worker no host accepts, with each host's reason.
fn no_host_accepts(spec: &WorkerSpec, plan: &JobPlan, nodes: &[&Arc<NodeEntry>]) -> Error {
    let reasons: Vec<String> = nodes
        .iter()
        .filter_map(|n| policy_rejects(&n.policy, spec, plan).map(|r| format!("{}: {r}", n.host)))
        .collect();
    Error::Planning(format!(
        "p.worker({:?}): no host accepts it ({})",
        spec.name,
        if reasons.is_empty() {
            "no host".into()
        } else {
            reasons.join("; ")
        }
    ))
}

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
                fg_auth::assume_role(&self.role, &self.session, session_length())
                    .await?
                    .options,
            )
        })
    }
}

struct JobEntry {
    project: String,
    plan: JobPlan,
    generation: u64,
    home: Option<String>,
}

pub struct Server {
    opts: ServerOptions,
    authority: Authority,
    registry: Registry,
    projects: tokio::sync::Mutex<HashMap<String, Arc<ProjectHost>>>,
    nodes: Mutex<BTreeMap<String, Arc<NodeEntry>>>,
    jobs: Mutex<HashMap<String, JobEntry>>,
    generation: AtomicU64,
    next_node: AtomicU64,
}

#[derive(Serialize, Deserialize)]
struct Join {
    host: String,
    labels: Vec<String>,
    resources: Resources,
    #[serde(default)]
    policy: Option<Policy>,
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

/// One-row batch holding bytes (blob payloads on the wire).
pub fn bytes_batch(bytes: &[u8]) -> RecordBatch {
    RecordBatch::try_from_iter([(
        "bytes",
        Arc::new(BinaryArray::from_vec(vec![bytes])) as arrow_array::ArrayRef,
    )])
    .expect("one binary column")
}

/// The bytes of a `bytes_batch`.
pub fn batch_bytes(body: Option<&RecordBatch>) -> Result<Vec<u8>> {
    let b = body.ok_or_else(|| Error::Protocol("missing bytes body".into()))?;
    let col = b
        .column_by_name("bytes")
        .and_then(|c| c.as_any().downcast_ref::<BinaryArray>())
        .ok_or_else(|| Error::Protocol("body has no bytes column".into()))?;
    Ok(col.value(0).to_vec())
}

/// Whether a host with `labels` matches a worker's `hosts=`.
pub fn host_matches(hosts: &[String], labels: &[String]) -> bool {
    hosts.iter().any(|h| h == "*" || labels.contains(h))
}

/// Worker definitions of a plan plus the implicit `default` worker for unassigned ops.
pub fn worker_specs(plan: &JobPlan) -> Vec<WorkerSpec> {
    let mut specs = plan.graph.workers.clone();
    let assigned: std::collections::BTreeSet<&str> = specs
        .iter()
        .flat_map(|w| w.ops.iter().map(String::as_str))
        .collect();
    let unassigned: Vec<String> = plan
        .graph
        .ops
        .iter()
        .filter(|o| !assigned.contains(o.name.as_str()))
        .map(|o| o.name.clone())
        .collect();
    specs.retain(|w| !w.ops.is_empty() && w.name != DEFAULT_WORKER);
    specs.push(WorkerSpec {
        name: DEFAULT_WORKER.into(),
        ops: unassigned,
        env: None,
        cpu: 1.0,
        gpu: 0.0,
        memory: "4GB".into(),
        count: 1,
        hosts: vec!["*".into()],
        fused: false,
    });
    specs
}

/// Bytes in a memory string like `4GB` or `512MB`.
pub fn parse_memory(s: &str) -> Result<u64> {
    let t = s.trim().to_ascii_uppercase();
    let (num, mult) = [
        ("TB", 1u64 << 40),
        ("GB", 1 << 30),
        ("MB", 1 << 20),
        ("KB", 1 << 10),
        ("B", 1),
    ]
    .iter()
    .find_map(|(suf, m)| t.strip_suffix(suf).map(|n| (n.trim().to_string(), *m)))
    .unwrap_or((t.clone(), 1));
    let n: f64 = num
        .parse()
        .map_err(|_| Error::Definition(format!("memory={s:?} is not like \"4GB\"")))?;
    Ok((n * mult as f64) as u64)
}

impl Server {
    pub fn new(opts: ServerOptions) -> Result<Arc<Server>> {
        let authority = Authority::load_or_create(&opts.state_dir.join("tls"))?;
        Ok(Arc::new(Server {
            registry: Registry::at(&opts.state_dir),
            opts,
            authority,
            projects: Default::default(),
            nodes: Mutex::default(),
            jobs: Mutex::default(),
            generation: AtomicU64::new(1),
            next_node: AtomicU64::new(1),
        }))
    }

    /// The PEM of the cluster authority (clients and nodes trust it).
    pub fn ca_pem(&self) -> &str {
        &self.authority.cert_pem
    }

    /// Bind the listener and serve until the process ends. Returns the bound address.
    pub async fn start(self: &Arc<Self>) -> Result<String> {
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
        listener.serve(self.hello(), move |conn, hello| {
            let me = me.clone();
            async move { me.connection(conn, hello).await }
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
            host: fg_transport::tls::hostname().unwrap_or_default(),
            labels: vec![],
            listen: None,
            token: None,
        }
    }

    async fn project(&self, name: &str) -> Result<Arc<ProjectHost>> {
        self.project_in(name, None).await
    }

    /// A project, opened on first use: in the client-owned store registered with
    /// `fg store set` (named by the client in `client_store`), else under the cluster's
    /// store root.
    async fn project_in(&self, name: &str, client_store: Option<&str>) -> Result<Arc<ProjectHost>> {
        if name.is_empty() || name.contains('/') {
            return Err(Error::PermissionDenied(format!(
                "bad project name {name:?}"
            )));
        }
        if let Some(uri) = client_store {
            self.registry.set_store_uri(name, uri)?;
        }
        let mut projects = self.projects.lock().await;
        if let Some(p) = projects.get(name) {
            return Ok(p.clone());
        }
        let (store, credentials) = match self.registry.client_store(name)? {
            Some(c) => {
                let uri = c.uri.ok_or_else(|| {
                    Error::PermissionDenied(format!(
                        "project {name:?} has a client-owned store whose bucket no client named yet (fg.project({name:?}, store=..., cluster=...))"
                    ))
                })?;
                let source = AssumedRole {
                    role: c.role,
                    session: format!("fieldgraph-{name}"),
                };
                (uri, Some(Arc::new(Credentials::new(Arc::new(source)))))
            }
            None => (
                format!("{}/{name}", self.opts.store_root.trim_end_matches('/')),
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
            )
            .await?,
        );
        projects.insert(name.to_string(), host.clone());
        Ok(host)
    }

    /// Who a connection is (design §6): a token holder, or, while the cluster has no token,
    /// a process on this machine.
    fn authenticate(
        &self,
        remote: &Remote,
        role: &str,
        project: &str,
        token: Option<&str>,
    ) -> Result<Access> {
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
        if role == "client" {
            access.check(project)?;
        }
        if let (Some(cert), Some(id)) = (&remote.cert, access.token_id())
            && self.registry.cert_token(cert)?.as_deref() != Some(id)
        {
            return Err(Error::PermissionDenied(
                "the node certificate was not issued to this token".into(),
            ));
        }
        Ok(access)
    }

    async fn connection(self: Arc<Self>, conn: Conn, hello: Message) {
        let Message::Hello {
            role,
            project,
            token,
            ..
        } = &hello
        else {
            return;
        };
        let (role, project) = (role.clone(), project.clone());
        let auth = self.authenticate(&conn.remote, &role, &project, token.as_deref());
        let (peer, mut incoming) = Peer::start(conn, hello);
        let access = match auth {
            Ok(a) => a,
            Err(e) => {
                // The peer learns why on its first request; then the connection closes.
                tracing::warn!(%role, %project, "rejected: {e}");
                if let Some(seq) = incoming.recv().await.and_then(|f| f.message.request_seq()) {
                    let _ = peer.reply(seq, Err(e)).await;
                }
                peer.close().await;
                return;
            }
        };
        let mut node_id = None;
        while let Some(frame) = incoming.recv().await {
            if let Message::Fetch {
                seq,
                hash,
                offset,
                len,
            } = &frame.message
            {
                let r = self.fetch(&role, &project, hash, *offset, *len).await;
                let reply = match r {
                    Ok(bytes) => Frame::with_body(
                        Message::Blob {
                            seq: *seq,
                            hash: hash.clone(),
                            offset: *offset,
                            path: None,
                        },
                        bytes_batch(&bytes),
                    ),
                    Err(e) => Frame::new(Message::Error {
                        seq: *seq,
                        kind: e.kind().into(),
                        message: e.text(),
                    }),
                };
                let _ = peer.send(reply).await;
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
                let r = match role.as_str() {
                    "client" => me.client_call(&peer2, seq, &project, &method, &frame).await,
                    "node" => me
                        .node_call(&access, &method, &frame.message_args())
                        .await
                        .map(|v| Some((v, None))),
                    other => Err(Error::PermissionDenied(format!(
                        "role {other:?} may not call the coordinator"
                    ))),
                };
                match r {
                    Ok(Some((v, body))) => {
                        let _ = peer2.reply_frame(seq, Ok((v, body))).await;
                    }
                    Ok(None) => {}
                    Err(e) => {
                        let _ = peer2.reply(seq, Err(e)).await;
                    }
                }
            });
        }
        if let Some(id) = node_id {
            self.node_left(&id).await;
        }
    }

    // ── nodes ───────────────────────────────────────────────────────────────

    async fn join(&self, peer: &Arc<Peer>, args: &Value, access: &Access) -> Result<Value> {
        let j: Join = parse(args)?;
        // A node token decides the host labels and the policy; the node's own policy file
        // applies when its token has none.
        let (labels, policy) = match access {
            Access::Token {
                grant: Grant::Node { hosts, policy, .. },
                ..
            } => (
                if hosts.is_empty() {
                    j.labels
                } else {
                    hosts.clone()
                },
                policy.clone().or(j.policy),
            ),
            _ => (j.labels, j.policy),
        };
        let id = format!(
            "node-{}-{}",
            j.host,
            self.next_node.fetch_add(1, Ordering::Relaxed)
        );
        let identity = self
            .authority
            .issue(&id, &local_names(std::slice::from_ref(&j.host)))?;
        if let Some(token) = access.token_id() {
            self.registry
                .bind_cert(&cert_der(&identity.cert_pem)?, token)?;
        }
        let addr = args["listen"].as_str().map(str::to_string);
        tracing::info!(node = %id, host = %j.host, ?labels, policy = policy.is_some(), "node joined");
        self.nodes.lock().unwrap().insert(
            id.clone(),
            Arc::new(NodeEntry {
                id: id.clone(),
                host: j.host,
                labels: labels.clone(),
                resources: j.resources,
                addr,
                peer: peer.clone(),
                access: access.clone(),
                policy,
            }),
        );
        Ok(json!({
            "node": id,
            "cert": identity.cert_pem,
            "key": identity.key_pem,
            "ca": self.authority.cert_pem,
            "labels": labels,
        }))
    }

    /// A node reports where peers reach it; then it gets work.
    async fn node_ready(&self, node: &str, listen: Option<String>) -> Result<()> {
        {
            let mut nodes = self.nodes.lock().unwrap();
            let e = nodes
                .get(node)
                .ok_or_else(|| Error::NotFound(format!("node {node}")))?;
            let updated = NodeEntry {
                addr: listen,
                ..NodeEntry::clone(e)
            };
            nodes.insert(node.to_string(), Arc::new(updated));
        }
        self.lease_waiting().await;
        Ok(())
    }

    async fn node_left(&self, node: &str) {
        self.nodes.lock().unwrap().remove(node);
        tracing::warn!(%node, "node left; re-leasing its jobs");
        let affected: Vec<String> = self
            .jobs
            .lock()
            .unwrap()
            .iter_mut()
            .filter(|(_, j)| j.home.as_deref() == Some(node))
            .map(|(id, j)| {
                j.home = None;
                id.clone()
            })
            .collect();
        if !affected.is_empty() {
            self.lease_waiting().await;
        }
    }

    /// Lease every job without a live home node to the nodes now connected.
    async fn lease_waiting(&self) {
        let waiting: Vec<String> = self
            .jobs
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, j)| j.home.is_none())
            .map(|(id, _)| id.clone())
            .collect();
        for id in waiting {
            if let Err(e) = self.lease(&id).await {
                tracing::warn!(job = %id, "cannot lease yet: {e}");
            }
        }
    }

    /// Nodes that are up and serve `project`.
    fn ready_nodes(&self, project: &str) -> Vec<Arc<NodeEntry>> {
        self.nodes
            .lock()
            .unwrap()
            .values()
            .filter(|n| n.addr.is_some() && !n.peer.is_closed() && n.access.allows(project))
            .cloned()
            .collect()
    }

    /// Nodes that serve `project`, up or not (they learn about its edits and jobs).
    fn project_nodes(&self, project: &str) -> Vec<Arc<NodeEntry>> {
        self.nodes
            .lock()
            .unwrap()
            .values()
            .filter(|n| n.access.allows(project))
            .cloned()
            .collect()
    }

    /// Where each worker of a plan runs (planning errors name the worker).
    fn place(
        &self,
        plan: &JobPlan,
        home: &NodeEntry,
        nodes: &[Arc<NodeEntry>],
    ) -> Result<Vec<Placement>> {
        let mut out = Vec::new();
        for spec in worker_specs(plan) {
            // Each step runs only on a host whose policy accepts it (design §6).
            let accepting: Vec<&Arc<NodeEntry>> = nodes
                .iter()
                .filter(|n| policy_rejects(&n.policy, &spec, plan).is_none())
                .collect();
            if spec.name == DEFAULT_WORKER {
                if spec.ops.is_empty() {
                    continue;
                }
                let n = accepting
                    .iter()
                    .find(|n| n.id == home.id)
                    .or(accepting.first())
                    .ok_or_else(|| {
                        no_host_accepts(&spec, plan, &nodes.iter().collect::<Vec<_>>())
                    })?;
                out.push(Placement {
                    worker: spec.name.clone(),
                    node: n.id.clone(),
                    host: n.host.clone(),
                    addr: n.addr.clone(),
                    count: 1,
                });
                continue;
            }
            let memory = parse_memory(&spec.memory)?;
            let labelled: Vec<&Arc<NodeEntry>> = nodes
                .iter()
                .filter(|n| host_matches(&spec.hosts, &n.labels))
                .collect();
            if labelled.is_empty() {
                return Err(Error::Planning(format!(
                    "p.worker({:?}): no host labelled {:?}",
                    spec.name, spec.hosts
                )));
            }
            let mut fits: Vec<&Arc<NodeEntry>> = labelled
                .iter()
                .copied()
                .filter(|n| accepting.iter().any(|a| a.id == n.id))
                .collect();
            if fits.is_empty() {
                return Err(no_host_accepts(&spec, plan, &labelled));
            }
            fits.retain(|n| n.resources.gpu >= spec.gpu);
            if fits.is_empty() {
                return Err(Error::Planning(format!(
                    "p.worker({:?}): no host with gpu >= {} among {:?}",
                    spec.name, spec.gpu, spec.hosts
                )));
            }
            fits.retain(|n| n.resources.memory_bytes == 0 || n.resources.memory_bytes >= memory);
            if fits.is_empty() {
                return Err(Error::Planning(format!(
                    "p.worker({:?}): no host with memory >= {}",
                    spec.name, spec.memory
                )));
            }
            // The home node first, then the others in turn.
            fits.sort_by_key(|n| (n.id != home.id, n.id.clone()));
            for i in 0..spec.count as usize {
                let n = fits[i % fits.len()];
                match out
                    .iter_mut()
                    .find(|p: &&mut Placement| p.worker == spec.name && p.node == n.id)
                {
                    Some(p) => p.count += 1,
                    None => out.push(Placement {
                        worker: spec.name.clone(),
                        node: n.id.clone(),
                        host: n.host.clone(),
                        addr: n.addr.clone(),
                        count: 1,
                    }),
                }
            }
        }
        Ok(out)
    }

    /// Pick a home node for a job and check its workers fit the cluster.
    fn plan_placement(
        &self,
        project: &str,
        plan: &JobPlan,
    ) -> Result<(Arc<NodeEntry>, Vec<Placement>)> {
        let nodes = self.ready_nodes(project);
        let busy: HashMap<String, usize> = {
            let jobs = self.jobs.lock().unwrap();
            let mut m = HashMap::new();
            for j in jobs.values() {
                if let Some(h) = &j.home {
                    *m.entry(h.clone()).or_default() += 1;
                }
            }
            m
        };
        let mut homes: Vec<&Arc<NodeEntry>> = nodes.iter().collect();
        if homes.is_empty() {
            return Err(Error::Planning(format!(
                "no node runtime serving project {project:?} is connected (start `fg node`)"
            )));
        }
        homes.sort_by_key(|n| (busy.get(&n.id).copied().unwrap_or(0), n.id.clone()));
        // Generator calls run on workers of the home node: the least busy node that holds
        // a worker of every generator op is home (with host policies, often the only one).
        let generators: Vec<&str> = plan
            .graph
            .ops
            .iter()
            .filter(|o| o.is_generator)
            .map(|o| o.name.as_str())
            .collect();
        let mut first = None;
        for home in homes {
            let placement = self.place(plan, home, &nodes)?;
            let holds = |op: &str| {
                placement.iter().any(|p| {
                    p.node == home.id
                        && worker_specs(plan)
                            .iter()
                            .any(|w| w.name == p.worker && w.ops.iter().any(|o| o == op))
                })
            };
            if generators.iter().all(|g| holds(g)) {
                return Ok((home.clone(), placement));
            }
            first.get_or_insert((home.clone(), placement));
        }
        Ok(first.expect("at least one node"))
    }

    async fn lease(&self, job_id: &str) -> Result<()> {
        let (project, plan) = {
            let jobs = self.jobs.lock().unwrap();
            let j = jobs
                .get(job_id)
                .ok_or_else(|| Error::NotFound(format!("job {job_id}")))?;
            (j.project.clone(), j.plan.clone())
        };
        let host = self.project(&project).await?;
        let (home, placement) = self.plan_placement(&project, &plan)?;
        let credentials = host.store.dataset_options().await?;
        let generation = self.generation.fetch_add(1, Ordering::SeqCst);
        if let Some(j) = self.jobs.lock().unwrap().get_mut(job_id) {
            j.home = Some(home.id.clone());
            j.generation = generation;
        }
        let lease = Message::Lease {
            project: project.clone(),
            store: host.store.uri().to_string(),
            catalog: host.catalog_url.clone(),
            home: home.id.clone(),
            placement: placement.clone(),
            plan: Box::new(plan),
            generation,
            credentials,
        };
        let mut targets: Vec<String> = placement.iter().map(|p| p.node.clone()).collect();
        targets.push(home.id.clone());
        targets.sort();
        targets.dedup();
        let nodes: Vec<Arc<NodeEntry>> = {
            let n = self.nodes.lock().unwrap();
            targets.iter().filter_map(|t| n.get(t).cloned()).collect()
        };
        // Workers first, then the home node, so its first batches find them.
        for n in nodes.iter().filter(|n| n.id != home.id) {
            n.peer.send_message(lease.clone()).await?;
        }
        home.peer.send_message(lease).await?;
        tracing::info!(job = %job_id, home = %home.id, generation, "leased");
        Ok(())
    }

    fn check_generation(&self, project: &str, job: &str, generation: u64) -> Result<()> {
        match self.jobs.lock().unwrap().get(job) {
            Some(j) if j.project != project => Err(Error::PermissionDenied(format!(
                "job {job} is not in project {project:?}"
            ))),
            Some(j) if j.generation != generation => Err(Error::PermissionDenied(format!(
                "stale lease generation {generation} for {job} (current {})",
                j.generation
            ))),
            _ => Ok(()),
        }
    }

    async fn node_call(&self, access: &Access, method: &str, args: &Value) -> Result<Value> {
        // Every message carries its project; a node acts only for the projects it serves.
        if let Some(p) = args.get("project").and_then(Value::as_str) {
            access.check(p)?;
        }
        let project = || arg_str(args, "project");
        match method {
            "ready" => {
                self.node_ready(
                    arg_str(args, "node")?,
                    args["listen"].as_str().map(str::to_string),
                )
                .await?;
                Ok(Value::Null)
            }
            "committed" => {
                let record: CommitRecord = parse(arg(args, "record")?)?;
                self.check_generation(
                    project()?,
                    &record.job_id,
                    args["generation"].as_u64().unwrap_or(0),
                )?;
                let host = self.project(project()?).await?;
                Ok(json!(host.coordinator.committed(record).await?))
            }
            "find_call" => {
                let host = self.project(project()?).await?;
                let key = parse(arg(args, "key")?)?;
                Ok(serde_json::to_value(host.coordinator.find_call(key).await?)
                    .map_err(Error::protocol)?)
            }
            "latest_call" => {
                let host = self.project(project()?).await?;
                let base = parse(arg(args, "base")?)?;
                Ok(
                    serde_json::to_value(host.coordinator.latest_call(base).await?)
                        .map_err(Error::protocol)?,
                )
            }
            "record_call" => {
                let host = self.project(project()?).await?;
                let record: CallRecord = parse(arg(args, "record")?)?;
                host.coordinator.record_call(record).await?;
                Ok(Value::Null)
            }
            "progress" => {
                let host = self.project(project()?).await?;
                let delta: Progress = parse(arg(args, "delta")?)?;
                host.coordinator
                    .progress(arg_str(args, "job")?, arg_str(args, "op")?, delta);
                Ok(Value::Null)
            }
            "finished" => {
                let job = arg_str(args, "job")?;
                self.check_generation(project()?, job, args["generation"].as_u64().unwrap_or(0))?;
                let host = self.project(project()?).await?;
                let outcome = match arg_str(args, "status")? {
                    "succeeded" => JobOutcome::Succeeded,
                    "cancelled" => JobOutcome::Cancelled,
                    _ => JobOutcome::Failed(args["error"].as_str().unwrap_or("").to_string()),
                };
                self.jobs.lock().unwrap().remove(job);
                host.finish(job, outcome).await?;
                // Nodes that host the job's workers learn it ended.
                let done = Message::Request {
                    seq: 0,
                    method: "job_done".into(),
                    args: json!({"job": job}),
                };
                for n in self.project_nodes(project()?) {
                    let _ = n.peer.send_message(done.clone()).await;
                }
                Ok(Value::Null)
            }
            "worker" => {
                let host = self.project(project()?).await?;
                let row: WorkerRow = parse(arg(args, "row")?)?;
                host.register_worker(&row).await?;
                Ok(Value::Null)
            }
            "secret" => {
                let host = self.project(project()?).await?;
                Ok(json!(host.secret(arg_str(args, "name")?).await?))
            }
            "store_credentials" => {
                let host = self.project(project()?).await?;
                Ok(json!(host.store.dataset_options().await?))
            }
            "check_peer" => {
                // A node's data port asks which projects the node behind a certificate
                // serves (`"*"`: every project).
                let der = arg_str(args, "cert")?;
                let der: Vec<u8> = (0..der.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(der.get(i..i + 2).unwrap_or("zz"), 16))
                    .collect::<std::result::Result<_, _>>()
                    .map_err(Error::protocol)?;
                let open = self.registry.is_open()?;
                Ok(match self.registry.cert_token(&der)? {
                    _ if open => json!({"projects": "*"}),
                    None => json!({"projects": null}),
                    Some(token) => {
                        let nodes = self.nodes.lock().unwrap();
                        let grant = nodes
                            .values()
                            .find(|n| n.access.token_id() == Some(token.as_str()))
                            .map(|n| n.access.clone());
                        match grant {
                            Some(Access::Token {
                                grant: Grant::Node { project, .. },
                                ..
                            }) => json!({"projects": project.unwrap_or_else(|| "*".into())}),
                            _ => json!({"projects": null}),
                        }
                    }
                })
            }
            other => Err(Error::Protocol(format!("unknown node call {other:?}"))),
        }
    }

    // ── clients ─────────────────────────────────────────────────────────────

    /// Serve one client request. `Ok(None)`: the handler replied itself (streams).
    async fn client_call(
        &self,
        peer: &Arc<Peer>,
        seq: u64,
        project: &str,
        method: &str,
        frame: &Frame,
    ) -> Result<Option<(Value, Option<RecordBatch>)>> {
        let args = frame.message_args();
        if method == "use_store" {
            self.project_in(project, Some(arg_str(&args, "store")?))
                .await?;
            return Ok(Some((Value::Null, None)));
        }
        let host = self.project(project).await?;
        let body = frame.body.as_ref();
        let need_body = || body.ok_or_else(|| Error::Protocol(format!("{method} needs a body")));
        let v: Value = match method {
            "declare" => {
                host.declare(arg_str(&args, "table")?).await?;
                Value::Null
            }
            "define_view" => {
                host.define_view(
                    arg_str(&args, "name")?,
                    arg_str(&args, "sql")?,
                    arg_str(&args, "params")?,
                )
                .await?;
                Value::Null
            }
            "sync_literal" | "append" | "update" | "delete" => {
                let table = arg_str(&args, "table")?;
                let v = match method {
                    "sync_literal" => {
                        host.sync_literal(table, need_body()?, arg_str(&args, "hash")?)
                            .await?
                    }
                    "append" => host.append(table, need_body()?).await?,
                    "update" => host.update(table, need_body()?).await?,
                    _ => host.delete(table, arg_str(&args, "row_id")?).await?,
                };
                if let Some(v) = v {
                    self.edited(project, &host, table, v).await;
                }
                json!(v)
            }
            "submit" => {
                let req: RunRequest = parse(arg(&args, "request")?)?;
                json!(self.submit(project, &host, req).await?)
            }
            "status" => json!(host.status(arg_str(&args, "job")?).await?),
            "wait" => json!(
                host.wait(arg_str(&args, "job")?, args["timeout"].as_f64())
                    .await?
            ),
            "cancel" => {
                let job = arg_str(&args, "job")?;
                host.own_job(job).await?;
                host.cancel(job);
                for n in self.project_nodes(project) {
                    let _ = n
                        .peer
                        .send_message(Message::Cancel {
                            job: job.to_string(),
                        })
                        .await;
                }
                Value::Null
            }
            "pin" => {
                host.own_job(arg_str(&args, "job")?).await?;
                host.pin(arg_str(&args, "job")?).await?;
                Value::Null
            }
            "progress" => {
                host.own_job(arg_str(&args, "job")?).await?;
                json!(host.progress(arg_str(&args, "job")?))
            }
            "sql" => {
                let mut stream = host
                    .sql(arg_str(&args, "query")?, args["params"].as_str())
                    .await?;
                let schema = stream.schema();
                peer.send(Frame::with_body(
                    Message::SqlRows { seq, end: false },
                    RecordBatch::new_empty(schema),
                ))
                .await?;
                while let Some(b) = stream.next().await {
                    let b = b.map_err(Error::sql)?;
                    peer.send(Frame::with_body(Message::SqlRows { seq, end: false }, b))
                        .await?;
                }
                peer.send_message(Message::SqlRows { seq, end: true })
                    .await?;
                return Ok(None);
            }
            "has_blob" => json!(host.store.blobs().exists(arg_str(&args, "hash")?).await?),
            "put_blob_bytes" => json!(host.put_blob_bytes(batch_bytes(body)?).await?),
            "read_blob" => {
                let bytes = host.read_blob(arg_str(&args, "hash")?).await?;
                return Ok(Some((Value::Null, Some(bytes_batch(&bytes)))));
            }
            "call_result" => {
                return Ok(Some(
                    match host.call_result(arg_str(&args, "key_base")?).await? {
                        Some(b) => (json!(true), Some(bytes_batch(&b))),
                        None => (Value::Null, None),
                    },
                ));
            }
            "table_version" => json!(host.table_version(arg_str(&args, "table")?).await?),
            "register_worker" => {
                host.register_worker(&parse(arg(&args, "row")?)?).await?;
                Value::Null
            }
            "secret" => json!(host.secret(arg_str(&args, "name")?).await?),
            "set_secret" => {
                host.set_secret(arg_str(&args, "name")?, arg_str(&args, "value")?)
                    .await?;
                Value::Null
            }
            "delete_recipe" => {
                host.delete_recipe(arg_str(&args, "table")?, arg_str(&args, "column")?)
                    .await?;
                Value::Null
            }
            "table_uri" => json!(host.table_uri(arg_str(&args, "table")?)),
            "store_uri" => json!(host.store.uri()),
            other => return Err(Error::Protocol(format!("unknown call {other:?}"))),
        };
        Ok(Some((v, None)))
    }

    /// Tell every node runtime about an edit, so jobs reading the table live see it.
    async fn edited(&self, project: &str, host: &ProjectHost, table: &str, version: u64) {
        let Some(c) = host.tables.changes_since(table, version.saturating_sub(1)) else {
            return;
        };
        let msg = Message::Request {
            seq: 0,
            method: "edit".into(),
            args: json!({
                "project": project,
                "table": table,
                "version": c.version,
                "written": c.written,
                "deleted": c.deleted,
            }),
        };
        for n in self.project_nodes(project) {
            let _ = n.peer.send_message(msg.clone()).await;
        }
    }

    /// A raw FGP `Fetch` (design §6): blobs of the caller's project only, and the same
    /// error for a blob of another project as for one that exists nowhere.
    async fn fetch(
        &self,
        role: &str,
        project: &str,
        hash: &str,
        offset: u64,
        len: Option<u64>,
    ) -> Result<Vec<u8>> {
        if role != "client" {
            return Err(Error::PermissionDenied(format!(
                "a {role} fetches blobs from its node runtime"
            )));
        }
        let bytes = self.project(project).await?.read_blob(hash).await?;
        let start = (offset as usize).min(bytes.len());
        let end = len.map_or(bytes.len(), |l| (start + l as usize).min(bytes.len()));
        Ok(bytes[start..end].to_vec())
    }

    async fn submit(
        &self,
        project: &str,
        host: &Arc<ProjectHost>,
        req: RunRequest,
    ) -> Result<String> {
        if req.code.is_none() {
            return Err(Error::Definition(
                "a cluster run needs the job's code bundle".into(),
            ));
        }
        // Workers must fit the cluster before anything is recorded.
        let probe = JobPlan {
            job_id: String::new(),
            graph: req.graph.clone(),
            listed: Default::default(),
            live_tables: Default::default(),
            fixed: Default::default(),
            recipes: Default::default(),
            refresh: Default::default(),
            limit: None,
            follow: false,
            calls: Default::default(),
            loops: Default::default(),
            code: None,
        };
        self.plan_placement(project, &probe)?;
        let plan = host.plan(req).await?;
        let id = plan.job_id.clone();
        self.jobs.lock().unwrap().insert(
            id.clone(),
            JobEntry {
                project: project.to_string(),
                plan,
                generation: 0,
                home: None,
            },
        );
        if let Err(e) = self.lease(&id).await {
            self.jobs.lock().unwrap().remove(&id);
            host.finish(&id, JobOutcome::Failed(e.to_string())).await?;
            return Err(e);
        }
        Ok(id)
    }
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

/// The identity a node got when it joined.
pub fn identity_from(v: &Value) -> Result<Identity> {
    Ok(Identity {
        cert_pem: arg_str(v, "cert")?.to_string(),
        key_pem: arg_str(v, "key")?.to_string(),
    })
}
