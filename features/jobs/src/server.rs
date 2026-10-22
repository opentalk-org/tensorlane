//! `fg server`: the coordinator as a process. Clients define, run and query projects over
//! FGP; node runtimes join, take leases on jobs and report commits and calls back. It
//! holds no row data: rows travel between node runtimes, workers and the store.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{BinaryArray, RecordBatch};
use fg_catalog::WorkerRow;
use fg_core::{Error, Result};
use fg_protocol::{
    CallRecord, CommitRecord, ControlPlane, Frame, JobPlan, Message, Placement, Progress,
    Resources, RunRequest, WorkerSpec,
};
use fg_transport::tls::{Authority, Identity, local_names, server_config};
use fg_transport::{Conn, Listener, Peer};
use futures::StreamExt;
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
struct NodeEntry {
    id: String,
    host: String,
    labels: Vec<String>,
    resources: Resources,
    addr: Option<String>,
    peer: Arc<Peer>,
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
        let listener = Listener::tcp(&self.opts.listen, server_config(&id, None)?).await?;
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
        if name.is_empty() || name.contains('/') {
            return Err(Error::PermissionDenied(format!(
                "bad project name {name:?}"
            )));
        }
        let mut projects = self.projects.lock().await;
        if let Some(p) = projects.get(name) {
            return Ok(p.clone());
        }
        let store = format!("{}/{name}", self.opts.store_root.trim_end_matches('/'));
        let host = Arc::new(
            ProjectHost::open(
                name,
                &store,
                &self.opts.cache_dir.join(name),
                self.opts.catalog.as_deref(),
            )
            .await?,
        );
        projects.insert(name.to_string(), host.clone());
        Ok(host)
    }

    async fn connection(self: Arc<Self>, conn: Conn, hello: Message) {
        let Message::Hello { role, project, .. } = &hello else {
            return;
        };
        let (role, project) = (role.clone(), project.clone());
        let (peer, mut incoming) = Peer::start(conn, hello);
        let mut node_id = None;
        while let Some(frame) = incoming.recv().await {
            let Message::Request { seq, method, args } = &frame.message else {
                continue;
            };
            let (seq, method) = (*seq, method.clone());
            let me = self.clone();
            let peer2 = peer.clone();
            if role == "node" && method == "join" {
                let r = self.join(&peer, args).await;
                if let Ok(v) = &r {
                    node_id = v["node"].as_str().map(str::to_string);
                }
                let _ = peer.reply(seq, r).await;
                continue;
            }
            let project = project.clone();
            let role = role.clone();
            tokio::spawn(async move {
                let r = match role.as_str() {
                    "client" => me.client_call(&peer2, seq, &project, &method, &frame).await,
                    "node" => me
                        .node_call(&method, &frame.message_args())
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

    async fn join(&self, peer: &Arc<Peer>, args: &Value) -> Result<Value> {
        let j: Join = parse(args)?;
        let id = format!(
            "node-{}-{}",
            j.host,
            self.next_node.fetch_add(1, Ordering::Relaxed)
        );
        let identity = self
            .authority
            .issue(&id, &local_names(std::slice::from_ref(&j.host)))?;
        let addr = args["listen"].as_str().map(str::to_string);
        tracing::info!(node = %id, host = %j.host, labels = ?j.labels, "node joined");
        self.nodes.lock().unwrap().insert(
            id.clone(),
            Arc::new(NodeEntry {
                id: id.clone(),
                host: j.host,
                labels: j.labels,
                resources: j.resources,
                addr,
                peer: peer.clone(),
            }),
        );
        Ok(json!({
            "node": id,
            "cert": identity.cert_pem,
            "key": identity.key_pem,
            "ca": self.authority.cert_pem,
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
                id: e.id.clone(),
                host: e.host.clone(),
                labels: e.labels.clone(),
                resources: e.resources.clone(),
                addr: listen,
                peer: e.peer.clone(),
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

    fn ready_nodes(&self) -> Vec<Arc<NodeEntry>> {
        self.nodes
            .lock()
            .unwrap()
            .values()
            .filter(|n| n.addr.is_some() && !n.peer.is_closed())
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
            if spec.name == DEFAULT_WORKER {
                out.push(Placement {
                    worker: spec.name.clone(),
                    node: home.id.clone(),
                    host: home.host.clone(),
                    addr: home.addr.clone(),
                    count: 1,
                });
                continue;
            }
            let memory = parse_memory(&spec.memory)?;
            let mut fits: Vec<&Arc<NodeEntry>> = nodes
                .iter()
                .filter(|n| host_matches(&spec.hosts, &n.labels))
                .collect();
            if fits.is_empty() {
                return Err(Error::Planning(format!(
                    "p.worker({:?}): no host labelled {:?}",
                    spec.name, spec.hosts
                )));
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
    fn plan_placement(&self, plan: &JobPlan) -> Result<(Arc<NodeEntry>, Vec<Placement>)> {
        let nodes = self.ready_nodes();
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
        let home = nodes
            .iter()
            .min_by_key(|n| (busy.get(&n.id).copied().unwrap_or(0), n.id.clone()))
            .ok_or_else(|| {
                Error::Planning("no node runtime is connected (start `fg node`)".into())
            })?;
        let placement = self.place(plan, home, &nodes)?;
        Ok((home.clone(), placement))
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
        let (home, placement) = self.plan_placement(&plan)?;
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

    fn check_generation(&self, job: &str, generation: u64) -> Result<()> {
        match self.jobs.lock().unwrap().get(job) {
            Some(j) if j.generation != generation => Err(Error::PermissionDenied(format!(
                "stale lease generation {generation} for {job} (current {})",
                j.generation
            ))),
            _ => Ok(()),
        }
    }

    async fn node_call(&self, method: &str, args: &Value) -> Result<Value> {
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
                self.check_generation(&record.job_id, args["generation"].as_u64().unwrap_or(0))?;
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
                self.check_generation(job, args["generation"].as_u64().unwrap_or(0))?;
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
                let nodes: Vec<Arc<NodeEntry>> =
                    self.nodes.lock().unwrap().values().cloned().collect();
                for n in nodes {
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
        let host = self.project(project).await?;
        let args = frame.message_args();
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
                host.cancel(job);
                let nodes: Vec<Arc<NodeEntry>> =
                    self.nodes.lock().unwrap().values().cloned().collect();
                for n in nodes {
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
                host.pin(arg_str(&args, "job")?).await?;
                Value::Null
            }
            "progress" => json!(host.progress(arg_str(&args, "job")?)),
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
        let nodes: Vec<Arc<NodeEntry>> = self.nodes.lock().unwrap().values().cloned().collect();
        for n in nodes {
            let _ = n.peer.send_message(msg.clone()).await;
        }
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
        self.plan_placement(&probe)?;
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
