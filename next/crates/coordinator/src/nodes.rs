//! Node runtimes (spec 6.26, 6.29, 6.47, 3.33): join, rejoin, fleet rows, store roots seen.
// changed: needs pub(crate) ConnCtx.{access, peer}, NodeControl fields, Jobs.inner, Ticket fields + `used: bool`
// (3.9), Server.{next_node, authority, registry, tickets, projects, opts}; `depart` pub(crate) for `node_lost`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use fg_core::{Error, Key, Result};
use fg_protocol::transport::Peer;
use fg_protocol::transport::tls::{cert_der, local_names};
use fg_protocol::{
    CONTROL_FLOOR, JobPlan, NODE_CONTROL_CAP, Pipe, PipeOpts, Retry, StoreUse, Window,
};
use fg_protocol::{LeaseReport, Resources};
use fg_store::auth::policy::Policy;
use fg_store::auth::registry::{Access, Grant, check_name, org_of, project_name};
use fg_store::catalog::db::now_micros;
use fg_store::system::{NodeLease, NodeRow, ProjectRow, Scope};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Value, json};

use crate::ProjectHost;
use crate::server::{ConnCtx, ControlPush, NodeControl, Server};

const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) struct NodeEntry {
    pub id: String,
    pub host: String,
    pub labels: Vec<String>,
    pub resources: Resources,
    pub addr: Mutex<Option<String>>,
    pub peer: Mutex<Arc<Peer>>,
    pub access: Access,
    pub policy: Option<Policy>,
    pub stores: Mutex<HashMap<String, Seen>>,
    pub started: i64,
    pub memory: u64,
    pub version: Option<String>,
    pub process_start: u64,
    pub graphs: Mutex<HashSet<Key>>,
    pub control: Pipe<NodeControl>,
    pub push_tx: tokio::sync::mpsc::Sender<ControlPush>,
    pub seal_key: Mutex<[u8; 32]>,
    pub last_frame: Mutex<Duration>,
    pub pushes: Mutex<VecDeque<(u64, Duration)>>,
    pub closed: Mutex<Option<Duration>>,
    pub serving: Mutex<BTreeSet<(String, String)>>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Seen {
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

// plan gap: Hello fields (`process_start`, `leases`, ...) read from join args; changed: + node, listen.
#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Join {
    host: String,
    labels: Vec<String>,
    resources: Resources,
    policy: Option<Policy>,
    names: Vec<String>,
    memory: u64,
    version: Option<String>,
    process_start: u64,
    leases: Vec<LeaseReport>,
    graphs: Vec<Key>,
    protocol: u32,
    node: Option<String>,
    listen: Option<String>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct Known {
    pub store: Option<String>,
    pub created: i64,
    pub opened: Option<i64>,
}

pub(crate) type Departed = BTreeMap<String, (NodeRow, Access)>;

pub fn known_stores(state_dir: &Path) -> Result<BTreeMap<String, String>> {
    let known = load_known(&state_dir.join("projects.json"))?;
    Ok(known
        .into_iter()
        .filter_map(|(name, k)| Some((name, k.store?)))
        .collect())
}

pub(crate) fn load_known(path: &Path) -> Result<BTreeMap<String, Known>> {
    match std::fs::read(path) {
        Ok(b) => serde_json::from_slice(&b).map_err(Error::protocol),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
        Err(e) => Err(e.into()),
    }
}

pub(crate) struct ServerFleet {
    server: std::sync::Weak<Server>,
    project: String,
}

impl ServerFleet {
    pub(crate) fn new(server: std::sync::Weak<Server>, project: &str) -> ServerFleet {
        ServerFleet {
            server,
            project: project.to_string(),
        }
    }
}

fn scope_of(who: &Access) -> Scope {
    if who.sees_cluster() {
        Scope::Cluster
    } else {
        Scope::Org
    }
}

fn edges_schema() -> arrow_schema::SchemaRef {
    use arrow_schema::{DataType, Field, Schema};
    let list_of = |t: DataType| DataType::List(Arc::new(Field::new("item", t, true)));
    Arc::new(Schema::new(vec![
        Field::new("job", DataType::Utf8, false),
        Field::new("upstream", DataType::Utf8, true),
        Field::new("downstream", DataType::Utf8, false),
        Field::new("op", DataType::Utf8, true),
        Field::new("label", list_of(DataType::Utf8), true),
        Field::new("rows_in", DataType::UInt64, true),
        Field::new("queued", DataType::UInt64, true),
        Field::new("read", DataType::UInt64, true),
        Field::new("starved_s", DataType::Float64, true),
        Field::new("saturated_s", DataType::Float64, true),
        Field::new("blocked_s", DataType::Float64, true),
        Field::new("_id", DataType::Utf8, true),
        Field::new("_pos", list_of(DataType::Int64), true),
    ]))
}

impl fg_store::system::Fleet for ServerFleet {
    // plan gap: fg-store has no `fg.edges` builder (Flow rows, live counters, edges_down): empty.
    fn edges(&self, _who: &Access) -> RecordBatch {
        RecordBatch::new_empty(edges_schema())
    }

    fn projects(&self, who: &Access) -> RecordBatch {
        let rows = self
            .server
            .upgrade()
            .map(|s| s.project_rows(&self.project, scope_of(who)))
            .unwrap_or_default();
        fg_store::system::projects_batch(&rows)
    }

    fn nodes(&self, who: &Access) -> RecordBatch {
        let rows = self
            .server
            .upgrade()
            .map(|s| s.node_rows(&self.project, scope_of(who)))
            .unwrap_or_default();
        fg_store::system::nodes_batch(&rows)
    }

    fn definitions(&self, who: &Access, project: &str) -> Arc<fg_store::system::Definitions> {
        if !who.allows(project) {
            return Arc::default();
        }
        let s = self.server.upgrade();
        let host = s.as_ref().and_then(|s| {
            s.projects
                .try_lock()
                .ok()
                .and_then(|p| p.get(project).cloned())
        });
        host.map(|h| h.definitions()).unwrap_or_default()
    }
}

impl Server {
    pub(crate) async fn join(self: &Arc<Self>, cx: &ConnCtx, args: &RawValue) -> Result<Value> {
        let j: Join = fg_protocol::parse_args(args)?;
        if j.protocol != 0 && j.protocol != fg_protocol::PROTOCOL {
            let msg = format!(
                "node protocol {}, coordinator {}: update one (fg update)",
                j.protocol,
                fg_protocol::PROTOCOL
            );
            return Err(Error::Protocol(msg));
        }
        let access = &cx.access;
        let (labels, policy) = match access {
            Access::Token {
                grant: Grant::Node { hosts, policy, .. },
                ..
            } => (
                if hosts.is_empty() {
                    j.labels.clone()
                } else {
                    hosts.clone()
                },
                policy.clone().or(j.policy.clone()),
            ),
            _ => (j.labels.clone(), j.policy.clone()),
        };
        let mut seal_key = [0u8; 32];
        {
            use std::io::Read;
            std::fs::File::open("/dev/urandom")?.read_exact(&mut seal_key)?;
        }
        let now = self.jobs.clock.now();
        let previous = j
            .node
            .as_deref()
            .and_then(|id| self.nodes.lock().unwrap().get(id).cloned())
            .filter(|n| n.host == j.host && n.access == *access);
        let rejoined = previous
            .clone()
            .filter(|n| n.process_start == j.process_start);
        let id = match &rejoined {
            Some(n) => {
                *n.peer.lock().unwrap() = cx.peer.clone();
                *n.seal_key.lock().unwrap() = seal_key;
                *n.closed.lock().unwrap() = None;
                *n.last_frame.lock().unwrap() = now;
                n.graphs.lock().unwrap().extend(j.graphs.iter().copied());
                n.id.clone()
            }
            None => {
                if let Some(old) = &previous {
                    self.node_lost(&old.id).await; // 6.26: node process restarted
                }
                let prefix = format!("node-{}-", j.host);
                let reuse = previous
                    .is_none()
                    .then(|| j.node.as_deref())
                    .flatten()
                    .filter(|id| {
                        id.starts_with(&prefix) && !self.nodes.lock().unwrap().contains_key(*id)
                    })
                    .map(str::to_string);
                match reuse {
                    Some(id) => id,
                    None => loop {
                        let id = format!(
                            "node-{}-{}",
                            j.host,
                            self.next_node
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                        );
                        if !self.nodes.lock().unwrap().contains_key(&id) {
                            break id;
                        }
                    },
                }
            }
        };
        let identity = self.authority.issue(
            &id,
            &local_names(&[j.names.as_slice(), std::slice::from_ref(&j.host)].concat()),
        )?;
        if let Some(token) = access.token_id() {
            self.registry
                .bind_cert(&cert_der(&identity.cert_pem)?, token)?;
        }
        tracing::info!(node = %id, host = %j.host, rejoin = rejoined.is_some(), "node joined");
        self.departed
            .lock()
            .unwrap()
            .retain(|_, (n, _)| n.host != j.host);
        if let Some(n) = rejoined {
            let changed = j.listen.is_some() && *n.addr.lock().unwrap() != j.listen;
            if changed {
                *n.addr.lock().unwrap() = j.listen.clone();
            }
            self.rejoin(&id, &j.leases, changed).await;
        } else {
            let (push_tx, mut push_rx) = tokio::sync::mpsc::channel::<ControlPush>(256);
            let control_pipe = crate::server::random_u64().max(1);
            let entry = Arc::new_cyclic(|me: &std::sync::Weak<NodeEntry>| {
                let me = me.clone();
                let connect: Arc<
                    dyn Fn() -> futures::future::BoxFuture<'static, Result<Arc<NodeControl>>>
                        + Send
                        + Sync,
                > = Arc::new(move || {
                    let me = me.clone();
                    Box::pin(async move {
                        let peer = me
                            .upgrade()
                            .ok_or(Error::Cancelled)?
                            .peer
                            .lock()
                            .unwrap()
                            .clone();
                        Ok(Arc::new(NodeControl {
                            peer,
                            pipe: control_pipe,
                            held: Mutex::default(),
                        })) // changed: needs pub(crate) fields
                    })
                });
                let window = Window::Bytes {
                    floor: CONTROL_FLOOR,
                    cap: NODE_CONTROL_CAP,
                };
                let opts = PipeOpts {
                    window,
                    retry: Retry::PUBLISH,
                    start: None,
                    stripe: false,
                    link: "node control",
                };
                NodeEntry {
                    id: id.clone(),
                    host: j.host.clone(),
                    labels: labels.clone(),
                    resources: j.resources.clone(),
                    addr: Mutex::new(j.listen.clone()),
                    peer: Mutex::new(cx.peer.clone()),
                    access: access.clone(),
                    policy: policy.clone(),
                    stores: Mutex::default(),
                    started: now_micros(),
                    memory: j.memory,
                    version: j.version.clone(),
                    process_start: j.process_start,
                    graphs: Mutex::new(j.graphs.iter().copied().collect()),
                    control: Pipe::new(connect, opts),
                    push_tx,
                    seal_key: Mutex::new(seal_key),
                    last_frame: Mutex::new(now),
                    pushes: Mutex::default(),
                    closed: Mutex::new(None),
                    serving: Mutex::default(),
                }
            });
            let weak = Arc::downgrade(&entry);
            let clock = self.jobs.clock.clone();
            let node_id = id.clone();
            tokio::spawn(async move {
                while let Some(msg) = push_rx.recv().await {
                    let Some(n) = weak.upgrade() else { break };
                    match n.control.push(msg).await {
                        Ok(key) => {
                            n.pushes.lock().unwrap().push_back((key, clock.now()));
                            tokio::spawn(async move { drop(n.control.next().await) });
                        }
                        Err(e) => tracing::warn!(node = %node_id, "node control: {e}"),
                    }
                }
            });
            self.nodes.lock().unwrap().insert(id.clone(), entry);
            // Past the grace its jobs were re-leased: every report is cancelled (6.29).
            for r in &j.leases {
                self.push(
                    &id,
                    ControlPush::Cancel {
                        job: r.job.clone(),
                        calls: None,
                        lease: Some(r.generation),
                    },
                )
                .await;
            }
        }
        // plan gap: `Tables` has no `other_stores`: the roots of running jobs it may serve.
        let jobs = self
            .jobs
            .inner
            .lock()
            .unwrap()
            .values()
            .filter(|s| access.allows(&s.project))
            .map(|s| s.plan.clone())
            .collect::<Vec<_>>();
        let stores: BTreeSet<&String> = jobs.iter().flat_map(|p| p.plan.stores.keys()).collect();
        self.lease_queued().await;
        let hex: String = seal_key.iter().map(|b| format!("{b:02x}")).collect();
        Ok(
            json!({"node": id, "cert": identity.cert_pem, "key": identity.key_pem, "ca": self.authority.cert_pem,
                  "labels": labels, "stores": stores, "org": access.org(), "seal_key": hex}),
        )
    }

    pub(crate) async fn node_ready(
        self: &Arc<Self>,
        node: &str,
        listen: Option<String>,
    ) -> Result<()> {
        let n = self
            .nodes
            .lock()
            .unwrap()
            .get(node)
            .cloned()
            .ok_or_else(|| Error::NotFound(format!("node {node}")))?;
        *n.addr.lock().unwrap() = listen;
        self.lease_queued().await;
        Ok(())
    }

    pub(crate) async fn node_left(self: &Arc<Self>, node: &str, peer: &Arc<Peer>) {
        let is_current = {
            let nodes = self.nodes.lock().unwrap();
            match nodes.get(node) {
                Some(n) => {
                    let current = n.peer.lock().unwrap();
                    if !Arc::ptr_eq(&current, peer) {
                        return;
                    }
                    *n.closed.lock().unwrap() = Some(self.jobs.clock.now());
                    true
                }
                None => false,
            }
        };
        tracing::warn!(%node, "node connection closed");
        if is_current {
            self.node_lost(node).await;
        }
    }

    pub(crate) fn live_project_nodes(&self, project: &str) -> Vec<Arc<NodeEntry>> {
        let nodes: Vec<Arc<NodeEntry>> = self.nodes.lock().unwrap().values().cloned().collect();
        let live = |n: &NodeEntry| {
            n.addr.lock().unwrap().is_some()
                && n.closed.lock().unwrap().is_none()
                && !n.peer.lock().unwrap().is_closed()
        };
        nodes
            .into_iter()
            .filter(|n| live(n) && n.access.allows(project))
            .collect()
    }

    pub(crate) fn project_nodes(&self, project: &str) -> Vec<Arc<NodeEntry>> {
        self.live_project_nodes(project)
            .into_iter()
            .filter(|n| self.current(n))
            .collect()
    }

    pub(crate) async fn stop_worker(&self, project: &str, worker: &str) -> Result<u64> {
        let peers: Vec<Arc<Peer>> = self
            .live_project_nodes(project)
            .iter()
            .map(|n| n.peer.lock().unwrap().clone())
            .collect();
        let args = json!({"project": project, "worker": worker});
        let mut held = BTreeSet::new();
        for p in &peers {
            held.extend(p.call::<_, Vec<String>>("worker_jobs", &args).await?);
        }
        if !held.is_empty() {
            let jobs = held.into_iter().collect::<Vec<_>>().join(", ");
            return Err(Error::Worker(format!(
                "worker {worker:?} of project {project:?} runs for jobs {jobs}: cancel them first"
            )));
        }
        let mut stopped = 0;
        for p in &peers {
            stopped += p
                .call::<_, Value>("stop_worker", &args)
                .await?
                .as_u64()
                .unwrap_or(0);
        }
        Ok(stopped)
    }

    pub(crate) async fn store_credentials(&self, cx: &ConnCtx, args: &RawValue) -> Result<Value> {
        #[derive(Deserialize)]
        struct A {
            project: String,
            #[serde(default)]
            uri: Option<String>,
        }
        let a: A = fg_protocol::parse_args(args)?;
        if let Some(uri) = a.uri {
            cx.access.check(&a.project)?;
            let org = org_of(&a.project);
            if let Some(opts) = self.store_options_for(org, &uri).await? {
                return Ok(json!(opts));
            }
            let host = self.project(&a.project).await?;
            return Ok(json!(host.store_options_for(&uri).await?));
        }
        self.project_store(cx, &a.project, None)
            .await
            .map(|v| v["credentials"].clone())
    }

    pub(crate) async fn project_store(
        &self,
        cx: &ConnCtx,
        project: &str,
        reader: Option<&str>,
    ) -> Result<Value> {
        cx.access.check(project)?;
        if let Some(reader) = reader {
            let opened = self
                .known
                .lock()
                .unwrap()
                .get(project)
                .is_some_and(|k| k.store.is_some());
            if !opened {
                if org_of(project) == reader {
                    return Err(Error::NotFound(format!(
                        "no project {:?} in organization {reader:?}",
                        project_name(project)
                    )));
                }
                return Err(not_shared(project, "", reader));
            }
        }
        let host = self.project(project).await?;
        Ok(json!({"store": host.store_uri(), "credentials": host.store_options().await?}))
    }

    /// Spec 3.9: accepted once; the used ticket stays for `relay` until it expires.
    pub(crate) async fn check_ticket(&self, cx: &ConnCtx, ticket: &str) -> Result<Value> {
        let (project, scope) = {
            let mut tickets = self.tickets.lock().unwrap();
            tickets.retain(|_, t| t.until > Instant::now());
            let t = tickets.get_mut(ticket).filter(|t| !t.used);
            let t =
                t.ok_or_else(|| Error::PermissionDenied("unknown or expired data ticket".into()))?;
            t.used = true;
            (t.project.clone(), t.scope)
        };
        cx.access.check(&project)?;
        let host = self.project(&project).await?;
        Ok(json!({
            "project": project,
            "scope": scope,
            "store": host.store_uri(),
            "credentials": host.store_options().await?,
        }))
    }

    pub(crate) fn check_peer(&self, cert: &str) -> Result<Value> {
        let byte = |i: usize| u8::from_str_radix(cert.get(i..i + 2).unwrap_or("zz"), 16);
        let der: Vec<u8> = (0..cert.len())
            .step_by(2)
            .map(byte)
            .collect::<std::result::Result<_, _>>()
            .map_err(Error::protocol)?;
        if self.registry.is_open()? {
            return Ok(json!({"org": "*"}));
        }
        let grant = match self.registry.cert_token(&der)? {
            Some(token) => self.registry.grant(&token)?,
            None => None,
        };
        Ok(match grant {
            Some(Grant::Node { org, .. }) => json!({"org": org.unwrap_or("*".into())}),
            _ => json!({"org": null}),
        })
    }

    pub(crate) async fn fleet(&self, access: &Access, args: &RawValue) -> Result<Value> {
        #[derive(Deserialize)]
        struct A {
            project: String,
            table: String,
            #[serde(default)]
            scope: Scope,
        }
        let a: A = fg_protocol::parse_args(args)?;
        access.check(&a.project)?;
        let scope = scope_for(access, a.scope);
        Ok(match a.table.as_str() {
            "projects" => json!(self.project_rows(&a.project, scope)),
            "nodes" => json!(self.node_rows(&a.project, scope)),
            other => return Err(Error::Protocol(format!("no fleet table {other:?}"))),
        })
    }

    pub(crate) async fn share(&self, project: &str, args: &RawValue) -> Result<()> {
        #[derive(Deserialize)]
        struct A {
            table: String,
            to: String,
            #[serde(default)]
            revoke: bool,
        }
        let a: A = fg_protocol::parse_args(args)?;
        if a.to != "public" {
            check_name("organization", &a.to)?;
        }
        let host = self.project(project).await?;
        if host.catalog.table(project, &a.table).await?.is_none()
            && host.catalog.view(project, &a.table).await?.is_none()
        {
            return Err(Error::NotFound(format!(
                "no table {:?} in project {project:?}",
                a.table
            )));
        }
        let mut tx = host.catalog.begin().await?;
        if a.revoke {
            tx.unshare(project, &a.table, &a.to).await?
        } else {
            tx.share(project, &a.table, &a.to).await?
        }
        tx.commit().await
    }

    pub(crate) async fn remove_project(&self, project: &str) -> Result<()> {
        let opened = self
            .known
            .lock()
            .unwrap()
            .get(project)
            .is_some_and(|k| k.store.is_some());
        if !opened {
            return Err(Error::NotFound(format!(
                "no project {:?} in organization {:?}",
                project_name(project),
                org_of(project)
            )));
        }
        let host = self.project(project).await?;
        fg_store::gc::remove_project(&host.tables, &host.catalog, project).await?;
        host.close().await?;
        if let Some(dir) = &host.store.local {
            match std::fs::remove_dir_all(dir) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
                _ => {}
            }
        }
        self.projects.lock().await.remove(project); // changed: needs pub(crate) Server.projects, Server.opts
        self.record_project(project, None);
        for dir in [
            self.opts.cache_dir.join(project),
            self.opts.state_dir.join("projects").join(project),
        ] {
            match std::fs::remove_dir_all(dir) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
                _ => {}
            }
        }
        Ok(())
    }

    pub(crate) async fn readable(
        &self,
        project: &str,
        table: &str,
        reader: &str,
    ) -> Result<Arc<ProjectHost>> {
        let opened = self
            .known
            .lock()
            .unwrap()
            .get(project)
            .is_some_and(|k| k.store.is_some());
        let own = org_of(project) == reader;
        if !opened && own {
            return Err(Error::NotFound(format!(
                "no project {:?} in organization {reader:?}",
                project_name(project)
            )));
        }
        if !opened {
            return Err(not_shared(project, table, reader));
        }
        let host = self.project(project).await?;
        if !own {
            let shares = host.catalog.shares(project).await?;
            if !shares
                .get(table)
                .is_some_and(|to| to.iter().any(|o| o == reader || o == "public"))
            {
                return Err(not_shared(project, table, reader));
            }
        }
        Ok(host)
    }

    pub(crate) fn record_project(&self, project: &str, change: Option<&dyn Fn(&mut Known)>) {
        let mut known = self.known.lock().unwrap();
        match change {
            Some(f) => f(known.entry(project.to_string()).or_insert_with(|| Known {
                created: now_micros(),
                ..Known::default()
            })),
            None => drop(known.remove(project)),
        }
        let path = self.opts.state_dir.join("projects.json");
        let tmp = path.with_extension("json.tmp");
        let bytes = serde_json::to_vec(&*known).expect("Known serializes");
        if let Err(e) = std::fs::write(&tmp, bytes).and_then(|()| std::fs::rename(&tmp, &path)) {
            tracing::warn!("writing {}: {e}", path.display());
        }
    }

    pub(crate) fn depart(&self, n: &NodeEntry) {
        let row = NodeRow {
            alive: false,
            ..node_row(n, &[])
        };
        self.departed
            .lock()
            .unwrap()
            .insert(n.id.clone(), (row, n.access.clone()));
    }

    fn project_rows(&self, project: &str, scope: Scope) -> Vec<ProjectRow> {
        let known = self.known.lock().unwrap();
        let visible = known
            .iter()
            .filter(|(name, _)| scope == Scope::Cluster || org_of(name) == org_of(project));
        let row = |(n, k): (&String, &Known)| {
            Some(ProjectRow {
                org: org_of(n).into(),
                name: project_name(n).into(),
                store: k.store.clone()?,
                created: k.created,
                opened: k.opened,
            })
        };
        visible.filter_map(row).collect()
    }

    fn node_rows(&self, project: &str, scope: Scope) -> Vec<NodeRow> {
        let visible = |p: &str| scope == Scope::Cluster || org_of(p) == org_of(project);
        let nodes: Vec<Arc<NodeEntry>> = self.nodes.lock().unwrap().values().cloned().collect();
        let mut rows: Vec<NodeRow> = nodes
            .iter()
            .filter(|n| scope == Scope::Cluster || n.access.allows(project))
            .map(|n| {
                let leases: Vec<NodeLease> = self
                    .jobs
                    .leases_of(&n.id)
                    .into_iter()
                    .filter_map(|(job, l)| {
                        let p = self
                            .jobs
                            .with(&job, |s| s.project.clone())
                            .filter(|p| visible(p))?;
                        let (org, project) = (org_of(&p).to_string(), project_name(&p).to_string());
                        Some(NodeLease {
                            org,
                            project,
                            job,
                            generation: l.generation,
                            sets: l.sets,
                        })
                    })
                    .collect();
                node_row(n, &leases)
            })
            .collect();
        let departed = self.departed.lock().unwrap();
        rows.extend(
            departed
                .values()
                .filter(|(_, a)| scope == Scope::Cluster || a.allows(project))
                .map(|(n, _)| n.clone()),
        );
        rows
    }

    pub(crate) async fn probe_stores(
        &self,
        nodes: &[Arc<NodeEntry>],
        roots: &[String],
        org: Option<&str>,
    ) {
        if roots.is_empty() {
            return;
        }
        let mut creds = BTreeMap::new();
        if let Some(org) = org {
            for uri in roots {
                if let Ok(Some(opts)) = self.store_options_for(org, uri).await {
                    creds.insert(uri.clone(), opts);
                }
            }
        }
        let creds = Arc::new(creds);
        let probes = nodes.iter().map(|n| {
            let creds = creds.clone();
            async move {
                let peer = n.peer.lock().unwrap().clone();
                let args = json!({"uris": roots, "credentials": *creds});
                let asked = peer.call::<_, Value>("probe_stores", &args);
                let seen = match tokio::time::timeout(PROBE_TIMEOUT, asked).await {
                    Ok(Ok(v)) => v,
                    Ok(Err(e)) => all_unseen(roots, &format!("probe failed: {e}")),
                    Err(_) => all_unseen(roots, "did not answer the probe"),
                };
                let mut stores = n.stores.lock().unwrap();
                for uri in roots {
                    stores.insert(uri.clone(), Seen::from_wire(&seen[uri]));
                }
            }
        });
        futures::future::join_all(probes).await;
    }

    pub(crate) async fn ensure_seen(
        &self,
        nodes: &[Arc<NodeEntry>],
        plan: &JobPlan,
        org: &str,
    ) -> Result<()> {
        let roots: Vec<String> = plan.stores.keys().cloned().collect();
        let ask: Vec<Arc<NodeEntry>> = nodes
            .iter()
            .filter(|n| {
                roots
                    .iter()
                    .any(|r| !n.stores.lock().unwrap().contains_key(r))
            })
            .cloned()
            .collect();
        self.probe_stores(&ask, &roots, Some(org)).await;
        let seen = |u: &str, s: &StoreUse| nodes.iter().any(|n| unseen(n, u, &s.id).is_none());
        let blind: Vec<(&str, &StoreUse)> = plan
            .stores
            .iter()
            .filter(|(u, s)| !seen(u, s))
            .map(|(u, s)| (u.as_str(), s))
            .collect();
        if blind.is_empty() {
            Ok(())
        } else {
            let all_refs: Vec<&Arc<NodeEntry>> = nodes.iter().collect();
            Err(store_error("this job", &blind, &all_refs, nodes))
        }
    }

    // A lease whose roots the node no longer sees is re-leased (6.27). changed: `self: &Arc<Self>`.
    pub(crate) async fn stores_changed(self: &Arc<Self>, node: &str, seen: &Value) {
        let Some(n) = self.nodes.lock().unwrap().get(node).cloned() else {
            return;
        };
        for (uri, v) in seen.as_object().into_iter().flatten() {
            n.stores
                .lock()
                .unwrap()
                .insert(uri.clone(), Seen::from_wire(v));
        }
        let jobs: BTreeSet<String> = self
            .jobs
            .leases_of(node)
            .into_iter()
            .map(|(job, _)| job)
            .collect();
        for job in jobs {
            let lost = self.jobs.with(&job, |s| {
                s.plan
                    .plan
                    .stores
                    .iter()
                    .any(|(u, st)| unseen(&n, u, &st.id).is_some())
            });
            if lost == Some(true) {
                tracing::warn!(%job, %node, "node lost a store root; re-leasing");
                self.release(&job, crate::publish::FenceWhy::Relet, None)
                    .await;
            }
        }
    }
}

pub(crate) fn unseen(n: &NodeEntry, uri: &str, id: &str) -> Option<String> {
    match n.stores.lock().unwrap().get(uri) {
        Some(Seen::Id(x)) if x == id => None,
        Some(Seen::Id(x)) => Some(format!("different store_id ({x})")),
        Some(Seen::Unseen(why)) => Some(why.clone()),
        None => Some("did not report it".into()),
    }
}

fn all_unseen(roots: &[String], why: &str) -> Value {
    Value::Object(
        roots
            .iter()
            .map(|r| (r.clone(), json!({"unseen": why})))
            .collect(),
    )
}

pub(crate) fn roots_of<'a>(
    plan: &'a JobPlan,
    nodes: &[Arc<NodeEntry>],
) -> (Vec<&'a str>, Vec<Arc<NodeEntry>>) {
    let sees = |n: &NodeEntry| {
        plan.stores
            .iter()
            .all(|(u, s)| unseen(n, u, &s.id).is_none())
    };
    (
        plan.stores.keys().map(String::as_str).collect(),
        nodes.iter().filter(|n| sees(n)).cloned().collect(),
    )
}

// changed: roots carry their `StoreUse` (store_id and datasets for the error text).
pub(crate) fn store_error(
    who: &str,
    roots: &[(&str, &StoreUse)],
    candidates: &[&Arc<NodeEntry>],
    all: &[Arc<NodeEntry>],
) -> Error {
    let Some((uri, root)) = roots
        .iter()
        .find(|(u, s)| candidates.iter().all(|n| unseen(n, u, &s.id).is_some()))
        .or(roots.first())
        .copied()
    else {
        return Error::Planning("no store root".into());
    };
    let table = root
        .datasets
        .iter()
        .find(|d| !d.starts_with("cache:"))
        .or(root.datasets.first())
        .map_or(String::new(), |d| match d.strip_prefix("cache:") {
            Some(op) => format!("the cache of op {op:?}"),
            None => format!("table {d:?}"),
        });
    let seen: Vec<&str> = all
        .iter()
        .filter(|n| unseen(n, uri, &root.id).is_none())
        .map(|n| n.host.as_str())
        .collect();
    let reasons: Vec<String> = candidates
        .iter()
        .filter_map(|n| unseen(n, uri, &root.id).map(|r| format!("{}: {r}", n.host)))
        .collect();
    Error::Planning(format!(
        "{table} is in store {uri} (store_id {}); {who} may run on {}; {}; {}",
        root.id,
        if candidates.is_empty() {
            "no node".to_string()
        } else {
            candidates
                .iter()
                .map(|n| n.host.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        },
        if seen.is_empty() {
            "no node sees it".to_string()
        } else {
            format!("it is seen only by {}", seen.join(", "))
        },
        reasons.join("; ")
    ))
}

fn not_shared(project: &str, table: &str, reader: &str) -> Error {
    let target = if table.is_empty() {
        project.to_string()
    } else {
        format!("{project}.{table}")
    };
    Error::PermissionDenied(format!(
        "{target} is not shared with organization {reader:?} (fg share)"
    ))
}

// changed: leases as `NodeLease` rows (the caller maps a job to its project).
fn node_row(n: &NodeEntry, leases: &[NodeLease]) -> NodeRow {
    let (r, alive) = (&n.resources, n.closed.lock().unwrap().is_none());
    NodeRow {
        id: n.id.clone(),
        host: n.host.clone(),
        labels: n.labels.clone(),
        cpu: r.cpu,
        gpu: r.gpu,
        memory: n.memory,
        budget: r.memory_bytes,
        started: n.started,
        alive,
        leases: leases.to_vec(),
        version: n.version.clone(),
    }
}

fn scope_for(node: &Access, asked: Scope) -> Scope {
    let every = matches!(
        node,
        Access::Local
            | Access::Token {
                grant: Grant::Node { org: None, .. },
                ..
            }
    );
    if asked == Scope::Cluster && every {
        Scope::Cluster
    } else {
        Scope::Org
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_operator_node_asks_for_every_organization() {
        let node = |org: Option<&str>| Access::Token {
            id: "t".into(),
            grant: Grant::Node {
                org: org.map(str::to_string),
                hosts: vec![],
                policy: None,
            },
        };
        assert_eq!(scope_for(&node(None), Scope::Cluster), Scope::Cluster);
        assert_eq!(scope_for(&node(Some("p")), Scope::Cluster), Scope::Org);
        assert_eq!(scope_for(&node(None), Scope::Org), Scope::Org);
        assert_eq!(scope_for(&Access::Local, Scope::Cluster), Scope::Cluster);
    }

    #[test]
    fn a_probe_reply_reads_as_seen_or_unseen() {
        assert_eq!(Seen::from_wire(&json!({"id": "s1"})), Seen::Id("s1".into()));
        assert_eq!(
            Seen::from_wire(&json!({"unseen": "no mount"})),
            Seen::Unseen("no mount".into())
        );
        assert_eq!(
            Seen::from_wire(&Value::Null),
            Seen::Unseen("no answer".into())
        );
    }

    #[test]
    fn known_stores_skip_projects_never_opened() {
        let dir = tempfile::tempdir().unwrap();
        let known: BTreeMap<String, Known> = [
            (
                "a.x".to_string(),
                Known {
                    store: Some("s3://b/x".into()),
                    created: 1,
                    opened: Some(2),
                },
            ),
            ("a.y".to_string(), Known::default()),
        ]
        .into();
        std::fs::write(
            dir.path().join("projects.json"),
            serde_json::to_vec(&known).unwrap(),
        )
        .unwrap();
        let stores = known_stores(dir.path()).unwrap();
        assert_eq!(stores.len(), 1);
        assert_eq!(stores["a.x"], "s3://b/x");
    }
}
