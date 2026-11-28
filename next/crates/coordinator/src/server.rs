//! `fg server` (spec §6).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use bytes::Bytes;
use datafusion::arrow::buffer::Buffer;
use fg_core::{Error, Result};
use fg_protocol::transport::tls::{
    Authority, ClientAuth, cert_der, hostname, local_names, server_config,
};
use fg_protocol::transport::{
    Address, Incoming, Lane, Listener, Peer, Remote, Sessions, UploadChunk, raise_nofile,
};
use fg_protocol::{
    AckCredit, Body, BodyIdx, Committed, EdgeId, Env, Frame, Ids, Message, Notice, PROTOCOL,
    PipeRecv, PipeSend, Progress, Publish, PublishAck, Resources, RunRequest, VersionRef,
    ipc_bytes, ipc_decode, parse_args, to_raw,
};
use fg_store::auth::registry::{Access, Registry, check_name, org_of, project_name, random_hex};
use fg_store::auth::stores::{ResolvedStore, StoreInput, StoreRegistry};
use fg_store::catalog::db::now_micros;
use fg_store::catalog::records::WorkerRow;
use fg_store::credentials::{CredentialSource, Credentials, Fixed, StoreOptions, StoreResolver};
use fg_store::{Catalog, system::Scope};
use futures::future::BoxFuture;
use object_store::ObjectStoreExt as _;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Map, Value, json};
use tokio::sync::broadcast::{self, error::RecvError};
use tracing::{info, warn};

use crate::ProjectHost;
use crate::host::CounterBlock;
use crate::jobs::JobOutcome;
use crate::leases::{JobState, Jobs, LeaseClock, handoff_after};
use crate::nodes::Known;

pub struct ServerOptions {
    pub store_root: String,
    pub catalog: Option<String>,
    pub listen: Address,
    pub state_dir: PathBuf,
    pub cache_dir: PathBuf,
}

pub struct Server {
    // changed: fields pub(crate) (nodes.rs, version.rs, actors.rs)
    pub(crate) me: Weak<Server>,
    pub(crate) opts: ServerOptions,
    pub(crate) authority: Authority,
    pub(crate) registry: Registry,
    pub(crate) stores: Arc<StoreRegistry>,
    pub(crate) projects: tokio::sync::Mutex<HashMap<String, Arc<ProjectHost>>>,
    pub(crate) nodes: Mutex<BTreeMap<String, Arc<crate::nodes::NodeEntry>>>,
    pub(crate) jobs: Jobs,
    pub(crate) log: JobLog,
    pub(crate) generations: CounterBlock,
    shared_catalog: Option<Arc<Catalog>>,
    pub(crate) next_node: AtomicU64,
    pub(crate) submit_order: AtomicU64,
    pub(crate) rejoin_until: Mutex<Option<Duration>>,
    pub(crate) tickets: Mutex<HashMap<String, Ticket>>,
    pub(crate) next_data_node: AtomicU64,
    pub(crate) known: Mutex<BTreeMap<String, Known>>,
    pub(crate) departed: Mutex<crate::nodes::Departed>,
    pub(crate) version: Mutex<Option<String>>,
    pub(crate) actors: crate::actors::ActorLocks,
    pub(crate) sessions: Sessions,
    // changed: (connection, upload id) → a finished `Upload`'s chunks, named by `append`/`update`/`delete`.
    uploads: Mutex<HashMap<(u64, u64), Vec<Bytes>>>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct JobEntry {
    pub project: String,
    pub job: String,
    pub submit_order: u64,
    pub request: RunRequest,
    pub body: Vec<String>,
    pub inputs: BTreeMap<String, Value>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "line")]
pub(crate) enum JobLine {
    Entry(JobEntry),
    Cancelled { job: String },
    Ended { job: String },
}

pub(crate) struct JobLog {
    path: PathBuf,
    file: Mutex<File>,
}

impl JobLog {
    fn open(state_dir: &Path) -> Result<JobLog> {
        let path = state_dir.join("jobs.json");
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(JobLog {
            path,
            file: Mutex::new(file),
        })
    }

    pub(crate) fn append(&self, line: &JobLine, sync: bool) -> Result<()> {
        let mut text = serde_json::to_vec(line).map_err(Error::protocol)?;
        text.push(b'\n');
        let mut f = self.file.lock().unwrap();
        f.write_all(&text)?;
        if sync {
            f.sync_data()?
        }
        Ok(())
    }

    fn load(&self) -> Result<Vec<JobLine>> {
        let text = std::fs::read_to_string(&self.path)?;
        let lines: Vec<&str> = text.lines().collect();
        let parse = |(i, l): (usize, &&str)| match serde_json::from_str(l) {
            Ok(line) => Some(Ok(line)),
            Err(_) if i + 1 == lines.len() => None, // torn by a crash mid-write
            Err(e) => Some(Err(Error::Protocol(format!(
                "jobs.json line {}: {e}",
                i + 1
            )))),
        };
        lines.iter().enumerate().filter_map(parse).collect()
    }

    fn compact(&self, keep: &BTreeSet<String>) -> Result<()> {
        let mut f = self.file.lock().unwrap();
        let mut text = Vec::new();
        for line in self
            .load()?
            .into_iter()
            .filter(|l| matches!(l, JobLine::Entry(e) if keep.contains(&e.job)))
        {
            text.extend(serde_json::to_vec(&line).map_err(Error::protocol)?);
            text.push(b'\n');
        }
        let tmp = self.path.with_extension("tmp");
        std::fs::write(&tmp, text)?;
        File::open(&tmp)?.sync_all()?;
        std::fs::rename(&tmp, &self.path)?;
        *f = OpenOptions::new().append(true).open(&self.path)?;
        Ok(())
    }
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn b64_encode(b: &[u8]) -> String {
    let mut out = String::with_capacity(b.len().div_ceil(3) * 4);
    for c in b.chunks(3) {
        let n = (c[0] as u32) << 16
            | (*c.get(1).unwrap_or(&0) as u32) << 8
            | *c.get(2).unwrap_or(&0) as u32;
        (0..4).for_each(|i| {
            out.push(if i <= c.len() {
                B64[(n >> (18 - 6 * i) & 63) as usize] as char
            } else {
                '='
            })
        });
    }
    out
}

/// The submit's body batch as one base64 Arrow IPC stream (6.3).
fn body_rows(body: Option<&RecordBatch>) -> Vec<String> {
    body.and_then(|b| ipc_bytes(b).ok())
        .map(|v| vec![b64_encode(&v)])
        .unwrap_or_default()
}

pub(crate) struct Ticket {
    // changed: pub(crate), + `used` (nodes.rs `check_ticket`, 3.9)
    pub project: String,
    pub node: String,
    pub scope: Scope,
    pub until: Instant,
    pub used: bool,
}

const TICKET_TTL: Duration = Duration::from_secs(60);
const MAX_CONN_UPLOAD_BYTES: usize = 256 << 20;
const RESTARTED: &str =
    "the coordinator restarted before it stored the job's request; run it again";
pub(crate) fn rejoin_grace() -> Duration {
    Duration::from_millis(
        std::env::var("FG_REJOIN_GRACE_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(10_000),
    )
}

/// Short-lived credentials for a client-owned store (STS `AssumeRole`).
#[derive(Debug)]
struct AssumedRole {
    role: String,
    session: String,
    endpoint: Option<String>,
    region: Option<String>,
    allow_http: bool,
}

impl CredentialSource for AssumedRole {
    fn fetch(&self) -> BoxFuture<'_, Result<StoreOptions>> {
        let secs = std::env::var("FG_STORE_SESSION_SECONDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(3600);
        Box::pin(async move {
            Ok(fg_store::auth::sts::assume_role_with(
                &self.role,
                &self.session,
                Duration::from_secs(secs),
                self.endpoint.as_deref(),
                self.region.as_deref(),
                self.allow_http,
            )
            .await?
            .options)
        })
    }
}

fn credentials_from_resolved(org: &str, resolved: ResolvedStore) -> Credentials {
    match resolved {
        ResolvedStore::Options(opts) => Credentials::new(Arc::new(Fixed(opts))),
        ResolvedStore::Role {
            role,
            endpoint,
            region,
            allow_http,
        } => Credentials::new(Arc::new(AssumedRole {
            role,
            session: format!("fieldgraph-{org}"),
            endpoint,
            region,
            allow_http,
        })),
    }
}

#[derive(Debug)]
struct CoordStoreResolver {
    org: String,
    stores: Arc<StoreRegistry>,
}

impl StoreResolver for CoordStoreResolver {
    fn credentials_for(&self, uri: &str) -> BoxFuture<'_, Result<Option<Credentials>>> {
        let uri = uri.to_string();
        Box::pin(async move {
            Ok(self
                .stores
                .resolve(&self.org, &uri)?
                .map(|r| credentials_from_resolved(&self.org, r)))
        })
    }
}

pub(crate) struct NodeControl {
    // changed: pub(crate) fields (nodes.rs `join` builds it)
    pub(crate) peer: Arc<Peer>,
    /// Unique per-`NodeEntry` pipe id so a node reconnecting after `node_lost` resets its
    /// `PipeRecv` instead of dropping fresh `key=1..` control pushes as stale duplicates.
    pub(crate) pipe: u64,
    // plan gap: `Pipe` has no non-blocking push, so the 64 MiB hold rule is not applied.
    pub(crate) held: Mutex<BTreeMap<(String, String), Committed>>,
}

#[derive(Clone)]
pub(crate) enum ControlPush {
    Lease(Box<fg_protocol::LeaseSpec>, Arc<Body>),
    Peers(fg_protocol::Peers),
    Cancel {
        job: String,
        calls: Option<Vec<String>>,
        lease: Option<u64>,
    },
    JobDone {
        job: String,
    },
    Committed(Notice),
    SecretRevoked {
        project: String,
        name: String,
    },
    Shrink {
        job: String,
        generation: u64,
        set: String,
        give: u32,
    },
}

impl PipeSend for NodeControl {
    type Req = ControlPush;
    type Resp = ();

    fn bytes(&self, req: &ControlPush) -> u64 {
        let body = match req {
            ControlPush::Lease(_, b) => Some((**b).clone()),
            ControlPush::Committed(n) => n.1.clone(),
            _ => None,
        };
        256 + body.map_or(0, |b| b.into_batch().get_array_memory_size() as u64)
    }

    fn send<'a>(&'a self, key: u64, req: &'a ControlPush) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut acked = self.peer.acked(self.pipe);
            let env = Env {
                pipe: self.pipe,
                key,
                from: *acked.borrow() + 1,
            };
            let (message, body) = match req.clone() {
                ControlPush::Lease(lease, b) => (Message::Lease { env, lease }, Some((*b).clone())),
                ControlPush::Peers(peers) => (Message::Peers { env, peers }, None),
                ControlPush::Cancel { job, calls, lease } => (
                    Message::Cancel {
                        env: Some(env),
                        job,
                        calls,
                        lease,
                    },
                    None,
                ),
                ControlPush::JobDone { job } => (Message::JobDone { env, job }, None),
                ControlPush::Committed(n) => (
                    Message::Committed {
                        env,
                        committed: n.0.clone(),
                    },
                    n.1.clone(),
                ),
                ControlPush::SecretRevoked { project, name } => {
                    (Message::SecretRevoked { env, project, name }, None)
                }
                ControlPush::Shrink {
                    job,
                    generation,
                    set,
                    give,
                } => (
                    Message::Shrink {
                        env,
                        job,
                        generation,
                        set,
                        give,
                    },
                    None,
                ),
            };
            let body = body.map(Body::into_batch);
            loop {
                let mut drops = self.peer.socket_drops();
                if let Err(e) = self
                    .peer
                    .send(
                        Frame {
                            message: message.clone(),
                            body: body.clone(),
                        },
                        Lane::Path,
                        Some(env),
                    )
                    .await
                {
                    if e.is_transient() && !self.peer.is_closed() {
                        tokio::select! {
                            biased;
                            r = acked.wait_for(|k| *k >= key) => {
                                r.map_err(|_| Error::transient(None, "the node closed its control stream"))?;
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
                        r.map_err(|_| Error::transient(None, "the node closed its control stream"))?;
                        return Ok(());
                    }
                    r = drops.changed() => {
                        if r.is_err() {
                            return Err(Error::transient(None, "the node closed its control stream"));
                        }
                        tracing::warn!(
                            pipe = self.pipe,
                            key,
                            "peer socket dropped while node control in flight; resending"
                        );
                    }
                }
            }
        })
    }
}

// changed: pub(crate) fields; `node` a Mutex (set by `join`); `uplink` per pipe id; + `join_hello`, `uploads`.
pub(crate) struct ConnCtx {
    pub(crate) role: String,
    pub(crate) project: String,
    pub(crate) access: Access,
    pub(crate) peer: Arc<Peer>,
    pub(crate) node: Mutex<Option<String>>,
    pub(crate) protocol_ok: bool,
    pub(crate) publishes: Mutex<HashMap<u64, PipeRecv<(Publish, Body)>>>,
    pub(crate) uplink: Mutex<HashMap<u64, PipeRecv<UplinkMsg>>>,
    // plan gap: the node sends `join`'s `process_start`, `leases`, `graphs`, `protocol` in its Hello; merged in.
    join_hello: Map<String, Value>,
    uploads: Mutex<HashMap<u64, PipeRecv<(u64, UploadChunk)>>>,
    publish_submit_tail: Mutex<HashMap<u64, tokio::sync::oneshot::Receiver<()>>>,
    publish_tail: Mutex<HashMap<u64, tokio::sync::oneshot::Receiver<()>>>,
    /// Replies already sent for `(pipe, key)`, pruned as `env.from` advances, so a resend after a
    /// dropped socket gets its `Published`/`Error` reply back without re-submitting to `Publisher`.
    publish_replies: Mutex<HashMap<u64, BTreeMap<u64, Message>>>,
}

pub(crate) enum UplinkMsg {
    Progress {
        job: String,
        generation: u64,
        ops: BTreeMap<String, Progress>,
        edges_down: Vec<EdgeId>,
        units_left: BTreeMap<String, u32>,
    },
}

/// 3.27: a part whose ids went as `_fg/ids/<uuid>.arrow` under its table gets them back as a body row.
pub(crate) async fn inline_ids(
    tables: &fg_store::Tables,
    mut p: Publish,
    body: Body,
) -> Result<(Publish, Body)> {
    if !p.parts.iter().any(|x| matches!(x.ids, Some(Ids::File(_)))) {
        return Ok((p, body));
    }
    let mut b = Body::builder();
    let batch = body.into_batch();
    let body = Body::from_batch(batch.clone())?;
    (0..batch.num_rows() as u32).try_for_each(|i| {
        body.get(BodyIdx(i))
            .map(|r| drop(b.push(Bytes::copy_from_slice(r))))
    })?;
    for part in p.parts.iter_mut() {
        let Some(Ids::File(f)) = &part.ids else {
            continue;
        };
        let store = tables
            .store_of(&part.table)?
            .unwrap_or_else(|| tables.store().clone());
        let path = store.path(&format!("{}/{f}", tables.uri(&part.table)?));
        let got = store
            .object_store
            .get(&path)
            .await
            .map_err(Error::storage)?;
        part.ids = Some(Ids::Inline(
            b.push(got.bytes().await.map_err(Error::storage)?),
        ));
    }
    Ok((p, b.finish()))
}

pub(crate) fn random_u64() -> u64 {
    let mut b = [0u8; 8];
    let read =
        File::open("/dev/urandom").and_then(|mut f| std::io::Read::read_exact(&mut f, &mut b));
    read.map_or_else(|_| now_micros() as u64, |()| u64::from_le_bytes(b))
}

fn removed(method: &str) -> Error {
    Error::Protocol(format!("method {method:?} removed"))
}

fn conn_id(peer: &Arc<Peer>) -> u64 {
    Arc::as_ptr(peer) as usize as u64
}

impl Server {
    pub async fn new(opts: ServerOptions) -> Result<Arc<Server>> {
        let (handoff, commit) = (
            handoff_after().as_millis(),
            fg_core::Config::default().commit_interval.as_millis(),
        );
        let slow = format!(
            "FG_HANDOFF_MS ({handoff} ms) must be larger than FG_COMMIT_INTERVAL_MS ({commit} ms)"
        );
        if std::env::var_os("FG_HANDOFF_MS").is_some() && handoff <= commit {
            return Err(Error::Definition(slow));
        }
        std::fs::create_dir_all(&opts.state_dir)?;
        // plan gap: the LANCE_* env comes from apps/fg (`lance_settings` in its re-exec env); set_var is unsafe here.
        if let Err(e) = raise_nofile() {
            warn!("raising the open-file limit: {e}")
        }
        // plan gap: the server's counters live in `opts.catalog`, else in `<state_dir>/server.sqlite`.
        let (gen_catalog, shared_catalog) = match &opts.catalog {
            Some(url) => {
                let c = Arc::new(Catalog::open(url).await?);
                (c.clone(), Some(c))
            }
            None => {
                let url = format!(
                    "sqlite://{}",
                    opts.state_dir.join("server.sqlite").display()
                );
                (Arc::new(Catalog::open(&url).await?), None)
            }
        };
        let generations = CounterBlock::open(gen_catalog, "", "generation", 1 << 20).await?;
        let known = Mutex::new(crate::nodes::load_known(
            &opts.state_dir.join("projects.json"),
        )?);
        let (version, log) = (
            Mutex::new(crate::version::load(&opts.state_dir)?),
            JobLog::open(&opts.state_dir)?,
        );
        let (authority, registry, stores) = (
            Authority::load_or_create(&opts.state_dir.join("tls"))?,
            Registry::at(&opts.state_dir),
            Arc::new(StoreRegistry::at(&opts.state_dir)),
        );
        let (jobs, actors) = (
            Jobs::new(LeaseClock::start()),
            crate::actors::ActorLocks::default(),
        );
        let (projects, nodes, tickets, departed, uploads) = Default::default();
        let (next_node, submit_order, next_data_node) =
            (AtomicU64::new(1), AtomicU64::new(0), AtomicU64::new(0));
        Ok(Arc::new_cyclic(|me| Server {
            me: me.clone(),
            opts,
            authority,
            registry,
            stores,
            projects,
            nodes,
            jobs,
            log,
            generations,
            shared_catalog,
            next_node,
            submit_order,
            rejoin_until: Mutex::new(None),
            tickets,
            next_data_node,
            known,
            departed,
            version,
            actors,
            sessions: Sessions::default(),
            uploads,
        }))
    }

    pub async fn start(self: &Arc<Self>) -> Result<SocketAddr> {
        self.recover_jobs().await?;
        if !self.jobs.inner.lock().unwrap().is_empty() {
            *self.rejoin_until.lock().unwrap() = Some(self.jobs.clock.now() + rejoin_grace());
        }
        self.follow_version().await;
        let listener = match &self.opts.listen {
            Address::Unix(p) => Listener::unix(p.clone())?,
            Address::Tcp { host, port } => {
                let id = self
                    .authority
                    .issue("fieldgraph coordinator", &local_names(&[]))?;
                Listener::tcp(
                    &format!("{host}:{port}"),
                    server_config(&id, ClientAuth::Optional(&self.authority.cert_pem))?,
                )
                .await?
            }
        };
        let local = match &listener {
            Listener::Tcp(l, _) => l.local_addr()?,
            Listener::Unix(..) => SocketAddr::from(([0, 0, 0, 0], 0)),
        };
        let addr = listener.address(&hostname().unwrap_or_else(|_| "127.0.0.1".into()))?;
        let me = self.clone();
        drop(listener.serve(self.hello(), move |incoming| {
            me.clone().connection(incoming)
        }));
        tokio::spawn(self.clone().watch_leases());
        info!(%addr, "coordinator listening");
        Ok(local)
    }

    async fn recover_jobs(self: &Arc<Self>) -> Result<()> {
        let (mut entries, mut cancelled, mut ended) =
            (BTreeMap::new(), BTreeSet::new(), BTreeSet::new());
        for line in self.log.load()? {
            match line {
                JobLine::Entry(e) => drop(entries.insert(e.job.clone(), e)),
                JobLine::Cancelled { job } => drop(cancelled.insert(job)),
                JobLine::Ended { job } => drop(ended.insert(job)),
            }
        }
        entries.retain(|j, _| !ended.contains(j));
        let mut projects: BTreeSet<String> = entries.values().map(|e| e.project.clone()).collect();
        projects.extend(
            self.known
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, k)| k.store.is_some())
                .map(|(n, _)| n.clone()),
        );
        for name in &projects {
            let host = match self.project(name).await {
                Ok(h) => h,
                Err(e) => {
                    warn!(project = %name, "recover_jobs: opening project failed: {e}");
                    continue;
                }
            };
            let running = host.catalog.running_jobs(name).await?;
            let mut tx = host.catalog.begin().await?;
            for row in running {
                match entries.contains_key(&row.id) {
                    true if cancelled.contains(&row.id) => {
                        tx.set_job_status(name, &row.id, "cancelled", None).await?
                    }
                    true => {}
                    false => {
                        tx.set_job_status(name, &row.id, "failed", Some(RESTARTED))
                            .await?
                    }
                }
            }
            tx.commit().await?;
        }
        let mut by_order: Vec<JobEntry> = entries
            .into_values()
            .filter(|e| !cancelled.contains(&e.job))
            .collect();
        by_order.sort_by_key(|e| e.submit_order);
        let mut keep: BTreeSet<String> = BTreeSet::new();
        self.submit_order.store(
            by_order.last().map_or(0, |e| e.submit_order + 1),
            Ordering::SeqCst,
        );
        for entry in by_order {
            let host = match self.project(&entry.project).await {
                Ok(h) => h,
                Err(e) => {
                    warn!(project = %entry.project, job = %entry.job, "recover_jobs: opening project failed: {e}");
                    continue;
                }
            };
            let was_running = match host.catalog.job(&entry.project, &entry.job).await? {
                Some(row) if !matches!(row.status.as_str(), "queued" | "running") => continue,
                Some(row) => row.status == "running",
                None => false,
            };
            let mut planned = host.replan(&entry.request, &entry.inputs).await?;
            planned.plan.job_id = entry.job.clone();
            let index = fg_graph::GraphIndex::new(&planned.graph)?;
            let outputs = crate::plan::outputs(&index, &planned.plan);
            let col_writers = crate::plan::job_column_writers(&index, &planned.plan);
            let of_bases =
                crate::plan::job_of_bases(&index, &planned.plan, &outputs, planned.work.as_ref());
            let call_keys: Vec<fg_core::Key> =
                planned.plan.calls.values().map(|c| c.call_key).collect();
            let _ = host.running_calls.claim(&call_keys);
            let (job, hit_only) = (entry.job.clone(), planned.work.is_none());
            host.jobs.start(
                Arc::new(planned.plan.clone()),
                outputs,
                planned.inputs.clone(),
                call_keys,
                planned.hits.clone(),
                hit_only,
            );
            if was_running && !hit_only {
                host.mark_recovered_running(&job);
            }
            if !hit_only && !col_writers.is_empty() {
                host.publisher.set_job_column_writers(&job, col_writers);
            }
            if !of_bases.is_empty() {
                host.publisher.set_job_of_bases(&job, of_bases);
            }
            if hit_only {
                host.finish_hit_only(&job).await?;
                let _ = self.log.append(&JobLine::Ended { job }, false);
                continue;
            }
            let mut state = JobState::new(entry, planned);
            state.recovered = true;
            keep.insert(job.clone());
            self.jobs.insert(&job, state);
        }
        info!(jobs = keep.len(), "recovered unfinished jobs");
        self.log.compact(&keep)
    }

    fn hello(&self) -> Message {
        static START: OnceLock<u64> = OnceLock::new();
        let (process, host, process_start) = (
            std::process::id().to_string(),
            hostname().unwrap_or_default(),
            *START.get_or_init(random_u64),
        );
        Message::Hello {
            process,
            role: "coordinator".into(),
            project: String::new(),
            worker: None,
            ops: vec![],
            language: "rust".into(),
            resources: Resources::default(),
            transports: vec![],
            host,
            labels: vec![],
            listen: None,
            token: None,
            code: BTreeMap::new(),
            graphs: vec![],
            protocol: PROTOCOL,
            process_start,
            leases: vec![],
            session: None,
            bulk: false,
        }
    }

    pub(crate) async fn project(&self, name: &str) -> Result<Arc<ProjectHost>> {
        self.project_in(name, None).await
    }

    pub(crate) async fn project_in(
        &self,
        name: &str,
        client_store: Option<&str>,
    ) -> Result<Arc<ProjectHost>> {
        let (org, project) = (org_of(name), project_name(name));
        (
            check_name("organization", org)?,
            check_name("project", project)?,
        );
        if let Some(uri) = client_store {
            self.registry.set_store_uri(org, uri)?
        }
        let mut projects = self.projects.lock().await;
        if let Some(p) = projects.get(name) {
            return Ok(p.clone());
        }
        let (store, creds) = match self.registry.client_store(org)? {
            Some(c) => {
                let why = format!(
                    "organization {org:?} has a client-owned store whose bucket no client named yet"
                );
                let uri = c.uri.ok_or(Error::PermissionDenied(why))?;
                let source = AssumedRole {
                    role: c.role,
                    session: format!("fieldgraph-{org}"),
                    endpoint: None,
                    region: None,
                    allow_http: false,
                };
                (
                    format!("{}/{project}", uri.trim_end_matches('/')),
                    Some(Credentials::new(Arc::new(source))),
                )
            }
            None => match self.stores.default_for(org)? {
                Some((uri, resolved)) => (
                    format!("{}/{project}", uri.trim_end_matches('/')),
                    Some(credentials_from_resolved(org, resolved)),
                ),
                None => {
                    let s = format!(
                        "{}/{org}/{project}",
                        self.opts.store_root.trim_end_matches('/')
                    );
                    let c = self
                        .stores
                        .resolve(org, &s)?
                        .map(|r| credentials_from_resolved(org, r));
                    (s, c)
                }
            },
        };
        let resolver: Arc<dyn StoreResolver> = Arc::new(CoordStoreResolver {
            org: org.to_string(),
            stores: self.stores.clone(),
        });
        let local = store
            .strip_prefix("file://")
            .or((!store.contains("://")).then_some(store.as_str()));
        let (dir, db_file) = match local {
            Some(p) => (PathBuf::from(p), "_catalog.sqlite".to_string()),
            None => (
                self.opts.state_dir.join("projects").join(name),
                format!("{name}.sqlite"),
            ),
        };
        std::fs::create_dir_all(&dir)?;
        let catalog = match &self.shared_catalog {
            Some(c) => c.clone(),
            None => {
                let url = format!("sqlite://{}", dir.join(&db_file).display());
                Arc::new(Catalog::open(&url).await?)
            }
        };
        let wanted = std::env::var("FG_PARTITIONS").ok().map(|v| {
            v.parse()
                .map_err(|_| Error::Definition(format!("FG_PARTITIONS={v:?} is not a number")))
        });
        catalog.partitions(name, wanted.transpose()?).await?;
        let host = ProjectHost::open_cluster(
            name,
            &store,
            &self.opts.cache_dir.join(name),
            catalog,
            creds,
            Some(resolver),
            fg_core::Budget::of_machine(),
        )
        .await?;
        if host.store.local.is_none() {
            host.store.write_contract().await?;
        }
        host.store.claim_commits("fieldgraph coordinator").await?;
        drop(host.retain()?);
        host.serve_fleet(Arc::new(crate::nodes::ServerFleet::new(
            self.me.clone(),
            name,
        )));
        if let Some(me) = self.me.upgrade() {
            tokio::spawn(
                me.clone()
                    .route_committed(name.to_string(), host.notify.subscribe()),
            );
            tokio::spawn(
                me.clone()
                    .route_index_pages(name.to_string(), host.pages.subscribe()),
            );
            tokio::spawn(me.route_revoked(name.to_string(), host.revoked.subscribe()));
        }
        let uri = host.store_uri().to_string();
        self.record_project(name, Some(&|k: &mut Known| k.store = Some(uri.clone())));
        projects.insert(name.to_string(), host.clone());
        Ok(host)
    }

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
        let project = if role == "client" && !project.is_empty() {
            access.qualify(project)?
        } else {
            project.to_string()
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
            protocol,
            process_start,
            leases,
            graphs,
            session,
            bulk,
            ..
        } = incoming.hello().clone()
        else {
            return;
        };
        if role == "relay" {
            return self
                .relay(incoming, &project, token.as_deref().unwrap_or_default())
                .await;
        }
        let (access, project) =
            match self.authenticate(incoming.remote(), &role, &project, token.as_deref()) {
                Ok(a) => a,
                Err(e) => return incoming.refuse(e).await,
            };
        if let Some(session) = session {
            if let Err(e) = self.sessions.check(&session, incoming.remote().cert.as_deref()) {
                warn!(%session, "session join refused: {e}");
                return incoming.refuse(e).await;
            }
            let Ok((conn, _)) = incoming.accept().await else {
                return;
            };
            if let Err(e) = self.sessions.join(&session, conn, bulk) {
                warn!(%session, "session join refused: {e}");
            }
            return;
        }
        let sid = self.sessions.reserve(incoming.remote().cert.clone());
        let Ok((conn, hello)) = incoming.with_session(sid.clone()).accept().await else {
            self.sessions.cancel(&sid);
            return;
        };
        let (peer, mut rx) = Peer::start(vec![conn], hello);
        self.sessions.open_id(sid, &peer);
        let join = json!({"process_start": process_start, "leases": leases, "graphs": graphs, "protocol": protocol});
        let (join_hello, protocol_ok) = (
            join.as_object().cloned().unwrap_or_default(),
            protocol == 0 || protocol == PROTOCOL,
        );
        let (node, publishes, uplink, uploads, publish_submit_tail, publish_tail, publish_replies) =
            Default::default();
        let cx = Arc::new(ConnCtx {
            role,
            project,
            access,
            peer: peer.clone(),
            node,
            protocol_ok,
            publishes,
            uplink,
            join_hello,
            uploads,
            publish_submit_tail,
            publish_tail,
            publish_replies,
        });
        if !protocol_ok {
            let e = Error::Protocol(format!(
                "this process speaks protocol {protocol}, the coordinator {PROTOCOL}: update one of them (fg update)"
            ));
            let _ = peer.send_message(Message::error(0, &e)).await;
        }
        if cx.role == "client" && !cx.project.is_empty() {
            self.record_project(
                &cx.project,
                Some(&|k: &mut Known| k.opened = Some(now_micros())),
            )
        }
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        loop {
            tokio::select! {
                f = rx.recv() => match f {
                    Some(frame) => self.on_message(&cx, frame).await,
                    None => break,
                },
                _ = tick.tick() => self.send_acks(&cx).await,
            }
        }
        let cid = conn_id(&cx.peer);
        self.uploads.lock().unwrap().retain(|(c, _), _| *c != cid);
        let node = cx.node.lock().unwrap().clone();
        if let Some(id) = node {
            self.node_left(&id, &cx.peer).await
        }
    }

    async fn send_acks(&self, cx: &ConnCtx) {
        let now = Instant::now();
        let due = |(p, r): (&u64, &mut PipeRecv<_>)| {
            Some((*p, r.ack_due(AckCredit::Every100ms, false, now)?))
        };
        let mut acks: Vec<(u64, u64)> = cx
            .publishes
            .lock()
            .unwrap()
            .iter_mut()
            .filter_map(due)
            .collect();
        acks.extend(
            cx.uplink
                .lock()
                .unwrap()
                .iter_mut()
                .filter_map(|(p, r)| Some((*p, r.ack_due(AckCredit::Every100ms, false, now)?))),
        );
        acks.extend(
            cx.uploads
                .lock()
                .unwrap()
                .iter_mut()
                .filter_map(|(p, r)| Some((*p, r.ack_due(AckCredit::Every100ms, false, now)?))),
        );
        for (pipe, key) in acks {
            drop(cx.peer.send_message(Message::Ack { pipe, key }).await)
        }
    }

    async fn on_message(self: &Arc<Self>, cx: &Arc<ConnCtx>, frame: Frame) {
        // changed: `&Arc<ConnCtx>`, handlers are spawned
        let node = cx.node.lock().unwrap().clone();
        if let Some(n) = node.and_then(|id| self.nodes.lock().unwrap().get(&id).cloned()) {
            *n.last_frame.lock().unwrap() = self.jobs.clock.now();
        }
        let body = frame.body.and_then(|b| Body::from_batch(b).ok());
        match frame.message {
            Message::Request {
                seq,
                method,
                args,
                env: Some(env),
            } if method == "upload" => {
                if !cx.protocol_ok {
                    drop(
                        cx.peer
                            .reply::<()>(
                                seq,
                                Err(Error::Protocol(
                                    "protocol mismatch: only `update` is served".into(),
                                )),
                            )
                            .await,
                    );
                    return;
                }
                if cx.role != "client" {
                    drop(
                        cx.peer
                            .reply::<()>(
                                seq,
                                Err(Error::PermissionDenied(format!(
                                    "role {:?} may not call \"upload\"",
                                    cx.role
                                ))),
                            )
                            .await,
                    );
                    return;
                }
                let bytes = body
                    .as_ref()
                    .ok_or_else(|| Error::Protocol("upload without bytes".into()))
                    .and_then(|b| Ok(Bytes::copy_from_slice(b.get(BodyIdx(0))?)));
                match (parse_args::<UploadChunk>(&args), bytes) {
                    (Ok(c), Ok(bytes)) => {
                        self.on_upload(cx, seq, env, UploadChunk { bytes, ..c })
                            .await
                    }
                    (Err(e), _) | (_, Err(e)) => drop(cx.peer.reply::<()>(seq, Err(e)).await),
                }
            }
            Message::Request {
                seq, method, args, ..
            } => {
                let (me, cx) = (self.clone(), cx.clone());
                tokio::spawn(async move {
                    let r = match cx.role.as_str() {
                        _ if !cx.protocol_ok && method != "update" => Err(Error::Protocol(
                            "protocol mismatch: only `update` is served".into(),
                        )),
                        "node" => me.node_call(&cx, &method, &args, body).await,
                        "client" => me.client_call(&cx, &method, &args, body).await,
                        "worker" if method == "worker_cert" => {
                            me.worker_cert(&cx.access, &args).map(|v| (v, None))
                        }
                        other => Err(Error::PermissionDenied(format!(
                            "role {other:?} may not call {method:?}"
                        ))),
                    };
                    let _ = cx
                        .peer
                        .reply_frame(seq, r.map(|(v, b)| (v, b.map(Body::into_batch))))
                        .await;
                });
            }
            Message::Publish { env, publish } => {
                self.on_publish(cx, env, publish, body.unwrap_or_else(Body::empty))
                    .await
            }
            Message::Progress {
                env,
                job,
                generation,
                ops,
                edges_down,
                units_left,
                ..
            } => {
                self.on_uplink(
                    cx,
                    env,
                    UplinkMsg::Progress {
                        job,
                        generation,
                        ops,
                        edges_down,
                        units_left,
                    },
                )
                .await
            }
            Message::Fetch { seq, .. } => {
                let e = Error::PermissionDenied("the coordinator serves no blob bytes: fetch them from a node runtime (`data_node`)".into());
                let _ = cx.peer.send_message(Message::error(seq, &e)).await;
            }
            _ => {} // Ack, Reply, Error: the Peer resolves them
        }
    }

    async fn node_call(
        self: &Arc<Self>,
        cx: &ConnCtx,
        method: &str,
        args: &RawValue,
        body: Option<Body>,
    ) -> Result<(Value, Option<Body>)> {
        #[derive(Deserialize, Default)]
        #[serde(default)]
        struct A {
            project: String,
            ticket: Option<String>,
            cert: String,
            job: String,
            table: String,
            call: String,
            op: String,
            listen: Option<String>,
            row: Option<WorkerRow>,
            code: Option<BTreeMap<String, String>>,
            #[serde(rename = "for")]
            for_org: Option<String>,
        }
        let a: A = parse_args(args)?;
        let node = || {
            cx.node
                .lock()
                .unwrap()
                .clone()
                .ok_or_else(|| Error::Protocol("join first".into()))
        };
        let host = || async {
            cx.access.check(&a.project)?;
            self.project(&a.project).await
        };
        let v = match method {
            "join" => {
                let mut v: Map<String, Value> = parse_args(args)?;
                cx.join_hello
                    .iter()
                    .for_each(|(k, x)| drop(v.entry(k.clone()).or_insert_with(|| x.clone())));
                let r = self.join(cx, &to_raw(&v)?).await?;
                *cx.node.lock().unwrap() = r["node"].as_str().map(str::to_string);
                r
            }
            "ready" => json!(self.node_ready(&node()?, a.listen).await?),
            "update" => self.node_update(args)?,
            "stores" => json!(self.stores_changed(&node()?, &parse_args(args)?).await),
            "worker" => json!(
                host()
                    .await?
                    .register_worker(
                        a.row
                            .as_ref()
                            .ok_or_else(|| Error::Protocol("worker: no row".into()))?,
                        a.code.as_ref()
                    )
                    .await?
            ),
            "store_credentials" => self.store_credentials(cx, args).await?,
            "project_store" => self.project_store(cx, &a.project, a.for_org.as_deref()).await?,
            "check_ticket" => {
                self.check_ticket(cx, a.ticket.as_deref().unwrap_or(""))
                    .await?
            }
            "check_peer" => self.check_peer(&a.cert)?,
            "fleet" => self.fleet(&cx.access, args).await?,
            "head" => {
                cx.access.check(&a.project)?;
                return self.head(args).await;
            }
            "job_status" => json!(host().await?.control().job_status(&a.job).await?),
            "job_call_blob" => json!(host().await?.job_call_blob(&a.job, &a.op).await?),
            "job_call_done" => json!(host().await?.job_call_done(&a.job, &a.op).await?),
            "sql_meta" => {
                let h = host().await?;
                let (recipes, kept, views, tables, locations) = tokio::try_join!(
                    h.catalog.recipes(&h.name),
                    h.catalog.kept(&h.name),
                    h.catalog.views(&h.name),
                    h.catalog.tables(&h.name),
                    h.catalog.locations(&h.name),
                )?;
                let empty_tables: Vec<String> = tables
                    .into_iter()
                    .filter(|t| {
                        t.kind != fg_store::TableKind::View && h.tables.held(&t.name).is_none()
                    })
                    .map(|t| t.name)
                    .collect();
                json!({
                    "recipes": recipes,
                    "kept": kept,
                    "views": views,
                    "empty_tables": empty_tables,
                    "locations": locations,
                })
            }
            "call_rows" => {
                let h = host().await?;
                let rows = match fg_store::sql::refs::resolve_call_ref(
                    &h.catalog, &h.name, &a.call, &a.table,
                )
                .await
                {
                    Ok((_, _, rows)) => rows,
                    Err(Error::NotFound(_)) => None,
                    Err(e) => return Err(e),
                };
                json!(rows)
            }
            "blob_rows" => {
                cx.access.check(&a.project)?;
                self.blob_rows(args, body).await?
            }
            "secret" | "reserve" | "edit_commit" | "log" | "committed" | "next_chunk"
            | "chunk_done" | "produced" | "report_produced" | "finished" | "record_call"
            | "find_call" | "latest_call" | "progress" => return Err(removed(method)),
            other => return Err(Error::Protocol(format!("unknown node method {other:?}"))),
        };
        Ok((v, None))
    }

    async fn client_call(
        self: &Arc<Self>,
        cx: &ConnCtx,
        method: &str,
        args: &RawValue,
        mut body: Option<Body>,
    ) -> Result<(Value, Option<Body>)> {
        let project = cx.project.as_str();
        if matches!(method, "store_set" | "store_unset" | "store_list") {
            let v = match method {
                "store_set" => self.rpc_store_set(&cx.access, args).await?,
                "store_unset" => self.rpc_store_unset(&cx.access, args).await?,
                "store_list" => self.rpc_store_list(&cx.access, args)?,
                _ => unreachable!(),
            };
            return Ok((v, None));
        }
        if project.is_empty() {
            if method != "update" {
                return Err(Error::Protocol(format!("{method:?} needs a project")));
            }
            return Ok((self.update(&cx.access, args).await?, None));
        }
        #[derive(Deserialize, Default)]
        #[serde(default)]
        struct A {
            store: Option<Value>,
            job: Option<String>,
            worker: String,
            upload: Option<u64>,
        }
        let a: A = parse_args(args)?;
        let v = match method {
            "use_store" => {
                let store = a.store.as_ref().and_then(Value::as_str).unwrap_or("");
                json!(self.project_in(project, Some(store)).await.map(|_| ())?)
            }
            "remove_project" => json!(self.remove_project(project).await?),
            "submit" => json!(
                self.submit(
                    project,
                    &self.project(project).await?,
                    &cx.access,
                    parse_args(args)?,
                    body.map(Body::into_batch)
                )
                .await?
            ),
            "cancel" => json!(self.cancel(project, a.job.as_deref().unwrap_or("")).await?),
            "data_node" => self.data_node(project, &cx.access).await?,
            "share" => json!(self.share(project, args).await?),
            "stop_worker" => json!(self.stop_worker(project, &a.worker).await?),
            "actor_open" => {
                self.actor_open(
                    project,
                    &self.project(project).await?,
                    &cx.access,
                    args,
                    body,
                )
                .await?
            }
            "sql" => {
                #[derive(Deserialize, Default)]
                #[serde(default)]
                struct S {
                    query: String,
                    sql_params: Option<fg_protocol::Params>,
                    recipes: Vec<fg_store::catalog::records::RecipeRow>,
                    views: Vec<fg_store::catalog::records::ViewRow>,
                }
                let s: S = parse_args(args)?;
                let host = self.project(project).await?;
                let stream = host
                    .sql_as_with(
                        &cx.access,
                        &s.query,
                        &s.sql_params
                            .unwrap_or(fg_protocol::Params::Positional(vec![])),
                        &s.recipes,
                        &s.views,
                    )
                    .await?;
                let schema = datafusion::physical_plan::RecordBatchStream::schema(&*stream);
                let mut batches: Vec<RecordBatch> = futures::TryStreamExt::try_collect(stream)
                    .await
                    .map_err(Error::sql)?;
                if batches.is_empty() {
                    batches.push(RecordBatch::new_empty(schema));
                }
                let mut b = Body::builder();
                for x in &batches {
                    b.push(ipc_bytes(x)?);
                }
                return Ok((json!({"batches": batches.len()}), Some(b.finish())));
            }
            "table_version" | "table_uri" | "set_index" | "drop_table" => {
                return Err(removed(method));
            }
            "sync_literal" => {
                if self.live_project_nodes(project).is_empty() {
                    return Err(Error::Planning(format!(
                        "no node runtime serving project {project:?} is connected (start `fg node`): queries, uploads and downloads run on one"
                    )));
                }
                return self
                    .project(project)
                    .await?
                    .call_as(&cx.access, method, args, body)
                    .await;
            }
            _ => {
                if let (Some(id), "append" | "update" | "delete") = (a.upload, method) {
                    let chunks = self
                        .uploads
                        .lock()
                        .unwrap()
                        .remove(&(conn_id(&cx.peer), id));
                    let mut b = Body::builder();
                    b.push(
                        chunks
                            .ok_or_else(|| Error::NotFound(format!("upload {id}")))?
                            .concat(),
                    );
                    body = Some(b.finish());
                }
                return self
                    .project(project)
                    .await?
                    .call_as(&cx.access, method, args, body)
                    .await;
            }
        };
        Ok((v, None))
    }

    /// In key order; verifies role, protocol, org access, and generation ownership before
    /// touching job state; checks fence result BEFORE `shrunk`, `end_job`, or `lease_done`.
    async fn on_publish(self: &Arc<Self>, cx: &Arc<ConnCtx>, env: Env, p: Publish, body: Body) {
        let cx_node = if cx.role == "node" && cx.protocol_ok {
            cx.node.lock().unwrap().clone()
        } else {
            None
        };
        let Some(cx_node) = cx_node else {
            let e = Error::PermissionDenied("publish requires an authenticated node".into());
            let _ = cx
                .peer
                .send_message(Message::Error {
                    seq: 0,
                    kind: e.kind().into(),
                    message: e.text(),
                    ids: Some(vec![env.pipe.to_string(), env.key.to_string()]),
                })
                .await;
            return;
        };
        let (ready, last, duplicate_reply) = {
            let mut all = cx.publishes.lock().unwrap();
            let rx = all.entry(env.pipe).or_default();
            let already_released = env.key <= rx.released();
            let ready = rx.accept(env.key, env.from, (p, body), 0);
            let last = rx.released();
            let mut replies = cx.publish_replies.lock().unwrap();
            let dup = if let Some(per_pipe) = replies.get_mut(&env.pipe) {
                if env.from > 1 {
                    *per_pipe = per_pipe.split_off(&env.from);
                }
                if already_released {
                    per_pipe.get(&env.key).cloned()
                } else {
                    None
                }
            } else {
                None
            };
            (ready, last, dup)
        };
        if let Some(m) = duplicate_reply {
            let _ = cx.peer.send_message(m).await;
            return;
        }
        for (key, (p, body)) in (last + 1 - ready.len() as u64..).zip(ready) {
            let (job, generation, done, error, shrunk) = (
                p.job.clone(),
                p.generation,
                p.lease_done,
                p.error.clone(),
                p.shrunk.clone(),
            );
            let (sub_done_tx, sub_done_rx) = tokio::sync::oneshot::channel();
            let prev_submit = {
                let mut tails = cx.publish_submit_tail.lock().unwrap();
                if done {
                    tails.remove(&env.pipe)
                } else {
                    tails.insert(env.pipe, sub_done_rx)
                }
            };
            let (done_tx, done_rx) = tokio::sync::oneshot::channel();
            let prev = {
                let mut tails = cx.publish_tail.lock().unwrap();
                if done {
                    tails.remove(&env.pipe)
                } else {
                    tails.insert(env.pipe, done_rx)
                }
            };
            let (me, cx, cx_node) = (self.clone(), cx.clone(), cx_node.clone());
            // Offload `project()`, IPC decode, and S3/R2 `inline_ids()` GETs from the connection
            // loop so a slow object-store read never stalls incoming heartbeats or acks.
            tokio::spawn(async move {
                let _done = done_tx;
                let owner = me.jobs.with(&job, |s| {
                    (
                        s.project.clone(),
                        s.leases.get(&generation).map(|l| l.node.clone()),
                    )
                });
                let host = match owner {
                    Some((project, lease_node)) => match cx.access.check(&project) {
                        Err(e) => Err(e),
                        Ok(()) if lease_node.as_deref() != Some(cx_node.as_str()) => {
                            Err(Error::PermissionDenied(format!(
                                "node {cx_node} does not own generation {generation} of job {job}"
                            )))
                        }
                        Ok(()) => me.project(&project).await,
                    },
                    None => Err(Error::Fenced),
                };
                let decode = |i: BodyIdx| {
                    body.get(i)
                        .and_then(|b| ipc_decode(Buffer::from_vec(b.to_vec())))
                };
                let inline: Result<Vec<Option<RecordBatch>>> = p
                    .parts
                    .iter()
                    .map(|part| part.inline.map(decode).transpose())
                    .collect();
                let prepared = match (host, inline) {
                    (Ok(host), Ok(inline)) => inline_ids(&host.tables, p, body)
                        .await
                        .map(|(p, body)| (host, p, inline, body)),
                    (Err(e), _) | (_, Err(e)) => Err(e),
                };
                if let Some(prev_sub) = prev_submit {
                    let _ = prev_sub.await;
                }
                let ack = prepared.map(|(host, p, inline, body)| host.publisher.submit(p, inline, body));
                drop(sub_done_tx);
                let ack: Result<PublishAck> = match ack {
                    Ok(rx) => rx.await.unwrap_or(Err(Error::Cancelled)),
                    Err(e) => Err(e),
                };
                if let Some(prev) = prev {
                    let _ = prev.await;
                }
                let ok = ack.is_ok();
                let m = match ack {
                    Ok(ack) => Message::Published {
                        pipe: env.pipe,
                        key,
                        ack,
                    },
                    // plan gap: a refusal has no wire form naming its publish: Error{seq 0, ids [pipe, key]}.
                    Err(e) => Message::Error {
                        seq: 0,
                        kind: e.kind().into(),
                        message: e.text(),
                        ids: Some(vec![env.pipe.to_string(), key.to_string()]),
                    },
                };
                cx.publish_replies
                    .lock()
                    .unwrap()
                    .entry(env.pipe)
                    .or_default()
                    .insert(key, m.clone());
                let _ = cx.peer.send_message(m).await;
                if !ok {
                    return;
                }
                if let Some(units) = shrunk {
                    me.shrunk(&job, generation, units).await;
                }
                match error {
                    Some(e) => me.end_job(&job, JobOutcome::Failed(e.message)).await,
                    None if done => me.lease_done(&job, generation).await,
                    None => {}
                }
            });
        }
    }

    async fn on_uplink(&self, cx: &ConnCtx, env: Env, msg: UplinkMsg) {
        let cx_node = if cx.role == "node" && cx.protocol_ok {
            cx.node.lock().unwrap().clone()
        } else {
            None
        };
        let Some(cx_node) = cx_node else {
            return;
        };
        let ready = {
            let mut uplink = cx.uplink.lock().unwrap();
            let is_new = !uplink.contains_key(&env.pipe);
            let from = if is_new {
                env.from.max(env.key)
            } else {
                env.from
            };
            uplink
                .entry(env.pipe)
                .or_default()
                .accept(env.key, from, msg, 256)
        };
        let had = !ready.is_empty();
        for UplinkMsg::Progress {
            job,
            generation,
            ops,
            edges_down,
            units_left,
        } in ready
        {
            let owner = self.jobs.with(&job, |s| {
                (
                    s.project.clone(),
                    s.leases.get(&generation).map(|l| l.node.clone()),
                )
            });
            let Some((project, Some(lease_node))) = owner else {
                continue;
            };
            if lease_node != cx_node || cx.access.check(&project).is_err() {
                continue;
            }
            let done_failed = ops.values().map(|p| p.done + p.failed).sum();
            if let Ok(host) = self.project(&project).await {
                ops.into_iter()
                    .for_each(|(op, p)| host.jobs.record_progress(&job, generation, &op, p));
            }
            self.progressed(&job, generation, done_failed, units_left, edges_down);
        }
        if had {
            let ack = cx
                .uplink
                .lock()
                .unwrap()
                .get_mut(&env.pipe)
                .and_then(|r| r.ack_due(AckCredit::Every100ms, true, Instant::now()));
            if let Some(key) = ack {
                let _ = cx
                    .peer
                    .send_message(Message::Ack {
                        pipe: env.pipe,
                        key,
                    })
                    .await;
            }
        }
    }

    async fn on_upload(&self, cx: &ConnCtx, seq: u64, env: Env, chunk: UploadChunk) {
        let len = chunk.bytes.len() as u64;
        let (ready, ack_key) = {
            let mut uploads = cx.uploads.lock().unwrap();
            let recv = uploads.entry(env.pipe).or_default();
            let ready = recv.accept(env.key, env.from, (seq, chunk), len);
            let ack_key = recv.released();
            (ready, ack_key)
        };
        let cid = conn_id(&cx.peer);
        let mut replies: Vec<(u64, Result<Value>)> = Vec::new();
        let mut finished = false;
        let mut failed = false;
        for (seq, c) in ready {
            if failed {
                if c.end {
                    replies.push((
                        seq,
                        Err(Error::Protocol(format!(
                            "upload exceeds {MAX_CONN_UPLOAD_BYTES} bytes per connection"
                        ))),
                    ));
                }
                continue;
            }
            let over = {
                let mut uploads = self.uploads.lock().unwrap();
                let current: usize = uploads
                    .iter()
                    .filter(|((id, _), _)| *id == cid)
                    .flat_map(|(_, v)| v.iter())
                    .map(Bytes::len)
                    .sum();
                if current.saturating_add(c.bytes.len()) > MAX_CONN_UPLOAD_BYTES {
                    uploads.remove(&(cid, c.upload));
                    true
                } else {
                    uploads.entry((cid, c.upload)).or_default().push(c.bytes);
                    false
                }
            };
            if over {
                failed = true;
                replies.push((
                    seq,
                    Err(Error::Protocol(format!(
                        "upload exceeds {MAX_CONN_UPLOAD_BYTES} bytes per connection"
                    ))),
                ));
            } else if c.end {
                finished = true;
                replies.push((seq, Ok(Value::Null)));
            }
        }
        if finished || failed {
            cx.uploads.lock().unwrap().remove(&env.pipe);
        }
        if finished && ack_key > 0 {
            let _ = cx
                .peer
                .send_message(Message::Ack {
                    pipe: env.pipe,
                    key: ack_key,
                })
                .await;
        }
        for (seq, r) in replies {
            drop(cx.peer.reply(seq, r).await)
        }
    }

    /// Non-blocking enqueue onto the node's bounded per-node push channel so a slow or
    /// disconnected node never stalls broadcasts to healthy nodes.
    pub(crate) async fn push(&self, node: &str, msg: ControlPush) {
        let Some(n) = self.nodes.lock().unwrap().get(node).cloned() else {
            return;
        };
        match n.push_tx.try_send(msg) {
            Ok(()) => {}
            Err(tokio::sync::mpsc::error::TrySendError::Full(ControlPush::Committed(_))) => {
                warn!(%node, "node control queue full; dropping Committed notice (node will fetch head)");
            }
            Err(tokio::sync::mpsc::error::TrySendError::Full(msg)) => {
                let tx = n.push_tx.clone();
                let node = node.to_string();
                tokio::spawn(async move {
                    if tokio::time::timeout(crate::leases::DEAD_PEER, tx.send(msg))
                        .await
                        .is_err()
                    {
                        warn!(%node, "node control queue stalled; dropping control message");
                    }
                });
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                warn!(%node, "node control channel closed");
            }
        }
    }

    // plan gap: which leases read a system table live is not known here; `added` goes with full notices.
    async fn route_committed(
        self: Arc<Self>,
        project: String,
        mut rx: broadcast::Receiver<Notice>,
    ) {
        loop {
            let n = match rx.recv().await {
                Ok(n) => n,
                Err(RecvError::Lagged(_)) => continue,
                Err(RecvError::Closed) => return,
            };
            let full = self
                .serving(&project, &n.0.table)
                .into_iter()
                .map(|e| e.id.clone())
                .collect::<BTreeSet<_>>();
            let holders = self
                .jobs
                .scan(|_, s| (s.project == project).then(|| s.running_nodes()));
            let header: Notice = Arc::new((
                Committed {
                    fragments: None,
                    rows: None,
                    added: None,
                    ..n.0.clone()
                },
                None,
            ));
            for node in holders
                .into_iter()
                .flatten()
                .chain(full.iter().cloned())
                .collect::<BTreeSet<_>>()
            {
                let msg = if full.contains(&node) || n.0.schema.is_some() {
                    n.clone()
                } else {
                    header.clone()
                };
                self.push(&node, ControlPush::Committed(msg)).await;
            }
        }
    }

    fn serving(&self, project: &str, table: &str) -> Vec<Arc<crate::nodes::NodeEntry>> {
        let key = (project.to_string(), table.to_string());
        self.nodes
            .lock()
            .unwrap()
            .values()
            .filter(|e| e.serving.lock().unwrap().contains(&key))
            .cloned()
            .collect()
    }

    async fn route_index_pages(
        self: Arc<Self>,
        project: String,
        mut rx: broadcast::Receiver<(String, fg_protocol::IndexPages, Bytes)>,
    ) {
        // changed: + rx
        loop {
            let (table, pages, lookup) = match rx.recv().await {
                Ok(p) => p,
                Err(RecvError::Lagged(_)) => continue,
                Err(RecvError::Closed) => return,
            };
            let peers: Vec<Arc<Peer>> = self
                .serving(&project, &table)
                .iter()
                .map(|e| e.peer.lock().unwrap().clone())
                .collect();
            let mut b = Body::builder();
            b.push(lookup);
            let frame = Frame::with_body(
                Message::IndexPages {
                    project: project.clone(),
                    table,
                    pages,
                },
                b.finish().into_batch(),
            );
            for p in peers {
                drop(p.send(frame.clone(), Lane::Bulk, None).await)
            }
        }
    }

    async fn relay(&self, incoming: Incoming, project: &str, ticket: &str) {
        let valid = |t: &&Ticket| {
            (t.project == project || (!project.contains('.') && project_name(&t.project) == project))
                && t.until > Instant::now()
        };
        let node = self
            .tickets
            .lock()
            .unwrap()
            .get(ticket)
            .filter(valid)
            .map(|t| t.node.clone());
        let Some(node) = node else {
            return incoming
                .refuse(Error::PermissionDenied(
                    "unknown or expired data ticket".into(),
                ))
                .await;
        };
        let to = match Address::parse(&node) {
            Ok(a) => a,
            Err(e) => return incoming.refuse(e).await,
        };
        if let Err(e) = incoming.pass_through(&to).await {
            info!(%to, "relayed connection ended: {e}")
        }
    }

    pub(crate) fn ticket(&self, project: &str, node: &str, scope: Scope) -> Result<String> {
        let ticket = random_hex(24)?;
        let now = Instant::now();
        let t = Ticket {
            project: project.to_string(),
            node: node.to_string(),
            scope,
            until: now + TICKET_TTL,
            used: false,
        };
        let mut tickets = self.tickets.lock().unwrap();
        tickets.retain(|_, existing| existing.until > now);
        tickets.insert(ticket.clone(), t);
        Ok(ticket)
    }

    fn worker_cert(&self, access: &Access, args: &RawValue) -> Result<Value> {
        #[derive(Deserialize)]
        struct A {
            worker: String,
        }
        let a: A = parse_args(args)?;
        let identity = self
            .authority
            .issue(&format!("worker-{}", a.worker), &local_names(&[]))?;
        if let Some(token) = access.token_id() {
            self.registry
                .bind_cert(&cert_der(&identity.cert_pem)?, token)?
        }
        Ok(
            json!({"cert": identity.cert_pem, "key": identity.key_pem, "ca": self.authority.cert_pem}),
        )
    }

    async fn data_node(&self, project: &str, access: &Access) -> Result<Value> {
        let deadline = Instant::now() + rejoin_grace();
        let mut nodes = loop {
            let nodes = self.live_project_nodes(project);
            if !nodes.is_empty() {
                break nodes;
            }
            if Instant::now() >= deadline {
                return Err(Error::Planning(format!(
                    "no node runtime serving project {project:?} is connected (start `fg node`): queries, uploads and downloads run on one"
                )));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        if let Ok(host) = self.project(project).await
            && let Ok(locs) = host.catalog.locations(project).await
            && !locs.is_empty()
        {
            let mut need: Vec<(String, String)> = Vec::new();
            let mut seen_uris = BTreeSet::new();
            for (ds, uri) in &locs {
                if seen_uris.insert(uri.clone())
                    && let Ok(Some(s)) = host.tables.store_of(ds)
                    && let Ok(id) = s.store_id().await
                {
                    need.push((uri.clone(), id));
                }
            }
            if !need.is_empty() {
                let roots: Vec<String> = need.iter().map(|(u, _)| u.clone()).collect();
                let ask: Vec<Arc<crate::nodes::NodeEntry>> = nodes
                    .iter()
                    .filter(|n| {
                        roots
                            .iter()
                            .any(|r| !n.stores.lock().unwrap().contains_key(r))
                    })
                    .cloned()
                    .collect();
                if !ask.is_empty() {
                    self.probe_stores(&ask, &roots, Some(org_of(project))).await;
                }
                let seeing: Vec<Arc<crate::nodes::NodeEntry>> = nodes
                    .iter()
                    .filter(|n| {
                        need.iter()
                            .all(|(u, id)| crate::nodes::unseen(n, u, id).is_none())
                    })
                    .cloned()
                    .collect();
                if !seeing.is_empty() {
                    nodes = seeing;
                }
            }
        }
        let scope = if access.sees_cluster() {
            Scope::Cluster
        } else {
            Scope::Org
        };
        let n = &nodes[self.next_data_node.fetch_add(1, Ordering::Relaxed) as usize % nodes.len()];
        let addr = n.addr.lock().unwrap().clone().unwrap_or_default();
        Ok(json!({"addr": addr, "ticket": self.ticket(project, &addr, scope)?}))
    }

    pub(crate) async fn submit(
        self: &Arc<Self>,
        project: &str,
        host: &Arc<ProjectHost>,
        access: &Access,
        req: RunRequest,
        body: Option<RecordBatch>,
    ) -> Result<String> {
        let (request, rows) = (req.clone(), body_rows(body.as_ref()));
        let planned = host.plan_as(access, req, body).await?;
        let job = planned.plan.job_id.clone();
        let nodes = self.project_nodes(project);
        if !nodes.is_empty() {
            let check = async {
                self.ensure_seen(&nodes, &planned.plan, org_of(project))
                    .await?;
                let (home_jobs, held, held_mem) = self.jobs.busy();
                crate::placement::plan_placement(
                    &nodes,
                    &planned.plan,
                    &planned.graph,
                    &home_jobs,
                    &[],
                    &held,
                    &held_mem,
                )?;
                Ok::<(), Error>(())
            }
            .await;
            if let Err(e) = check {
                let _ = host.finish(&job, JobOutcome::Failed(e.to_string())).await;
                return Err(e);
            }
        }
        if planned.work.is_none() {
            host.finish_hit_only(&job).await?;
            return Ok(job);
        }
        let submit_order = self.submit_order.fetch_add(1, Ordering::SeqCst);
        let entry = JobEntry {
            project: project.to_string(),
            job: job.clone(),
            submit_order,
            request,
            body: rows,
            inputs: planned.inputs.clone(),
        };
        self.log.append(&JobLine::Entry(entry.clone()), false)?;
        self.jobs.insert(&job, JobState::new(entry, planned));
        self.lease_queued().await;
        Ok(job)
    }

    async fn cancel(self: &Arc<Self>, project: &str, job: &str) -> Result<()> {
        let host = self.project(project).await?;
        if self.jobs.with(job, |s| s.project == project) != Some(true) {
            return host.cancel(job).await;
        }
        self.log.append(
            &JobLine::Cancelled {
                job: job.to_string(),
            },
            true,
        )?;
        host.cancel(job).await?;
        self.cancel_job(job).await;
        Ok(())
    }

    async fn head(&self, args: &RawValue) -> Result<(Value, Option<Body>)> {
        #[derive(Deserialize)]
        struct A {
            project: String,
            table: String,
            #[serde(default)]
            at: Option<VersionRef>,
            #[serde(default, rename = "for")]
            for_org: Option<String>,
        }
        let a: A = parse_args(args)?;
        let host = match a.for_org.as_deref() {
            Some(reader) => self.readable(&a.project, &a.table, reader).await?,
            None => self.project(&a.project).await?,
        };
        let (head, body) = host.head(&a.table, a.at.as_ref()).await?;
        Ok((
            serde_json::to_value(head).map_err(Error::protocol)?,
            Some(body),
        ))
    }

    async fn blob_rows(&self, args: &RawValue, body: Option<Body>) -> Result<Value> {
        #[derive(Deserialize)]
        struct A {
            project: String,
            #[serde(default)]
            pack: Option<String>,
        }
        let a: A = parse_args(args)?;
        let body =
            body.ok_or_else(|| Error::Protocol("blob_rows needs rows in its body".into()))?;
        let rows = ipc_decode(Buffer::from_vec(body.get(BodyIdx(0))?.to_vec()))?;
        Ok(json!(
            self.project(&a.project)
                .await?
                .blob_rows(a.pack.as_deref().unwrap_or(""), rows)
                .await?
        ))
    }

    pub(crate) async fn store_options_for(
        &self,
        org: &str,
        uri: &str,
    ) -> Result<Option<StoreOptions>> {
        let Some(resolved) = self.stores.resolve(org, uri)? else {
            return Ok(None);
        };
        Ok(Some(
            credentials_from_resolved(org, resolved).options().await?,
        ))
    }

    fn store_org(access: &Access, requested: Option<&str>) -> Result<String> {
        use fg_store::auth::registry::{Grant, LOCAL_ORG};
        match access {
            Access::Local
            | Access::Token {
                grant: Grant::Owner,
                ..
            } => Ok(requested.unwrap_or(LOCAL_ORG).to_string()),
            Access::Token {
                grant: Grant::Org { org },
                ..
            } => {
                if let Some(req) = requested
                    && req != org
                {
                    return Err(Error::PermissionDenied(format!(
                        "these credentials belong to organization {org:?}, not {req:?}"
                    )));
                }
                Ok(org.clone())
            }
            Access::Token {
                grant: Grant::Node { .. },
                ..
            } => Err(Error::PermissionDenied(
                "node tokens cannot manage store credentials".into(),
            )),
        }
    }

    async fn evict_store_prefix(&self, org: &str, prefix: &str) {
        let p = prefix.trim_end_matches('/');
        let matches = |u: &str| {
            let u = u.trim_end_matches('/');
            u == p || u.strip_prefix(p).is_some_and(|r| r.starts_with('/'))
        };
        {
            let projects = self.projects.lock().await;
            for (name, host) in projects.iter() {
                if org_of(name) == org {
                    host.tables.evict_store_prefix(p);
                }
            }
        }
        let nodes = self.nodes.lock().unwrap();
        for n in nodes.values() {
            if n.access.org().is_none_or(|o| o == org) {
                n.stores.lock().unwrap().retain(|u, _| !matches(u));
            }
        }
    }

    async fn rpc_store_set(&self, access: &Access, args: &RawValue) -> Result<Value> {
        #[derive(Deserialize)]
        struct A {
            #[serde(default)]
            org: Option<String>,
            uri: String,
            input: StoreInput,
        }
        let a: A = parse_args(args)?;
        let org = Self::store_org(access, a.org.as_deref())?;
        let norm = self.stores.set(&org, &a.uri, a.input)?;
        self.evict_store_prefix(&org, &norm).await;
        Ok(json!({"org": org, "uri": norm}))
    }

    async fn rpc_store_unset(&self, access: &Access, args: &RawValue) -> Result<Value> {
        #[derive(Deserialize)]
        struct A {
            #[serde(default)]
            org: Option<String>,
            uri: String,
        }
        let a: A = parse_args(args)?;
        let org = Self::store_org(access, a.org.as_deref())?;
        let projects: BTreeMap<String, String> = self
            .known
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(k, v)| Some((k.clone(), v.store.clone()?)))
            .collect();
        self.stores.unset(&org, &a.uri, &projects)?;
        self.evict_store_prefix(&org, &a.uri).await;
        Ok(json!({"org": org, "uri": a.uri}))
    }

    fn rpc_store_list(&self, access: &Access, args: &RawValue) -> Result<Value> {
        use fg_store::auth::registry::{Grant, LOCAL_ORG};
        use fg_store::auth::stores::StoreSummary;
        #[derive(Deserialize, Default)]
        #[serde(default)]
        struct A {
            org: Option<String>,
        }
        let a: A = parse_args(args)?;
        let filter = match access {
            Access::Local
            | Access::Token {
                grant: Grant::Owner,
                ..
            } => a.org,
            Access::Token {
                grant: Grant::Org { org },
                ..
            } => {
                if let Some(req) = &a.org
                    && req != org
                {
                    return Err(Error::PermissionDenied(format!(
                        "these credentials belong to organization {org:?}, not {req:?}"
                    )));
                }
                Some(org.clone())
            }
            Access::Token {
                grant: Grant::Node { .. },
                ..
            } => {
                return Err(Error::PermissionDenied(
                    "node tokens cannot list store credentials".into(),
                ));
            }
        };
        let mut entries = self.stores.list(filter.as_deref())?;
        let include_local = filter.as_deref().is_none_or(|o| o == LOCAL_ORG);
        let root = self.opts.store_root.trim_end_matches('/').to_string();
        if include_local
            && !root.is_empty()
            && !entries
                .iter()
                .any(|e| e.org == LOCAL_ORG && e.uri.trim_end_matches('/') == root)
        {
            let has_local_default = entries.iter().any(|e| e.org == LOCAL_ORG && e.default);
            let is_s3 = root.starts_with("s3://") || root.starts_with("r2://");
            let env_opt = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
            entries.insert(
                0,
                StoreSummary {
                    org: LOCAL_ORG.to_string(),
                    uri: root,
                    default: !has_local_default,
                    auth: "server".to_string(),
                    endpoint: is_s3.then(|| env_opt("AWS_ENDPOINT_URL")).flatten(),
                    region: is_s3
                        .then(|| env_opt("AWS_REGION").or_else(|| env_opt("AWS_DEFAULT_REGION")))
                        .flatten(),
                    access_key_id: is_s3.then(|| env_opt("AWS_ACCESS_KEY_ID")).flatten(),
                    role: None,
                    allow_http: is_s3
                        && env_opt("AWS_ALLOW_HTTP")
                            .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true")),
                },
            );
        }
        Ok(json!(entries))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_encodes_every_tail_length() {
        for n in 0..10usize {
            assert_eq!(b64_encode(&vec![7u8; n]).len(), n.div_ceil(3) * 4);
        }
        assert_eq!(b64_encode(b"\xff\xfe"), "//4=");
        assert_eq!(
            (b64_encode(b"Man"), b64_encode(b"Ma"), b64_encode(b"M")),
            ("TWFu".into(), "TWE=".into(), "TQ==".into())
        );
    }

    #[test]
    fn an_absent_body_has_no_rows() {
        assert!(body_rows(None).is_empty());
    }

    #[test]
    fn the_job_log_skips_a_torn_last_line_and_compacts() {
        let dir = tempfile::tempdir().unwrap();
        let log = JobLog::open(dir.path()).unwrap();
        log.append(&JobLine::Cancelled { job: "a".into() }, true)
            .unwrap();
        log.append(&JobLine::Ended { job: "b".into() }, false)
            .unwrap();
        OpenOptions::new()
            .append(true)
            .open(dir.path().join("jobs.json"))
            .unwrap()
            .write_all(b"{\"line\":\"End")
            .unwrap();
        assert_eq!(log.load().unwrap().len(), 2);
        log.compact(&BTreeSet::new()).unwrap();
        assert!(log.load().unwrap().is_empty());
        log.append(&JobLine::Ended { job: "c".into() }, false)
            .unwrap();
        assert_eq!(log.load().unwrap().len(), 1);
    }
}
