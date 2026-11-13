//! `fg server`: the coordinator as a process. Clients define, run and query projects over
//! FGP; node runtimes join, take leases on jobs and report commits and calls back. It
//! holds no row data: rows travel between node runtimes, workers and the store.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{BinaryArray, RecordBatch};
use fg_auth::{Access, Grant, Policy, Registry};
use fg_catalog::{WorkerRow, now_micros};
use fg_core::{Error, PartitionRange, Result};
use fg_protocol::{
    CallRecord, CommitRecord, ControlPlane, Frame, JobPlan, Message, Placement, Progress,
    Resources, RunRequest, WorkerSpec,
};
use fg_store::{CredentialSource, Credentials, StoreOptions};
use fg_transport::tls::{Authority, ClientAuth, Identity, cert_der, local_names, server_config};
use fg_transport::{Address, Incoming, Listener, Peer, Remote};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{JobOutcome, ProjectHost};

mod actors;
mod fleet;
pub use fleet::known_stores;
mod version;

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
    /// What it sees at each store root URI it was asked to probe (design §7).
    stores: Arc<Mutex<HashMap<String, Seen>>>,
    /// When it joined.
    started: i64,
    /// Its machine's memory in bytes (`resources` holds its limit).
    memory: u64,
    /// The fieldgraph version it runs (`None` from a version that does not say).
    version: Option<String>,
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

/// Why `n` may not touch the store root `uri` whose store_id is `id`, if it may not.
fn unseen(n: &NodeEntry, uri: &str, id: &str) -> Option<String> {
    match n.stores.lock().unwrap().get(uri) {
        Some(Seen::Id(x)) if x == id => None,
        Some(Seen::Id(x)) => Some(format!("different store_id ({x})")),
        Some(Seen::Unseen(why)) => Some(why.clone()),
        None => Some("did not report it".into()),
    }
}

/// The store roots `plan`'s steps of `ops` touch (`None`: every step, the home node's
/// part): those holding a table one of their nodes reads or writes, or their op caches.
fn roots_of<'a>(
    plan: &'a JobPlan,
    ops: Option<&[String]>,
) -> Vec<(&'a str, &'a fg_protocol::StoreUse)> {
    if plan.stores.is_empty() {
        return Vec::new();
    }
    let Some(ops) = ops else {
        return plan.stores.iter().map(|(u, s)| (u.as_str(), s)).collect();
    };
    let mut touched: BTreeSet<String> = ops.iter().map(|o| format!("cache:{o}")).collect();
    let calls: BTreeSet<&str> = plan
        .graph
        .nodes
        .iter()
        .filter(|n| matches!(&n.kind, fg_protocol::NodeKind::Call { op, .. } if ops.contains(op)))
        .map(|n| n.id.as_str())
        .collect();
    for n in plan
        .graph
        .nodes
        .iter()
        .filter(|n| calls.contains(n.id.as_str()))
    {
        if let fg_protocol::NodeKind::Call {
            args, row_table, ..
        } = &n.kind
        {
            touched.extend(row_table.iter().cloned());
            for a in args {
                if let Some(t) = a.value.table() {
                    touched.insert(t.to_string());
                }
            }
        }
    }
    for t in &plan.graph.tables {
        let writes = t.source.nodes().iter().any(|n| calls.contains(n))
            || t.columns.iter().any(|c| calls.contains(c.node.as_str()));
        if writes {
            touched.insert(t.name.clone());
        }
    }
    plan.stores
        .iter()
        .filter(|(_, s)| s.datasets.iter().any(|d| touched.contains(d)))
        .map(|(u, s)| (u.as_str(), s))
        .collect()
}

/// A probe reply saying `why` for each of `roots`.
fn all_unseen(roots: &[String], why: &str) -> Value {
    Value::Object(
        roots
            .iter()
            .map(|r| (r.clone(), json!({"unseen": why})))
            .collect(),
    )
}

/// The store roots a partition lease of `plan` touches: those of its per-row part when the
/// job is split, else every one.
fn lease_roots(plan: &JobPlan) -> Vec<(&str, &fg_protocol::StoreUse)> {
    match &plan.split {
        Some(split) => {
            let ops: Vec<String> = plan
                .graph
                .nodes
                .iter()
                .filter(|n| split.producers.contains(&n.id))
                .filter_map(|n| match &n.kind {
                    fg_protocol::NodeKind::Call { op, .. } => Some(op.clone()),
                    _ => None,
                })
                .collect();
            roots_of(plan, Some(&ops))
        }
        None => roots_of(plan, None),
    }
}

/// Whether `n` sees every one of `roots`.
fn sees(n: &NodeEntry, roots: &[(&str, &fg_protocol::StoreUse)]) -> bool {
    roots.iter().all(|(u, s)| unseen(n, u, &s.id).is_none())
}

/// The planning error for steps (`who`) that may run on `candidates` by their other
/// constraints, none of which sees one of `roots` (design §7): it names the store, the
/// nodes that see it, and each candidate's reason.
fn store_error(
    who: &str,
    roots: &[(&str, &fg_protocol::StoreUse)],
    candidates: &[&Arc<NodeEntry>],
    all: &[Arc<NodeEntry>],
) -> Error {
    let (uri, root) = roots
        .iter()
        .find(|(u, s)| candidates.iter().all(|n| unseen(n, u, &s.id).is_some()))
        .or(roots.first())
        .copied()
        .expect("a store error names a store");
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

/// A lease running this long is handed to an idle node runtime (`FG_HANDOFF_MS`).
fn handoff_after() -> std::time::Duration {
    std::time::Duration::from_millis(
        std::env::var("FG_HANDOFF_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(30_000),
    )
}

/// Whether a job's work splits by partition: only per-row ops over committed tables (no
/// streaming, source or value calls, views, loops, live tables or `limit`). Everything
/// else runs whole on one node runtime.
fn partitionable(plan: &JobPlan) -> bool {
    use fg_protocol::{NodeKind, Shape};
    if plan.follow
        || !plan.calls.is_empty()
        || !plan.loops.is_empty()
        || !plan.live_tables.is_empty()
        || plan.limit.is_some()
    {
        return false;
    }
    let Ok(index) = fg_graph::GraphIndex::new(&plan.graph) else {
        return false;
    };
    plan.listed.iter().all(|id| {
        matches!(
            index.node(id).map(|n| &n.kind),
            Ok(NodeKind::Call {
                shape: Shape::Row | Shape::Expand,
                ..
            }) | Ok(NodeKind::Graph { .. })
        )
    })
}

/// The per-row part of a job that splits by partition while its other listed steps (1→N
/// ops among them) run on the home node, reading its rows as they come (design §7): its
/// listed 1→1 columns, over tables no listed step produces or a listed source fills in
/// this job (`Split::tailed`, on its `first` lease only: run again, the source rewrites rows
/// it wrote), and those tables. `None` when there is no such part or nothing else to run,
/// or the job reads live inputs, loops, follows or has a `limit`.
fn split_part(plan: &JobPlan, first: bool) -> Option<Split> {
    use fg_protocol::{NodeKind, Shape};
    if plan.follow || !plan.loops.is_empty() || !plan.live_tables.is_empty() || plan.limit.is_some()
    {
        return None;
    }
    let index = fg_graph::GraphIndex::new(&plan.graph).ok()?;
    let table_of = |id: &str| -> Option<String> {
        let n = index.node(id).ok()?;
        match &n.kind {
            NodeKind::Call { row_table, .. } => index
                .column_of(id)
                .map(|(t, _)| t.to_string())
                .or_else(|| row_table.clone()),
            _ => None,
        }
    };
    // A source without `resume=` filling a table with no version yet appends its rows in
    // table order, which the leases read as they commit.
    let tails = |t: &str| {
        first
            && plan.new_tables.contains(t)
            && matches!(index.producers(t).as_slice(), [p] if {
                matches!(
                    p.kind,
                    NodeKind::Call {
                        shape: Shape::Source,
                        ..
                    }
                ) && index.op_of(p).is_none_or(|o| o.options.resume.is_none())
            })
    };
    let mut split = Split::default();
    let mut home_columns = BTreeSet::new();
    for id in &plan.listed {
        match &index.node(id).ok()?.kind {
            NodeKind::Call {
                shape: Shape::Row, ..
            } => {
                let t = table_of(id)?;
                if index
                    .producers(&t)
                    .iter()
                    .any(|p| plan.listed.contains(&p.id))
                {
                    if !tails(&t) {
                        return None;
                    }
                    split.tailed.insert(t.clone());
                }
                split.producers.insert(id.clone());
                split.tables.insert(t);
            }
            NodeKind::Call {
                shape: Shape::RowStream,
                ..
            } => {
                home_columns.insert(table_of(id)?);
            }
            NodeKind::Graph { .. } => return None,
            _ => {}
        }
    }
    let rest = plan.listed.len() - split.producers.len();
    (rest > 0 && !split.producers.is_empty() && split.tables.is_disjoint(&home_columns))
        .then_some(split)
}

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
    scope: fg_system::Scope,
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

/// One-row batch holding bytes (blob payloads on the wire).
pub fn bytes_batch(bytes: &[u8]) -> RecordBatch {
    RecordBatch::try_from_iter([(
        "bytes",
        Arc::new(BinaryArray::from_vec(vec![bytes])) as arrow_array::ArrayRef,
    )])
    .expect("one binary column")
}

/// The bytes a `Fetch` asks for from the blob file at `path`: `len` bytes from `offset` (to
/// the end without `len`), clipped to the file and to `BLOB_CHUNK`; a larger blob is fetched
/// piece by piece (`fetch_chunks`).
pub async fn read_range(path: &std::path::Path, offset: u64, len: Option<u64>) -> Result<Vec<u8>> {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    let mut f = tokio::fs::File::open(path).await?;
    let size = f.metadata().await?.len();
    let start = offset.min(size);
    let n = len
        .unwrap_or(u64::MAX)
        .min(fg_store::BLOB_CHUNK as u64)
        .min(size - start);
    f.seek(std::io::SeekFrom::Start(start)).await?;
    let mut out = vec![0; n as usize];
    f.read_exact(&mut out).await?;
    Ok(out)
}

/// Blob `hash` from `peer`, one `Fetch` of `BLOB_CHUNK` bytes after another: a shorter
/// reply is the last.
pub fn fetch_chunks(
    peer: Arc<Peer>,
    hash: String,
) -> impl futures::Stream<Item = Result<Vec<u8>>> + Send {
    futures::stream::try_unfold(Some(0u64), move |at| {
        let (peer, hash) = (peer.clone(), hash.clone());
        async move {
            let Some(at) = at else {
                return Ok(None);
            };
            let reply = peer
                .request(Frame::new(Message::Fetch {
                    seq: peer.seq(),
                    hash,
                    offset: at,
                    len: Some(fg_store::BLOB_CHUNK as u64),
                }))
                .await?;
            let bytes = batch_bytes(reply.body.as_ref())?;
            let next = (bytes.len() == fg_store::BLOB_CHUNK).then(|| at + bytes.len() as u64);
            Ok(Some((bytes, next)))
        }
    })
}

/// Send a blob to `peer` as `put_blob` requests of `BLOB_CHUNK` bytes each (`upload`,
/// `last`); returns its hash.
pub async fn upload(peer: &Peer, mut from: impl tokio::io::AsyncRead + Unpin) -> Result<String> {
    use tokio::io::AsyncReadExt;
    let upload = fg_core::new_call_id();
    let mut part = vec![0; fg_store::BLOB_CHUNK];
    loop {
        let mut n = 0;
        while n < part.len() {
            match from.read(&mut part[n..]).await? {
                0 => break,
                k => n += k,
            }
        }
        let last = n < part.len();
        let args = json!({"upload": upload, "last": last});
        let f = peer
            .call_frame("put_blob", args, Some(bytes_batch(&part[..n])))
            .await?;
        if last {
            let Message::Reply { value, .. } = f.message else {
                return Err(Error::Protocol(format!(
                    "put_blob: got {}",
                    f.message.name()
                )));
            };
            return serde_json::from_value(value).map_err(Error::protocol);
        }
    }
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

/// How long a client tries a node runtime's data port when the relay fails too.
const DIRECT: std::time::Duration = std::time::Duration::from_secs(3);
/// How long a client's direct dial of a node runtime goes alone before the relay joins it.
const RELAY_AFTER: std::time::Duration = std::time::Duration::from_secs(1);

/// A client's data connection: the node runtime the coordinator at `coord` (dialed at
/// `coord_addr`) picks for `project` (`data_node`).
pub async fn data_peer(
    coord: &Peer,
    coord_addr: &Address,
    ca_pem: &str,
    project: &str,
) -> Result<Arc<Peer>> {
    node_peer(coord, coord_addr, ca_pem, project, "data_node", json!({})).await
}

/// A client's connection to the node runtime the coordinator names when asked `method`
/// (`data_node`, `actor_open`), with the cluster CA and the one-time ticket it hands out.
/// Queries, uploads, blob downloads and actor calls go over it. It dials the node directly,
/// then also through the coordinator's relay, and keeps the first connection that answers;
/// the relay passes the connection's bytes on without reading them.
pub async fn node_peer(
    coord: &Peer,
    coord_addr: &Address,
    ca_pem: &str,
    project: &str,
    method: &str,
    args: Value,
) -> Result<Arc<Peer>> {
    let tls = fg_transport::tls::client_config(ca_pem, None)?;
    let hello = |role: &str, grant: &Value| Message::Hello {
        process: std::process::id().to_string(),
        role: role.into(),
        project: project.to_string(),
        worker: None,
        ops: vec![],
        language: "rust".into(),
        resources: Default::default(),
        transports: vec![],
        host: fg_transport::tls::hostname().unwrap_or_default(),
        labels: vec![],
        listen: None,
        token: grant["ticket"].as_str().map(str::to_string),
        code: Default::default(),
    };
    let node = |grant: &Value| {
        grant["addr"]
            .as_str()
            .ok_or_else(|| Error::Protocol(format!("{method} without an address")))
            .and_then(Address::parse)
    };
    let grant = coord.call(method, args.clone()).await?;
    let addr = node(&grant)?;
    // The relay starts once the direct dial failed or had `RELAY_AFTER` to answer: a client
    // that reaches the node never relays. Ending the direct dial drops `tried`.
    let (tried, direct_ended) = tokio::sync::oneshot::channel::<()>();
    let direct = async {
        let _tried = tried;
        tokio::time::timeout(
            DIRECT,
            fg_transport::dial(&addr, hello("client", &grant), Some(tls.clone())),
        )
        .await
        .map_err(|_| Error::Protocol(format!("no answer from {addr} in {DIRECT:?}")))?
    };
    // The relay needs its own ticket: the direct dial may have spent the first one.
    let relay = async {
        let _ = tokio::time::timeout(RELAY_AFTER, direct_ended).await;
        let grant = coord.call(method, args).await?;
        let addr = node(&grant)?;
        fg_transport::dial_through(
            coord_addr,
            hello("relay", &grant),
            &addr,
            hello("client", &grant),
            tls.clone(),
        )
        .await
    };
    use futures::future::Either;
    let (conn, h) = match futures::future::select(Box::pin(direct), Box::pin(relay)).await {
        Either::Left((Ok(c), _)) | Either::Right((Ok(c), _)) => c,
        Either::Left((Err(e @ Error::PermissionDenied(_)), _)) => return Err(e),
        Either::Left((Err(_), relay)) => relay.await?,
        Either::Right((Err(_), direct)) => direct.await?,
    };
    Ok(Peer::start(conn, h).0)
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

/// Place `spec`'s processes one by one. Each goes to a node running its producers (`near`),
/// then to the node with the most free GPUs (memory for a CPU worker), the home node first
/// on ties. A GPU worker whose processes do not all fit the free GPUs is a planning error.
fn deal(
    spec: &WorkerSpec,
    candidates: &[Candidate<'_>],
    home: &str,
    near: &std::collections::BTreeSet<String>,
    specs: &[WorkerSpec],
    out: &mut Vec<Placement>,
) -> Result<()> {
    for _ in 0..spec.count {
        let free = |n: &Candidate<'_>| free_capacity(n, specs, out);
        let Some(n) = candidates
            .iter()
            .filter(|n| spec.gpu <= 0.0 || free(n).0 + 1e-9 >= spec.gpu)
            .min_by_key(|n| {
                let (gpu, memory) = free(n);
                let room = if spec.gpu > 0.0 {
                    (gpu * 1000.0) as u64
                } else {
                    memory
                };
                (
                    !near.contains(n.id),
                    std::cmp::Reverse(room),
                    n.id != home,
                    n.id,
                )
            })
        else {
            let free: Vec<String> = candidates
                .iter()
                .map(|n| format!("{} {}", n.host, free(n).0))
                .collect();
            return Err(Error::Planning(format!(
                "p.worker({:?}): count={} with gpu={} needs {} GPUs; the hosts it may run on have {} free",
                spec.name,
                spec.count,
                spec.gpu,
                spec.count as f64 * spec.gpu,
                free.join(", ")
            )));
        };
        match out
            .iter_mut()
            .find(|p| p.worker == spec.name && p.node == n.id)
        {
            Some(p) => p.count += 1,
            None => out.push(Placement {
                worker: spec.name.clone(),
                node: n.id.to_string(),
                host: n.host.to_string(),
                addr: n.addr.map(str::to_string),
                count: 1,
            }),
        }
    }
    Ok(())
}

/// Free GPUs and memory of a node once the processes placed so far hold theirs (a node
/// with no memory limit has room for any memory).
fn free_capacity(n: &Candidate<'_>, specs: &[WorkerSpec], placed: &[Placement]) -> (f64, u64) {
    let (mut gpu, mut memory) = (0.0, 0u64);
    for p in placed.iter().filter(|p| p.node == n.id) {
        if let Some(s) = specs.iter().find(|s| s.name == p.worker) {
            gpu += s.gpu * p.count as f64;
            memory += parse_memory(&s.memory).unwrap_or(0) * p.count as u64;
        }
    }
    let limit = match n.resources.memory_bytes {
        0 => u64::MAX,
        m => m,
    };
    (n.resources.gpu - gpu, limit.saturating_sub(memory))
}

/// The nodes running the producers of the steps a worker serves, among those placed.
/// A job failure no node runtime recorded (one that came before its steps ran): its row
/// in `fg.errors`.
async fn record_failure(host: &ProjectHost, job: &str, error_type: &str, message: &str) {
    let system = fg_system::SystemWriter::new(host.tables.clone(), None);
    system.error(fg_system::ErrorEvent {
        job: job.to_string(),
        op: String::new(),
        call: None,
        row_id: None,
        attempts: 1,
        error_type: error_type.to_string(),
        message: message.to_string(),
        traceback: String::new(),
        time: fg_catalog::now_micros(),
    });
    if let Err(e) = system.settle().await {
        tracing::warn!(%job, "recording the failure of a job: {e}");
    }
}

fn producer_nodes(
    index: &fg_graph::GraphIndex<'_>,
    plan: &JobPlan,
    spec: &WorkerSpec,
    specs: &[WorkerSpec],
    placed: &[Placement],
) -> std::collections::BTreeSet<String> {
    let producers: std::collections::BTreeSet<&str> = plan
        .graph
        .nodes
        .iter()
        .filter(|n| index.op_of(n).is_some_and(|o| spec.ops.contains(&o.name)))
        .flat_map(|n| index.deps(n))
        .filter_map(|d| index.node(d).ok().and_then(|n| index.op_of(n)))
        .map(|o| o.name.as_str())
        .collect();
    placed
        .iter()
        .filter(|p| {
            p.worker != spec.name
                && specs.iter().any(|s| {
                    s.name == p.worker && s.ops.iter().any(|o| producers.contains(o.as_str()))
                })
        })
        .map(|p| p.node.clone())
        .collect()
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
    fg_core::parse_size(s)
        .map_err(|_| Error::Definition(format!("memory={s:?} is not like \"4GB\"")))
}

/// The projects of one organization, as the coordinator holds them.
struct Siblings {
    server: std::sync::Weak<Server>,
    org: String,
}

impl fg_sql::Projects for Siblings {
    fn engine<'a>(
        &'a self,
        project: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, Result<Arc<fg_sql::SqlEngine>>> {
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
            host: fg_transport::tls::hostname().unwrap_or_default(),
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
        let (org, project) = (fg_auth::org_of(name), fg_auth::project_name(name));
        fg_auth::check_name("organization", org)?;
        fg_auth::check_name("project", project)?;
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
                fg_auth::project_name(&t.project) == fg_auth::project_name(project)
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
    fn ticket(&self, project: &str, node: &str, scope: fg_system::Scope) -> Result<String> {
        let ticket = fg_auth::random_hex(24)?;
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
        // A node runtime rejoining after a coordinator restart keeps its id, and the jobs it
        // still runs stay its own under their generation (lease clocks paused meanwhile). A
        // restarted node runtime keeps its id too, with no jobs: the leases it held went back
        // to the queue when it left.
        let previous = args["node"]
            .as_str()
            .filter(|id| {
                id.strip_prefix(&format!("node-{}-", j.host))
                    .is_some_and(|n| n.parse::<u64>().is_ok())
            })
            .filter(|id| !self.nodes.lock().unwrap().contains_key(*id))
            .map(str::to_string);
        let id = previous.clone().unwrap_or_else(|| {
            loop {
                let n = self.next_node.fetch_add(1, Ordering::Relaxed);
                let id = format!("node-{}-{n}", j.host);
                if !self.nodes.lock().unwrap().contains_key(&id) {
                    break id;
                }
            }
        });
        if previous.is_some() {
            let running: Vec<(String, u64)> =
                serde_json::from_value(args["jobs"].clone()).unwrap_or_default();
            let mut adopted = Vec::new();
            let mut cancelled = Vec::new();
            let mut ended = Vec::new();
            {
                let mut jobs = self.jobs.lock().unwrap();
                for (job, generation) in running {
                    let Some(e) = jobs
                        .get_mut(&job)
                        .filter(|e| e.generation == generation && e.home.is_none())
                    else {
                        // Ended meanwhile, or leased again elsewhere: the node stops it.
                        ended.push(job);
                        continue;
                    };
                    if e.cancelled {
                        cancelled.push((job.clone(), e.project.clone(), e.plan.clone()));
                        jobs.remove(&job);
                        continue;
                    }
                    tracing::info!(%job, node = %id, generation, "adopted after rejoin");
                    e.home = Some(id.clone());
                    adopted.push((e.project.clone(), e.plan.clone()));
                }
            }
            for job in ended {
                tracing::info!(%job, node = %id, "ended while its node was away");
                let _ = peer.send_message(Message::Cancel { job }).await;
            }
            for (project, plan) in adopted {
                self.project(&project)
                    .await?
                    .coordinator
                    .adopt(&plan)
                    .await?;
            }
            // A cancel the node may have missed while it was away: it ends the job now.
            if !cancelled.is_empty() {
                self.save()?;
            }
            for (job, project, plan) in cancelled {
                let _ = peer
                    .send_message(Message::Cancel { job: job.clone() })
                    .await;
                let host = self.project(&project).await?;
                host.coordinator.adopt(&plan).await?;
                host.finish(&job, JobOutcome::Cancelled).await?;
                self.job_done(&job).await;
            }
        }
        let identity = self.authority.issue(
            &id,
            &local_names(&[j.names.as_slice(), std::slice::from_ref(&j.host)].concat()),
        )?;
        if let Some(token) = access.token_id() {
            self.registry
                .bind_cert(&cert_der(&identity.cert_pem)?, token)?;
        }
        let addr = args["listen"].as_str().map(str::to_string);
        tracing::info!(node = %id, host = %j.host, ?labels, policy = policy.is_some(), "node joined");
        self.rejoined(&j.host);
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
                stores: Arc::default(),
                started: now_micros(),
                memory: j.memory,
                version: j.version,
            }),
        );
        // The store roots of the projects it serves: it probes them and reports what it sees.
        let mut stores: BTreeSet<String> = BTreeSet::new();
        for (name, host) in self.projects.lock().await.iter() {
            if access.allows(name) {
                stores.extend(
                    host.tables
                        .other_stores()
                        .iter()
                        .map(|s| s.uri().to_string()),
                );
            }
        }
        Ok(json!({
            "node": id,
            "cert": identity.cert_pem,
            "key": identity.key_pem,
            "ca": self.authority.cert_pem,
            "labels": labels,
            "stores": stores,
            "org": access.org(),
        }))
    }

    /// Ask nodes what they see at store roots (URI, store_id): each probes them (reads
    /// the root's `_fieldgraph.json`, writes a probe file), keeps probing them from then
    /// on, and reports changes (`stores`).
    async fn probe_stores(&self, nodes: &[Arc<NodeEntry>], roots: &[String]) {
        if roots.is_empty() {
            return;
        }
        let probes = nodes.iter().map(|n| async move {
            let asked = n.peer.call("probe_stores", json!({"uris": roots}));
            let seen = match tokio::time::timeout(PROBE_TIMEOUT, asked).await {
                Ok(Ok(v)) => v,
                Ok(Err(e)) => all_unseen(roots, &format!("probe failed: {e}")),
                Err(_) => all_unseen(roots, "did not answer the probe"),
            };
            let mut stores = n.stores.lock().unwrap();
            for uri in roots {
                stores.insert(uri.clone(), Seen::from_wire(&seen[uri]));
            }
        });
        futures::future::join_all(probes).await;
    }

    /// Make sure every ready node of `project` reported what it sees at `stores`, probing
    /// the ones that did not.
    async fn ensure_seen(&self, project: &str, stores: &BTreeMap<String, fg_protocol::StoreUse>) {
        let roots: Vec<String> = stores.keys().cloned().collect();
        if roots.is_empty() {
            return;
        }
        let nodes: Vec<Arc<NodeEntry>> = self
            .ready_nodes(project)
            .into_iter()
            .filter(|n| {
                let stores = n.stores.lock().unwrap();
                roots.iter().any(|r| !stores.contains_key(r))
            })
            .collect();
        self.probe_stores(&nodes, &roots).await;
    }

    /// A node's report that what it sees at store roots changed. A job whose home node
    /// lost a root it uses fails with the reason; partition leases on that node go back to
    /// the queue, for nodes that see the root.
    async fn stores_changed(&self, node: &str, seen: &Value) {
        let Some(n) = self.nodes.lock().unwrap().get(node).cloned() else {
            return;
        };
        if let Some(m) = seen.as_object() {
            let mut stores = n.stores.lock().unwrap();
            for (uri, v) in m {
                stores.insert(uri.clone(), Seen::from_wire(v));
            }
        }
        let mut failed = Vec::new();
        let mut leases_lost = Vec::new();
        {
            let mut jobs = self.jobs.lock().unwrap();
            for (id, j) in jobs.iter_mut() {
                let lost = |roots: Vec<(&str, &fg_protocol::StoreUse)>| {
                    roots
                        .into_iter()
                        .find_map(|(u, s)| unseen(&n, u, &s.id).map(|why| (u.to_string(), why)))
                };
                if let Some(c) = j.chunks.as_mut()
                    && c.running.iter().any(|l| l.node == node)
                    && lost(lease_roots(&j.plan)).is_some()
                {
                    let (gone, kept): (Vec<_>, Vec<_>) =
                        c.running.drain(..).partition(|l| l.node == node);
                    c.running = kept;
                    j.redone = true;
                    for l in gone.into_iter().rev() {
                        c.queue.push_front(l.range);
                    }
                    leases_lost.push(id.clone());
                }
                let runs_home = j.home.as_deref() == Some(node)
                    && j.chunks
                        .as_ref()
                        .is_none_or(|c| matches!(c.home, HomePart::Running));
                if runs_home && let Some((uri, why)) = lost(roots_of(&j.plan, None)) {
                    failed.push((
                        id.clone(),
                        j.project.clone(),
                        format!("node runtime {} lost store {uri}: {why}", n.host),
                    ));
                }
            }
            for (id, _, _) in &failed {
                jobs.remove(id);
            }
        }
        for id in leases_lost {
            tracing::warn!(job = %id, %node, "its partition leases there go to other nodes");
            self.cancel_on(&[node.to_string()], &id).await;
        }
        for (id, project, why) in failed {
            tracing::warn!(job = %id, "{why}");
            let _ = self.save();
            self.cancel_on(&[node.to_string()], &id).await;
            if let Ok(host) = self.project(&project).await {
                record_failure(&host, &id, "Storage", &why).await;
                let _ = host.finish(&id, JobOutcome::Failed(why)).await;
            }
            self.job_done(&id).await;
        }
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
        // A node runtime that joins takes part in the partitioned jobs under way.
        let chunked: Vec<String> = self
            .jobs
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, j)| {
                j.chunks
                    .as_ref()
                    .is_some_and(|c| !c.stopping() && matches!(c.home, HomePart::None))
            })
            .map(|(id, _)| id.clone())
            .collect();
        for job in chunked {
            if let Err(e) = self.join_chunked(&job, node).await {
                tracing::warn!(%job, %node, "cannot add node to partitioned job: {e}");
            }
        }
        Ok(())
    }

    /// Send one node runtime the lease of a partitioned job.
    async fn join_chunked(&self, job: &str, node: &str) -> Result<()> {
        let Some((project, plan, generation)) = self
            .jobs
            .lock()
            .unwrap()
            .get(job)
            .map(|j| (j.project.clone(), j.plan.clone(), j.generation))
        else {
            return Ok(());
        };
        let host = self.project(&project).await?;
        let nodes = self.working_nodes(&project);
        let Some(n) = nodes.iter().find(|n| n.id == node) else {
            return Ok(());
        };
        self.ensure_seen(&project, &plan.stores).await;
        if !sees(n, &lease_roots(&plan)) {
            return Ok(());
        }
        let placement = self.place(&plan, n, &nodes)?;
        let credentials = host.store.dataset_options().await?;
        n.peer
            .send_message(Message::Lease {
                project,
                credentials,
                store: host.store.uri().to_string(),
                catalog: host.catalog_url.clone(),
                home: n.id.clone(),
                placement,
                plan: Box::new(plan),
                generation,
                chunked: true,
            })
            .await
    }

    async fn node_left(&self, node: &str) {
        let left = self.nodes.lock().unwrap().remove(node);
        if let Some(n) = left {
            self.depart(&n);
        }
        tracing::warn!(%node, "node left; re-leasing its jobs");
        let affected = {
            let mut jobs = self.jobs.lock().unwrap();
            // Partition leases of the lost node go back to the queue, under new generations
            // when they are handed out again.
            for j in jobs.values_mut() {
                if let Some(c) = j.chunks.as_mut() {
                    let (lost, kept): (Vec<_>, Vec<_>) =
                        c.running.drain(..).partition(|l| l.node == node);
                    c.running = kept;
                    j.redone |= !lost.is_empty();
                    for l in lost.into_iter().rev() {
                        c.queue.push_front(l.range);
                    }
                }
            }
            // A split job's home node holds the merge of every lease's rows: the job fails.
            let orphaned: Vec<(String, String)> = jobs
                .iter()
                .filter(|(_, j)| {
                    j.home.as_deref() == Some(node)
                        && j.chunks
                            .as_ref()
                            .is_some_and(|c| matches!(c.home, HomePart::Running))
                })
                .map(|(id, j)| (id.clone(), j.project.clone()))
                .collect();
            for (id, _) in &orphaned {
                jobs.remove(id);
            }
            let affected = jobs
                .iter_mut()
                .filter(|(_, j)| j.chunks.is_none() && j.home.as_deref() == Some(node))
                .map(|(id, j)| {
                    j.home = None;
                    id.clone()
                })
                .collect();
            let replace: Vec<String> = jobs
                .iter()
                .filter(|(_, j)| j.home.is_some() && j.placed.iter().any(|n| n == node))
                .map(|(id, _)| id.clone())
                .collect();
            (affected, replace, orphaned)
        };
        let (affected, replace, orphaned): (Vec<String>, Vec<String>, _) = affected;
        for (id, project) in orphaned {
            tracing::warn!(job = %id, %node, "the home node of a split job was lost");
            let _ = self.save();
            if let Ok(host) = self.project(&project).await {
                let lost =
                    format!("the node runtime running its non-per-row steps ({node}) was lost");
                record_failure(&host, &id, "NodeLost", &lost).await;
                let _ = host.finish(&id, JobOutcome::Failed(lost)).await;
            }
            self.job_done(&id).await;
        }
        for id in replace {
            if let Err(e) = self.place_again(&id).await {
                tracing::warn!(job = %id, "placing workers again: {e}");
            }
        }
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
            .filter(|(id, j)| {
                j.generation == 0
                    || !self.reloaded.contains(*id)
                    || std::time::Instant::now() >= self.rejoin_until
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in waiting {
            if let Err(e) = self.lease(&id).await {
                tracing::warn!(job = %id, "cannot lease yet: {e}");
            }
        }
    }

    /// `fg worker stop`: stop `project`'s worker `worker` on every node now, unless a job
    /// holds its processes. How many processes stopped.
    async fn stop_worker(&self, project: &str, worker: &str) -> Result<u64> {
        let nodes: Vec<Arc<NodeEntry>> = self
            .project_nodes(project)
            .into_iter()
            .filter(|n| !n.peer.is_closed())
            .collect();
        let args = json!({"project": project, "worker": worker});
        let mut held = BTreeSet::new();
        for n in &nodes {
            let jobs: Vec<String> =
                serde_json::from_value(n.peer.call("worker_jobs", args.clone()).await?)
                    .map_err(Error::protocol)?;
            held.extend(jobs);
        }
        if !held.is_empty() {
            return Err(Error::Worker(format!(
                "worker {worker:?} of project {project:?} runs for jobs {}: cancel them first",
                held.into_iter().collect::<Vec<_>>().join(", ")
            )));
        }
        let mut stopped = 0;
        for n in &nodes {
            stopped += n
                .peer
                .call("stop_worker", args.clone())
                .await?
                .as_u64()
                .unwrap_or(0);
        }
        Ok(stopped)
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

    /// Ready nodes that take new work: those on the cluster's version (`fg update`). The
    /// others still serve queries and uploads, and finish what they run.
    fn working_nodes(&self, project: &str) -> Vec<Arc<NodeEntry>> {
        let mut nodes = self.ready_nodes(project);
        nodes.retain(|n| self.current(n));
        nodes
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
        self.place_serving(plan, home, nodes, None)
    }

    /// `place` for the workers serving `ops` only (`None`: every worker).
    fn place_serving(
        &self,
        plan: &JobPlan,
        home: &NodeEntry,
        nodes: &[Arc<NodeEntry>],
        ops: Option<&BTreeSet<String>>,
    ) -> Result<Vec<Placement>> {
        let mut out: Vec<Placement> = Vec::new();
        let index = fg_graph::GraphIndex::new(&plan.graph)?;
        let mut specs = worker_specs(plan);
        if let Some(ops) = ops {
            for s in &mut specs {
                s.ops.retain(|o| ops.contains(o));
            }
            specs.retain(|s| !s.ops.is_empty());
        }
        // The default worker (on the home node) first, then the others in graph order, so a
        // step's producers are placed before it.
        let first_use = |s: &WorkerSpec| {
            plan.graph
                .nodes
                .iter()
                .position(|n| index.op_of(n).is_some_and(|o| s.ops.contains(&o.name)))
                .unwrap_or(usize::MAX)
        };
        specs.sort_by_key(|s| (s.name != DEFAULT_WORKER, first_use(s)));
        let all = specs.clone();
        for spec in specs {
            // Each step runs only on a host whose policy accepts it (design §6).
            let accepting: Vec<&Arc<NodeEntry>> = nodes
                .iter()
                .filter(|n| policy_rejects(&n.policy, &spec, plan).is_none())
                .collect();
            // Each step runs only where its data is: on a node that sees the store roots
            // of the tables it reads and writes (design §7).
            let roots = roots_of(plan, Some(&spec.ops));
            if spec.name == DEFAULT_WORKER {
                if spec.ops.is_empty() {
                    continue;
                }
                if accepting.is_empty() {
                    return Err(no_host_accepts(
                        &spec,
                        plan,
                        &nodes.iter().collect::<Vec<_>>(),
                    ));
                }
                let seeing: Vec<&Arc<NodeEntry>> = accepting
                    .iter()
                    .copied()
                    .filter(|n| sees(n, &roots))
                    .collect();
                let n = seeing
                    .iter()
                    .find(|n| n.id == home.id)
                    .or(seeing.first())
                    .ok_or_else(|| {
                        store_error(
                            &format!("p.worker({:?})", spec.name),
                            &roots,
                            &accepting,
                            nodes,
                        )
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
            let limits: Vec<String> = fits
                .iter()
                .map(|n| {
                    format!(
                        "{} {:.1} GB",
                        n.host,
                        n.resources.memory_bytes as f64 / (1u64 << 30) as f64
                    )
                })
                .collect();
            fits.retain(|n| n.resources.memory_bytes == 0 || n.resources.memory_bytes >= memory);
            if fits.is_empty() {
                return Err(Error::Planning(format!(
                    "p.worker({:?}): memory={} is more than the memory limit of every node it may run on ({})",
                    spec.name,
                    spec.memory,
                    limits.join(", ")
                )));
            }
            let able = fits.clone();
            fits.retain(|n| sees(n, &roots));
            if fits.is_empty() {
                return Err(store_error(
                    &format!("p.worker({:?})", spec.name),
                    &roots,
                    &able,
                    nodes,
                ));
            }
            let near = producer_nodes(&index, plan, &spec, &all, &out);
            let candidates: Vec<Candidate<'_>> = fits
                .iter()
                .map(|n| Candidate {
                    id: &n.id,
                    host: &n.host,
                    addr: n.addr.as_deref(),
                    resources: &n.resources,
                })
                .collect();
            deal(&spec, &candidates, &home.id, &near, &all, &mut out)?;
        }
        // The job's processes on a node hold their memory= while it runs: together they must
        // fit the node's limit, else the last of them would wait for memory forever.
        let specs = worker_specs(plan);
        for n in nodes {
            let limit = n.resources.memory_bytes;
            let mut need = 0u64;
            let mut names = Vec::new();
            for p in out.iter().filter(|p| p.node == n.id) {
                if let Some(spec) = specs.iter().find(|s| s.name == p.worker) {
                    need += parse_memory(&spec.memory)? * p.count as u64;
                    names.push(format!("{} ({} x {})", spec.name, p.count, spec.memory));
                }
            }
            let room = limit
                .saturating_sub(fg_core::headroom(limit as usize) as u64)
                .saturating_sub(fg_core::MIN_BUFFERS);
            if limit > 0 && need > room {
                return Err(Error::Planning(format!(
                    "the workers this job places on {} need {:.1} GB, more than the {:.1} GB its memory limit leaves for workers: {}",
                    n.host,
                    need as f64 / (1u64 << 30) as f64,
                    room as f64 / (1u64 << 30) as f64,
                    names.join(", ")
                )));
            }
        }
        Ok(out)
    }

    /// Pick a home node for a job and check its workers fit the cluster.
    fn plan_placement(
        &self,
        project: &str,
        plan: &JobPlan,
        nodes: Vec<Arc<NodeEntry>>,
    ) -> Result<(Arc<NodeEntry>, Vec<Placement>)> {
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
        // The home node commits and streams every step: it sees all the job's stores.
        let roots = roots_of(plan, None);
        homes.retain(|n| sees(n, &roots));
        if homes.is_empty() {
            return Err(store_error(
                "the job's home node",
                &roots,
                &nodes.iter().collect::<Vec<_>>(),
                &nodes,
            ));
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
        let (project, mut plan, first, cancelled) = {
            let jobs = self.jobs.lock().unwrap();
            let j = jobs
                .get(job_id)
                .ok_or_else(|| Error::NotFound(format!("job {job_id}")))?;
            (
                j.project.clone(),
                j.plan.clone(),
                j.generation == 0,
                j.cancelled,
            )
        };
        plan.split = None;
        let host = self.project(&project).await?;
        if cancelled {
            host.coordinator.adopt(&plan).await?;
            host.finish(job_id, JobOutcome::Cancelled).await?;
            self.jobs.lock().unwrap().remove(job_id);
            self.save()?;
            self.job_done(job_id).await;
            return Ok(());
        }
        // Its end is recorded, and the coordinator stopped before forgetting it.
        if !matches!(host.status(job_id).await?.0.as_str(), "queued" | "running") {
            self.jobs.lock().unwrap().remove(job_id);
            self.save()?;
            self.job_done(job_id).await;
            return Ok(());
        }
        host.coordinator.adopt(&plan).await?;
        self.ensure_seen(&project, &plan.stores).await;
        let nodes = self.working_nodes(&project);
        let ready = self.ready_nodes(&project);
        if nodes.is_empty() && !ready.is_empty() {
            let behind: Vec<String> = ready
                .iter()
                .map(|n| format!("{} on {}", n.id, n.version.as_deref().unwrap_or("?")))
                .collect();
            tracing::warn!(
                job = %job_id,
                "waits for a node runtime on fieldgraph {}: {} still update",
                self.version.lock().unwrap().as_deref().unwrap_or("?"),
                behind.join(", ")
            );
            return self.save();
        }
        let roots = roots_of(&plan, None);
        let seeing: Vec<Arc<NodeEntry>> =
            nodes.iter().filter(|n| sees(n, &roots)).cloned().collect();
        if seeing.len() > 1 && partitionable(&plan) {
            return self
                .lease_chunked(job_id, &project, &host, plan, seeing)
                .await;
        }
        if nodes.len() > 1
            && let Some(split) = split_part(&plan, first)
            && self
                .lease_split(job_id, &project, &host, &plan, &nodes, split)
                .await?
        {
            return Ok(());
        }
        let (home, placement) = self.plan_placement(&project, &plan, nodes)?;
        // The plan as decided, before any worker starts: a node's deployment mode is no
        // input to it (C-DEP-004 compares these lines across modes).
        tracing::info!(
            job = %job_id,
            home = %home.host,
            ops = %plan.graph.ops.iter().map(|o| format!("{}={}", o.name, o.op_key.to_hex())).collect::<Vec<_>>().join(","),
            placement = %placement.iter().map(|p| format!("{}@{}x{}", p.worker, p.host, p.count)).collect::<Vec<_>>().join(","),
            "planned"
        );
        let generation = self.generation.fetch_add(1, Ordering::SeqCst);
        if let Some(j) = self.jobs.lock().unwrap().get_mut(job_id) {
            j.redone |= j.generation != 0;
            j.home = Some(home.id.clone());
            j.generation = generation;
        }
        self.save()?;
        self.send_lease(job_id, &project, &host, plan, &home, placement, generation)
            .await?;
        tracing::info!(job = %job_id, home = %home.id, generation, "leased");
        Ok(())
    }

    /// Send a job's lease to its home node and to every node its placement names, workers
    /// first, so the home node's first batches find them.
    #[allow(clippy::too_many_arguments)]
    async fn send_lease(
        &self,
        job_id: &str,
        project: &str,
        host: &ProjectHost,
        plan: JobPlan,
        home: &NodeEntry,
        placement: Vec<Placement>,
        generation: u64,
    ) -> Result<()> {
        let credentials = host.store.dataset_options().await?;
        if let Some(j) = self.jobs.lock().unwrap().get_mut(job_id) {
            j.placed = placement
                .iter()
                .map(|p| p.node.clone())
                .filter(|n| *n != home.id)
                .collect();
        }
        let lease = Message::Lease {
            project: project.to_string(),
            store: host.store.uri().to_string(),
            catalog: host.catalog_url.clone(),
            home: home.id.clone(),
            placement: placement.clone(),
            plan: Box::new(plan),
            generation,
            credentials,
            chunked: false,
        };
        let mut targets: Vec<String> = placement.iter().map(|p| p.node.clone()).collect();
        targets.sort();
        targets.dedup();
        let nodes: Vec<Arc<NodeEntry>> = {
            let n = self.nodes.lock().unwrap();
            targets.iter().filter_map(|t| n.get(t).cloned()).collect()
        };
        for n in nodes.iter().filter(|n| n.id != home.id) {
            n.peer.send_message(lease.clone()).await?;
        }
        home.peer.send_message(lease).await
    }

    /// A machine running workers of a job whose home node is still up was lost: place the
    /// job's workers again over the nodes up now, under the same generation. A `by=`
    /// bucket or DDP group that ran there starts its next attempt on the new placement.
    async fn place_again(&self, job_id: &str) -> Result<()> {
        let (project, plan, home, generation) = {
            let jobs = self.jobs.lock().unwrap();
            let Some(j) = jobs.get(job_id) else {
                return Ok(());
            };
            let Some(home) = j.home.clone() else {
                return Ok(());
            };
            (j.project.clone(), j.plan.clone(), home, j.generation)
        };
        let host = self.project(&project).await?;
        let nodes = self.ready_nodes(&project);
        let Some(home) = nodes.iter().find(|n| n.id == home).cloned() else {
            return Ok(());
        };
        let placement = self.place(&plan, &home, &nodes)?;
        tracing::info!(job = %job_id, home = %home.id, "workers placed again");
        self.send_lease(job_id, &project, &host, plan, &home, placement, generation)
            .await
    }

    fn lease_time(&self) -> std::time::Duration {
        self.clock.get_or_init(LeaseClock::start).now()
    }

    /// Lease a partitionable job to every ready node runtime: each runs the partition
    /// leases it asks for with `next_chunk`, each with workers of its own placement.
    async fn lease_chunked(
        &self,
        job_id: &str,
        project: &str,
        host: &ProjectHost,
        plan: JobPlan,
        nodes: Vec<Arc<NodeEntry>>,
    ) -> Result<()> {
        let count = host.catalog.partitions(None).await?;
        let ranges = PartitionRange::split(count, LEASES_PER_NODE * nodes.len() as u32);
        let generation = self.generation.fetch_add(1, Ordering::SeqCst);
        if let Some(j) = self.jobs.lock().unwrap().get_mut(job_id) {
            j.redone |= j.generation != 0;
            j.home = Some(nodes[0].id.clone());
            j.generation = generation;
            j.chunks = Some(Chunks {
                left: ranges.len(),
                queue: ranges.into(),
                ..Default::default()
            });
        }
        self.save()?;
        let credentials = host.store.dataset_options().await?;
        for n in &nodes {
            let placement = self.place(&plan, n, &nodes)?;
            n.peer
                .send_message(Message::Lease {
                    project: project.to_string(),
                    credentials: credentials.clone(),
                    store: host.store.uri().to_string(),
                    catalog: host.catalog_url.clone(),
                    home: n.id.clone(),
                    placement,
                    plan: Box::new(plan.clone()),
                    generation,
                    chunked: true,
                })
                .await?;
        }
        tracing::info!(job = %job_id, nodes = nodes.len(), generation, "leased by partition");
        Ok(())
    }

    /// Lease a job whose per-row part splits by partition (`split_part`): its leases run on
    /// the nodes that can host that part's workers, which push their rows to the home node
    /// running the other steps. `false`: no node but the home node could run a lease, so
    /// the job runs whole on one node.
    async fn lease_split(
        &self,
        job_id: &str,
        project: &str,
        host: &ProjectHost,
        plan: &JobPlan,
        nodes: &[Arc<NodeEntry>],
        split: Split,
    ) -> Result<bool> {
        let Split {
            producers,
            tables,
            tailed,
        } = split;
        let (home, home_placement) = self.plan_placement(project, plan, nodes.to_vec())?;
        // The leases place only the workers of the per-row part.
        let index = fg_graph::GraphIndex::new(&plan.graph)?;
        let ops: BTreeSet<String> = producers
            .iter()
            .filter_map(|id| index.node(id).ok().and_then(|n| index.op_of(n)))
            .map(|o| o.name.clone())
            .collect();
        let mut part = plan.clone();
        part.listed = producers.clone();
        part.graph
            .workers
            .retain(|w| w.ops.iter().any(|o| ops.contains(o)));
        // A node can run leases when one process of each of those workers fits on it.
        let mut one = part.clone();
        for w in &mut one.graph.workers {
            w.count = 1;
        }
        let mut leasing: Vec<Arc<NodeEntry>> = Vec::new();
        for n in nodes {
            match self.place_serving(&one, n, std::slice::from_ref(n), Some(&ops)) {
                Ok(_) => leasing.push(n.clone()),
                Err(e) => tracing::info!(job = %job_id, node = %n.id, "runs no lease: {e}"),
            }
        }
        if leasing.is_empty() || (leasing.len() == 1 && leasing[0].id == home.id) {
            tracing::info!(job = %job_id, "not split: no node but the home node runs its per-row part");
            return Ok(false);
        }
        // The home node runs every other step and merges the leases' rows: it runs no lease.
        leasing.retain(|n| n.id != home.id);
        let Some(home_addr) = home.addr.clone() else {
            return Ok(false);
        };
        let count = host.catalog.partitions(None).await?;
        // One lease per node: the home node merges the leases' rows by `_pos`, and every
        // range holds rows all along the table, so a queued lease would stall the merge.
        let ranges = PartitionRange::split(count, leasing.len() as u32);
        let mut plan = plan.clone();
        plan.split = Some(fg_protocol::SplitPlan {
            home: home.id.clone(),
            home_addr,
            producers,
            tables,
            tailed,
            ranges: ranges.clone(),
        });
        let generation = self.generation.fetch_add(1, Ordering::SeqCst);
        if let Some(j) = self.jobs.lock().unwrap().get_mut(job_id) {
            j.redone |= j.generation != 0;
            j.home = Some(home.id.clone());
            j.generation = generation;
            j.plan = plan.clone();
            j.chunks = Some(Chunks {
                left: ranges.len(),
                queue: ranges.into(),
                home: HomePart::Running,
                ..Default::default()
            });
        }
        self.save()?;
        let credentials = host.store.dataset_options().await?;
        let lease = |placement: Vec<Placement>, chunked: bool| Message::Lease {
            project: project.to_string(),
            credentials: credentials.clone(),
            store: host.store.uri().to_string(),
            catalog: host.catalog_url.clone(),
            home: home.id.clone(),
            placement,
            plan: Box::new(plan.clone()),
            generation,
            chunked,
        };
        // A lease node gets its leases' placement (the per-row workers only) plus what the
        // home node's placement puts on it; a node only in the latter hosts workers.
        let serves = |p: &Placement| {
            worker_specs(&part)
                .iter()
                .any(|w| w.name == p.worker && w.ops.iter().any(|o| ops.contains(o)))
        };
        let mut hosting: Vec<String> = home_placement
            .iter()
            .map(|p| p.node.clone())
            .filter(|n| *n != home.id && !leasing.iter().any(|l| l.id == *n))
            .collect();
        hosting.sort();
        hosting.dedup();
        for n in leasing.iter().filter(|n| n.id != home.id) {
            let mut placement = self.lease_placement(&part, n, &leasing, &ops, &serves)?;
            placement.extend(
                home_placement
                    .iter()
                    .filter(|p| p.node == n.id && !serves(p))
                    .cloned(),
            );
            n.peer.send_message(lease(placement, true)).await?;
        }
        for n in nodes.iter().filter(|n| hosting.contains(&n.id)) {
            n.peer
                .send_message(lease(home_placement.clone(), false))
                .await?;
        }
        let home_leases = leasing.iter().any(|n| n.id == home.id);
        let mut home_placement = home_placement;
        if home_leases {
            home_placement.retain(|p| !serves(p));
            home_placement.extend(self.lease_placement(&part, &home, &leasing, &ops, &serves)?);
        }
        home.peer
            .send_message(lease(home_placement, home_leases))
            .await?;
        tracing::info!(job = %job_id, home = %home.id, leases = leasing.len(), generation, "leased split by partition");
        Ok(true)
    }

    /// The per-row workers a lease node runs its leases on: its share of their processes,
    /// at least one each, all on the node itself, so a lost node takes no other node's
    /// rows with it.
    fn lease_placement(
        &self,
        part: &JobPlan,
        n: &NodeEntry,
        leasing: &[Arc<NodeEntry>],
        ops: &BTreeSet<String>,
        serves: &dyn Fn(&Placement) -> bool,
    ) -> Result<Vec<Placement>> {
        let dealt = self.place_serving(part, n, leasing, Some(ops))?;
        let mut mine: Vec<Placement> = dealt
            .iter()
            .filter(|p| p.node == n.id && serves(p))
            .cloned()
            .collect();
        for p in dealt.iter().filter(|p| serves(p)) {
            if !mine.iter().any(|m| m.worker == p.worker) {
                mine.push(Placement {
                    worker: p.worker.clone(),
                    node: n.id.clone(),
                    host: n.host.clone(),
                    addr: n.addr.clone(),
                    count: 1,
                });
            }
        }
        Ok(mine)
    }

    /// The next partition lease for `node`: from the queue, else the oldest lease running
    /// longer than the hand-off time on another node, under a new generation (its old
    /// holder's commits are refused from then on). `Some(None)`: none now, ask again;
    /// `None`: the job is over for this node.
    async fn next_chunk(
        &self,
        job: &str,
        node: &str,
    ) -> Result<Option<Option<(PartitionRange, u64)>>> {
        let (project, issued, moved) = {
            let mut jobs = self.jobs.lock().unwrap();
            let Some(j) = jobs.get_mut(job) else {
                return Ok(None);
            };
            let project = j.project.clone();
            let Some(c) = j.chunks.as_mut() else {
                return Ok(None);
            };
            if c.stopping() {
                return Ok(None);
            }
            // A node that lost a store root of the lease's data takes no more leases.
            let roots = lease_roots(&j.plan);
            if !roots.is_empty()
                && let Some(n) = self.nodes.lock().unwrap().get(node)
                && !sees(n, &roots)
            {
                return Ok(None);
            }
            let mut moved = None;
            let mine = self.held.lock().unwrap().get(&project).and_then(|held| {
                c.queue
                    .iter()
                    .position(|r| held.iter().any(|(h, n)| n == node && h.overlaps(r)))
            });
            let next = match mine {
                Some(i) => c.queue.remove(i),
                None => c.queue.pop_front(),
            };
            let (range, handoffs) = match next {
                Some(r) => (r, 0),
                None => {
                    let after = handoff_after();
                    let now = self.lease_time();
                    // Each hand-off of a range doubles the time before the next one: a lease
                    // longer than the hand-off time would otherwise move between idle
                    // nodes forever, each holder's work refused before it ends.
                    let Some(i) = c
                        .running
                        .iter()
                        .enumerate()
                        .filter(|(_, l)| {
                            l.node != node
                                && now.saturating_sub(l.progressed)
                                    >= after.saturating_mul(1 << l.handoffs.min(16))
                        })
                        .min_by_key(|(_, l)| l.progressed)
                        .map(|(i, _)| i)
                    else {
                        // Leases still run elsewhere: ask again later, one may come back.
                        return Ok(Some(None));
                    };
                    let old = c.running.remove(i);
                    j.redone = true;
                    let r = (old.range, old.handoffs + 1);
                    moved = Some(old);
                    r
                }
            };
            let generation = self.generation.fetch_add(1, Ordering::SeqCst);
            c.running.push(ChunkLease {
                range,
                node: node.to_string(),
                generation,
                progressed: self.lease_time(),
                handoffs,
            });
            (project, (range, generation), moved)
        };
        let host = self.project(&project).await?;
        if let Some(old) = moved {
            tracing::info!(%job, from = %old.node, to = %node, lo = old.range.lo, "partition lease handed off");
            host.catalog
                .record_lease(
                    job,
                    old.generation,
                    old.range.lo,
                    old.range.hi,
                    &old.node,
                    "moved",
                )
                .await?;
        }
        let (r, g) = issued;
        host.catalog
            .record_lease(job, g, r.lo, r.hi, node, "running")
            .await?;
        self.save()?;
        Ok(Some(Some(issued)))
    }

    /// A node runtime finished a partition lease. The job ends when every lease is done,
    /// one failed, or it was cancelled and nothing runs any more.
    async fn chunk_done(
        &self,
        job: &str,
        generation: u64,
        status: &str,
        error: Option<String>,
    ) -> Result<()> {
        let (project, lease, outcome, stop_home) = {
            let mut jobs = self.jobs.lock().unwrap();
            let Some(j) = jobs.get_mut(job) else {
                return Ok(());
            };
            let project = j.project.clone();
            let home = j.home.clone();
            let Some(c) = j.chunks.as_mut() else {
                return Ok(());
            };
            let Some(i) = c.running.iter().position(|l| l.generation == generation) else {
                // A lease that moved meanwhile: its holder's result does not count.
                return Ok(());
            };
            let lease = c.running.remove(i);
            match status {
                "succeeded" => {
                    c.left -= 1;
                    let mut held = self.held.lock().unwrap();
                    let held = held.entry(project.clone()).or_default();
                    held.retain(|(r, _)| !r.overlaps(&lease.range));
                    held.push((lease.range, lease.node.clone()));
                }
                "cancelled" => c.cancel(),
                _ => {
                    if !matches!(c.end, LeasesEnd::Failed(_)) {
                        c.end = LeasesEnd::Failed(error.clone().unwrap_or_default());
                    }
                }
            }
            // The home node's steps of a split job wait for rows of every lease: a lease
            // that will not end stops them.
            let stop_home = matches!(c.home, HomePart::Running) && c.stopping();
            let outcome = c.outcome();
            if outcome.is_some() {
                jobs.remove(job);
            }
            (project, lease, outcome, home.filter(|_| stop_home))
        };
        if let Some(home) = stop_home {
            self.cancel_on(&[home], job).await;
        }
        let host = self.project(&project).await?;
        let state = if status == "succeeded" {
            "done"
        } else {
            status
        };
        host.catalog
            .record_lease(
                job,
                generation,
                lease.range.lo,
                lease.range.hi,
                &lease.node,
                state,
            )
            .await?;
        if let Some(outcome) = outcome {
            self.save()?;
            host.finish(job, outcome).await?;
            self.job_done(job).await;
        }
        Ok(())
    }

    /// Send `Cancel` of a job to these node runtimes.
    async fn cancel_on(&self, nodes: &[String], job: &str) {
        let peers: Vec<Arc<NodeEntry>> = {
            let n = self.nodes.lock().unwrap();
            nodes.iter().filter_map(|id| n.get(id).cloned()).collect()
        };
        for n in peers {
            let _ = n
                .peer
                .send_message(Message::Cancel {
                    job: job.to_string(),
                })
                .await;
        }
    }

    /// Tell every node runtime a job ended.
    async fn job_done(&self, job: &str) {
        let done = Message::Request {
            seq: 0,
            method: "job_done".into(),
            args: json!({"job": job}),
        };
        let nodes: Vec<Arc<NodeEntry>> = self.nodes.lock().unwrap().values().cloned().collect();
        for n in nodes {
            let _ = n.peer.send_message(done.clone()).await;
        }
    }

    /// A commit log of `job`'s partition lease `generation` arrived: the lease is making
    /// progress.
    fn progressed(&self, job: &str, generation: u64) {
        let now = self.lease_time();
        if let Some(l) = self
            .jobs
            .lock()
            .unwrap()
            .get_mut(job)
            .and_then(|j| j.chunks.as_mut())
            .and_then(|c| c.running.iter_mut().find(|l| l.generation == generation))
        {
            l.progressed = now;
        }
    }

    fn check_generation(&self, project: &str, job: &str, generation: u64) -> Result<()> {
        match self.jobs.lock().unwrap().get(job) {
            Some(j) if j.project != project => Err(Error::PermissionDenied(format!(
                "job {job} is not in project {project:?}"
            ))),
            Some(j)
                if j.generation != generation
                    && !j
                        .chunks
                        .as_ref()
                        .is_some_and(|c| c.running.iter().any(|l| l.generation == generation)) =>
            {
                Err(Error::PermissionDenied(format!(
                    "stale lease generation {generation} for {job} (current {})",
                    j.generation
                )))
            }
            _ => Ok(()),
        }
    }

    async fn node_call(
        &self,
        access: &Access,
        method: &str,
        args: &Value,
        body: Option<RecordBatch>,
    ) -> Result<Value> {
        // Every message carries its project; a node acts only for the projects it serves.
        if let Some(p) = args.get("project").and_then(Value::as_str) {
            access.check(p)?;
        }
        let project = || arg_str(args, "project");
        match method {
            "update" => self.node_update(args),
            // A client's edit of an editable table, written by the data node (its rows never
            // come here).
            "edit_reserve" => {
                let host = self.project(project()?).await?;
                let n = args["n"].as_u64().unwrap_or(0);
                Ok(json!(host.reserve(arg_str(args, "table")?, n).await?))
            }
            "edit_commit" => {
                let host = self.project(project()?).await?;
                let edit = fg_tables::Edit::from_wire(&args["edit"], body)?;
                let (project, table) = (project()?, edit.table.clone());
                let announce = async |v| self.edited(project, &host, &table, v).await;
                Ok(match host.commit_edit(edit, announce).await? {
                    fg_tables::Committed::Version(v) => json!({"version": v}),
                    fg_tables::Committed::Stale => json!({"stale": true}),
                })
            }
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
            "log" => {
                let host = self.project(project()?).await?;
                let project = project()?;
                let results = host
                    .compact_log(
                        arg_str(args, "path")?,
                        |job, table, generation| {
                            // An ended job's own system records (its last calls and logs)
                            // may arrive after its end; its outputs may not.
                            if !self.jobs.lock().unwrap().contains_key(job) {
                                if table.starts_with("fg.") {
                                    return Ok(());
                                }
                                return Err(Error::PermissionDenied(format!(
                                    "lease generation {generation} of {job}: the job has ended"
                                )));
                            }
                            self.check_generation(project, job, generation)?;
                            self.progressed(job, generation);
                            Ok(())
                        },
                        |job, table| match self.jobs.lock().unwrap().get(job) {
                            Some(j) if !j.redone && j.plan.new_tables.contains(table) => {
                                fg_partitions::Rows::New
                            }
                            _ => fg_partitions::Rows::MayExist,
                        },
                    )
                    .await?;
                let entries: Vec<Value> = results
                    .into_iter()
                    .map(|r| match r {
                        fg_partitions::Built::Applied(v) => json!({"version": v}),
                        fg_partitions::Built::Refused(e) => json!({"error": e}),
                        fg_partitions::Built::Stale(e) => json!({"stale": e}),
                    })
                    .collect();
                Ok(json!({"entries": entries}))
            }
            "stores" => {
                self.stores_changed(arg_str(args, "node")?, &args["seen"])
                    .await;
                Ok(Value::Null)
            }
            "next_chunk" => {
                let next = self
                    .next_chunk(arg_str(args, "job")?, arg_str(args, "node")?)
                    .await?;
                Ok(match next {
                    Some(Some((r, g))) => json!({"range": r, "generation": g}),
                    Some(None) => json!({"wait": true}),
                    None => Value::Null,
                })
            }
            "produced" => {
                let (job, table) = (arg_str(args, "job")?, arg_str(args, "table")?);
                let jobs = self.jobs.lock().unwrap();
                Ok(jobs
                    .get(job)
                    .and_then(|j| j.produced.get(table))
                    .map_or(Value::Null, |v| json!(v)))
            }
            "report_produced" => {
                let (job, table) = (arg_str(args, "job")?, arg_str(args, "table")?);
                let v = args["version"]
                    .as_u64()
                    .ok_or_else(|| Error::Protocol("report_produced needs a version".into()))?;
                let mut jobs = self.jobs.lock().unwrap();
                let Some(j) = jobs.get_mut(job) else {
                    return Ok(Value::Null);
                };
                j.produced.insert(table.to_string(), v);
                drop(jobs);
                self.save()?;
                Ok(Value::Null)
            }
            "chunk_done" => {
                self.chunk_done(
                    arg_str(args, "job")?,
                    args["generation"].as_u64().unwrap_or(0),
                    arg_str(args, "status")?,
                    args["error"].as_str().map(str::to_string),
                )
                .await?;
                Ok(Value::Null)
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
            "index_cache" => {
                let host = self.project(project()?).await?;
                host.coordinator.index_cache(arg_str(args, "op")?).await?;
                Ok(Value::Null)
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
                // A job whose entry is gone ended here (cancelled with no node running it, a
                // store or node lost): the node stopping it changes nothing.
                if !self.jobs.lock().unwrap().contains_key(job) {
                    return Ok(Value::Null);
                }
                let host = self.project(project()?).await?;
                let outcome = match arg_str(args, "status")? {
                    "succeeded" => JobOutcome::Succeeded,
                    "cancelled" => JobOutcome::Cancelled,
                    _ => JobOutcome::Failed(args["error"].as_str().unwrap_or("").to_string()),
                };
                if let (JobOutcome::Failed(e), Some(kind)) = (&outcome, args["unrecorded"].as_str())
                {
                    record_failure(&host, job, kind, e).await;
                }
                // A split job's home node finished its steps: the job ends with its leases.
                let split = {
                    let mut jobs = self.jobs.lock().unwrap();
                    jobs.get_mut(job)
                        .and_then(|j| j.chunks.as_mut())
                        .filter(|c| matches!(c.home, HomePart::Running))
                        .map(|c| {
                            let stop = !matches!(outcome, JobOutcome::Succeeded)
                                || matches!(c.end, LeasesEnd::Cancelled);
                            if stop {
                                c.cancel();
                            }
                            c.home = HomePart::Ended(outcome.clone());
                            (c.outcome(), stop)
                        })
                };
                let outcome = match split {
                    None => outcome,
                    Some((None, stop)) => {
                        if stop {
                            let nodes: Vec<String> = self
                                .project_nodes(project()?)
                                .iter()
                                .map(|n| n.id.clone())
                                .collect();
                            self.cancel_on(&nodes, job).await;
                        }
                        return Ok(Value::Null);
                    }
                    Some((Some(o), _)) => o,
                };
                host.finish(job, outcome).await?;
                self.jobs.lock().unwrap().remove(job);
                self.save()?;
                self.job_done(job).await;
                Ok(Value::Null)
            }
            "worker" => {
                let host = self.project(project()?).await?;
                let row: WorkerRow = parse(arg(args, "row")?)?;
                if let Some(code) = args.get("code") {
                    host.catalog.declare_code(&row.name, &parse(code)?).await?;
                }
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
            "project_store" => {
                // Where a project keeps its store and catalog: SQL on the node reads
                // `project.table` there for a project of organization `for`.
                let (project, reader) = (arg_str(args, "project")?, arg_str(args, "for")?);
                if fg_auth::org_of(project) != reader && access.check(project).is_err() {
                    return Err(Error::PermissionDenied(format!(
                        "reading {project}.{} of another organization needs a node runtime that serves both: an operator node (fg token create --node --hosts H)",
                        arg_str(args, "table")?
                    )));
                }
                access.check(&format!("{reader}.x"))?;
                let host = self
                    .readable(project, arg_str(args, "table")?, reader)
                    .await?;
                Ok(json!({
                    "store": host.store.uri(),
                    "catalog": host.catalog_url,
                    "credentials": host.store.dataset_options().await?,
                }))
            }
            "check_ticket" => {
                // A client's data connection to a node runtime: the project its ticket is
                // for, and where that project's store and catalog are.
                let ticket = arg_str(args, "ticket")?;
                let (project, scope) = {
                    let mut tickets = self.tickets.lock().unwrap();
                    tickets.retain(|_, t| t.until > std::time::Instant::now());
                    tickets.remove(ticket).map(|t| (t.project, t.scope))
                }
                .ok_or_else(|| Error::PermissionDenied("unknown or expired data ticket".into()))?;
                access.check(&project)?;
                let host = self.project(&project).await?;
                Ok(json!({
                    "project": project,
                    "scope": scope,
                    "store": host.store.uri(),
                    "catalog": host.catalog_url,
                    "credentials": host.store.dataset_options().await?,
                }))
            }
            "check_peer" => {
                // A node's data port asks which projects the node (or hand-started worker)
                // behind a certificate serves (`"*"`: every organization).
                let der = arg_str(args, "cert")?;
                let der: Vec<u8> = (0..der.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(der.get(i..i + 2).unwrap_or("zz"), 16))
                    .collect::<std::result::Result<_, _>>()
                    .map_err(Error::protocol)?;
                let open = self.registry.is_open()?;
                Ok(match self.registry.cert_token(&der)? {
                    _ if open => json!({"org": "*"}),
                    None => json!({"org": null}),
                    Some(token) => match self.registry.grant(&token)? {
                        Some(Grant::Node { org, .. }) => {
                            json!({"org": org.unwrap_or_else(|| "*".into())})
                        }
                        _ => json!({"org": null}),
                    },
                })
            }
            "fleet" => self.fleet(access, args).await,
            other => Err(Error::Protocol(format!("unknown node call {other:?}"))),
        }
    }

    // ── clients ─────────────────────────────────────────────────────────────

    /// Serve one client request: control only. Its data requests go to a node runtime
    /// (`data_node`).
    async fn client_call(
        &self,
        project: &str,
        access: &Access,
        method: &str,
        frame: &Frame,
    ) -> Result<Value> {
        let args = frame.message_args();
        if method == "update" {
            return self.update(access, &args).await;
        }
        if method == "use_store" {
            self.project_in(project, Some(arg_str(&args, "store")?))
                .await?;
            return Ok(Value::Null);
        }
        if method == "remove_project" {
            let opened = self
                .known
                .lock()
                .unwrap()
                .get(project)
                .is_some_and(|k| k.store.is_some());
            if !opened {
                self.forget_project_record(project);
                return Err(Error::NotFound(format!(
                    "fg project rm: the cluster has no project {project:?}"
                )));
            }
        }
        let host = self.project(project).await?;
        let v: Value = match method {
            "declare" => json!(
                host.declare(
                    arg_str(&args, "table")?,
                    args["location"].as_str(),
                    args["disk_cache"].as_bool()
                )
                .await?
            ),
            "set_index" => {
                let columns: Vec<String> = serde_json::from_value(args["columns"].clone())
                    .map_err(|e| Error::Protocol(format!("set_index columns: {e}")))?;
                host.set_index(arg_str(&args, "table")?, &columns).await?;
                Value::Null
            }
            "open_store" => {
                let uri = arg_str(&args, "uri")?;
                let store = host.open_store(uri).await.map_err(|e| match e {
                    Error::Definition(_) => e,
                    e => Error::Definition(format!(
                        "the coordinator applies every commit and must see each store: {e}"
                    )),
                })?;
                if let Some(s) = &store {
                    let nodes = self.ready_nodes(project);
                    self.probe_stores(&nodes, &[s.uri().to_string()]).await;
                }
                json!(store.map(|s| s.uri().to_string()))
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
            "submit" => {
                let req: RunRequest = parse(arg(&args, "request")?)?;
                json!(self.submit(project, &host, req).await?)
            }
            "actor_open" => self.actor_open(project, &host, &args).await?,
            "status" => json!(host.status(arg_str(&args, "job")?).await?),
            "wait" => json!(
                host.wait(arg_str(&args, "job")?, args["timeout"].as_f64())
                    .await?
            ),
            "cancel" => {
                let job = arg_str(&args, "job")?;
                host.own_job(job).await?;
                host.cancel(job);
                // A job no node runs ends now; else when its nodes stop it.
                let idle = self.jobs.lock().unwrap().get_mut(job).map(|j| {
                    j.cancelled = true;
                    match j.chunks.as_mut() {
                        Some(c) => {
                            c.cancel();
                            c.running.is_empty() && !matches!(c.home, HomePart::Running)
                        }
                        None => j.home.is_none(),
                    }
                });
                self.save()?;
                // A job the catalog shows running that this coordinator does not hold (its
                // state lost it) has nothing left to stop.
                let lost = idle.is_none()
                    && matches!(host.status(job).await?.0.as_str(), "queued" | "running");
                if idle == Some(true) || lost {
                    host.finish(job, JobOutcome::Cancelled).await?;
                    self.jobs.lock().unwrap().remove(job);
                    self.save()?;
                    self.job_done(job).await;
                }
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
                json!(host.progress(arg_str(&args, "job")?).await?)
            }
            "diagram" => {
                let job = args["job"].as_str();
                if let Some(j) = job {
                    host.own_job(j).await?;
                }
                let rows = args["rows"].as_u64().unwrap_or(2) as usize;
                json!(host.diagram(job, rows).await?)
            }
            "draw" => {
                let rows = args["rows"].as_u64().unwrap_or(2) as usize;
                let graph = arg_str(&args, "graph")?;
                match args["json"].as_bool().unwrap_or(false) {
                    true => host.draw_json(graph, rows).await?,
                    false => json!(host.draw(graph, rows).await?),
                }
            }
            "graph" => {
                let job = args["job"].as_str();
                if let Some(j) = job {
                    host.own_job(j).await?;
                }
                let rows = args["rows"].as_u64().unwrap_or(2) as usize;
                host.graph(job, rows).await?
            }
            "data_node" => json!(self.data_node(project, access).await?),
            "call_blob" => json!(host.call_blob(arg_str(&args, "key_base")?).await?),
            "table_version" => json!(host.table_version(arg_str(&args, "table")?).await?),
            "table_kind" => json!(host.table_kind(arg_str(&args, "table")?).await?),
            "register_worker" => {
                host.register_worker(&parse(arg(&args, "row")?)?).await?;
                Value::Null
            }
            "secret" => json!(host.secret(arg_str(&args, "name")?).await?),
            "share" => {
                let (table, to) = (arg_str(&args, "table")?, arg_str(&args, "to")?);
                if to != "public" {
                    fg_auth::check_name("organization", to)?;
                }
                if host.catalog.table(table).await?.is_none()
                    && host.catalog.view(table).await?.is_none()
                {
                    return Err(Error::NotFound(format!(
                        "no table {table:?} in project {project:?}"
                    )));
                }
                match args["revoke"].as_bool().unwrap_or(false) {
                    true => host.catalog.unshare(table, to).await?,
                    false => host.catalog.share(table, to).await?,
                }
                Value::Null
            }
            "set_secret" => {
                host.set_secret(arg_str(&args, "name")?, arg_str(&args, "value")?)
                    .await?;
                Value::Null
            }
            "remove_project" => {
                host.remove_project().await?;
                self.projects.lock().await.remove(project);
                self.forget_project_record(project);
                let cache = self.opts.cache_dir.join(project);
                match std::fs::remove_dir_all(&cache) {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e)?,
                    _ => {}
                }
                Value::Null
            }
            "remove_secret" => {
                host.remove_secret(arg_str(&args, "name")?).await?;
                Value::Null
            }
            "job_graph" => json!(host.job_graph(arg_str(&args, "job")?).await?),
            "job_code" => {
                let job = arg_str(&args, "job")?;
                host.own_job(job).await?;
                json!(host.job_code(job).await?)
            }
            "drop_table" => {
                host.drop_table(arg_str(&args, "name")?).await?;
                Value::Null
            }
            "delete_recipe" => {
                host.delete_recipe(arg_str(&args, "table")?, arg_str(&args, "column")?)
                    .await?;
                Value::Null
            }
            "table_uri" => json!(host.table_uri(arg_str(&args, "table")?)),
            "store_uri" => json!(host.store.uri()),
            "gc" => {
                let retention = fg_cache::retention(args["retention"].as_str())?;
                host.collect_now(retention, args["target"].as_str())
                    .await?
                    .to_json()
            }
            "stop_worker" => json!(self.stop_worker(project, arg_str(&args, "worker")?).await?),
            other => return Err(Error::Protocol(format!("unknown call {other:?}"))),
        };
        Ok(v)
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

    /// A client's query that reads only catalog-backed system tables (`fg_sql::table_data`
    /// is empty): answered from the catalog here, so it needs no node runtime. Its rows are
    /// the catalog's records, in one batch. Every other query runs on a node (`data_node`).
    async fn catalog_sql(
        &self,
        project: &str,
        args: &Value,
    ) -> Result<(Value, Option<RecordBatch>)> {
        let params = fg_sql::Params::from_json(args["params"].as_str())?;
        let query = fg_sql::bind(arg_str(args, "query")?, &params)?;
        let data = fg_sql::table_data(&query)?;
        if !data.is_empty() {
            return Err(Error::Planning(format!(
                "the coordinator answers queries of fg.jobs, fg.ops, fg.recipes, fg.tables and fg.workers only; {} run on a node runtime (`data_node`)",
                data.join(", ")
            )));
        }
        let host = self.project(project).await?;
        let stream = host
            .sql
            .query(&query, &fg_sql::Params::None, &fg_sql::Snapshot::default())
            .await?;
        let schema = stream.schema();
        let batches: Vec<RecordBatch> = futures::TryStreamExt::try_collect(stream)
            .await
            .map_err(Error::sql)?;
        let batch =
            datafusion::arrow::compute::concat_batches(&schema, &batches).map_err(Error::sql)?;
        Ok((Value::Null, Some(batch)))
    }

    /// A node runtime for a client's data requests (`p.sql`, uploads, `p.get` of files and
    /// values), so table and blob bytes never pass through the coordinator: the project's
    /// ready nodes in turn, with a one-time ticket the node checks with `check_ticket`.
    /// With none connected, it waits for one up to `FG_REJOIN_GRACE_MS` (node runtimes
    /// rejoin a restarted coordinator within it).
    async fn data_node(&self, project: &str, access: &Access) -> Result<Value> {
        let deadline = std::time::Instant::now() + rejoin_grace();
        // Queries, uploads and downloads may touch any of the project's store roots.
        let host = self.project(project).await?;
        let stores: BTreeMap<String, fg_protocol::StoreUse> = host
            .tables
            .other_stores()
            .iter()
            .map(|s| {
                let id = s.id().to_string();
                (
                    s.uri().to_string(),
                    fg_protocol::StoreUse {
                        id,
                        datasets: BTreeSet::new(),
                    },
                )
            })
            .collect();
        self.ensure_seen(project, &stores).await;
        let roots: Vec<(&str, &fg_protocol::StoreUse)> =
            stores.iter().map(|(u, s)| (u.as_str(), s)).collect();
        let nodes = loop {
            let ready = self.ready_nodes(project);
            let nodes: Vec<Arc<NodeEntry>> =
                ready.iter().filter(|n| sees(n, &roots)).cloned().collect();
            if !nodes.is_empty() {
                break nodes;
            }
            if !ready.is_empty() {
                return Err(Error::Planning(format!(
                    "no node runtime of project {project:?} sees all its stores, and queries and uploads run on one: {}",
                    roots
                        .iter()
                        .map(|(u, s)| {
                            let why: Vec<String> = ready
                                .iter()
                                .filter_map(|n| {
                                    unseen(n, u, &s.id).map(|w| format!("{}: {w}", n.host))
                                })
                                .collect();
                            format!("{u} ({})", why.join("; "))
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                )));
            }
            if std::time::Instant::now() >= deadline {
                return Err(Error::Planning(format!(
                    "no node runtime serving project {project:?} is connected (start `fg node`): queries of tables, views, fg.calls, fg.errors, fg.logs, fg.edges, fg.nodes and fg.projects, and uploads and downloads, run on one"
                )));
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        };
        let scope = match access.sees_cluster() {
            true => fg_system::Scope::Cluster,
            false => fg_system::Scope::Org,
        };
        // A client that sees the cluster gets its fleet rows only through a node serving
        // every organization.
        let operators: Vec<Arc<NodeEntry>> = nodes
            .iter()
            .filter(|n| fleet::serves_every_org(&n.access))
            .cloned()
            .collect();
        let nodes = match scope {
            fg_system::Scope::Cluster if !operators.is_empty() => operators,
            _ => nodes,
        };
        let n = &nodes[self.next_data_node.fetch_add(1, Ordering::Relaxed) as usize % nodes.len()];
        let addr = n.addr.as_deref().unwrap_or_default();
        Ok(json!({"addr": addr, "ticket": self.ticket(project, addr, scope)?}))
    }

    async fn submit(
        &self,
        project: &str,
        host: &Arc<ProjectHost>,
        mut req: RunRequest,
    ) -> Result<String> {
        crate::writers::resolve(&host.catalog, &mut req.graph).await?;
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
            codes: Default::default(),
            follow: false,
            calls: Default::default(),
            loops: Default::default(),
            bundle: req.bundle.clone(),
            code: None,
            declared: Default::default(),
            partition: None,
            partitions: 1024,
            new_tables: Default::default(),
            split: None,
            idle_ms: None,
            stores: host.plan_stores(&req.graph).await?,
        };
        self.ensure_seen(project, &probe.stores).await;
        // Nodes updating to the cluster's version take the job once they run it.
        self.plan_placement(project, &probe, self.ready_nodes(project))?;
        let plan = host.plan(req).await?;
        let id = plan.job_id.clone();
        self.jobs.lock().unwrap().insert(
            id.clone(),
            JobEntry {
                project: project.to_string(),
                plan,
                generation: 0,
                home: None,
                redone: false,
                chunks: None,
                placed: Vec::new(),
                produced: BTreeMap::new(),
                cancelled: false,
            },
        );
        if let Err(e) = self.lease(&id).await {
            host.finish(&id, JobOutcome::Failed(e.to_string())).await?;
            self.jobs.lock().unwrap().remove(&id);
            self.save()?;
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

#[cfg(test)]
mod tests {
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
        }];
        let near = ["b".to_string()].into_iter().collect();
        deal(&asr, &candidates, "a", &near, &specs, &mut out).unwrap();
        assert_eq!(out[1].node, "b");
        assert_eq!(out[1].count, 2);
    }
}

#[cfg(test)]
mod range_tests {
    use super::read_range;

    #[tokio::test]
    async fn a_fetch_range_is_clipped_to_the_blob_and_to_a_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b");
        let b: Vec<u8> = (0..fg_store::BLOB_CHUNK + 300)
            .map(|i| (i % 256) as u8)
            .collect();
        std::fs::write(&path, &b).unwrap();
        let read = |o, l| read_range(&path, o, l);
        assert_eq!(read(100, Some(100)).await.unwrap(), &b[100..200]);
        assert_eq!(read(0, None).await.unwrap(), &b[..fg_store::BLOB_CHUNK]);
        let tail = fg_store::BLOB_CHUNK as u64 + 200;
        assert_eq!(read(tail, Some(500)).await.unwrap(), &b[tail as usize..]);
        assert!(read(b.len() as u64 + 1, None).await.unwrap().is_empty());
    }
}
