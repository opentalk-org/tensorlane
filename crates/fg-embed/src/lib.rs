//! Local mode: the coordinator and node wired in one process over in-memory Link carriers. The
//! first opener of a store hosts; later ones dial its socket.
//!
//! The host holds an exclusive lock on `<socket>.lock` for its lifetime, so exactly one process
//! binds the socket and a stale socket file is replaced safely. `Embed` derefs to the `Client`
//! of its coordinator link.
//!
//! `Client` is the client side of `rpc/<n>` streams, shared by local mode, `_native` and `fg`:
//! `Rpc`, the request rows as `Batch`es, then close; the answer is `Reply` (or `Failed`),
//! `Batch`* and `Mark::End` (docs/contracts.md K5), read with credit by `Answer`.

pub use arrow_array::RecordBatch;
pub use fg_node::Launcher;

use arrow_array::ArrayRef;
use fg_coordinator::Coordinator;
use fg_link::Stream;
use fg_link::{Carrier, Faults, Link, Listener};
use fg_logic::ir::GraphSpec;
use fg_model::config::Mode;
use fg_model::ids::JobId;
use fg_model::record::JobState;
use fg_model::rpc::Submit;
use fg_model::wire::{Mark, Msg, Reply, Rpc};
use fg_model::{Error, Result};
use fg_node::{Node, NodeConfig};
use fg_store::{catalog::Catalog, objstore::Store};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::task::AbortHandle;

/// How long a later opener waits for the host to bind its socket.
const DIAL: Duration = Duration::from_secs(10);
/// The coordinator's window: a generation's pending bytes that start a round at once.
const WINDOW: u64 = 64 << 20;

pub struct Config {
    pub store: Store,
    pub catalog: Catalog,
    pub launchers: Vec<Launcher>,
    pub commit_interval: Duration,
    /// Nodes in this process.
    pub nodes: usize,
    /// The socket other processes on this machine dial; `None` keeps the store private.
    pub socket: Option<PathBuf>,
}

impl Config {
    /// One node, Python workers on `python3`, and the commit interval of `FG_COMMIT_INTERVAL_MS`.
    pub fn new(store: Store, catalog: Catalog) -> Config {
        let env = fg_model::Config::from_env(Mode::Normal, |k| std::env::var(k).ok());
        let commit_interval = env.map_or(Duration::from_secs(10), |c| c.commit_interval);
        let launchers = vec![Launcher::python("python3")];
        Config { store, catalog, launchers, commit_interval, nodes: 1, socket: None }
    }

    /// Project `name`'s store (default `~/.fieldgraph/<name>`), with its cache directory
    /// `$XDG_CACHE_HOME/fieldgraph/<name>` created and, unless `FG_NO_REGISTRY=1`, a best-effort
    /// `name<TAB>location` line in `~/.fieldgraph/projects`.
    pub async fn project(name: &str, store: Option<&str>) -> Result<Config> {
        let var = |k: &str| std::env::var(k).ok();
        let home = PathBuf::from(var("HOME").unwrap_or_default());
        let fallback = || home.join(".fieldgraph").join(name).display().to_string();
        let location = store.map_or_else(fallback, str::to_owned);
        let cache = var("XDG_CACHE_HOME").map_or_else(|| home.join(".cache"), PathBuf::from);
        let cache = cache.join("fieldgraph").join(name);
        std::fs::create_dir_all(&cache).map_err(|e| Error::Failed(format!("{}: {e}", cache.display())))?;
        if var("FG_NO_REGISTRY").as_deref() != Some("1") {
            let (path, line) = (home.join(".fieldgraph/projects"), format!("{name}\t{location}"));
            let known = std::fs::read_to_string(&path).unwrap_or_default();
            if !known.lines().any(|l| l == line) {
                let _ = std::fs::create_dir_all(home.join(".fieldgraph"));
                let _ = std::fs::write(&path, format!("{known}{line}\n"));
            }
        }
        Config::at(&location).await
    }

    /// The store at `location` (a directory or a URL), its catalog, and the socket the processes
    /// of this machine share it by.
    ///
    /// A directory holds its SQLite catalog at `_catalog/catalog.sqlite`; a remote store keeps it
    /// in this machine's cache (`$XDG_CACHE_HOME/fieldgraph/<hash>`).
    pub async fn at(location: &str) -> Result<Config> {
        let bad = |e: &dyn std::fmt::Display| Error::Invalid(format!("store {location}: {e}"));
        // One host per store: a URL with the endpoints it resolves to (one bucket name on two
        // endpoints is two stores), a directory by its absolute path.
        let endpoints = || std::env::vars().filter(|(k, _)| k.contains("ENDPOINT"));
        let id = match location.contains("://") {
            true => format!("{location} {:?}", endpoints().collect::<std::collections::BTreeMap<_, _>>()),
            false => std::path::absolute(location).map_or(location.into(), |p| p.display().to_string()),
        };
        let hash = std::hash::BuildHasher::hash_one(
            &std::hash::BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default(),
            id,
        );
        let (store, catalog): (Store, PathBuf) = match location.split_once("://") {
            Some(("s3", _)) => {
                let cache = std::env::var("XDG_CACHE_HOME").map(PathBuf::from);
                let home = || PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(".cache");
                let dir = cache.unwrap_or_else(|_| home()).join("fieldgraph").join(format!("{hash:016x}"));
                // Range reads of a remote store (Bloom blocks, key-map pages, data) stay on disk.
                let budget = fg_model::Config::from_env(Mode::Normal, |k| std::env::var(k).ok())?.disk_cache;
                let ranges = fg_store::objstore::DiskCache::open(&dir.join("ranges"), budget)?;
                (Store::connect(location, &[])?.with_disk_cache(ranges), dir)
            }
            Some(("file", path)) => local(Path::new(path)).map_err(|e| bad(&e))?,
            Some((scheme, _)) => return Err(bad(&format!("unknown scheme {scheme}"))),
            None => local(Path::new(location)).map_err(|e| bad(&e))?,
        };
        std::fs::create_dir_all(&catalog).map_err(|e| bad(&e))?;
        let catalog = Catalog::open(&catalog.join("catalog.sqlite").display().to_string()).await?;
        let mut config = Config::new(store, catalog);
        config.socket = Some(std::env::temp_dir().join(format!("fg-{hash:016x}.sock")));
        Ok(config)
    }
}

/// A client of a local store, and its host when this process opened the store first.
pub struct Embed {
    client: Client,
    host: Option<Host>,
}

/// What the hosting process runs: the coordinator, its nodes, and the socket's accept loop.
struct Host {
    nodes: Vec<Faults>,
    tasks: Vec<AbortHandle>,
    socket: Option<(PathBuf, std::fs::File)>,
    /// The nodes' envs, bundles and temporary directories.
    dir: PathBuf,
}

impl Drop for Host {
    fn drop(&mut self) {
        self.tasks.iter().for_each(AbortHandle::abort);
        if let Some((path, _lock)) = &self.socket {
            let _ = std::fs::remove_file(path);
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Embed {
    pub async fn open(config: Config) -> Result<Embed> {
        let Some(path) = config.socket.clone() else {
            return Embed::host(config, None).await;
        };
        let lock = path.with_added_extension("lock");
        let file = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(&lock);
        let file = file.map_err(|e| Error::Invalid(format!("{}: {e}", lock.display())))?;
        match file.try_lock() {
            Ok(()) => Embed::host(config, Some((path, file))).await,
            Err(std::fs::TryLockError::WouldBlock) => Embed::dial(&path).await,
            Err(std::fs::TryLockError::Error(e)) => Err(Error::Failed(format!("{}: {e}", lock.display()))),
        }
    }

    /// Dials the host's socket, waiting while the host binds it.
    async fn dial(path: &Path) -> Result<Embed> {
        let start = Instant::now();
        loop {
            match Link::dial(path).await {
                Ok(link) => return Ok(Embed { client: Client::new(link), host: None }),
                Err(e) if start.elapsed() > DIAL => return Err(e),
                Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    }

    async fn host(config: Config, socket: Option<(PathBuf, std::fs::File)>) -> Result<Embed> {
        let Config { store, catalog, launchers, commit_interval, nodes, .. } = config;
        let beat = Duration::from_millis(200);
        let c_config = fg_coordinator::Config { commit_interval, window: WINDOW, beat, lease_ttl: beat * 3 };
        let c = Coordinator::open(store.clone(), catalog, c_config).await?;
        let dir = std::env::temp_dir().join(format!("fg-embed-{}-{}", std::process::id(), nonce()));
        let mut host = Host { nodes: vec![], tasks: vec![], socket: None, dir: dir.clone() };
        let mut runtime = fg_model::Config::from_env(Mode::Normal, |k| std::env::var(k).ok())?;
        runtime.commit_interval = commit_interval;
        for i in 0..nodes.max(1) {
            let faults = Faults::default();
            let (launchers, dir) = (launchers.clone(), dir.join(format!("node-{i}")));
            let mut config = NodeConfig::new(store.clone(), launchers, dir, runtime.clone());
            config.id = format!("embed-{i}");
            let mkdir = |e: std::io::Error| Error::Failed(format!("{}: {e}", config.dir.display()));
            std::fs::create_dir_all(&config.dir).map_err(mkdir)?;
            let peers = Listener::bind(&config.dir.join("data.sock"), Carrier::Memfd).await?;
            let node = Arc::new(Node::new(config)?);
            let (to_node, to_coordinator) = fg_link::pair(Carrier::Mem(faults.clone())).await?;
            host.spawn(node.clone().serve_data(peers));
            host.spawn(node.serve(to_coordinator));
            let c = c.clone();
            host.spawn(async move { c.serve_node(to_node).await });
            host.nodes.push(faults);
        }
        let (client, served) = fg_link::pair(Carrier::Mem(Faults::default())).await?;
        let c2 = c.clone();
        host.spawn(async move { c2.serve_client(served, None).await });
        if let Some((path, lock)) = socket {
            let _ = std::fs::remove_file(&path);
            let listener = Listener::bind(&path, Carrier::Memfd).await?;
            host.socket = Some((path, lock));
            host.spawn(accept(c, listener));
        }
        Ok(Embed { client: Client::new(client), host: Some(host) })
    }

    /// The faults of the in-process links (MVP 1: the one node's).
    pub fn links(&self) -> Faults {
        self.faults(0)
    }

    /// Node `node`'s link faults; a process that dialed a host has none to give.
    pub fn faults(&self, node: usize) -> Faults {
        let host = self.host.as_ref().expect("only the hosting process holds node links");
        host.nodes[node].clone()
    }
}

impl std::ops::Deref for Embed {
    type Target = Client;

    fn deref(&self) -> &Client {
        &self.client
    }
}

impl Host {
    fn spawn(&mut self, task: impl Future<Output = Result<()>> + Send + 'static) {
        let task = async move {
            if let Err(e) = task.await {
                eprintln!("fg-embed: {e}");
            }
        };
        self.tasks.push(tokio::spawn(task).abort_handle());
    }
}

/// Serves the clients that dial the socket.
async fn accept(c: Coordinator, listener: Listener) -> Result<()> {
    loop {
        let link = listener.accept().await?;
        let c = c.clone();
        tokio::spawn(async move { c.serve_client(link, None).await });
    }
}

/// A store directory (created if missing), its URL, and its catalog directory.
fn local(dir: &Path) -> Result<(Store, PathBuf)> {
    let io = |e: std::io::Error| Error::Invalid(e.to_string());
    std::fs::create_dir_all(dir).map_err(io)?;
    let dir = dir.canonicalize().map_err(io)?;
    let fs = object_store::local::LocalFileSystem::new_with_prefix(&dir)
        .map_err(|e| Error::Invalid(e.to_string()))?;
    Ok((Store::new(Arc::new(fs), &format!("file://{}", dir.display()))?, dir.join("_catalog")))
}

/// A number no other open in this process has used.
fn nonce() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// A link to a coordinator.
pub struct Client {
    link: Link,
    /// Requests sent so far, each on its own `rpc/<n>` stream.
    pub next: AtomicU64,
}

impl Client {
    pub fn new(link: Link) -> Client {
        Client { link, next: AtomicU64::new(0) }
    }

    pub fn link(&self) -> &Link {
        &self.link
    }

    pub async fn define(&self, table: &str, rows: RecordBatch) -> Result<()> {
        self.done(Rpc::Define { table: table.into(), options: Default::default() }, vec![rows]).await
    }

    pub async fn update(&self, table: &str, id: &str, row: RecordBatch) -> Result<()> {
        self.done(Rpc::Update { table: table.into(), id: id.into() }, vec![row]).await
    }

    pub async fn sql(&self, q: &str) -> Result<Vec<RecordBatch>> {
        let rpc = Rpc::Sql { query: q.into(), params: "null".into(), ir: None };
        Ok(self.rpc(rpc, vec![]).await?.1)
    }

    /// A column in `_pos` order.
    pub async fn get(&self, table: &str, column: &str) -> Result<ArrayRef> {
        let rpc = Rpc::Get { table: table.into(), column: column.into(), ir: None };
        let batches = self.rpc(rpc, vec![]).await?.1;
        let columns: Vec<&dyn arrow_array::Array> = batches.iter().map(|b| b.column(0).as_ref()).collect();
        match columns.is_empty() {
            true => Err(Error::Failed(format!("get {table}.{column}: no answer rows"))),
            false => Ok(arrow_select::concat::concat(&columns)?),
        }
    }

    pub async fn run(&self, g: &GraphSpec) -> Result<JobId> {
        let submit = Submit { ir: g.encode(), ..Submit::default() };
        match self.rpc(Rpc::Run(Box::new(submit)), vec![]).await?.0 {
            Reply::Job(job) => Ok(job),
            other => Err(unexpected(&other)),
        }
    }

    pub async fn wait(&self, job: &JobId) -> Result<JobState> {
        match self.rpc(Rpc::Wait { job: *job, timeout_ms: None }, vec![]).await?.0 {
            Reply::State(state) => Ok(state),
            other => Err(unexpected(&other)),
        }
    }

    /// One request and its whole answer.
    pub async fn rpc(&self, rpc: Rpc, rows: Vec<RecordBatch>) -> Result<(Reply, Vec<RecordBatch>)> {
        let (reply, mut answer) = self.request(rpc, rows).await?;
        let mut out = vec![];
        while let Some(batch) = answer.next().await? {
            out.push(batch);
        }
        Ok((reply, out))
    }

    /// One request: its reply, and its answer rows to read with credit.
    pub async fn request(&self, rpc: Rpc, rows: Vec<RecordBatch>) -> Result<(Reply, Answer)> {
        let n = self.next.fetch_add(1, Relaxed);
        let stream = self.link.open(&format!("rpc/{n}")).await?;
        stream.send(Msg::Rpc(rpc)).await?;
        for batch in rows {
            stream.send(Msg::Batch(batch)).await?;
        }
        stream.close().await;
        match stream.recv().await? {
            Some(Msg::Reply(reply)) => Ok((reply, Answer(Some(stream)))),
            Some(Msg::Failed(f)) => Err(f.into()),
            other => Err(Error::Failed(format!("rpc: {} instead of a reply", kind(other.as_ref())))),
        }
    }

    async fn done(&self, rpc: Rpc, rows: Vec<RecordBatch>) -> Result<()> {
        self.rpc(rpc, rows).await.map(drop)
    }
}

/// The rows of an answer, read one batch at a time.
pub struct Answer(Option<Stream>);

impl Answer {
    /// The next batch; `None` after `Mark::End`.
    pub async fn next(&mut self) -> Result<Option<RecordBatch>> {
        let Some(stream) = &self.0 else { return Ok(None) };
        match stream.recv().await? {
            Some(Msg::Batch(batch)) => return Ok(Some(batch)),
            Some(Msg::Mark(Mark::End)) => {}
            Some(Msg::Failed(f)) => return Err(f.into()),
            other => return Err(Error::Failed(format!("rpc: {} in an answer", kind(other.as_ref())))),
        }
        self.0 = None;
        Ok(None)
    }
}

pub fn unexpected(reply: &Reply) -> Error {
    Error::Failed(format!("rpc: unexpected reply {reply:?}"))
}

/// A message's variant name, for errors.
fn kind(msg: Option<&Msg>) -> String {
    let Some(msg) = msg else { return "the end of the stream".into() };
    let debug = match msg {
        Msg::Batch(_) => return "Batch".into(),
        msg => format!("{msg:?}"),
    };
    debug.split(['(', ' ', '{']).next().unwrap_or_default().to_owned()
}

/// A secret value as the one-row body of `SecretSet` or `StoreSet`: column `value`.
pub fn secret(value: &str) -> RecordBatch {
    let value: ArrayRef = std::sync::Arc::new(arrow_array::StringArray::from(vec![value]));
    RecordBatch::try_from_iter([("value", value)]).expect("one column")
}

/// A link to the cluster at `addr` for `project` (`None`: the cluster's own tokens and stores),
/// once the server has routed it there.
pub async fn dial_cluster(addr: &str, project: Option<&str>) -> Result<Link> {
    let (link, first) = Link::dial_cluster(addr, &format!("project/{}", project.unwrap_or(""))).await?;
    match first.recv().await {
        Ok(Some(Msg::Reply(_))) => Ok(link),
        Ok(Some(Msg::Failed(f))) => Err(f.into()),
        Err(e) => Err(e),
        Ok(other) => Err(Error::Failed(format!("cluster {addr}: answered {}", kind(other.as_ref())))),
    }
}
