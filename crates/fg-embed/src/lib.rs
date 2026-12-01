//! Local mode: the coordinator and node wired in one process over in-memory Link carriers. The
//! first opener of a store hosts it; later ones, on this machine, dial its socket.
//!
//! One host per store: the host holds an exclusive lock on `host.lock` in the store's catalog
//! directory (the canonical store directory's `_catalog`, or a remote store's cache directory),
//! and writes there the path of the socket it binds (a short name in its temp directory, as
//! socket paths are limited to 108 bytes). When the host goes, the lock is free: the next
//! request of a process that dialed it opens the store again, hosting it or dialing the new host.
//! `Embed` derefs to the `Client` of its coordinator link.

mod client;

pub use arrow_array::RecordBatch;
pub use client::{Answer, Client, Reopen, dial_cluster, unexpected};
pub use fg_node::Launcher;
pub use fg_store::classify::reads_itself;

use arrow_array::ArrayRef;
use fg_coordinator::Coordinator;
use fg_link::{Carrier, Faults, Link, Listener};
use fg_model::config::Mode;
use fg_model::{Error, Result};
use fg_node::{Node, NodeConfig};
use fg_store::{catalog::Catalog, objstore::Store};
use futures::future::BoxFuture;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::task::AbortHandle;

/// How long an opener waits for a host to answer before it gives up, and a leaving host for its
/// dialers to leave.
const DIAL: Duration = Duration::from_secs(10);
/// How long a leaving host waits for a dialer that sends nothing.
const IDLE: Duration = Duration::from_millis(200);
/// The cluster's default lease TTL: an embedded node is never partitioned, so a shorter one only redoes work.
const LEASE_TTL: Duration = Duration::from_secs(15);
/// The coordinator's window: a generation's pending bytes that start a round at once.
const WINDOW: u64 = 64 << 20;

#[derive(Clone)]
pub struct Config {
    pub store: Store,
    pub catalog: Catalog,
    pub launchers: Vec<Launcher>,
    pub commit_interval: Duration,
    /// Nodes in this process.
    pub nodes: usize,
    /// A node silent this long has its leases fenced; tests that cut links shorten it.
    pub lease_ttl: Duration,
    /// The host lock other processes on this machine meet at; `None` keeps the store private.
    pub hosting: Option<PathBuf>,
}

impl Config {
    /// One node, Python workers on `python`'s, and the commit interval of `FG_COMMIT_INTERVAL_MS`.
    pub fn new(store: Store, catalog: Catalog) -> Config {
        let env = fg_model::Config::from_env(Mode::Normal, |k| std::env::var(k).ok());
        let commit_interval = env.map_or(Duration::from_secs(10), |c| c.commit_interval);
        let launchers = vec![Launcher::python(&python(std::env::current_exe().ok()))];
        Config { store, catalog, launchers, commit_interval, nodes: 1, hosting: None, lease_ttl: LEASE_TTL }
    }

    /// Project `name`'s store (default `~/.fieldgraph/<name>`), with its cache directory
    /// `$XDG_CACHE_HOME/fieldgraph/<name>` created and, unless `FG_NO_REGISTRY=1`, a best-effort
    /// `name<TAB>location` line in `~/.fieldgraph/projects` (written under `projects.lock`).
    pub async fn project(name: &str, store: Option<&str>) -> Result<Config> {
        let var = |k: &str| std::env::var(k).ok();
        let home = PathBuf::from(var("HOME").unwrap_or_default());
        let fallback = || home.join(".fieldgraph").join(name).display().to_string();
        let location = store.map_or_else(fallback, str::to_owned);
        let cache = cache_root().join("fieldgraph").join(name);
        std::fs::create_dir_all(&cache).map_err(|e| Error::Failed(format!("{}: {e}", cache.display())))?;
        if var("FG_NO_REGISTRY").as_deref() != Some("1") {
            let (path, line) = (home.join(".fieldgraph/projects"), format!("{name}\t{location}"));
            let _ = std::fs::create_dir_all(home.join(".fieldgraph"));
            let lock = std::fs::File::create(home.join(".fieldgraph/projects.lock"));
            let _held = lock.as_ref().map(std::fs::File::lock);
            let known = std::fs::read_to_string(&path).unwrap_or_default();
            if !known.lines().any(|l| l == line) {
                let _ = std::fs::write(&path, format!("{known}{line}\n"));
            }
        }
        Config::at(&location).await
    }

    /// The store at `location` (a directory or a URL), its catalog, and the host lock the
    /// processes of this machine share it by.
    ///
    /// A directory holds its SQLite catalog at `_catalog/catalog.sqlite`; a remote store keeps it
    /// in this machine's cache (`$XDG_CACHE_HOME/fieldgraph/<hash>`).
    pub async fn at(location: &str) -> Result<Config> {
        let bad = |e: &dyn std::fmt::Display| Error::Invalid(format!("store {location}: {e}"));
        let (store, catalog): (Store, PathBuf) = match location.split_once("://") {
            Some(("s3", _)) => {
                // A URL with the endpoints it resolves to: one bucket name on two endpoints is
                // two stores, with two cache directories.
                let endpoints = std::env::vars().filter(|(k, _)| k.contains("ENDPOINT"));
                let hash =
                    hash(format!("{location} {:?}", endpoints.collect::<std::collections::BTreeMap<_, _>>()));
                let dir = cache_root().join("fieldgraph").join(format!("{hash:016x}"));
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
        let hosting = catalog.join("host.lock");
        let catalog = Catalog::open(&catalog.join("catalog.sqlite").display().to_string()).await?;
        Ok(Config { hosting: Some(hosting), ..Config::new(store, catalog) })
    }
}

/// A client of a local store, and its host while this process hosts it.
pub struct Embed {
    client: Client,
    opener: Arc<Opener>,
}

/// Opens a store: hosts it when its host lock is free, else dials the process holding it.
struct Opener {
    config: Config,
    host: Mutex<Option<Host>>,
}

/// This machine's cache: `$XDG_CACHE_HOME`, else `~/.cache`.
fn cache_root() -> PathBuf {
    let home = || PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(".cache");
    std::env::var("XDG_CACHE_HOME").map_or_else(|_| home(), PathBuf::from)
}

/// What the hosting process runs: the coordinator, its nodes, and the socket's accept loop.
struct Host {
    nodes: Vec<Faults>,
    tasks: Vec<AbortHandle>,
    /// The socket it bound, and its hold on the host lock.
    socket: Option<(PathBuf, std::fs::File)>,
    /// The links of the processes that dialed it, and their serving tasks.
    dialers: Arc<Mutex<Vec<(fg_link::Watch, AbortHandle)>>>,
    runtime: tokio::runtime::Handle,
    /// The nodes' envs, bundles and call directories (under the cache root), and their sockets
    /// (in the temp directory: a socket path is at most 108 bytes).
    dirs: [PathBuf; 2],
}

impl Drop for Host {
    /// A leaving process hands hosting over: no new dialer reaches it, and each dialer finishes
    /// its request and moves to the next host (`handover`), unless the drop is inside the runtime.
    fn drop(&mut self) {
        if let Some((path, _lock)) = &self.socket {
            let _ = std::fs::remove_file(path);
        }
        let dialers = std::mem::take(&mut *self.dialers.lock().unwrap());
        if !dialers.is_empty() && tokio::runtime::Handle::try_current().is_err() {
            self.runtime.block_on(handover(&dialers));
        }
        dialers.iter().for_each(|d| d.1.abort());
        self.tasks.iter().for_each(AbortHandle::abort);
        self.dirs.iter().for_each(|d| drop(std::fs::remove_dir_all(d)));
    }
}

/// Signals `bye` to each dialer, which reopens the store before its next request, and waits
/// (up to `DIAL`) until each has left or sent nothing for `IDLE`.
async fn handover(dialers: &[(fg_link::Watch, AbortHandle)]) {
    for (link, _) in dialers {
        let _ = link.signal("bye").await;
    }
    let (start, mut quiet) = (Instant::now(), vec![None::<Instant>; dialers.len()]);
    while start.elapsed() < DIAL {
        let mut waiting = false;
        for ((link, _), since) in dialers.iter().zip(&mut quiet) {
            if link.busy() {
                *since = None;
            }
            let since = *since.get_or_insert_with(Instant::now);
            waiting |= !link.gone() && since.elapsed() < IDLE;
        }
        if !waiting {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Every opener of this process, for `close_all`.
static OPENERS: Mutex<Vec<std::sync::Weak<Opener>>> = Mutex::new(vec![]);

/// Stops hosting every store this process hosts, as at interpreter exit: its workers, socket and
/// temp entries go, and its dialers move to the next host.
pub fn close_all() {
    let openers: Vec<Arc<Opener>> = OPENERS.lock().unwrap().drain(..).filter_map(|o| o.upgrade()).collect();
    for opener in openers {
        let host = opener.host.lock().unwrap().take();
        drop(host); // after the lock: a leaving host waits for its dialers
    }
}

impl Embed {
    pub async fn open(config: Config) -> Result<Embed> {
        let opener = Arc::new(Opener { config, host: Mutex::new(None) });
        {
            let mut openers = OPENERS.lock().unwrap();
            openers.retain(|o| o.strong_count() > 0);
            openers.push(Arc::downgrade(&opener));
        }
        let link = opener.connect().await?;
        let client = match opener.config.hosting.is_some() {
            true => Client::reopening(link, opener.clone()),
            false => Client::new(link),
        };
        Ok(Embed { client, opener })
    }

    /// Whether this process hosts the store.
    pub fn hosts(&self) -> bool {
        self.opener.host.lock().unwrap().is_some()
    }

    /// The faults of the in-process links (MVP 1: the one node's).
    pub fn links(&self) -> Faults {
        self.faults(0)
    }

    /// Node `node`'s link faults; a process that dialed a host has none to give.
    pub fn faults(&self, node: usize) -> Faults {
        let host = self.opener.host.lock().unwrap();
        host.as_ref().expect("only the hosting process holds node links").nodes[node].clone()
    }
}

impl Drop for Embed {
    fn drop(&mut self) {
        // The host goes with the last client of this process, releasing the lock for a dialer.
        let host = self.opener.host.lock().unwrap().take();
        drop(host); // after the lock: a leaving host waits for its dialers
    }
}

impl std::ops::Deref for Embed {
    type Target = Client;

    fn deref(&self) -> &Client {
        &self.client
    }
}

impl Reopen for Opener {
    fn reopen(&self) -> BoxFuture<'_, Result<Link>> {
        Box::pin(self.connect())
    }
}

impl Opener {
    /// A link to the store's coordinator: this process's own when the host lock is free (or
    /// the store is private), else the holder's socket, retried until one of the two works.
    async fn connect(&self) -> Result<Link> {
        let Some(lock) = &self.config.hosting else { return self.host(None).await };
        let failed = |e: &dyn std::fmt::Display| Error::Failed(format!("{}: {e}", lock.display()));
        let start = Instant::now();
        loop {
            let file = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(lock);
            let file = file.map_err(|e| failed(&e))?;
            match file.try_lock() {
                Ok(()) => return self.host(Some(file)).await,
                Err(std::fs::TryLockError::WouldBlock) => {}
                Err(std::fs::TryLockError::Error(e)) => return Err(failed(&e)),
            }
            let socket = std::fs::read_to_string(lock).unwrap_or_default();
            if !socket.is_empty()
                && let Ok(link) = Link::dial(Path::new(&socket)).await
            {
                return Ok(link);
            }
            if start.elapsed() > DIAL {
                return Err(failed(&"the process hosting this store does not answer on its socket"));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Hosts the store, holding `lock` when it is shared; the link of this process's client.
    async fn host(&self, lock: Option<std::fs::File>) -> Result<Link> {
        let Config { store, catalog, launchers, commit_interval, nodes, hosting, lease_ttl } =
            self.config.clone();
        let beat = Duration::from_millis(200);
        let c_config = fg_coordinator::Config { commit_interval, window: WINDOW, beat, lease_ttl };
        let c = Coordinator::open(store.clone(), catalog, c_config).await?;
        let run = format!("{}-{}", std::process::id(), nonce());
        let dir = cache_root().join("fieldgraph").join("embed").join(&run);
        let sockets = fg_link::socket_dir()?.join(format!("fg-embed-{run}"));
        std::fs::create_dir_all(&sockets)
            .map_err(|e| Error::Failed(format!("{}: {e}", sockets.display())))?;
        let (dialers, runtime) = (Arc::default(), tokio::runtime::Handle::current());
        let dirs = [dir.clone(), sockets.clone()];
        let mut host = Host { nodes: vec![], tasks: vec![], socket: None, dialers, runtime, dirs };
        let mut runtime = fg_model::Config::from_env(Mode::Normal, |k| std::env::var(k).ok())?;
        runtime.commit_interval = commit_interval;
        for i in 0..nodes.max(1) {
            let faults = Faults::default();
            let (launchers, dir) = (launchers.clone(), dir.join(format!("node-{i}")));
            let mut config = NodeConfig::new(store.clone(), launchers, dir, runtime.clone());
            config.id = format!("embed-{i}");
            let mkdir = |e: std::io::Error| Error::Failed(format!("{}: {e}", config.dir.display()));
            std::fs::create_dir_all(&config.dir).map_err(mkdir)?;
            let peers = Listener::bind(&sockets.join(format!("node-{i}.sock")), Carrier::Memfd).await?;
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
        if let (Some(lock), Some(at)) = (lock, hosting) {
            let path =
                fg_link::socket_dir()?.join(format!("fg-{:016x}.sock", hash(at.display().to_string())));
            let _ = std::fs::remove_file(&path);
            let listener = Listener::bind(&path, Carrier::Memfd).await?;
            let io = |e: std::io::Error| Error::Failed(format!("{}: {e}", at.display()));
            std::fs::write(&at, path.display().to_string()).map_err(io)?; // dialers read it once bound
            host.socket = Some((path, lock));
            host.spawn(accept(c, listener, host.dialers.clone()));
        }
        *self.host.lock().unwrap() = Some(host);
        Ok(client)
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

/// Serves the processes that dial the socket.
async fn accept(
    c: Coordinator,
    listener: Listener,
    dialers: Arc<Mutex<Vec<(fg_link::Watch, AbortHandle)>>>,
) -> Result<()> {
    loop {
        let (link, c) = (listener.accept().await?, c.clone());
        let watch = link.watch();
        let task = tokio::spawn(async move { c.serve_client(link, None).await }).abort_handle();
        let mut dialers = dialers.lock().unwrap();
        dialers.retain(|d| !d.0.gone());
        dialers.push((watch, task));
    }
}

/// A stable 64-bit hash of `id`, for file names.
fn hash(id: String) -> u64 {
    let hasher = std::hash::BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default();
    std::hash::BuildHasher::hash_one(&hasher, id)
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

/// A secret value as the one-row body of `SecretSet` or `StoreSet`: column `value`.
pub fn secret(value: &str) -> RecordBatch {
    let value: ArrayRef = std::sync::Arc::new(arrow_array::StringArray::from(vec![value]));
    RecordBatch::try_from_iter([("value", value)]).expect("one column")
}

/// The `python3` beside `exe` (an `fg` installed in a venv runs that venv's workers), else `python3`.
fn python(exe: Option<std::path::PathBuf>) -> String {
    let sibling = exe.and_then(|e| Some(e.parent()?.join("python3"))).filter(|p| p.is_file());
    sibling.map_or_else(|| "python3".into(), |p| p.display().to_string())
}

#[cfg(test)]
#[path = "tests/lib.rs"]
mod tests;
