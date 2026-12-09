//! Local mode: coordinator and node wired in-process; first opener hosts via `host.lock`, later ones dial its socket.

mod client;
mod config;
pub mod engine;
pub mod lane;
mod lane_bundle;
mod lane_seed;
pub mod lane_status;
mod lane_store;
pub mod py_deps;
pub mod shapes;

pub use arrow_array::RecordBatch;
pub use client::{Answer, Client, Reopen, dial_cluster, unexpected};
pub use config::{Config, reads_itself, secret};
pub use fg_node::Launcher;

use config::{cache_root, hash};
use fg_coordinator::Coordinator;
use fg_link::{Carrier, Faults, Link, Listener};
use fg_model::config::Mode;
use fg_model::{Error, Result};
use fg_node::{Node, NodeConfig};
use futures::future::BoxFuture;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::task::AbortHandle;

const DIAL: Duration = Duration::from_secs(10);
const IDLE: Duration = Duration::from_millis(200);
const WINDOW: u64 = 64 << 20;

pub struct Embed {
    client: Client,
    opener: Arc<Opener>,
}

struct Opener {
    config: Config,
    host: Mutex<Option<Host>>,
    readonly: bool,
}

struct Host {
    nodes: Vec<Faults>,
    tasks: Vec<AbortHandle>,
    socket: Option<(PathBuf, std::fs::File)>,
    dialers: Arc<Mutex<Vec<(fg_link::Watch, AbortHandle)>>>,
    runtime: tokio::runtime::Handle,
    dirs: [PathBuf; 2],
}

impl Drop for Host {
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

static OPENERS: Mutex<Vec<std::sync::Weak<Opener>>> = Mutex::new(vec![]);

pub fn close_all() {
    let openers: Vec<Arc<Opener>> = OPENERS.lock().unwrap().drain(..).filter_map(|o| o.upgrade()).collect();
    for opener in openers {
        let host = opener.host.lock().unwrap().take();
        drop(host);
    }
}

pub fn warm_ctx() {
    static WARMED: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    WARMED.get_or_init(|| {
        fg_lane::set_base_state(fg_store::sql::base_state);
        std::thread::spawn(fg_store::sql::warm_ctx);
    });
}

impl Embed {
    /// Open a local store in read-only mode: dials an active host if one exists, otherwise
    /// opens the coordinator in-process with zero worker nodes, zero cgroup checks, and no lock.
    pub async fn open_readonly(mut config: Config) -> Result<Embed> {
        config.nodes = 0;
        let opener = Arc::new(Opener { config, host: Mutex::new(None), readonly: true });
        let client = Client::new(opener.connect().await?);
        Ok(Embed { client, opener })
    }

    pub async fn open(config: Config) -> Result<Embed> {
        warm_ctx();
        let opener = Arc::new(Opener { config, host: Mutex::new(None), readonly: false });
        {
            let mut openers = OPENERS.lock().unwrap();
            openers.retain(|o| o.strong_count() > 0);
            openers.push(Arc::downgrade(&opener));
        }
        let link = opener.connect().await?;
        let client = match opener.config.hosting.is_some() {
            true => Client::reopening(link, opener.clone()),
            false => Client::new(link),
        }
        .with_local(opener.config.catalog.clone(), opener.config.store.clone());
        Ok(Embed { client, opener })
    }

    pub fn hosts(&self) -> bool {
        self.opener.host.lock().unwrap().is_some()
    }

    pub fn links(&self) -> Faults {
        self.faults(0)
    }

    pub fn faults(&self, node: usize) -> Faults {
        let host = self.opener.host.lock().unwrap();
        host.as_ref().expect("only the hosting process holds node links").nodes[node].clone()
    }
}

impl Drop for Embed {
    fn drop(&mut self) {
        let host = self.opener.host.lock().unwrap().take();
        drop(host);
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
    async fn connect(&self) -> Result<Link> {
        if self.readonly {
            if let Some(lock) = &self.config.hosting
                && let Ok(socket) = std::fs::read_to_string(lock)
                && !socket.trim().is_empty()
                && let Ok(link) = Link::dial(Path::new(socket.trim())).await
            {
                return Ok(link);
            }
            return self.host_readonly().await;
        }
        let Some(lock) = &self.config.hosting else { return self.host(None).await };
        let failed = |e: &dyn std::fmt::Display| Error::Failed(format!("{}: {e}", lock.display()));
        let start = Instant::now();
        loop {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(lock)
                .map_err(|e| failed(&e))?;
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

    async fn host_readonly(&self) -> Result<Link> {
        let Config { store, catalog, commit_interval, lease_ttl, .. } = self.config.clone();
        let c = Coordinator::open(
            store,
            catalog,
            fg_coordinator::Config {
                commit_interval,
                window: WINDOW,
                beat: Duration::from_millis(200),
                lease_ttl,
            },
        )
        .await?;
        let mut host = Host {
            nodes: vec![],
            tasks: vec![],
            socket: None,
            dialers: Arc::default(),
            runtime: tokio::runtime::Handle::current(),
            dirs: [PathBuf::new(), PathBuf::new()],
        };
        let (client, served) = fg_link::pair(Carrier::Mem(Faults::default())).await?;
        host.spawn(async move { c.serve_client(served, None).await });
        *self.host.lock().unwrap() = Some(host);
        Ok(client)
    }

    async fn host(&self, lock: Option<std::fs::File>) -> Result<Link> {
        let Config { store, catalog, launchers, commit_interval, nodes, hosting, lease_ttl } =
            self.config.clone();
        let beat = Duration::from_millis(200);
        let c = Coordinator::open(
            store.clone(),
            catalog,
            fg_coordinator::Config { commit_interval, window: WINDOW, beat, lease_ttl },
        )
        .await?;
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
            let mut cfg = NodeConfig::new(
                store.clone(),
                launchers.clone(),
                dir.join(format!("node-{i}")),
                runtime.clone(),
            );
            cfg.id = format!("embed-{i}");
            let mkdir = |e: std::io::Error| Error::Failed(format!("{}: {e}", cfg.dir.display()));
            std::fs::create_dir_all(&cfg.dir).map_err(mkdir)?;
            let peers = Listener::bind(&sockets.join(format!("node-{i}.sock")), Carrier::Memfd).await?;
            let node = Arc::new(Node::new(cfg)?);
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
            std::fs::write(&at, path.display().to_string()).map_err(io)?;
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

fn nonce() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}
