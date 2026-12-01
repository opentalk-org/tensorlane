//! Several projects on one `fg server`, and `fg node` serving each of them.
//!
//! Each project has its own coordinator over `<store>/<project>`: its store root, catalog and
//! snapshots, as a local project has. The cluster's own coordinator, over `<store>` itself, holds
//! the tokens and stores. A link's first stream routes it:
//!
//! - `project/<name>` (clients and nodes): the link goes to that project's coordinator, opened on
//!   first use; an empty name means the cluster's own. The server answers `Reply::Done` first.
//! - `projects` (nodes): the names of the open projects, then each one as it opens. A node serves
//!   each project over a link of its own, with a `Node` whose directory is `<dir>/<project>`.
//!
//! Every TCP link passes the cluster's token check before it is routed.

use fg_coordinator::Coordinator;
use fg_embed::Config;
use fg_link::{Link, Listener, Stream};
use fg_model::wire::{Msg, Reply};
use fg_model::{Error, Result};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use tokio::sync::broadcast;

/// Opened projects that a node may not have heard of yet; one that falls behind hears them all.
const NEWS: usize = 64;

pub(crate) struct Projects {
    root: String,
    config: fg_coordinator::Config,
    /// The cluster's own coordinator: tokens and stores.
    pub(crate) cluster: Coordinator,
    open: tokio::sync::Mutex<BTreeMap<String, (Coordinator, Config)>>,
    news: broadcast::Sender<String>,
    /// Nodes listening for news: a new project waits for them to join before it answers.
    listening: AtomicUsize,
}

impl Projects {
    pub(crate) fn new(root: &str, config: fg_coordinator::Config, cluster: Coordinator) -> Arc<Projects> {
        let (news, _) = broadcast::channel(NEWS);
        let (root, open) = (root.trim_end_matches('/').to_owned(), Default::default());
        Arc::new(Projects { root, config, cluster, open, news, listening: AtomicUsize::new(0) })
    }

    /// Project `name`'s coordinator, opened (and its catalog restored) on first use. A new project
    /// answers once every listening node has joined it, or after a lease TTL: a run's preflight
    /// then sees the whole fleet.
    async fn get(&self, name: &str) -> Result<Coordinator> {
        if name.is_empty() || name.starts_with(['_', '.']) || name.contains(['/', '\\']) {
            return Err(Error::Invalid(format!("project name {name:?}")));
        }
        let mut open = self.open.lock().await;
        if let Some((c, _)) = open.get(name) {
            return Ok(c.clone());
        }
        let mut config = Config::at(&format!("{}/{name}", self.root)).await?;
        config.catalog = fg_store::snapshot::recover(config.catalog, &config.store).await?;
        let (store, catalog) = (config.store.clone(), config.catalog.clone());
        let c = Coordinator::open(store, catalog, self.config.clone()).await?;
        open.insert(name.to_owned(), (c.clone(), config));
        drop(open);
        let _ = self.news.send(name.to_owned());
        let deadline = tokio::time::Instant::now() + self.config.lease_ttl;
        while c.nodes() < self.listening.load(Relaxed) && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        Ok(c)
    }

    /// The catalogs and stores of the open projects, for snapshots.
    pub(crate) async fn configs(&self) -> Vec<(fg_store::catalog::Catalog, fg_store::objstore::Store)> {
        let open = self.open.lock().await;
        open.values().map(|(_, c)| (c.catalog.clone(), c.store.clone())).collect()
    }

    /// Serves client and node links until a listener fails.
    pub(crate) async fn serve(self: Arc<Self>, clients: Listener, nodes: Listener) -> Result<()> {
        let projects = self.clone();
        let nodes = tokio::spawn(async move {
            loop {
                let link = nodes.accept().await?;
                tokio::spawn(projects.clone().link(link, true));
            }
            #[allow(unreachable_code)]
            Ok::<(), Error>(())
        });
        let served = async {
            loop {
                let link = clients.accept().await?;
                tokio::spawn(self.clone().link(link, false));
            }
        };
        let out: Result<()> = served.await;
        nodes.abort();
        out
    }

    /// One link: the token check, then the coordinator its first stream names.
    async fn link(self: Arc<Self>, link: Link, node: bool) -> Result<()> {
        if let Err(why) = self.cluster.admit(&link, node).await {
            return Coordinator::refuse(&link, &why).await;
        }
        let Some(first) = link.accept().await else { return Ok(()) };
        let name = first.name().to_owned();
        if node && name == "projects" {
            return self.announce(first).await;
        }
        let Some(project) = name.strip_prefix("project/") else {
            first.fail(&format!("a cluster link starts with project/<name>, not {name}")).await;
            return Ok(());
        };
        let c = match project.is_empty() {
            true => self.cluster.clone(),
            false => match self.get(project).await {
                Ok(c) => c,
                Err(e) => return Ok(first.send(Msg::Failed(e.failure())).await?),
            },
        };
        first.send(Msg::Reply(Reply::Done)).await?;
        match node {
            true => c.serve_node(link).await,
            false => c.serve_client(link).await,
        }
    }

    /// The open projects, then each new one, to a node.
    async fn announce(&self, stream: Stream) -> Result<()> {
        struct Listening<'a>(&'a AtomicUsize);
        impl Drop for Listening<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Relaxed);
            }
        }
        self.listening.fetch_add(1, Relaxed);
        let _listening = Listening(&self.listening);
        loop {
            let mut news = self.news.subscribe();
            let names: Vec<String> = self.open.lock().await.keys().cloned().collect();
            for name in names {
                stream.send(Msg::Reply(Reply::Json(name))).await?;
            }
            loop {
                match news.recv().await {
                    Ok(name) => stream.send(Msg::Reply(Reply::Json(name))).await?,
                    Err(broadcast::error::RecvError::Lagged(_)) => break,
                    Err(broadcast::error::RecvError::Closed) => return Ok(()),
                }
            }
        }
    }
}

/// `fg node`: serves every project of the cluster at `addr`, each with a `Node` under `dir`.
pub(crate) async fn node(addr: &str, store: &str, dir: PathBuf, policy: Option<String>) -> Result<()> {
    let runtime = fg_model::Config::from_env(fg_model::Mode::Normal, |k| std::env::var(k).ok())?;
    let (_link, projects) = Link::dial_cluster(addr, "projects").await?;
    let mut served = tokio::task::JoinSet::new();
    let mut seen = std::collections::BTreeSet::new();
    while let Some(msg) = projects.recv().await? {
        let name = match msg {
            Msg::Reply(Reply::Json(name)) => name,
            Msg::Failed(f) => return Err(f.into()),
            _ => continue,
        };
        if !seen.insert(name.clone()) {
            continue;
        }
        let (addr, root, dir) =
            (addr.to_owned(), format!("{}/{name}", store.trim_end_matches('/')), dir.join(&name));
        let (policy, runtime) = (policy.clone(), runtime.clone());
        served.spawn(async move {
            let config = Config::at(&root).await?;
            let mut node = fg_node::NodeConfig::new(config.store, config.launchers, dir, runtime);
            node.policy = policy;
            let node = Arc::new(fg_node::Node::new(node)?);
            node.serve(fg_embed::dial_cluster(&addr, Some(&name)).await?).await
        });
    }
    // The server is gone: each project's link ends with it.
    while let Some(done) = served.join_next().await {
        if let Ok(Err(e)) = done {
            eprintln!("fg node: {e}");
        }
    }
    Ok(())
}
