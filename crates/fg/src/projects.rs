//! Several projects on one `fg server`, and `fg node` serving each of them.
//!
//! Each project has its own coordinator over its own store root (`root_of`), with its catalog and
//! snapshots, as a local project has. A client's project is in its token's organization. The cluster's own coordinator, over `<store>` itself, holds
//! the tokens and stores. A link's first stream routes it:
//!
//! - `project/<name>` (clients; nodes give the key `<org>/<name>` or `<name>`): the link goes to
//!   that project's coordinator, opened on first use; an empty name means the cluster's own. The server answers `Reply::Done` first.
//! - `projects` (nodes): the keys of the open projects, then each one as it opens. A node serves
//!   each project over a link of its own, with a `Node` whose directory is `<dir>/<project>`.
//!
//! Every TCP link passes the cluster's token check before it is routed.

use fg_coordinator::Coordinator;
use fg_embed::Config;
use fg_link::{Link, Listener, Stream};
use fg_model::fleet::Project;
use fg_model::record::Query;
use fg_model::wire::{Msg, Reply};
use fg_model::{Error, Result};
use fg_store::catalog::Catalog;
use fg_store::serve::LOCAL_ORG;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use tokio::sync::broadcast;

/// Opened projects that a node may not have heard of yet; one that falls behind hears them all.
const NEWS: usize = 64;

pub(crate) struct Projects {
    root: String,
    /// The cluster's catalog: tokens, stores and the `projects` rows.
    catalog: Catalog,
    config: fg_coordinator::Config,
    /// The cluster's own coordinator: tokens and stores.
    pub(crate) cluster: Coordinator,
    open: tokio::sync::Mutex<BTreeMap<String, (Coordinator, Config)>>,
    news: broadcast::Sender<String>,
    /// Nodes listening for news: a new project waits for them to join before it answers.
    listening: AtomicUsize,
    ca: crate::tls::Ca,
    /// The address join URIs name: the node listener's.
    joins: String,
    /// The common names of the node certificates this server issued, while their nodes listen,
    /// and the token each node joined with: a node presenting one joins projects without a token.
    issued: std::sync::Mutex<std::collections::HashMap<String, Option<String>>>,
}

impl Projects {
    pub(crate) fn new(
        (root, catalog): (&str, Catalog),
        config: fg_coordinator::Config,
        cluster: Coordinator,
        (ca, joins): (crate::tls::Ca, String),
    ) -> Arc<Projects> {
        let (news, _) = broadcast::channel(NEWS);
        let (root, open, listening) =
            (root.trim_end_matches('/').to_owned(), Default::default(), AtomicUsize::new(0));
        let issued = Default::default();
        Arc::new(Projects { root, catalog, config, cluster, open, news, listening, ca, joins, issued })
    }

    /// Project `key`'s coordinator (`key_of`), opened (its catalog restored, then snapshot) on first use. A
    /// new project answers once every listening node has joined it, or after a lease TTL: a run's
    /// preflight then sees the whole fleet.
    async fn get(self: &Arc<Self>, key: &str) -> Result<Coordinator> {
        let mut open = self.open.lock().await;
        if let Some((c, _)) = open.get(key) {
            return Ok(c.clone());
        }
        let root = root_of(&self.root, key)?;
        let mut config = Config::at(&root).await?;
        config.catalog = fg_store::snapshot::recover(config.catalog, &config.store).await?;
        self.list(key, &root, &config.catalog).await?;
        let (store, catalog) = (config.store.clone(), config.catalog.clone());
        let c = Coordinator::open(store.clone(), catalog.clone(), self.config.clone()).await?;
        c.set_projects(self.clone());
        open.insert(key.to_owned(), (c.clone(), config));
        drop(open);
        crate::snapshots(vec![(catalog, store)]).await; // a catalog snapshots as it opens
        let _ = self.news.send(key.to_owned());
        c.hellos(self.listening.load(Relaxed), tokio::time::Instant::now() + self.config.lease_ttl).await;
        Ok(c)
    }

    /// Records project `key` at `root` in the cluster's catalog (`fg.projects`) and its organization
    /// in its own (`fg_store::serve::org`), once.
    async fn list(&self, key: &str, root: &str, own: &Catalog) -> Result<()> {
        let (org, name) = key.split_once('/').unwrap_or((LOCAL_ORG, key));
        let (filter, binds) = (Some("org = ? AND name = ?".to_owned()), vec![org.into(), name.into()]);
        let listed = self.catalog.rows::<Project>(Query { filter, binds, ..Default::default() }).await?;
        let row = match listed.into_iter().next() {
            Some(row) => row,
            None => {
                let id = self.catalog.reserve("projects", 1).await?.start as i64;
                let created = fg_coordinator::jobs::now();
                let (org, name, store) = (org.into(), name.into(), root.into());
                let row = Project { id, org, name, store, created, opened: None };
                self.catalog.put(std::slice::from_ref(&row)).await?;
                row
            }
        };
        own.put(&[row]).await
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
        let issued = link.peer().cert.is_some_and(|cn| self.issued.lock().unwrap().contains_key(&cn));
        let grant = match issued && node {
            true => None,
            false => match self.cluster.admit(&link, node).await {
                Ok(grant) => grant,
                Err(why) => return Coordinator::refuse(&link, &why).await,
            },
        };
        let Some(first) = link.accept().await else { return Ok(()) };
        let name = first.name().to_owned();
        if node && name == "projects" {
            let ip = link.peer().addr.rsplit_once(':').map(|a| a.0.trim_matches(['[', ']']).to_owned());
            return self.announce(first, ip.unwrap_or_default(), grant.map(|g| g.id)).await;
        }
        let Some(project) = name.strip_prefix("project/") else {
            first.fail(&format!("a cluster link starts with project/<name>, not {name}")).await;
            return Ok(());
        };
        // A node names a project by its key; a client by its name, in its token's organization.
        if !node && project.contains('/') {
            let e = Error::Invalid(format!("project name {project:?}"));
            return Ok(first.send(Msg::Failed(e.failure())).await?);
        }
        let org = grant.as_ref().and_then(|g| g.org.clone()).filter(|_| !node);
        let key = org.map_or_else(|| project.to_owned(), |org| format!("{org}/{project}"));
        let c = match project.is_empty() {
            true => self.cluster.clone(),
            false => match self.get(&key).await {
                Ok(c) => c,
                Err(e) => return Ok(first.send(Msg::Failed(e.failure())).await?),
            },
        };
        first.send(Msg::Reply(Reply::Done)).await?;
        match node {
            true => c.serve_node(link).await,
            false => c.serve_client(link, Some(grant.unwrap_or_else(local))).await,
        }
    }

    /// The node's data port identity at `ip`, then the open projects and each new one, to a node.
    async fn announce(&self, stream: Stream, ip: String, token: Option<String>) -> Result<()> {
        use std::hash::BuildHasher;
        let nonce = std::collections::hash_map::RandomState::new().hash_one(std::time::Instant::now());
        let cn = format!("fg-node-{nonce:016x}");
        let (cert, key) = self.ca.issue(vec![ip.clone()], &cn)?;
        self.issued.lock().unwrap().insert(cn.clone(), token);
        stream
            .send(Msg::Reply(Reply::Json(
                crate::tls::Identity { ip, cert, key, store: self.root.clone() }.to_json(),
            )))
            .await?;
        struct Listening<'a>(&'a Projects, String);
        impl Drop for Listening<'_> {
            fn drop(&mut self) {
                self.0.listening.fetch_sub(1, Relaxed);
                self.0.issued.lock().unwrap().remove(&self.1);
            }
        }
        self.listening.fetch_add(1, Relaxed);
        let _listening = Listening(self, cn);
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

/// The grant of a link to a cluster with no tokens: everything, as a local project.
fn local() -> fg_store::auth::Grant {
    let owner = fg_model::rpc::TokenKind::Owner;
    fg_store::auth::Grant { id: "local".into(), kind: owner, org: None, hosts: vec![], policy: None }
}

impl std::fmt::Debug for Projects {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Projects").field("root", &self.root).finish()
    }
}

impl fg_store::serve::Fleet for Projects {
    fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// A cluster with tokens gets the new node a node token of its own; one without admits any.
    fn join(&self) -> futures::future::BoxFuture<'_, Result<String>> {
        Box::pin(async move {
            let tokens = self.catalog.rows::<fg_model::fleet::Token>(Default::default()).await?;
            let token = match tokens.is_empty() {
                true => None,
                false => {
                    let kind = fg_model::rpc::TokenKind::Node;
                    let mint =
                        fg_model::rpc::Rpc::TokenCreate { kind, org: None, hosts: vec![], policy: None };
                    match self
                        .cluster
                        .control(mint, vec![])
                        .await
                        .map_err(|e| Error::Failed(e.to_string()))?
                    {
                        fg_coordinator::ControlAnswer { reply: Reply::Token { secret, .. }, .. } => {
                            Some(secret)
                        }
                        other => return Err(Error::Failed(format!("a node token, not {:?}", other.reply))),
                    }
                }
            };
            Ok(crate::tls::Join { token, addr: self.joins.clone(), pin: self.ca.pin()? }.to_uri())
        })
    }

    /// Its certificate no longer admits the node, and the token it joined with is revoked unless
    /// another node joined with it too.
    fn forget<'a>(&'a self, cert: &'a str) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let token = {
                let mut issued = self.issued.lock().unwrap();
                let token = issued.remove(cert).flatten();
                token.filter(|t| !issued.values().any(|o| o.as_ref() == Some(t)))
            };
            let Some(id) = token else { return Ok(()) };
            match self.cluster.control(fg_model::rpc::Rpc::TokenRevoke { id }, vec![]).await {
                Ok(_) => Ok(()),
                Err(e) => Err(Error::Failed(e.to_string())),
            }
        })
    }

    fn project<'a>(
        &'a self,
        org: &'a str,
        name: &'a str,
    ) -> futures::future::BoxFuture<'a, Result<Option<(fg_store::objstore::Store, Catalog)>>> {
        Box::pin(async move {
            let (filter, binds) = (Some("org = ? AND name = ?".to_owned()), vec![org.into(), name.into()]);
            let q = Query { filter, binds, ..Default::default() };
            let Some(row) = self.catalog.rows::<Project>(q).await?.pop() else { return Ok(None) };
            let key = if org == LOCAL_ORG { name.to_owned() } else { format!("{org}/{name}") };
            if let Some((_, c)) = self.open.lock().await.get(&key) {
                return Ok(Some((c.store.clone(), c.catalog.clone())));
            }
            let config = Config::at(&row.store).await?;
            Ok(Some((config.store, config.catalog)))
        })
    }

    fn remove<'a>(&'a self, org: &'a str, name: &'a str) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let (filter, binds) = (Some("org = ? AND name = ?".to_owned()), vec![org.into(), name.into()]);
            let q = Query { filter, binds, ..Default::default() };
            let Some(row) = self.catalog.rows::<Project>(q.clone()).await?.pop() else {
                return Err(Error::NotFound(format!("project {name:?}")));
            };
            self.catalog.delete::<Project>(q).await?;
            let key = if org == LOCAL_ORG { name.to_owned() } else { format!("{org}/{name}") };
            let open = self.open.lock().await.remove(&key);
            // After the reply: the coordinator stops, then its store's objects go.
            tokio::spawn(async move {
                if let Some((c, _)) = open {
                    let _ = c.shutdown().await;
                }
                let _ = fg_store::placement::remove_all(&row.store).await;
            });
            Ok(())
        })
    }
}

/// A link to project `key` of the cluster at `addr`, presenting the node's issued certificate.
async fn join_project(addr: &str, key: &str, tls: fg_link::Tls) -> Result<Link> {
    let link = Link::dial_tcp(addr, tls).await?;
    let first = link.open(&format!("project/{key}")).await?;
    first.send(Msg::Mark(fg_model::wire::Mark::End)).await?;
    match first.recv().await? {
        Some(Msg::Reply(_)) => Ok(link),
        Some(Msg::Failed(f)) => Err(f.into()),
        other => Err(Error::Failed(format!("cluster {addr}: project {key} answered {other:?}"))),
    }
}

/// The store root of project `key` under the cluster's `store`: `<store>/<project>` for a project
/// of no organization, `<store>/_org/<org>/<project>` for `<org>/<project>`.
fn root_of(store: &str, key: &str) -> Result<String> {
    let bad = |s: &str| s.is_empty() || s.starts_with(['_', '.']) || s.contains(['/', '\\']);
    let (org, name) = key.split_once('/').map_or((None, key), |(o, n)| (Some(o), n));
    if bad(name) || org.is_some_and(bad) {
        return Err(Error::Invalid(format!("project name {key:?}")));
    }
    let store = store.trim_end_matches('/');
    Ok(org.map_or_else(|| format!("{store}/{name}"), |org| format!("{store}/_org/{org}/{name}")))
}

/// `fg node`: serves every project of the cluster at `addr`, each with a `Node` under `dir`. A
/// project whose link ends is joined again while the cluster still lists projects (one that fails
/// is reported and left); the node exits when the server is gone or a project drains it. A
/// `hand` node (`fg worker start NAME`) keeps a worker NAME up and takes only NAME's leases.
pub(crate) async fn node(
    (addr, cluster): (&str, fg_link::Tls),
    store: Option<String>,
    dir: PathBuf,
    policy: Option<String>,
    hand: Option<String>,
) -> Result<()> {
    let runtime = fg_model::Config::from_env(fg_model::Mode::Normal, |k| std::env::var(k).ok())?;
    let link = Link::dial_tcp(addr, cluster.clone()).await?;
    let projects = link.open("projects").await?;
    projects.send(Msg::Mark(fg_model::wire::Mark::End)).await?;
    let identity = match projects.recv().await? {
        Some(Msg::Reply(Reply::Json(text))) => crate::tls::Identity::from_json(&text)?,
        Some(Msg::Failed(f)) => return Err(f.into()),
        other => return Err(Error::Failed(format!("cluster {addr}: no node identity, got {other:?}"))),
    };
    let data = (format!("{}:0", identity.ip), identity.tls(cluster.ca));
    let store = store.unwrap_or(identity.store);
    let mut served = tokio::task::JoinSet::new();
    let join = |served: &mut tokio::task::JoinSet<(String, Result<bool>)>, name: String| {
        let (addr, root) = (addr.to_owned(), root_of(&store, &name));
        let (dir, policy, runtime, data) = (dir.join(&name), policy.clone(), runtime.clone(), data.clone());
        let hand = hand.clone();
        served.spawn(async move {
            let serve = async {
                let config = Config::at(&root?).await?;
                let mut node = fg_node::NodeConfig::new(config.store, config.launchers, dir, runtime);
                node.guard = fg_node::Guard::node(policy.as_deref())?;
                node.labels.extend(hand.iter().map(|h| format!("worker:{h}")));
                let node = Arc::new(fg_node::Node::new(node)?);
                if let Some(h) = &hand {
                    node.keep_worker("python", h).await?;
                }
                // Peers reach this project's node on a data port of its own.
                let peers =
                    tokio::spawn(node.clone().serve_data(Listener::bind_tcp(&data.0, data.1.clone()).await?));
                let served = node.clone().serve(join_project(&addr, &name, data.1.clone()).await?).await;
                peers.abort();
                served.map(|()| node.stopped())
            };
            let out = serve.await;
            (name, out)
        });
    };
    let mut joined = std::collections::BTreeSet::new();
    loop {
        tokio::select! {
            msg = projects.recv() => match msg? {
                Some(Msg::Reply(Reply::Json(name))) if joined.insert(name.clone()) => join(&mut served, name),
                Some(Msg::Failed(f)) => return Err(f.into()),
                Some(_) => {}
                None => return Ok(()),
            },
            Some(Ok((name, out))) = served.join_next() => match out {
                Ok(true) => return Ok(()), // drained
                Ok(false) => join(&mut served, name),
                Err(e) => eprintln!("fg node: project {name}: {e}"),
            },
        }
    }
}
