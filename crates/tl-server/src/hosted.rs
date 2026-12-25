//! An independent owner, authority and worker set for each hosted project.
use super::{
    Ask, Authorized, Credential, Registry,
    identity::{Authority, Connection},
    local, session,
};
use std::{
    fs,
    net::SocketAddr,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tl_coord::Project;
use tl_core::{Error, Result, invalid, runtime};
mod assignment;
pub use assignment::leased_actor;
mod inventory;
mod peers;
mod placement;
mod pools;
mod query;
mod relay;
pub(crate) mod removal;
mod shuttle;
pub(crate) use pools::Pool;
use tl_job::{Capacity, JobPayload, QueryAssignment};
use tl_net::{Channel, Payload, PeerStream, Socket};
use tl_run::{Caller, StoreId};
use tl_storage::Provider;
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    task::JoinSet,
    time::timeout,
};

pub(crate) type Hosts = tl_core::Map<String, Hosted>;
pub(crate) struct Hosted {
    pub(crate) project: Project<Provider>,
    pub(crate) auth: Arc<Authority>,
    pub(crate) nodes: Arc<Nodes>,
    pub(crate) removal: Arc<removal::Purge>,
    _lock: fs::File,
}

impl Registry for Hosted {
    type Owner = Project<Provider>;
    fn authorize(
        &self,
        user: &Credential,
        store: &StoreId,
        ask: Ask<'_>,
    ) -> Result<Authorized<'_, Self::Owner>> {
        if store != self.project.store() {
            return Err(Error::PermissionDenied("hosted operation denied".into()));
        }
        let scope = Arc::new(self.auth.keys.admit(&user.0, ask)?.scope());
        Ok((&self.project, Caller { principal: user.0.clone(), store: store.clone(), scope, once: None }))
    }
}

impl Hosted {
    /// Whom a Workbench request comes from, if its token allows all of `needs`.
    pub(crate) fn visitor(&self, headers: &hyper::HeaderMap, needs: &[tl_api::Permission]) -> Option<Caller> {
        let user = self.auth.keys.sent(headers, session::http::foreign(headers)).ok()?;
        Some(self.authorize(&Credential(user), self.project.store(), Ask::Whole(needs)).ok()?.1)
    }
}

pub fn start(config: &Path, listen: Option<SocketAddr>, remote: bool) -> Result<()> {
    crate::owner_runtime()?.block_on(serve(config, listen, remote))
}

async fn serve(config: &Path, listen: Option<SocketAddr>, remote: bool) -> Result<()> {
    rustix::process::umask(rustix::fs::Mode::from_bits_truncate(0o077));
    let mut config = crate::identity::Config::read(config)?;
    if let Some(backup) = config.backup.take() {
        return crate::backup::run(config, backup, remote).await;
    }
    let listen = listen.unwrap_or(config.listen);
    if !listen.ip().is_loopback() && config.listen.ip().is_loopback() {
        return Err(invalid("configure the public listener in server.toml"));
    }
    let listener = TcpListener::bind(listen).await.map_err(runtime)?;
    let (relay, serve_relay) = relay::listener(config.relay_listen).await?;
    tokio::pin!(serve_relay);
    let mut hosts = Hosts::new();
    let shuttle = shuttle::Shuttle::default();
    for (name, mut auth) in config.registry()? {
        let root = auth.config.root.join("stores").join(&name);
        let repository = auth.config.root.join("repositories").join(&name);
        fs::create_dir_all(&root).map_err(runtime)?;
        let _lock = local::acquire(&root)?.ok_or_else(|| runtime("another owner holds this store"))?;
        let objects =
            || Ok(Provider::R2(Box::new(auth.config.objects(remote)?.ok_or_else(|| invalid("no bucket"))?)));
        removal::resume(&name, &root, objects, auth.config.postgres.as_ref()).await?;
        let (project, cleanup) = local::open_at(&root, remote, repository, Some(&mut auth)).await?;
        let auth = Arc::new(auth);
        project.init_sources()?;
        let url = auth.config.ui_url(listener.local_addr().map_err(runtime)?, &name);
        shuttle.register(project.store(), &auth)?;
        let nodes =
            Arc::new(Nodes(Mutex::default(), url, relay.clone(), shuttle.clone(), Default::default()));
        let project = project.with_cleanup(cleanup.map(|owner| {
            let workers = nodes.clone();
            owner.with_worker(Box::new(move |job| {
                let workers = workers.clone();
                Box::pin(async move { workers.maintenance(tl_stream::RemoteTask::Repack(job)).await })
            }))
        }));
        let probes = nodes.clone();
        let project = project.with_input_probe(move |uri, format| {
            let workers = probes.clone();
            Box::pin(async move { workers.maintenance(tl_stream::RemoteTask::Sample(uri, format)).await })
        });
        let project = placement::attach(project, nodes.clone(), auth.clone());
        let removal = removal::Purge::new(root);
        hosts.insert(name, Hosted { project, auth, nodes, removal, _lock });
    }
    let hosts = Arc::new(hosts);
    // Shared by all connections: an edit may resume on another one.
    let door = Arc::new(session::http::Hosted { hosts: hosts.clone(), parked: Default::default() });
    let auth = hosts.first_key_value().unwrap().1.auth.clone();
    eprintln!("listening on {}", listener.local_addr().map_err(runtime)?);
    let (shutdown, _) = watch::channel(());
    let mut sessions = JoinSet::new();
    let mut upkeep = JoinSet::new();
    for name in hosts.keys() {
        let (name, hosts) = (name.clone(), hosts.clone());
        upkeep.spawn(async move {
            let host = &hosts[&name];
            crate::upkeep::upkeep(&host.project, || host.removal.serving()).await;
        });
    }
    loop {
        tokio::select! {
            done = &mut serve_relay => return done,
            _ = tokio::signal::ctrl_c() => break,
            Some(done) = sessions.join_next() => { done.map_err(runtime)?; }
            socket = listener.accept(), if sessions.len() < 32 => {
                let (tcp, remote) = socket.map_err(runtime)?;
                let (auth, hosts, stop) = (auth.clone(), hosts.clone(), shutdown.subscribe());
                let door = door.clone();
                sessions.spawn(async move {
                    let Ok(Some((socket, connection, name, principal))) = auth.accept_project(tcp,Some(&hosts)).await else { return };
                    // A retired project answers only its Workbench listing and state.
                    let Some(host) = hosts.get(&name).filter(|h| h.removal.serving() || connection == Connection::Http) else { return };
                    match connection {
                        Connection::Http => session::ui::hosted(&door, socket, stop).await,
                        Connection::Node => {
                            if let Err(e) = host.nodes.join(socket, remote.ip(), &host.auth, &principal).await {
                                eprintln!("node session ended: {e}");
                            }
                        }
                        Connection::Session => {
                            let Ok(lanes) = tl_net::session(socket, &session::windows(false)) else { return };
                            let greeting = session::Greeting {
                                store: host.project.store().clone(),
                                payload_profile: None,
                                repository: None,
                                build: None,
                                local: None,
                            };
                            let hosted = Some((&*host.nodes, &host.auth));
                            session::serve(lanes, host, &Credential(principal), &host.auth.keys, greeting, hosted, stop).await;
                        }
                    }
                });
            }
        }
    }
    drop(shutdown);
    upkeep.shutdown().await;
    sessions.shutdown().await;
    Ok(())
}

type Lane = Channel<Payload>;
type CatalogPack = Option<(fs::File, u64)>;
/// A SQL assignment, its catalog file, the reply stream and, for a paged
/// input, the source of its later grant pages.
struct Work {
    id: String,
    assignment: Payload,
    pack: CatalogPack,
    reply: mpsc::Sender<Payload>,
    pages: Option<tl_pack::Pager>,
}

struct Session {
    lane: Lane,
    source: Option<tl_run::GitRevision>,
}
type Slot = Arc<tokio::sync::Mutex<Option<Session>>>;

struct Worker {
    pulse: tokio::sync::watch::Sender<tl_job::Heartbeat>,
    peer: peers::Peer,
    id: String,
    query: mpsc::Sender<Work>,
    limits: Capacity,
    usage: tl_run::NodeUsage,
    /// Coordinator clock, Unix ms, when the latest heartbeat was accepted.
    seen_ms: u64,
    slots: usize,
    trusted: bool,
    profiles: tl_core::Map<String, u32>,
    native: bool,
    compute: Vec<Slot>,
}

pub(super) struct Nodes(Mutex<Vec<Worker>>, String, Option<relay::Hub>, shuttle::Shuttle, tl_coord::Crowd);

impl Nodes {
    /// Who waits for a worker's slot.
    pub(super) fn crowd(&self) -> &tl_coord::Crowd {
        &self.4
    }

    pub(super) fn url(&self) -> String {
        self.1.clone()
    }

    async fn join(
        &self,
        socket: Socket,
        ip: std::net::IpAddr,
        auth: &Authority,
        principal: &str,
    ) -> Result<()> {
        let pools = &auth.config.worker;
        let mut windows = [session::windows(false)[0]; Capacity::NODE_STREAMS];
        windows[2] = tl_net::TUNNEL_WINDOW; // The peer lane.
        let mut lanes = tl_net::session(socket, &windows)?;
        let (jobs, beats) = (lanes.remove(1), lanes.remove(0));
        let peer = peers::Peer {
            ip,
            runs: Default::default(),
            relay: self.2.clone(),
            lane: Arc::new(tokio::sync::Mutex::new(lanes.remove(0))),
        };
        let heartbeat = || async {
            let frame = timeout(Duration::from_secs(10), beats.receive())
                .await
                .map_err(runtime)??
                .ok_or_else(|| runtime("node disconnected"))?;
            let Payload::Bytes(data) = &*frame else { return Err(invalid("invalid heartbeat")) };
            auth.keys.token(principal)?.require(tl_api::Permission::Workers, None)?;
            inventory::accept(data)
        };
        let (node, slots, usage, seen_ms) = heartbeat().await?;
        let slots = slots.ok_or_else(|| invalid("node already draining"))?;
        if slots > node.free.compute_slots() {
            return Err(invalid("invalid node capacity"));
        }
        let (profiles, trusted) = pools::select(pools, ip, &node);
        if !pools.is_empty() && profiles.is_empty() {
            return Err(invalid("no eligible worker pool"));
        }
        let native =
            node.can_build_rust && node.abi == tl_job::RustSource::ABI && node.free.ram_bytes >= 1536 << 20;
        let compute: Vec<_> = lanes
            .into_iter()
            .map(|lane| Arc::new(tokio::sync::Mutex::new(Some(Session { lane, source: None }))))
            .collect();
        let (tx, mut rx) = mpsc::channel(1);
        let id = crate::identity::token()?;
        self.0.lock().unwrap().push(Worker {
            // Hold the lane until the final heartbeat has acknowledged drain.
            // Dropping it with placement would cancel the joined session early.
            peer: peer.clone(),
            pulse: tokio::sync::watch::channel(node.clone()).0,
            id: id.clone(),
            query: tx,
            limits: node.free.clone(),
            usage,
            seen_ms,
            slots,
            trusted,
            profiles,
            native,
            compute: compute.clone(),
        });
        let monitor = async {
            loop {
                beats.send(peer.ack()?).await?;
                let (next, change, usage, seen_ms) = heartbeat().await?;
                if next.worker != node.worker
                    || next.region != node.region
                    || next.labels != node.labels
                    || next.peer_addr != node.peer_addr
                    || next.abi != node.abi
                    || next.can_build_rust != node.can_build_rust
                    || next.free.cpu_millis > node.free.cpu_millis
                    || next.free.ram_bytes > node.free.ram_bytes
                    || next.free.disk_bytes > node.free.disk_bytes
                    || next.free.gpu_millis > node.free.gpu_millis
                    || next.free.vram_bytes > node.free.vram_bytes
                    || change.is_some_and(|s| s > node.free.compute_slots())
                {
                    return Err(invalid("node identity changed"));
                }
                let Some(slots) = change else {
                    break;
                };
                if let Some(worker) = self.0.lock().unwrap().iter_mut().find(|w| w.id == id) {
                    worker.pulse.send_replace(next);
                    worker.slots = slots;
                    worker.usage = usage;
                    worker.seen_ms = seen_ms;
                }
            }
            // Remove placement first. Every active lease holds the query sender,
            // so its receiver reaches EOF only after compute and SQL have drained.
            self.0.lock().unwrap().retain(|w| w.id != id);
            std::future::pending::<Result<()>>().await
        };
        let dispatch = async {
            while let Some(Work { id, assignment, pack, reply, pages }) = rx.recv().await {
                jobs.send(assignment).await?;
                let mut cancelled = false;
                if let Some((file, length)) = pack {
                    tokio::select! {
                        _ = reply.closed() => {
                            jobs.send(Payload::Bytes(Default::default())).await?;
                            cancelled = true;
                        }
                        sent = assignment::send_pack(&jobs, file, length) => sent?,
                    }
                }
                loop {
                    let frame = tokio::select! {
                        _ = reply.closed(), if !cancelled => {
                            jobs.send(Payload::Bytes(Default::default())).await?;
                            cancelled = true;
                            continue;
                        }
                        frame = jobs.receive() => frame?.ok_or_else(|| runtime("lost SQL node"))?,
                    };
                    let Payload::Bytes(data) = &*frame else { return Err(invalid("invalid reply")) };
                    if let Some(request) = data.strip_prefix(b"G") {
                        let pager = pages.as_ref().ok_or_else(|| invalid("unexpected SQL page request"))?;
                        let (root, start): (tl_core::Hash, u64) = serde_json::from_slice(request)
                            .map_err(|_| invalid("invalid SQL page request"))?;
                        // The page future is 'static; a task keeps this loop's
                        // borrows out of its Send bound.
                        let page = tokio::spawn(pager(root, start)).await.map_err(runtime)?;
                        let page = serde_json::to_vec(&page).map_err(runtime)?;
                        jobs.send(Payload::Bytes(page.into())).await?;
                        continue;
                    }
                    let terminal = data.first() != Some(&0);
                    if terminal {
                        let (op, _): (String, Result<()>) = serde_json::from_slice(data).map_err(runtime)?;
                        if op != id {
                            return Err(invalid("stale SQL completion"));
                        }
                    }
                    let _ = reply.send(Payload::Bytes(data.clone())).await;
                    if terminal {
                        break;
                    }
                }
            }
            Ok(())
        };
        let result = tokio::select! {
            result = monitor => result,
            result = dispatch => result,
        };
        self.0.lock().unwrap().retain(|w| w.id != id);
        result?;
        beats.send(Payload::Bytes(Default::default())).await?;
        let _ = timeout(Duration::from_secs(3), beats.receive()).await;
        Ok(())
    }
}
