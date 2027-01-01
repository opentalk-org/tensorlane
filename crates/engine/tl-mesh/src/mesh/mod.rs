//! `PeerMesh`: this node's side of the cluster.
mod client;
mod commits;
mod consume;
mod locality;
mod members;
mod produce;
mod protocol;
mod serve;
mod shuffle;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::join_all;
use tl_core::{Result, invalid};
use tl_objects::Objects;
use tl_refs::{RefKeys, Refs};
use tl_storage::{PeerFetcher, Storage};
use tl_types::{
    Extent, PackId, PackReceipt, PeerId, PeerInfo, RunRecord, RunStatus, WorkUnit, decode_cbor, encode_cbor,
};
use tokio::sync::Notify;
use tokio::task::JoinSet;

use self::commits::Commits;
use self::locality::Locality;
use self::members::{Members, rendezvous};
use self::protocol::{Reply, Request};
use self::shuffle::Shuffles;
use crate::credit::{Credit, CreditWindow};
use crate::spool::Overflow;
use crate::wire::{
    Links, PeerIdentity, PeerListener, RelayAddr, Tls, dial_reverse, drain, listen, quic_endpoint, serve,
};
use crate::{BatchCommitRequest, BatchCommitResult, FrameStream, Mesh, MeshConfig, PeerService, StreamFrame};

pub(crate) use locality::pack_of;
pub(crate) use members::{now_ms, write_ref};
pub use produce::ShuffleProducer;
pub use shuffle::ShuffleSpec;

/// A cancel request that takes longer falls back to the run's ref, within the promised two seconds.
const CANCEL: Duration = Duration::from_millis(1500);
const CALL: Duration = Duration::from_secs(5);
/// A batcher may have to wait for the store several times.
const PUBLISH: Duration = Duration::from_secs(20);
const MAX_REDIAL_DELAY: Duration = Duration::from_secs(2);
/// Writers of a run's ref are few: its owner once per heartbeat, and whoever cancels.
const CANCEL_ATTEMPTS: u32 = 6;
const CANCEL_BACKOFF: Duration = Duration::from_millis(5);

/// Settings of one node.
pub struct PeerMeshConfig {
    pub mesh: MeshConfig,
    /// Must be for `mesh.peer_id`.
    pub identity: PeerIdentity,
    /// Wait at this relay for peers that cannot connect to this one, and use it to reach peers that this
    /// one cannot connect to. A node without a reachable address advertises the relay's.
    pub relay: Option<RelayAddr>,
    /// More than one helps where a single TCP connection cannot fill the link.
    pub connections_per_peer: usize,
    /// What may be in flight to this node per opened shuffle or fetch.
    pub window: Credit,
    /// RAM and overflow of each shuffle that this node produces.
    pub spool_ram: Credit,
    pub spool_overflow: Overflow,
}

/// Cluster membership, streams between peers and commit batching. Dropping it stops serving.
pub struct PeerMesh {
    node: Arc<Node>,
    tls: Arc<Tls>,
    tasks: Mutex<JoinSet<()>>,
}

/// What a node serves to its peers.
#[derive(Clone)]
struct Handlers {
    service: Arc<dyn PeerService>,
    storage: Arc<dyn Storage>,
}

struct Node {
    config: MeshConfig,
    /// Tells this start of the peer from earlier ones.
    incarnation: u64,
    window: Credit,
    links: Links,
    refs: Arc<dyn Refs>,
    members: Members,
    /// Peers that are being sent a heartbeat, with the next (self, target) pair to send.
    beating: Mutex<HashMap<PeerId, Option<(PeerInfo, PeerInfo)>>>,
    packs: Mutex<Locality>,
    packs_changed: Notify,
    shuffles: Shuffles,
    commits: Arc<Commits>,
    handlers: RwLock<Option<Handlers>>,
}

impl PeerMesh {
    /// The peers as the refs name them now, also those that joined a moment ago.
    pub async fn peers_now(&self) -> Result<Vec<PeerInfo>> {
        self.node.members.now().await
    }

    /// Accept peers on `listener`. Their requests fail until `serve`.
    pub fn start(
        config: PeerMeshConfig,
        listener: PeerListener,
        refs: Arc<dyn Refs>,
        objects: Arc<dyn Objects>,
    ) -> Result<Self> {
        let PeerMeshConfig { mesh, identity, relay, connections_per_peer, window, spool_ram, spool_overflow } =
            config;
        if identity.peer_id != mesh.peer_id {
            return Err(invalid("the peer identity is for another peer"));
        }
        CreditWindow::new(window)?;
        CreditWindow::new(spool_ram)?;
        let tls = Arc::new(Tls::new(identity)?);
        let PeerListener { tcp, udp, .. } = listener;
        let quic = quic_endpoint(&tls, udp)?;
        let heartbeat = Duration::from_millis(mesh.heartbeat_interval_ms);
        let links =
            Links::new(tls.clone(), quic.clone(), mesh.region.clone(), relay.clone(), connections_per_peer);
        let started = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |time| time.as_nanos() as u64);
        let node = Arc::new(Node {
            incarnation: started.max(1),
            window,
            links,
            members: Members::new(refs.clone(), heartbeat, mesh.stale_owner_ms),
            beating: Mutex::default(),
            refs: refs.clone(),
            packs: Mutex::default(),
            packs_changed: Notify::new(),
            shuffles: Shuffles::new(spool_ram, spool_overflow),
            commits: Arc::new(Commits::new(objects, refs)),
            handlers: RwLock::default(),
            config: mesh,
        });
        let mut tasks = JoinSet::new();
        tasks.spawn(listen(tls.clone(), tcp, Some(quic), node.clone()));
        tasks.spawn(node.clone().announce_packs());
        if let Some(relay) = relay {
            tasks.spawn(wait_at_relay(tls.clone(), relay, node.clone()));
        }
        Ok(Self { node, tls, tasks: Mutex::new(tasks) })
    }

    /// Use another certificate of this peer from now on, such as before the one so far expires.
    pub fn renew(&self, identity: &PeerIdentity) -> Result<()> {
        self.tls.renew(identity)
    }

    /// Start answering peers. `storage` serves the packs that `advertise_pack` names. It may read through
    /// this mesh: a read on behalf of a peer never asks other peers.
    pub fn serve(&self, service: Arc<dyn PeerService>, storage: Arc<dyn Storage>) {
        *self.node.handlers.write().unwrap_or_else(PoisonError::into_inner) =
            Some(Handlers { service, storage });
    }

    /// Leave the cluster and stop serving. Peers stop using this node at their next membership refresh.
    pub async fn leave(&self) -> Result<()> {
        self.tasks.lock().unwrap_or_else(PoisonError::into_inner).abort_all();
        *self.node.handlers.write().unwrap_or_else(PoisonError::into_inner) = None;
        self.node.members.withdraw(&self.node.config.peer_id, self.node.incarnation).await
    }

    /// Prepare a shuffle or fan-out. Its producers and consumers all call this with the same `spec`.
    pub fn declare_shuffle(&self, run_id: &str, stage: &str, spec: ShuffleSpec) -> Result<()> {
        self.node.shuffles.declare(&self.node.config.peer_id, run_id, stage, spec)
    }

    /// Produce the output of this peer for a declared stage. A later attempt replaces everything that an
    /// earlier one pushed: consumers that read a part of it get an error, and never rows of both.
    pub fn produce_shuffle(&self, run_id: &str, stage: &str, attempt: u32) -> Result<ShuffleProducer> {
        ShuffleProducer::start(self.node.clone(), run_id, stage, attempt)
    }

    /// `open_shuffle` for one of several consumers that each read all payloads.
    pub fn open_shuffle_as(
        &self,
        consumer: u32,
        run_id: &str,
        stage: &str,
        partition: u32,
    ) -> Result<FrameStream> {
        consume::open(&self.node, consumer, run_id, stage, partition)
    }

    /// Drop the shuffles of a finished or cancelled run. Open streams fail.
    pub fn close_run(&self, run_id: &str) {
        self.node.shuffles.close(run_id);
    }

    /// Report finished work to the peer that owns the run.
    pub async fn send_receipt(&self, owner: &str, receipt: PackReceipt) -> Result<()> {
        if let Some(service) = self.node.local(owner)? {
            return service.receipt(owner, receipt).await;
        }
        let run_id = receipt.run_id.clone();
        self.node.ask(owner, &run_id, Request::Receipt(Box::new(receipt)), CALL).await.map(drop)
    }

    /// Tell the owner of a run that a unit failed here as a whole, so that it can be tried elsewhere.
    pub async fn send_failure(&self, owner: &str, unit: WorkUnit, error: tl_core::Error) -> Result<()> {
        if let Some(service) = self.node.local(owner)? {
            return service.unit_failed(owner, unit, error).await;
        }
        let run_id = unit.run_id.clone();
        let request = Request::UnitFailed(Box::new(unit), error);
        self.node.ask(owner, &run_id, request, CALL).await.map(drop)
    }

    /// Time since `peer` last sent anything, or `None` if it never did. A worker aborts the units of an
    /// owner that is silent for too long.
    pub fn silent_for(&self, peer: &str) -> Option<Duration> {
        self.node.members.silent_for(peer)
    }

    /// Connections that this node has authenticated so far. Streams on an existing one do not count.
    pub fn handshakes(&self) -> u64 {
        self.node.links.handshakes()
    }
}

impl Node {
    fn beating(&self) -> MutexGuard<'_, HashMap<PeerId, Option<(PeerInfo, PeerInfo)>>> {
        self.beating.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn packs(&self) -> MutexGuard<'_, Locality> {
        self.packs.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn advertise(&self, scope: Option<&str>, pack_id: PackId) {
        if self.packs().add_own(&self.config.peer_id, pack_id, scope) {
            self.packs_changed.notify_one();
        }
    }

    fn handlers(&self) -> Result<Handlers> {
        let handlers = self.handlers.read().unwrap_or_else(PoisonError::into_inner);
        handlers.clone().ok_or_else(|| tl_core::runtime("this peer is not serving"))
    }

    /// The service of this node if it is `peer`. Work that stays here does not pass through a socket.
    fn local(&self, peer: &str) -> Result<Option<Arc<dyn PeerService>>> {
        if peer == self.config.peer_id { Ok(Some(self.handlers()?.service)) } else { Ok(None) }
    }
}

/// Keep a connection to the relay on which it can open streams.
async fn wait_at_relay(tls: Arc<Tls>, relay: RelayAddr, node: Arc<Node>) {
    let mut delay = Duration::from_millis(50);
    // Requests that outlive their connection must not keep this peer away from the relay.
    let mut finishing = JoinSet::new();
    loop {
        while finishing.try_join_next().is_some() {}
        if let Ok(Ok(incoming)) =
            tokio::time::timeout(CALL, dial_reverse(&tls, &relay.peer_id, &relay.addr)).await
        {
            delay = Duration::from_millis(50);
            finishing.spawn(drain(serve(incoming, None, node.clone()).await));
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(MAX_REDIAL_DELAY);
    }
}

/// Peers are not trusted with content: this checks only the length of a body. `KernelStorage`, the only caller,
/// compares its BLAKE3 hash with the extent and reads the store if they differ. Nobody else may use what
/// `fetch` returns without the same check.
#[async_trait]
impl PeerFetcher for PeerMesh {
    async fn fetch(&self, extents: &[Extent]) -> Result<Vec<Option<Bytes>>> {
        Ok(self.node.fetch(extents).await)
    }
}

#[async_trait]
impl Mesh for PeerMesh {
    fn peer_id(&self) -> &str {
        &self.node.config.peer_id
    }

    async fn peers(&self) -> Result<Vec<PeerInfo>> {
        self.node.members.live().await
    }

    async fn peer_for_branch(&self, branch: &str) -> Result<Option<PeerInfo>> {
        Ok(rendezvous(self.node.members.live().await?, branch))
    }

    async fn heartbeat(&self, info: &PeerInfo) -> Result<()> {
        if info.peer_id != self.node.config.peer_id {
            return Err(invalid("a peer can only announce itself"));
        }
        let info = PeerInfo { incarnation: self.node.incarnation, ..info.clone() };
        self.node.heartbeat(info).await
    }

    async fn dispatch(&self, peer: &str, unit: WorkUnit) -> Result<()> {
        if let Some(service) = self.node.local(peer)? {
            return service.dispatch(peer, unit).await;
        }
        let run_id = unit.run_id.clone();
        self.node.ask(peer, &run_id, Request::Dispatch(Box::new(unit)), CALL).await.map(drop)
    }

    /// Ask the peer at `owner_addr`. Unless it stopped the run, set `cancel_requested` in the run's ref, which
    /// reaches whoever owns the run now.
    async fn cancel_remote(&self, owner_addr: &str, run_id: &str) -> Result<bool> {
        let mut peers = self.node.members.live().await?;
        // Peers behind one relay share its address, so each of them may be the owner.
        peers.retain(|peer| peer.addr == owner_addr);
        let ask = |peer: PeerInfo| async move {
            if let Some(service) = self.node.local(&peer.peer_id)? {
                return service.cancel(self.peer_id(), run_id).await;
            }
            match self.node.ask(&peer.peer_id, run_id, Request::Cancel, CANCEL).await? {
                Reply::Cancelled(active) => Ok(active),
                _ => Err(tl_core::runtime("the peer sent something else")),
            }
        };
        let asked = join_all(peers.into_iter().map(ask)).await;
        if asked.iter().any(|reply| matches!(reply, Ok(true))) {
            return Ok(true);
        }
        let key = RefKeys::run(run_id);
        for attempt in 0..CANCEL_ATTEMPTS {
            let state = self.node.refs.get(&key).await?;
            let Some(body) = &state.body else { return Ok(false) };
            let mut record: RunRecord = decode_cbor(body).map_err(|e| e.context(&key))?;
            if record.cancel_requested {
                return Ok(true);
            }
            if !matches!(record.status, RunStatus::Active | RunStatus::Cancelling) {
                return Ok(false);
            }
            record.cancel_requested = true;
            let body = encode_cbor(&record)?.into();
            if self.node.refs.cas(&key, state.token.as_ref(), Some(body)).await? {
                return Ok(true);
            }
            tokio::time::sleep(CANCEL_BACKOFF * 2_u32.pow(attempt)).await;
        }
        Err(tl_core::runtime(format!("{key} keeps changing")))
    }

    async fn open_shuffle(&self, run_id: &str, stage: &str, partition: u32) -> Result<FrameStream> {
        self.open_shuffle_as(0, run_id, stage, partition)
    }

    async fn push_shuffle(&self, run_id: &str, frame: StreamFrame) -> Result<()> {
        self.node.shuffles.push(run_id, frame).await
    }

    async fn submit_branch_commit(&self, req: BatchCommitRequest) -> Result<BatchCommitResult> {
        self.node.submit(req).await
    }

    async fn advertise_pack(&self, pack_id: PackId) -> Result<()> {
        self.node.advertise(None, pack_id);
        Ok(())
    }

    async fn advertise_pack_in(&self, scope: &str, pack_id: PackId) -> Result<()> {
        self.node.advertise(Some(scope), pack_id);
        Ok(())
    }

    async fn locate_pack(&self, pack_id: PackId) -> Result<Vec<PeerId>> {
        Ok(self.node.packs().holders(pack_id))
    }
}
