//! A cluster on loopback. Its nodes share a store on disk.
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use serde::de::value::StrDeserializer;
use tempfile::TempDir;
use tl_core::{Error, Result};
use tl_mesh::{
    BatchCommitRequest, BatchCommitResult, Credit, Mesh, MeshConfig, Overflow, PayloadRef, PeerIdentity,
    PeerListener, PeerMesh, PeerMeshConfig, PeerService, RelayAddr, StreamFrame, TransportTier,
};
use tl_objects::{LocalObjects, LocalObjectsConfig, ObjectRouter, Objects};
use tl_refs::{ObjectRefs, Refs};
use tl_run::StoreId;
use tl_storage::{KernelStorage, PeerFetcher, SlabConfig, StorageConfig};
use tl_types::{PackReceipt, PeerInfo, UnitKey, WorkUnit};
use tokio::sync::Notify;

pub const LIMIT: Duration = Duration::from_secs(20);

/// Fail instead of hanging.
pub async fn soon<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(LIMIT, future).await.expect("took too long")
}

pub fn loopback() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 0).into()
}

/// The certificate authority of one cluster.
pub struct Authority {
    issuer: Issuer<'static, KeyPair>,
    certificate: Vec<u8>,
}

impl Authority {
    pub fn new() -> Self {
        let mut params = CertificateParams::new(Vec::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        let certificate = params.self_signed(&key).unwrap().der().to_vec();
        Self { issuer: Issuer::new(params, key), certificate }
    }

    pub fn identity(&self, peer: &str) -> PeerIdentity {
        let key = KeyPair::generate().unwrap();
        let params = CertificateParams::new(vec![peer.to_owned()]).unwrap();
        let certificate = params.signed_by(&key, &self.issuer).unwrap();
        PeerIdentity {
            peer_id: peer.into(),
            cluster_ca: self.certificate.clone(),
            certificates: vec![certificate.der().to_vec()],
            key: key.serialize_der(),
        }
    }
}

pub struct Cluster {
    pub dir: TempDir,
    pub authority: Authority,
    pub objects: Arc<dyn Objects>,
    pub refs: Arc<dyn Refs>,
}

/// How a node differs from the others.
#[derive(Clone)]
pub struct Options {
    pub region: &'static str,
    pub relay: Option<RelayAddr>,
    /// Advertise the relay instead of the own address.
    pub hidden: bool,
    pub window: Credit,
    pub ram: Credit,
    pub stale_ms: u64,
    pub heartbeat_ms: u64,
    pub connections: usize,
    /// Bytes of a spool that may overflow to disk.
    pub spill: u64,
}

impl Default for Options {
    fn default() -> Self {
        let (window, ram) = (Credit { frames: 64, bytes: 8 << 20 }, Credit { frames: 64, bytes: 8 << 20 });
        Self {
            region: "eu",
            relay: None,
            hidden: false,
            window,
            ram,
            stale_ms: 60_000,
            heartbeat_ms: 20,
            connections: 1,
            spill: 1 << 30,
        }
    }
}

pub struct Node {
    pub mesh: Arc<PeerMesh>,
    pub service: Arc<Service>,
    pub info: PeerInfo,
}

impl Cluster {
    pub fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let config =
            LocalObjectsConfig { root: dir.path().join("store"), lock_dir: dir.path().join("locks") };
        let objects: Arc<dyn Objects> = Arc::new(LocalObjects::open(config).unwrap());
        Self { dir, authority: Authority::new(), refs: Arc::new(ObjectRefs::new(objects.clone())), objects }
    }

    pub async fn node(&self, peer: &str) -> Node {
        self.node_with(peer, Options::default()).await
    }

    pub async fn node_with(&self, peer: &str, options: Options) -> Node {
        let listener = PeerListener::bind(loopback()).await.unwrap();
        self.node_on(peer, options, listener).await
    }

    /// A node that is a member, but does not serve yet.
    pub async fn idle_node(&self, peer: &str) -> Node {
        let listener = PeerListener::bind(loopback()).await.unwrap();
        let node = self.build(peer, Options::default(), listener);
        node.beat().await;
        node
    }

    pub async fn node_on(&self, peer: &str, options: Options, listener: PeerListener) -> Node {
        let node = self.build(peer, options, listener);
        node.mesh.serve(node.service.clone(), Arc::new(self.storage(peer, None)));
        node.beat().await;
        node
    }

    fn build(&self, peer: &str, options: Options, listener: PeerListener) -> Node {
        let direct = listener.local_addr().to_string();
        let addr = match &options.relay {
            Some(relay) if options.hidden => relay.to_string(),
            _ => direct,
        };
        let mesh = MeshConfig {
            peer_id: peer.into(),
            region: options.region.into(),
            heartbeat_interval_ms: options.heartbeat_ms,
            stale_owner_ms: options.stale_ms,
        };
        let config = PeerMeshConfig {
            mesh,
            identity: self.authority.identity(peer),
            relay: options.relay,
            connections_per_peer: options.connections,
            window: options.window,
            spool_ram: options.ram,
            spool_overflow: Overflow::Local { dir: self.dir.path().into(), max_bytes: options.spill },
        };
        let mesh = PeerMesh::start(config, listener, self.refs.clone(), self.objects.clone()).unwrap();
        let mesh = Arc::new(mesh);
        let service = Arc::new(Service::default());
        let (peer_id, region) = (peer.into(), options.region.into());
        let info = PeerInfo { peer_id, addr, region, cpu_millis: 1000, ..PeerInfo::default() };
        Node { mesh, service, info }
    }

    /// Storage with an own cache directory.
    pub fn storage(&self, peer: &str, peers: Option<Arc<dyn PeerFetcher>>) -> KernelStorage {
        let slab = SlabConfig {
            dir: self.dir.path().join("slab").join(peer),
            store_id: StoreId("store".into()),
            max_bytes: 0,
            ring_files: 1,
            segment_bytes: 1 << 20,
        };
        KernelStorage::open(ObjectRouter::new(self.objects.clone()), StorageConfig { slab }, peers).unwrap()
    }
}

pub fn now_ms() -> u64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    now.as_millis() as u64
}

impl Node {
    pub async fn beat(&self) {
        let info = PeerInfo { heartbeat_ms: now_ms(), ..self.info.clone() };
        self.mesh.heartbeat(&info).await.unwrap();
    }

    /// Wait until this node knows all of `peers`. Does not wait for its next regular listing of the refs.
    pub async fn meet(&self, peers: &[&str]) {
        soon(async {
            loop {
                let known = self.mesh.peers_now().await.unwrap();
                if peers.iter().all(|peer| known.iter().any(|info| info.peer_id == *peer)) {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
}

impl Node {
    /// Wait until this node knows `peer` at `addr`.
    pub async fn sees(&self, peer: &str, addr: &str) {
        soon(async {
            let is_there = |info: &PeerInfo| info.peer_id == peer && info.addr == addr;
            while !self.mesh.peers().await.unwrap().iter().any(is_there) {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }

    /// A branch whose commits meet at `peer`.
    pub async fn branch_of(&self, peer: &str) -> String {
        for i in 0.. {
            let branch = format!("exp/{i}");
            if self.mesh.peer_for_branch(&branch).await.unwrap().unwrap().peer_id == peer {
                return branch;
            }
        }
        unreachable!("every peer has branches")
    }
}

/// Records what peers ask for.
#[derive(Default)]
pub struct Service {
    pub units: Mutex<Vec<(String, WorkUnit)>>,
    pub receipts: Mutex<Vec<(String, PackReceipt)>>,
    pub failures: Mutex<Vec<(String, WorkUnit, Error)>>,
    pub cancelled: Mutex<Vec<String>>,
    pub batches: Mutex<Vec<Vec<String>>>,
    /// Who asked to cancel or to publish.
    pub senders: Mutex<Vec<String>>,
    /// Answer that a run to cancel is not here.
    pub inactive: Mutex<bool>,
    /// Refuse units and commits with this error.
    pub refuse: Mutex<Option<Error>>,
    /// Hold back publications until a permit is there.
    pub gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    pub changed: Notify,
}

impl Service {
    /// Wait until `ready` returns something.
    pub async fn until<T>(&self, mut ready: impl FnMut(&Self) -> Option<T>) -> T {
        soon(async {
            let mut changed = pin!(self.changed.notified());
            loop {
                // Registered before the check, so that a change right after it is not missed.
                changed.as_mut().enable();
                if let Some(value) = ready(self) {
                    return value;
                }
                changed.as_mut().await;
                changed.set(self.changed.notified());
            }
        })
        .await
    }
}

#[async_trait]
impl PeerService for Service {
    async fn dispatch(&self, from: &str, unit: WorkUnit) -> Result<()> {
        if let Some(error) = self.refuse.lock().unwrap().clone() {
            return Err(error);
        }
        self.units.lock().unwrap().push((from.into(), unit));
        self.changed.notify_waiters();
        Ok(())
    }

    async fn receipt(&self, from: &str, receipt: PackReceipt) -> Result<()> {
        self.receipts.lock().unwrap().push((from.into(), receipt));
        self.changed.notify_waiters();
        Ok(())
    }

    async fn unit_failed(&self, from: &str, unit: WorkUnit, error: Error) -> Result<()> {
        self.failures.lock().unwrap().push((from.into(), unit, error));
        self.changed.notify_waiters();
        Ok(())
    }

    async fn cancel(&self, from: &str, run_id: &str) -> Result<bool> {
        self.senders.lock().unwrap().push(from.into());
        self.cancelled.lock().unwrap().push(run_id.into());
        self.changed.notify_waiters();
        Ok(!*self.inactive.lock().unwrap())
    }

    async fn publish(
        &self,
        branch: &str,
        batch: Vec<(String, BatchCommitRequest)>,
    ) -> Vec<Result<BatchCommitResult>> {
        if let Some(error) = self.refuse.lock().unwrap().clone() {
            return vec![Err(error); batch.len()];
        }
        let (senders, runs): (Vec<_>, Vec<_>) =
            batch.into_iter().map(|(from, request)| (from, request.run_id)).unzip();
        self.senders.lock().unwrap().extend(senders);
        self.batches.lock().unwrap().push(runs.clone());
        self.changed.notify_waiters();
        let gate = self.gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.acquire().await.unwrap().forget();
        }
        runs.into_iter().map(|run| Ok(BatchCommitResult::Accepted(format!("{branch}:{run}")))).collect()
    }
}

/// `PersistMode` by its serialized name. Its crate is not a dependency.
pub fn persist<P: serde::de::DeserializeOwned>(name: &str) -> P {
    let name = StrDeserializer::<serde::de::value::Error>::new(name);
    P::deserialize(name).unwrap()
}

pub fn unit(run: &str, stage: &str, partition: u32) -> WorkUnit {
    WorkUnit {
        run_id: run.into(),
        stage: stage.into(),
        node: Default::default(),
        partition,
        attempt: 0,
        unit_key: UnitKey(stage.into()),
        persist: persist("Stored"),
        inputs: Vec::new(),
        selected_parents: None,
        prefer_peers: Vec::new(),
    }
}

pub fn receipt(unit: &WorkUnit, rows: u64) -> PackReceipt {
    PackReceipt {
        run_id: unit.run_id.clone(),
        stage: unit.stage.clone(),
        partition: unit.partition,
        attempt: unit.attempt,
        pack_id: 1,
        scope: "main".into(),
        extents: Vec::new(),
        rows,
        parent_offsets: Vec::new(),
        union_routes: Default::default(),
        durable: true,
        blocks: Vec::new(),
        details: Default::default(),
    }
}

/// `payload` as number `seq` of `partition`.
pub fn frame(stage: &str, partition: u32, seq: u64, payload: PayloadRef, last: bool) -> StreamFrame {
    let tier = TransportTier::InProcess;
    StreamFrame { stage: stage.into(), partition, seq, tier, payload, end_of_stream: last }
}

pub fn bytes(fill: u64, len: usize) -> PayloadRef {
    PayloadRef::Bytes(Bytes::from(vec![fill as u8; len]))
}
