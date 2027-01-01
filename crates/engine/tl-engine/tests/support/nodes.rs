//! Nodes of a cluster over one store, whose units, receipts and commits cross a real mesh on loopback.
use std::net::Ipv4Addr;
use std::sync::Arc;

use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use tempfile::TempDir;
use tl_engine::{LocalEngine, UnitExecutor};
use tl_mesh::{
    Credit, LocalRunOwner, Mesh, MeshConfig, Overflow, OwnerConfig, PeerIdentity, PeerListener, PeerMesh,
    PeerMeshConfig,
};
use tl_refs::ObjectRefs;
use tl_types::PeerInfo;

use super::rig::{Rig, engine_config, objects, soon, stores};
use super::worker::{Calls, Worker};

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

    fn identity(&self, peer: &str) -> PeerIdentity {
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

pub struct Node {
    pub rig: Rig,
    pub mesh: Arc<PeerMesh>,
    pub info: PeerInfo,
}

impl Node {
    /// Say again what this node offers, until it has heard that itself.
    pub async fn beat(&self) {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
        let info = PeerInfo { heartbeat_ms: now.as_millis() as u64, ..self.info.clone() };
        self.mesh.heartbeat(&info).await.unwrap();
        let heard = |peer: &PeerInfo| PeerInfo { incarnation: 0, ..peer.clone() } == info;
        soon(async {
            while !self.mesh.peers().await.unwrap().iter().any(heard) {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
}

/// What runs the units of a node, given its real worker.
pub type Wrap = fn(Arc<Worker>) -> Arc<dyn UnitExecutor>;

pub async fn node(dir: &Arc<TempDir>, authority: &Authority, peer: &str, wrap: Wrap) -> Node {
    node_with(dir, authority, peer, wrap, OwnerConfig::default()).await
}

pub async fn node_with(
    dir: &Arc<TempDir>,
    authority: &Authority,
    peer: &str,
    wrap: Wrap,
    owner: OwnerConfig,
) -> Node {
    let own = dir.path().join(peer);
    std::fs::create_dir_all(&own).unwrap();
    let objects = objects(dir.path());
    let refs = Arc::new(ObjectRefs::new(objects.clone()));
    let listener = PeerListener::bind((Ipv4Addr::LOCALHOST, 0).into()).await.unwrap();
    let addr = listener.local_addr().to_string();
    let credit = Credit { frames: 64, bytes: 8 << 20 };
    let config = PeerMeshConfig {
        mesh: MeshConfig {
            peer_id: peer.into(),
            region: "eu".into(),
            heartbeat_interval_ms: 20,
            stale_owner_ms: 60_000,
        },
        identity: authority.identity(peer),
        relay: None,
        connections_per_peer: 1,
        window: credit,
        spool_ram: credit,
        spool_overflow: Overflow::Local { dir: own.clone(), max_bytes: 1 << 30 },
    };
    let mesh = Arc::new(PeerMesh::start(config, listener, refs.clone(), objects.clone()).unwrap());
    let stores = stores(&own, objects, refs.clone(), Some(mesh.clone()));
    let calls = Calls::usual();
    let worker = Arc::new(Worker::new(peer, &stores, &calls, &own));
    let owner = Arc::new(LocalRunOwner::new(mesh.clone(), refs, owner).unwrap());
    let engine = LocalEngine::builder(engine_config(), stores, wrap(worker)).cluster(mesh.clone(), owner);
    let engine = engine.build().unwrap();
    mesh.serve(engine.peer_service().unwrap(), Arc::new(engine.stores().storage().clone()));
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    let info = PeerInfo {
        peer_id: peer.into(),
        addr,
        region: "eu".into(),
        cpu_millis: 8000,
        heartbeat_ms: now.as_millis() as u64,
        ..PeerInfo::default()
    };
    mesh.heartbeat(&info).await.unwrap();
    Node { rig: Rig { dir: dir.clone(), calls, engine }, mesh, info }
}

/// A node on its own, with its first heartbeat behind it.
pub async fn single(wrap: Wrap) -> Node {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let node = node(&dir, &Authority::new(), "a", wrap).await;
    soon(async {
        while node.mesh.peers().await.unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    node
}

/// Two nodes that know each other.
pub async fn pair() -> (Node, Node) {
    let (dir, authority) = (Arc::new(tempfile::tempdir().unwrap()), Authority::new());
    let (a, b) = (
        node(&dir, &authority, "a", |worker| worker).await,
        node(&dir, &authority, "b", |worker| worker).await,
    );
    soon(async {
        while a.mesh.peers().await.unwrap().len() < 2 || b.mesh.peers().await.unwrap().len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    (a, b)
}
