//! The peers of a project store. The server certifies them, and from then on they talk to each other directly.
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_engine::{InputPlace, Place, ProjectStore};
use tl_mesh::{
    Credit, LocalRunOwner, Mesh, MeshConfig, Overflow, OwnerConfig, PeerListener, PeerMesh, PeerMeshConfig,
    RelayAddr,
};
use tl_run::StoreId;
use tl_server::Admission;
use tl_types::PeerInfo;
use tl_worker::{AdmissionBudget, HostCapacity};
use tokio::task::JoinHandle;

use super::authority::{Authority, Identity};
use crate::executor::usable_gpus;
use crate::paths::Scratch;
use crate::project::{Member, Project, Setup};
use crate::source::blocking;
use crate::store::Remotes;

/// Connected peers hear from this one this often. The mesh writes to the refs less often.
const HEARTBEAT: Duration = Duration::from_secs(1);
const STALE_MS: u64 = 30_000;
/// In flight to a node for each stream.
const WINDOW: Credit = Credit { frames: 64, bytes: 8 << 20 };
const SPOOL: Credit = Credit { frames: 1024, bytes: 128 << 20 };
const SPOOL_DISK: u64 = 32 << 30;
/// Peers that joined through a server have names of this kind.
const NODE: &str = "node";

/// The answer to a node that joins. Only TLS or this machine may carry it.
#[derive(Serialize, Deserialize)]
pub struct Welcome {
    pub project: String,
    pub store: StoreId,
    /// A directory, or the URL of a bucket for which the node has credentials of its own.
    pub location: String,
    pub identity: Identity,
    pub relay: Option<String>,
    /// How long the identity is valid.
    pub lifetime_s: u64,
    /// URLs of buckets that pipelines may read. The node opens them with credentials of its own.
    pub inputs: Vec<String>,
    /// Labels by the name of the worker that the configuration declares.
    pub labels: Map<String, Vec<String>>,
}

/// One project that nodes can join.
pub struct Cluster {
    pub authority: Arc<Authority>,
    pub store: StoreId,
    pub location: String,
    pub relay: Option<String>,
    pub inputs: Vec<String>,
}

/// The projects of a server that nodes can join.
pub struct Clusters {
    projects: RwLock<Map<String, Arc<Cluster>>>,
    labels: Map<String, Vec<String>>,
}

impl Clusters {
    pub fn new(labels: Map<String, Vec<String>>) -> Arc<Self> {
        Arc::new(Self { projects: RwLock::default(), labels })
    }

    pub fn add(&self, project: &str, cluster: Cluster) {
        let mut projects = self.projects.write().unwrap_or_else(PoisonError::into_inner);
        projects.insert(project.to_owned(), cluster.into());
    }

    fn admit(&self, project: &str, peer: Option<&str>) -> Result<Welcome> {
        let cluster = self.projects.read().unwrap_or_else(PoisonError::into_inner).get(project).cloned();
        let cluster = cluster.ok_or_else(|| Error::NotFound(format!("there is no project {project}")))?;
        let peer = match peer {
            None => peer_id(NODE),
            // The server and its relay are nobody that joins.
            Some(peer) if is_node(peer) => peer.to_owned(),
            Some(peer) => return Err(invalid(format!("{peer:?} is no node"))),
        };
        Ok(Welcome {
            project: project.to_owned(),
            store: cluster.store.clone(),
            location: cluster.location.clone(),
            identity: cluster.authority.certify(&peer)?,
            relay: cluster.relay.clone(),
            lifetime_s: cluster.authority.lifetime.as_secs(),
            inputs: cluster.inputs.clone(),
            labels: self.labels.clone(),
        })
    }
}

#[async_trait]
impl Admission for Clusters {
    async fn welcome(&self, project: &str, peer: Option<&str>) -> Result<serde_json::Value> {
        serde_json::to_value(self.admit(project, peer)?).map_err(runtime)
    }
}

fn is_node(peer: &str) -> bool {
    let id = peer.strip_prefix(NODE).and_then(|peer| peer.strip_prefix('-'));
    id.is_some_and(|id| id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit()))
}

/// When a peer needs its next certificate, while the one that it has is still good for a while.
pub fn renewal(lifetime: Duration) -> Duration {
    lifetime / 3
}

pub fn peer_id(kind: &str) -> String {
    format!("{kind}-{}", uuid::Uuid::new_v4().simple())
}

/// Where nodes find a store.
pub fn location(place: &Place) -> Result<String> {
    match (place, place.bucket()) {
        (_, Some(bucket)) => Ok(bucket),
        (Place::Disk(dir), _) => Ok(dir.canonicalize().map_err(runtime)?.display().to_string()),
        (Place::Bucket { .. }, None) => Err(runtime("the bucket has no address")),
    }
}

/// `TL_PEER_ADDR`: the address at which other peers reach this one. Without it only this machine does.
pub fn address() -> Result<SocketAddr> {
    match std::env::var("TL_PEER_ADDR").ok().filter(|value| !value.is_empty()) {
        None => Ok((IpAddr::V4(Ipv4Addr::LOCALHOST), 0).into()),
        Some(text) => {
            let address = text.parse().or_else(|_| text.parse::<IpAddr>().map(|ip| (ip, 0).into()));
            address.map_err(|_| invalid(format!("expected TL_PEER_ADDR as <ip>:<port>, not {text}")))
        }
    }
}

/// URLs of the buckets among these inputs. Nobody else has the others.
pub fn shared_inputs(inputs: &[InputPlace]) -> Vec<String> {
    let bucket = |place: &InputPlace| match place {
        InputPlace::Bucket(bucket) => Some(bucket.location()),
        InputPlace::Project(_) | InputPlace::Disk { .. } => None,
    };
    inputs.iter().filter_map(bucket).collect()
}

/// A project whose work this process shares with others.
pub struct Joined {
    pub project: Arc<Project>,
    pub mesh: Arc<PeerMesh>,
    beat: Arc<Beat>,
    beats: JoinHandle<()>,
    /// Data for slow peers. Deleted after the mesh that uses it.
    _spool: Scratch,
}

/// How a process takes part.
pub struct Part {
    pub identity: Identity,
    pub listen: SocketAddr,
    pub relay: Option<RelayAddr>,
    /// Other peers cannot connect to this one, so they have to use the relay.
    pub hidden: bool,
    pub labels: Vec<String>,
    pub inputs: Vec<InputPlace>,
    /// Whether code of the project runs in this process.
    pub compute: bool,
}

/// Tells the other peers what this one has to offer.
struct Beat {
    mesh: Arc<PeerMesh>,
    project: Arc<Project>,
    info: PeerInfo,
    scratch: std::path::PathBuf,
}

impl Beat {
    async fn send(&self) -> Result<()> {
        let scratch = self.scratch.clone();
        let mut capacity = blocking(move || HostCapacity::sample(&scratch, usable_gpus())).await?;
        if !self.project.executor.open() {
            // Nobody sends work to a peer that has nothing for it.
            capacity.budget = AdmissionBudget::default();
        }
        self.mesh.heartbeat(&capacity.advertise(self.info.clone())).await
    }
}

pub async fn join(root: &std::path::Path, store: ProjectStore, part: Part) -> Result<Joined> {
    let Part { identity, listen, relay, hidden, labels, inputs, compute } = part;
    let listener = PeerListener::bind(listen).await?;
    let address = match &relay {
        Some(relay) if hidden => relay.to_string(),
        _ if listener.local_addr().ip().is_unspecified() => {
            return Err(invalid("TL_PEER_ADDR has to be an address that other peers can reach"));
        }
        _ => listener.local_addr().to_string(),
    };
    let (peer, region) = (identity.peer.clone(), std::env::var("TL_REGION").unwrap_or_default());
    let spool = Scratch::new()?;
    let config = PeerMeshConfig {
        mesh: MeshConfig {
            peer_id: peer.clone(),
            region: region.clone(),
            heartbeat_interval_ms: HEARTBEAT.as_millis() as u64,
            stale_owner_ms: STALE_MS,
        },
        identity: identity.into(),
        relay,
        connections_per_peer: 1,
        window: WINDOW,
        spool_ram: SPOOL,
        spool_overflow: Overflow::Local { dir: spool.path().to_owned(), max_bytes: SPOOL_DISK },
    };
    let mesh = Arc::new(PeerMesh::start(config, listener, store.refs().clone(), store.objects().clone())?);
    let owner = Arc::new(LocalRunOwner::new(mesh.clone(), store.refs().clone(), OwnerConfig::default())?);
    let member = Member { peer: peer.clone(), mesh: mesh.clone(), owner };
    let setup = Setup { inputs, compute, member: Some(member), remotes: Remotes::Hosted };
    let project = Arc::new(Project::open(root, store, setup)?);
    let storage = Arc::new(project.engine.stores().storage().clone());
    mesh.serve(project.engine.peer_service()?, storage);
    let info = PeerInfo { peer_id: peer, addr: address, region, labels, ..PeerInfo::default() };
    let scratch = spool.path().to_owned();
    let beat = Arc::new(Beat { mesh: mesh.clone(), project: project.clone(), info, scratch });
    // Whoever joins is a member once this returns.
    beat.send().await?;
    let beating = beat.clone();
    let beats = tokio::spawn(async move {
        let mut failing = false;
        loop {
            tokio::time::sleep(HEARTBEAT).await;
            // Peers wait for a while before they give up on this one.
            match beating.send().await {
                Ok(()) => failing = false,
                Err(error) if !failing => {
                    eprintln!("cannot reach the store of the cluster: {error}");
                    failing = true;
                }
                Err(_same) => {}
            }
        }
    });
    Ok(Joined { project, mesh, beat, beats, _spool: spool })
}

impl Joined {
    /// Finish what runs here, and take nothing new. The owners of the work know its results afterwards.
    pub async fn drain(&self) {
        // The worker closes before the other peers hear about it, and only then waits for what still runs.
        let (_drained, told) = tokio::join!(self.project.executor.worker.drain(), self.beat.send());
        if let Err(error) = told {
            eprintln!("cannot tell the other peers about the end of this one: {error}");
        }
        self.project.engine.reported().await;
    }

    /// Stop all work, so that its owners give it to others.
    pub async fn stop(&self) {
        self.project.executor.worker.stop().await;
        self.project.engine.reported().await;
    }

    pub async fn leave(&self) -> Result<()> {
        self.beats.abort();
        self.mesh.leave().await
    }
}

impl Drop for Joined {
    fn drop(&mut self) {
        self.beats.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_nodes_renew_their_names() {
        assert!(is_node(&peer_id(NODE)));
        for other in [&peer_id("server"), &peer_id("relay"), "node-1", "node", &format!("{}x", peer_id(NODE))]
        {
            assert!(!is_node(other), "{other}");
        }
    }
}
