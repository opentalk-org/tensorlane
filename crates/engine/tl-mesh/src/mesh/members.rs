//! Who is in the cluster: `refs/peers/*`, kept fresh by heartbeats between peers. Only the refs say who is a
//! member, so one that withdrew stays gone, whatever is still on its way from it.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tl_core::{Error, Map, Result, raw_hash, runtime};
use tl_refs::{RefKeys, Refs};
use tl_types::{PeerId, PeerInfo, decode_cbor, encode_cbor};
use tokio::time::Instant;

const PAGE: usize = 1000;
const CAS_ATTEMPTS: usize = 4;

pub(super) struct Members {
    refs: Arc<dyn Refs>,
    refresh: Duration,
    stale_ms: u64,
    listed: tokio::sync::Mutex<Option<(Instant, Map<PeerId, PeerInfo>)>>,
    /// Heartbeats that came directly from peers, or from this one.
    beats: Mutex<HashMap<PeerId, PeerInfo>>,
    heard: Mutex<HashMap<PeerId, Instant>>,
    /// Whether this peer left. Held while its ref is written, so that a late heartbeat cannot undo that.
    left: tokio::sync::Mutex<bool>,
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |elapsed| elapsed.as_millis() as u64)
}

impl Members {
    pub fn new(refs: Arc<dyn Refs>, refresh: Duration, stale_ms: u64) -> Self {
        let (listed, beats, heard, left) = Default::default();
        Self { refs, refresh, stale_ms, listed, beats, heard, left }
    }

    /// Live peers in order of their IDs. Lists the refs at most once per heartbeat interval.
    pub async fn live(&self) -> Result<Vec<PeerInfo>> {
        let mut peers = {
            let mut listed = self.listed.lock().await;
            match &*listed {
                Some((at, peers)) if at.elapsed() < self.refresh => peers.clone(),
                _ => {
                    let peers = self.list().await?;
                    *listed = Some((Instant::now(), peers.clone()));
                    peers
                }
            }
        };
        let oldest = now_ms().saturating_sub(self.stale_ms);
        let mut beats = self.beats.lock().unwrap_or_else(PoisonError::into_inner);
        beats.retain(|_, info| info.heartbeat_ms >= oldest);
        for info in beats.values() {
            // The refs know best which start of a peer is the current one.
            if let Some(known) = peers.get_mut(&info.peer_id)
                && known.incarnation == info.incarnation
                && known.heartbeat_ms < info.heartbeat_ms
            {
                known.clone_from(info);
            }
        }
        Ok(peers.into_values().filter(|info| info.heartbeat_ms >= oldest).collect())
    }

    /// `live`, for whoever cannot wait until the next listing shows a new peer.
    pub async fn now(&self) -> Result<Vec<PeerInfo>> {
        *self.listed.lock().await = None;
        self.live().await
    }

    async fn list(&self) -> Result<Map<PeerId, PeerInfo>> {
        let (mut peers, mut after) = (Map::new(), None::<String>);
        loop {
            let page = self.refs.list(&RefKeys::peer(""), after.as_deref(), PAGE).await?;
            for entry in &page {
                let Some(body) = &entry.state.body else { continue };
                let info: PeerInfo = decode_cbor(body).map_err(|e| e.context(&entry.key))?;
                peers.insert(info.peer_id.clone(), info);
            }
            match page.last() {
                Some(last) if page.len() == PAGE => after = Some(last.key.clone()),
                _ => return Ok(peers),
            }
        }
    }

    pub async fn get(&self, peer: &str) -> Result<PeerInfo> {
        let found = self.live().await?.into_iter().find(|info| info.peer_id == peer);
        found.ok_or_else(|| Error::NotFound(format!("no live peer {peer:?}")))
    }

    /// Announce this peer to all others through the refs.
    pub async fn announce(&self, info: &PeerInfo) -> Result<()> {
        let left = self.left.lock().await;
        if *left {
            return Err(runtime("this peer left the cluster"));
        }
        let body = encode_cbor(info)?.into();
        write_ref(&*self.refs, &RefKeys::peer(&info.peer_id), Some(body)).await?;
        if let Some((_, peers)) = &mut *self.listed.lock().await {
            peers.insert(info.peer_id.clone(), info.clone());
        }
        Ok(())
    }

    /// Remove this peer, unless another start of it took its place.
    pub async fn withdraw(&self, peer: &str, incarnation: u64) -> Result<()> {
        *self.left.lock().await = true;
        let removed = self.remove(peer, incarnation).await;
        self.beats.lock().unwrap_or_else(PoisonError::into_inner).remove(peer);
        // Last, as a listing that was in progress may still show this peer.
        *self.listed.lock().await = None;
        removed
    }

    async fn remove(&self, peer: &str, incarnation: u64) -> Result<()> {
        let key = RefKeys::peer(peer);
        for _ in 0..CAS_ATTEMPTS {
            let state = self.refs.get(&key).await?;
            let Some(body) = &state.body else { return Ok(()) };
            let info: PeerInfo = decode_cbor(body).map_err(|e| e.context(&key))?;
            if info.incarnation != incarnation || self.refs.cas(&key, state.token.as_ref(), None).await? {
                return Ok(());
            }
        }
        Err(runtime(format!("{key} keeps changing")))
    }

    pub fn beat(&self, info: PeerInfo) {
        let mut beats = self.beats.lock().unwrap_or_else(PoisonError::into_inner);
        beats.insert(info.peer_id.clone(), info);
    }

    pub fn hear(&self, peer: &str) {
        let mut heard = self.heard.lock().unwrap_or_else(PoisonError::into_inner);
        heard.insert(peer.to_owned(), Instant::now());
    }

    pub fn silent_for(&self, peer: &str) -> Option<Duration> {
        let heard = self.heard.lock().unwrap_or_else(PoisonError::into_inner);
        heard.get(peer).map(Instant::elapsed)
    }

    pub fn forget_unless(&self, live: impl Fn(&str) -> bool) {
        self.heard.lock().unwrap_or_else(PoisonError::into_inner).retain(|peer, _| live(peer));
    }
}

/// Replace a ref that has a single writer. Conflicts only come from its own repeated writes.
pub(crate) async fn write_ref(refs: &dyn Refs, key: &str, value: Option<bytes::Bytes>) -> Result<()> {
    for _ in 0..CAS_ATTEMPTS {
        let state = refs.get(key).await?;
        if state.body == value || refs.cas(key, state.token.as_ref(), value.clone()).await? {
            return Ok(());
        }
    }
    Err(runtime(format!("{key} keeps changing")))
}

/// The peer that owns `key`. Peers with the same membership agree, and one that leaves only moves the keys
/// it owned.
pub(super) fn rendezvous(peers: Vec<PeerInfo>, key: &str) -> Option<PeerInfo> {
    let weight = |peer: &PeerInfo| {
        let len = key.len() as u64;
        raw_hash(&[&len.to_le_bytes(), key.as_bytes(), peer.peer_id.as_bytes()].concat())
    };
    peers.into_iter().max_by_key(weight)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peers(ids: impl IntoIterator<Item = usize>) -> Vec<PeerInfo> {
        ids.into_iter().map(|i| PeerInfo { peer_id: format!("peer-{i}"), ..PeerInfo::default() }).collect()
    }

    #[test]
    fn branches_have_one_home_and_only_move_when_it_leaves() {
        let home = |peers: Vec<PeerInfo>, branch: &str| rendezvous(peers, branch).unwrap().peer_id;
        let mut loads = HashMap::<_, u32>::new();
        for i in 0..1_000 {
            let branch = format!("exp/{i}");
            let owner = home(peers(0..8), &branch);
            assert_eq!(owner, home(peers((0..8).rev()), &branch), "listing order does not matter");
            let without_3 = home(peers((0..8).filter(|&i| i != 3)), &branch);
            assert!(owner == "peer-3" || owner == without_3);
            *loads.entry(owner).or_default() += 1;
        }
        assert!(loads.len() == 8 && loads.values().all(|&load| load > 80), "{loads:?}");
        assert_eq!(rendezvous(Vec::new(), "main"), None);
    }

    #[tokio::test]
    async fn only_the_refs_add_members() {
        use tl_objects::{LocalObjects, LocalObjectsConfig};
        let dir = tempfile::tempdir().unwrap();
        let config =
            LocalObjectsConfig { root: dir.path().join("store"), lock_dir: dir.path().join("locks") };
        let refs: Arc<dyn Refs> =
            Arc::new(tl_refs::ObjectRefs::new(Arc::new(LocalObjects::open(config).unwrap())));
        // The refs are read every time.
        let members = || Members::new(refs.clone(), Duration::ZERO, 60_000);
        let (own, other) = (members(), members());
        let info = |incarnation, later| PeerInfo {
            peer_id: "a".into(),
            heartbeat_ms: now_ms() + later,
            incarnation,
            ..PeerInfo::default()
        };
        let seen = async || other.live().await.unwrap().first().map(|info| info.heartbeat_ms);
        let announced = info(1, 0);
        own.announce(&announced).await.unwrap();
        let (direct, earlier_start) = (info(1, 5000), info(9, 9000));
        other.beat(direct.clone());
        assert_eq!(seen().await, Some(direct.heartbeat_ms), "a newer heartbeat counts");
        other.beat(earlier_start);
        assert_eq!(seen().await, Some(announced.heartbeat_ms), "one of another start does not");
        own.withdraw("a", 2).await.unwrap();
        assert!(seen().await.is_some(), "somebody else's ref");
        own.withdraw("a", 1).await.unwrap();
        other.beat(direct);
        assert_eq!(seen().await, None, "it left, although its heartbeat is fresh");

        // The usual listing is as old as its interval allows, and whoever needs a new peer looks again.
        let slow = Members::new(refs.clone(), Duration::from_secs(3600), 60_000);
        assert!(slow.live().await.unwrap().is_empty());
        members().announce(&announced).await.unwrap();
        assert!(slow.live().await.unwrap().is_empty());
        assert_eq!((slow.now().await.unwrap().len(), slow.live().await.unwrap().len()), (1, 1));
    }
}
