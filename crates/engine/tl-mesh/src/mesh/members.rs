//! Who is in the cluster: `refs/peers/*`, kept fresh by heartbeats between peers. Only the refs say who is a
//! member, so one that withdrew stays gone, whatever is still on its way from it.
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tl_core::{Error, Map, Result, raw_hash, runtime};
use tl_refs::{RefKeys, Refs};
use tl_types::{PeerId, PeerInfo, decode_cbor, encode_cbor};
use tokio::time::Instant;

const PAGE: usize = 1000;
const CAS_ATTEMPTS: usize = 4;
/// The refs are written for an unchanged peer, and listed, no more often than this. Object stores charge for
/// both, and limit how often a key is written.
const REF_INTERVAL: Duration = Duration::from_secs(10);
/// A peer whose ref is this many intervals old is gone. Its ref and a listing of it are each up to one old.
const INTERVALS_TO_STALE: u32 = 3;
/// A listing serves for this many heartbeats, so that a mesh with fast ones also finds its peers fast.
const HEARTBEATS_PER_LISTING: u32 = 10;

pub(super) struct Members {
    refs: Arc<dyn Refs>,
    heartbeat: Duration,
    ref_interval: Duration,
    stale_ms: u64,
    /// The refs as last listed. Never locked while the store is asked.
    listed: Mutex<Option<Listed>>,
    /// Held while the refs are listed, and by whoever changes `listed` in a way that an older listing must
    /// not undo.
    listing: tokio::sync::Mutex<()>,
    /// A peer that the last listing does not have said something.
    outdated: AtomicBool,
    /// Heartbeats that came directly from peers, or from this one.
    beats: Mutex<HashMap<PeerId, PeerInfo>>,
    heard: Mutex<HashMap<PeerId, Instant>>,
    /// Whether this peer left. Set before `own` is taken: nothing is written under `own` afterwards.
    left: AtomicBool,
    /// What the refs say about this peer since when, unless it has no ref or the last write failed. Held while
    /// the ref is written, so that a late heartbeat cannot undo its withdrawal.
    own: tokio::sync::Mutex<Option<(Instant, PeerInfo)>>,
}

struct Listed {
    at: Instant,
    peers: Map<PeerId, PeerInfo>,
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |elapsed| elapsed.as_millis() as u64)
}

impl Members {
    pub fn new(refs: Arc<dyn Refs>, heartbeat: Duration, stale_ms: u64) -> Self {
        let ref_interval = REF_INTERVAL.min(Duration::from_millis(stale_ms) / INTERVALS_TO_STALE);
        let (listed, listing, outdated, beats, heard, left, own) = Default::default();
        Self { refs, heartbeat, ref_interval, stale_ms, listed, listing, outdated, beats, heard, left, own }
    }

    /// How old a listing of the refs may become.
    pub fn listing_interval(&self) -> Duration {
        self.ref_interval.min(self.heartbeat * HEARTBEATS_PER_LISTING)
    }

    /// Live peers in order of their IDs. Lists the refs once per `listing_interval`, and after a peer that is
    /// not in the last listing made itself known, at most once per heartbeat. What peers say directly is always
    /// included.
    pub async fn live(&self) -> Result<Vec<PeerInfo>> {
        let outdated = self.outdated.load(Ordering::Relaxed);
        self.list_after(if outdated { self.heartbeat } else { self.listing_interval() }).await?;
        Ok(self.cached())
    }

    /// `live`, for whoever cannot wait until the next listing shows a new peer.
    pub async fn now(&self) -> Result<Vec<PeerInfo>> {
        self.list_after(Duration::ZERO).await?;
        Ok(self.cached())
    }

    /// `live` as far as it is known without asking the store.
    pub fn cached(&self) -> Vec<PeerInfo> {
        let Some(mut peers) = self.listed().as_ref().map(|listed| listed.peers.clone()) else {
            return Vec::new();
        };
        let oldest = now_ms().saturating_sub(self.stale_ms);
        let mut beats = self.beats.lock().unwrap_or_else(PoisonError::into_inner);
        beats.retain(|_, info| info.heartbeat_ms >= oldest);
        for info in beats.values() {
            // The refs know best which start of a peer is the current one.
            if let Some(known) = peers.get_mut(&info.peer_id)
                && known.incarnation == info.incarnation
                && known.heartbeat_ms <= info.heartbeat_ms
            {
                known.clone_from(info);
            }
        }
        peers.into_values().filter(|info| info.heartbeat_ms >= oldest).collect()
    }

    fn listed(&self) -> MutexGuard<'_, Option<Listed>> {
        self.listed.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// List the refs unless the last listing is younger than `age`.
    async fn list_after(&self, age: Duration) -> Result<()> {
        let _listing = self.listing.lock().await;
        if self.listed().as_ref().is_some_and(|listed| listed.at.elapsed() < age) {
            return Ok(());
        }
        // Whoever speaks up while the store answers may have come too late for it.
        let outdated = self.outdated.swap(false, Ordering::Relaxed);
        let peers = self.list().await.inspect_err(|_| {
            self.outdated.fetch_or(outdated, Ordering::Relaxed);
        })?;
        *self.listed() = Some(Listed { at: Instant::now(), peers });
        Ok(())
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

    /// A live peer. One that is unknown may have joined since the last listing.
    pub async fn get(&self, peer: &str) -> Result<PeerInfo> {
        let find = |peers: Vec<PeerInfo>| peers.into_iter().find(|info| info.peer_id == peer);
        if let Some(found) = find(self.live().await?) {
            return Ok(found);
        }
        self.list_after(self.heartbeat).await?;
        find(self.cached()).ok_or_else(|| Error::NotFound(format!("no live peer {peer:?}")))
    }

    pub fn has_left(&self) -> bool {
        self.left.load(Ordering::SeqCst)
    }

    /// Announce this peer to all others through the refs: at first, when it changes, and often enough that it
    /// does not become stale. Returns whether the refs got something other than a newer time.
    pub async fn announce_if_due(&self, info: PeerInfo) -> Result<bool> {
        let mut own = self.own.lock().await;
        if self.has_left() {
            return Err(left());
        }
        // Another heartbeat may have brought a newer state while this one waited.
        let info = self.current(info);
        let news = own.as_ref().is_none_or(|(_, last)| differs(last, &info));
        if !news && own.as_ref().is_some_and(|(at, _)| at.elapsed() < self.ref_interval) {
            return Ok(false);
        }
        // Until the write succeeds, every heartbeat tries again: it may or may not have arrived.
        *own = None;
        let at = Instant::now();
        let body = encode_cbor(&info)?.into();
        write_ref(&*self.refs, &RefKeys::peer(&info.peer_id), Some(body)).await?;
        *own = Some((at, info.clone()));
        let _listing = self.listing.lock().await;
        if let Some(listed) = &mut *self.listed() {
            listed.peers.insert(info.peer_id.clone(), info);
        }
        Ok(news)
    }

    /// Remove this peer, unless another start of it took its place.
    pub async fn withdraw(&self, peer: &str, incarnation: u64) -> Result<()> {
        self.left.store(true, Ordering::SeqCst);
        // Wait for a write in progress. None follows.
        *self.own.lock().await = None;
        let removed = self.remove(peer, incarnation).await;
        self.beats.lock().unwrap_or_else(PoisonError::into_inner).remove(peer);
        // Last, as a listing that was in progress may still show this peer.
        let _listing = self.listing.lock().await;
        *self.listed() = None;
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

    /// Take in what a peer said about itself.
    pub fn beat(&self, info: PeerInfo) {
        let known = self.listed().as_ref().is_some_and(|listed| {
            listed.peers.get(&info.peer_id).is_some_and(|known| known.incarnation == info.incarnation)
        });
        if !known {
            self.outdated.store(true, Ordering::Relaxed);
        }
        self.latest(info);
    }

    /// Return the newest recorded state for this incarnation, advancing only if `fallback` is strictly newer.
    pub fn current(&self, fallback: PeerInfo) -> PeerInfo {
        let mut beats = self.beats.lock().unwrap_or_else(PoisonError::into_inner);
        match beats.get(&fallback.peer_id) {
            Some(last)
                if last.incarnation == fallback.incarnation && last.heartbeat_ms >= fallback.heartbeat_ms =>
            {
                last.clone()
            }
            _ => {
                beats.insert(fallback.peer_id.clone(), fallback.clone());
                fallback
            }
        }
    }

    /// Remember `info`, and return it or what is already known to be newer. Heartbeats may overtake each other.
    pub fn latest(&self, info: PeerInfo) -> PeerInfo {
        let mut beats = self.beats.lock().unwrap_or_else(PoisonError::into_inner);
        match beats.get(&info.peer_id) {
            Some(last) if last.incarnation == info.incarnation && last.heartbeat_ms > info.heartbeat_ms => {
                last.clone()
            }
            _ => {
                beats.insert(info.peer_id.clone(), info.clone());
                info
            }
        }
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

pub(super) fn left() -> Error {
    runtime("this peer left the cluster")
}

/// Whether peers that only read the refs should hear about `new` at once. Free memory and disk always move a
/// little, and only a change by a quarter matters.
fn differs(old: &PeerInfo, new: &PeerInfo) -> bool {
    let PeerInfo {
        peer_id,
        addr,
        region,
        labels,
        cpu_millis,
        ram_bytes,
        gpu_millis,
        vram_bytes,
        free_disk_bytes,
        heartbeat_ms: _,
        incarnation,
    } = new;
    let moved = |old: u64, new: u64| old != new && old.abs_diff(new) >= old.div_ceil(4);
    (peer_id, addr, region, labels) != (&old.peer_id, &old.addr, &old.region, &old.labels)
        || (cpu_millis, gpu_millis, vram_bytes, incarnation)
            != (&old.cpu_millis, &old.gpu_millis, &old.vram_bytes, &old.incarnation)
        || moved(old.ram_bytes, *ram_bytes)
        || moved(old.free_disk_bytes, *free_disk_bytes)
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
#[path = "members_tests.rs"]
mod tests;
