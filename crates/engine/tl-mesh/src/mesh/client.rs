//! Requests from this node to others.
use std::collections::hash_map::Entry;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::join_all;
use tl_core::{Error, Map, Result, runtime};
use tl_types::{Extent, PackId, PeerId, PeerInfo};
use tokio::time::{Instant, timeout, timeout_at};

use super::locality::Announcement;
use super::members::{left, now_ms};
use super::protocol::{Reply, Request};
use super::{CALL, Node, pack_of};
use crate::payload::PayloadRef;
use crate::wire::{Broken, Opened, Receiver, Wire, lost, read_control, send_control};

/// Messages with packs to one peer per round.
const MAX_ANNOUNCEMENTS: usize = 32;

tokio::task_local! {
    /// Set while this node reads its own storage for a peer. Two peers that both lost a pack must not ask
    /// each other for it forever.
    pub(super) static SERVING: ();
}

impl Node {
    /// Send `request` and wait for its reply. Repeats it once on a new connection when the first one
    /// fails, as an idle connection may have ended unnoticed.
    pub(super) async fn call(&self, peer: &PeerInfo, run_id: &str, request: &Request) -> Wire<Reply> {
        let mut again = true;
        loop {
            let attempt = async {
                let mut opened = self.links.open(peer, run_id).await?;
                send_control(&mut opened.out, request).await?;
                opened.out.finish()?;
                let reply = read_control::<Result<Reply>>(&mut opened.input).await?;
                self.members.hear(&peer.peer_id);
                Ok(reply?)
            };
            match attempt.await {
                Err(Broken::Lost(_) | Broken::Cancelled) if again => again = false,
                reply => return reply,
            }
        }
    }

    pub(super) async fn ask(
        &self,
        peer: &str,
        run_id: &str,
        request: Request,
        limit: Duration,
    ) -> Result<Reply> {
        let peer = self.members.get(peer).await?;
        let reply = timeout(limit, self.call(&peer, run_id, &request)).await;
        let late = || runtime(format!("peer {:?} did not answer in time", peer.peer_id));
        Ok(reply.map_err(|_| late())??)
    }

    /// Tell connected peers that this one is alive, and the refs when that is due.
    pub(super) async fn heartbeat(self: &Arc<Self>, info: PeerInfo) -> Result<()> {
        if self.members.has_left() {
            return Err(left());
        }
        let info = self.members.latest(info);
        self.beat(&info, self.connected());
        // Connected peers must not take a slow store for the end of this one.
        let every = Duration::from_millis(self.config.heartbeat_interval_ms.max(10));
        let mut announced = pin!(self.members.announce_if_due(info.clone()));
        let news = loop {
            tokio::select! {
                news = &mut announced => break news?,
                () = tokio::time::sleep(every) => {
                    let mut pulse = self.members.current(info.clone());
                    pulse.heartbeat_ms = pulse.heartbeat_ms.max(now_ms());
                    self.beat(&pulse, self.connected());
                }
            }
        };
        if news {
            // Others would find out with their next listing. A peer that just joined has to look for them first.
            let weak = Arc::downgrade(self);
            tokio::spawn(async move {
                let Some(node) = weak.upgrade() else { return };
                let Ok(Ok(peers)) = timeout(CALL, node.members.live()).await else { return };
                if !node.members.has_left() {
                    node.beat(&node.members.current(info), peers);
                }
            });
        }
        Ok(())
    }

    /// Tell `peers` directly that this one is alive. Each of them gets one heartbeat at a time, and then the
    /// last of those that came up meanwhile. Waits for nobody.
    pub(super) fn beat(self: &Arc<Self>, info: &PeerInfo, peers: Vec<PeerInfo>) {
        for peer in peers.into_iter().filter(|peer| peer.peer_id != info.peer_id) {
            match self.beating().entry(peer.peer_id.clone()) {
                Entry::Occupied(mut next) => {
                    next.insert(Some((info.clone(), peer)));
                }
                Entry::Vacant(idle) => {
                    idle.insert(None);
                    tokio::spawn(self.clone().beat_one(info.clone(), peer));
                }
            }
        }
    }

    async fn beat_one(self: Arc<Self>, mut info: PeerInfo, mut peer: PeerInfo) {
        loop {
            if !self.members.has_left() {
                // A peer that misses a heartbeat finds the next one, or the ref.
                let _ = timeout(CALL, self.call(&peer, "", &Request::Heartbeat(info))).await;
            }
            let mut beating = self.beating();
            match beating.get_mut(&peer.peer_id).and_then(Option::take) {
                Some((next, target)) => {
                    info = next;
                    peer = target;
                }
                None => {
                    beating.remove(&peer.peer_id);
                    return;
                }
            }
        }
    }

    /// The peers that this node has used a connection to. The refs are for everybody else.
    pub(super) fn connected(&self) -> Vec<PeerInfo> {
        let mut peers = self.members.cached();
        peers.retain(|peer| self.links.connected(&peer.peer_id));
        peers
    }

    /// Send the packs of this node to every peer that does not know them yet.
    pub(super) async fn announce_packs(self: Arc<Self>) {
        let refresh = self.members.listing_interval().max(Duration::from_millis(10));
        loop {
            // New peers want to know old packs, so look again even if nothing changed here.
            let _ = timeout(refresh, self.packs_changed.notified()).await;
            let Ok(peers) = self.members.live().await else { continue };
            let live = |id: &str| peers.iter().any(|peer| peer.peer_id == id);
            self.packs().forget_unless(live);
            self.members.forget_unless(live);
            self.links.retain(live);
            let others = peers.iter().filter(|peer| peer.peer_id != self.config.peer_id);
            join_all(others.map(|peer| self.announce_to(peer))).await;
        }
    }

    async fn announce_to(&self, peer: &PeerInfo) {
        // Enough for all packs. A peer that keeps asking for the same ones has to wait for the next round.
        for _ in 0..MAX_ANNOUNCEMENTS {
            let news = self.packs().untold(&peer.peer_id);
            let Some(Announcement { oldest, start, packs }) = news else { return };
            let request = Request::Packs { oldest, start, packs };
            match timeout(CALL, self.call(peer, "", &request)).await {
                Ok(Ok(Reply::Known(count))) => self.packs().told(&peer.peer_id, count),
                _ => return,
            }
        }
    }

    /// Read extents from peers that hold their packs. Whatever fails is `None`: the store has it too. Only
    /// lengths are checked here. The caller compares the BLAKE3 hash of every body with its extent.
    pub(super) async fn fetch(&self, extents: &[Extent]) -> Vec<Option<Bytes>> {
        let mut found = vec![None; extents.len()];
        if SERVING.try_with(|()| ()).is_ok() {
            return found;
        }
        let mut wanted: Map<PeerId, Vec<usize>> = Map::new();
        {
            let packs = self.packs();
            for (i, extent) in extents.iter().enumerate() {
                let Some(pack) = pack_of(extent) else { continue };
                let mut holders = packs.holders(pack);
                holders.retain(|peer| *peer != self.config.peer_id);
                if !holders.is_empty() {
                    // Readers of different packs should not all ask the same peer.
                    let turn = (pack % holders.len() as PackId) as usize;
                    wanted.entry(holders.swap_remove(turn)).or_default().push(i);
                }
            }
        }
        let reads = wanted.into_iter().map(|(peer, picks)| async move {
            let mut bodies = Vec::with_capacity(picks.len());
            // Keep what arrived before a failure.
            let _ = self.fetch_from(&peer, picks, extents, &mut bodies).await;
            bodies
        });
        for (i, data) in join_all(reads).await.into_iter().flatten() {
            found[i] = Some(data);
        }
        found
    }

    async fn fetch_from(
        &self,
        peer: &str,
        picks: Vec<usize>,
        extents: &[Extent],
        bodies: &mut Vec<(usize, Bytes)>,
    ) -> Wire<()> {
        let peer = self.members.get(peer).await?;
        let wanted = picks.iter().map(|&i| extents[i].clone()).collect();
        let request = Request::Fetch { extents: wanted, window: self.window };
        let late = |_| lost("the peer stopped sending");
        let limit = Instant::now() + CALL;
        let mut frames = self.stream(&peer, "", &request, self.window, 0, limit).await?.0;
        for i in picks {
            let frame = timeout(CALL, frames.recv()).await.map_err(late)??;
            match frame.map(|frame| frame.payload) {
                Some(PayloadRef::Bytes(data)) if data.len() as u64 == extents[i].len => {
                    bodies.push((i, data))
                }
                Some(PayloadRef::Stored(_)) => {}
                _ => return Err(Error::Runtime("the peer sent something else".into()).into()),
            }
        }
        // Return the last credit, so that the peer sees a complete stream.
        timeout(CALL, frames.recv()).await.map_err(late)?.map(drop)
    }

    /// Open a stream of payloads that starts with number `from`. The peer has to answer before `limit`.
    pub(super) async fn stream(
        &self,
        peer: &PeerInfo,
        run_id: &str,
        request: &Request,
        window: crate::Credit,
        from: u64,
        limit: Instant,
    ) -> Wire<(Receiver, crate::TransportTier)> {
        let answered = async {
            let Opened { mut out, mut input, tier } = self.links.open(peer, run_id).await?;
            send_control(&mut out, request).await?;
            let reply = read_control::<Result<Reply>>(&mut input).await??;
            Ok::<_, Broken>((out, input, tier, reply))
        };
        let answered = timeout_at(limit, answered).await;
        let (out, mut input, tier, mut reply) = answered.map_err(|_| lost("the peer does not answer"))??;
        // It is there. How long its stage takes to start is up to the run.
        while let Reply::Waiting = reply {
            reply = read_control::<Result<Reply>>(&mut input).await??;
        }
        self.members.hear(&peer.peer_id);
        Ok((Receiver::new(input, out, window, from)?, tier))
    }
}
