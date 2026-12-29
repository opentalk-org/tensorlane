//! Dialing peers and reusing their connections.
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tl_core::{Result, invalid};
use tl_types::{PeerId, PeerInfo};
use tokio::time::{Instant, timeout};

use super::connection::{Connection, dial_quic, dial_tcp};
use super::frame::send_control;
use super::listener::Route;
use super::stream::{Broken, Reader, SendStream, Wire, lost};
use super::tls::Tls;
use crate::TransportTier;

const DIAL: Duration = Duration::from_secs(5);
/// How long a peer that could not be reached directly is reached through the relay only.
const DETOUR: Duration = Duration::from_secs(30);

/// A relay that forwards streams for peers without a reachable address. Written `<peer_id>@<host>:<port>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayAddr {
    pub peer_id: PeerId,
    pub addr: String,
}

impl RelayAddr {
    pub fn parse(text: &str) -> Result<Self> {
        let (peer_id, addr) =
            text.split_once('@').ok_or_else(|| invalid("expected <peer_id>@<host>:<port>"))?;
        Ok(Self { peer_id: peer_id.into(), addr: addr.into() })
    }
}

impl std::fmt::Display for RelayAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}@{}", self.peer_id, self.addr)
    }
}

pub(crate) struct Opened {
    pub out: SendStream,
    pub input: Reader,
    pub tier: TransportTier,
}

/// Connections to other peers.
pub(crate) struct Links {
    tls: Arc<Tls>,
    quic: quinn::Endpoint,
    region: String,
    relay: Option<RelayAddr>,
    connections_per_peer: usize,
    links: Mutex<HashMap<PeerId, Arc<Link>>>,
    handshakes: AtomicU64,
}

/// Connections to one endpoint. Streams take turns on them.
struct Link {
    peer: PeerId,
    addr: String,
    tier: TransportTier,
    slots: Vec<tokio::sync::Mutex<Slot>>,
    next: AtomicUsize,
    detour_until: Mutex<Option<Instant>>,
}

#[derive(Default)]
struct Slot {
    connection: Option<Connection>,
    /// Counts dials, so that a stream that failed only discards the connection it used.
    dials: u64,
}

impl Links {
    pub fn new(
        tls: Arc<Tls>,
        quic: quinn::Endpoint,
        region: String,
        relay: Option<RelayAddr>,
        connections_per_peer: usize,
    ) -> Self {
        let (links, handshakes) = (Mutex::default(), AtomicU64::new(0));
        Self { tls, quic, region, relay, connections_per_peer, links, handshakes }
    }

    /// Completed handshakes of outgoing connections.
    pub fn handshakes(&self) -> u64 {
        self.handshakes.load(Ordering::Relaxed)
    }

    /// Open a stream to `peer`: TCP inside its region, QUIC between regions, and the relay for a peer
    /// that waits there or cannot be reached directly.
    pub async fn open(&self, peer: &PeerInfo, run_id: &str) -> Wire<Opened> {
        let from = self.tls.peer_id.clone();
        let route = Route { from, to: peer.peer_id.clone(), run_id: run_id.to_owned() };
        if peer.addr.contains('@') {
            return self.open_relayed(&RelayAddr::parse(&peer.addr)?, &route).await;
        }
        let tier = if peer.region == self.region { TransportTier::TcpMtls } else { TransportTier::QuicMtls };
        let link = self.link(&peer.peer_id, &peer.addr, tier);
        let Some(relay) = &self.relay else { return self.open_on(&link, &route).await };
        if !link.detour() {
            match self.open_on(&link, &route).await {
                Err(Broken::Lost(_)) => link.take_detour(),
                opened => return opened,
            }
        }
        self.open_relayed(relay, &route).await
    }

    async fn open_relayed(&self, relay: &RelayAddr, route: &Route) -> Wire<Opened> {
        self.open_on(&self.link(&relay.peer_id, &relay.addr, TransportTier::Relay), route).await
    }

    fn link(&self, peer: &str, addr: &str, tier: TransportTier) -> Arc<Link> {
        let mut links = self.links.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(link) = links.get(peer).filter(|link| link.addr == addr && link.tier == tier) {
            return link.clone();
        }
        let slots = (0..self.connections_per_peer.max(1)).map(|_| Default::default()).collect();
        let (next, detour_until) = (AtomicUsize::new(0), Mutex::default());
        let link = Link { peer: peer.into(), addr: addr.into(), tier, slots, next, detour_until };
        let link = Arc::new(link);
        links.insert(peer.into(), link.clone());
        link
    }

    /// Close connections to peers that left. Relays are not in the membership and stay.
    pub fn retain(&self, live: impl Fn(&str) -> bool) {
        let mut links = self.links.lock().unwrap_or_else(PoisonError::into_inner);
        links.retain(|peer, link| link.tier == TransportTier::Relay || live(peer));
    }

    /// Whether a connection to `peer` was used before.
    pub fn connected(&self, peer: &str) -> bool {
        self.links.lock().unwrap_or_else(PoisonError::into_inner).contains_key(peer)
    }

    async fn open_on(&self, link: &Link, route: &Route) -> Wire<Opened> {
        let slot = &link.slots[link.next.fetch_add(1, Ordering::Relaxed) % link.slots.len()];
        loop {
            let (connection, dials, reused) = {
                // Streams that need the same connection wait for one dial. Other peers do not.
                let mut slot = slot.lock().await;
                let reused = slot.connection.is_some();
                if !reused {
                    slot.connection = Some(self.dial(link).await?);
                    slot.dials += 1;
                }
                (slot.connection.clone(), slot.dials, reused)
            };
            let Some(connection) = connection else { return Err(lost("no connection")) };
            let opened = async {
                let (mut out, input) = connection.open().await?;
                send_control(&mut out, route).await?;
                Ok(Opened { out, input: Reader::new(input), tier: link.tier })
            };
            let opened = opened.await;
            if let Err(Broken::Lost(_)) = &opened {
                let mut slot = slot.lock().await;
                if slot.dials == dials {
                    slot.connection = None;
                }
                // The connection may have ended while it was idle.
                if reused {
                    continue;
                }
            }
            return opened;
        }
    }

    async fn dial(&self, link: &Link) -> Wire<Connection> {
        let dial = async {
            match link.tier {
                TransportTier::QuicMtls => dial_quic(&self.quic, &link.peer, &link.addr).await,
                _ => dial_tcp(&self.tls, &link.peer, &link.addr).await,
            }
        };
        let connection = timeout(DIAL, dial).await.map_err(|_| lost("connecting took too long"))??;
        self.handshakes.fetch_add(1, Ordering::Relaxed);
        Ok(connection)
    }
}

impl Link {
    fn detour(&self) -> bool {
        let until = *self.detour_until.lock().unwrap_or_else(PoisonError::into_inner);
        until.is_some_and(|until| Instant::now() < until)
    }

    fn take_detour(&self) {
        *self.detour_until.lock().unwrap_or_else(PoisonError::into_inner) = Some(Instant::now() + DETOUR);
    }
}
