//! Leases on nodes: the node registry, placement, the `lease/<gen>` streams the coordinator
//! opens on node links, the `publish/<gen>/<table>` streams acks go back on, and liveness.
//!
//! - A node joins when `serve_node` takes its link, and says `Hello` on `node` (K7). Leases with
//!   no node to take them wait, oldest first, and go out as nodes join.
//! - Placement takes the node that fits the lease's workers and holds the fewest leases. A node
//!   fits when its version is the cluster's, its labels match the workers' host patterns, and
//!   its free cpu, gpu and memory hold one worker of each definition.
//! - A lease stream carries `Lease`, `Fence`, `Steal` and `Followers` out and `Ended`, `Stolen`
//!   back. A lost node fences its gens with their frontier, and they are relet (`fence`).
//!
//! State is per node, lease and publish stream.

use crate::Shared;
use crate::intake::StreamId;
use fg_link::{Link, Stream};
use fg_model::ids::GenId;
use fg_model::rpc::WorkerDef;
use fg_model::wire::{Hello, Lease, Msg};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::time::Instant;

/// The cluster version: nodes on another version get no leases.
pub(crate) const VERSION: &str = env!("CARGO_PKG_VERSION");

pub(crate) struct NodeRef {
    link: Arc<Link>,
    pub(crate) hello: Option<Hello>,
    pub(crate) leases: BTreeSet<GenId>,
    pub(crate) seen: Instant,
}

/// A granted lease: where it runs and its stream. The lease is kept for a relet.
pub(crate) struct Held {
    pub(crate) node: u64,
    pub(crate) stream: Option<Arc<Stream>>,
    pub(crate) lease: Lease,
}

#[derive(Default)]
pub(crate) struct Fleet {
    next: u64,
    pub(crate) nodes: BTreeMap<u64, NodeRef>,
    pub(crate) leases: HashMap<GenId, Held>,
    waiting: VecDeque<Lease>,
    publish: HashMap<StreamId, Arc<Stream>>,
    /// Lost gens waiting for a relet, with the latest round started when they were fenced.
    pub(crate) relets: Vec<(GenId, u64)>,
}

/// What a node offers: free cpu, gpu and memory bytes, labels and version.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Offer {
    pub cpu: f64,
    pub gpu: f64,
    pub memory: u64,
    pub labels: Vec<String>,
    pub version: String,
}

/// `memory` text as bytes: `512MB`, `2GB`, `1.5GiB` or plain bytes; empty is 0.
pub fn bytes(text: &str) -> Option<u64> {
    let t = text.trim();
    let split = t.find(|c: char| c.is_ascii_alphabetic()).unwrap_or(t.len());
    let (n, unit) = (t[..split].trim(), t[split..].to_ascii_uppercase());
    let n: f64 = if n.is_empty() { 0.0 } else { n.parse().ok()? };
    let scale = match unit.as_str() {
        "" | "B" => 1.0,
        "KB" => 1e3,
        "MB" => 1e6,
        "GB" => 1e9,
        "TB" => 1e12,
        "KIB" => 1024.0,
        "MIB" => 1024f64.powi(2),
        "GIB" => 1024f64.powi(3),
        "TIB" => 1024f64.powi(4),
        _ => return None,
    };
    Some((n * scale) as u64)
}

/// A host pattern: `*` matches any run of characters.
fn matches(pattern: &str, label: &str) -> bool {
    match pattern.split_once('*') {
        None => pattern == label,
        Some((head, rest)) => {
            label.starts_with(head)
                && (0..=label.len() - head.len()).any(|i| matches(rest, &label[head.len() + i..]))
        }
    }
}

/// Whether one worker of each definition fits `offer` on cluster `version`.
pub fn fits(offer: &Offer, workers: &[WorkerDef], version: &str) -> bool {
    let hosts = |w: &WorkerDef| {
        w.hosts.is_empty() || w.hosts.iter().any(|h| offer.labels.iter().any(|l| matches(h, l)))
    };
    let cpu: f64 = workers.iter().map(|w| w.cpu).sum();
    let gpu: f64 = workers.iter().map(|w| w.gpu).sum();
    let memory: Option<u64> = workers.iter().map(|w| bytes(&w.memory)).sum();
    let fit = cpu <= offer.cpu + 1e-9 && gpu <= offer.gpu + 1e-9 && memory.is_some_and(|m| m <= offer.memory);
    offer.version == version && workers.iter().all(hosts) && fit
}

/// The index of the fitting offer with the fewest leases.
pub fn place(offers: &[(Offer, usize)], workers: &[WorkerDef], version: &str) -> Option<usize> {
    let fitting = offers.iter().enumerate().filter(|(_, (o, _))| fits(o, workers, version));
    fitting.min_by_key(|(_, (_, n))| *n).map(|(i, _)| i)
}

/// What a node offers now: its Hello less the workers of the leases it holds.
fn offer(n: &NodeRef, leases: &HashMap<GenId, Held>) -> Offer {
    let Some(h) = &n.hello else {
        // A node that has not said Hello yet (local mode) offers what any lease asks.
        let version = VERSION.to_owned();
        return Offer { cpu: f64::MAX, gpu: f64::MAX, memory: u64::MAX, labels: vec![], version };
    };
    let held = n.leases.iter().filter_map(|g| leases.get(g)).flat_map(|l| &l.lease.env.workers);
    let (mut cpu, mut gpu, mut memory) = (h.cpu, h.gpu, h.memory);
    for w in held {
        (cpu, gpu, memory) = (cpu - w.cpu, gpu - w.gpu, memory.saturating_sub(bytes(&w.memory).unwrap_or(0)));
    }
    Offer { cpu, gpu, memory, labels: h.labels.clone(), version: h.version.clone() }
}

impl Fleet {
    pub(crate) fn join(&mut self, link: Arc<Link>) -> u64 {
        self.next += 1;
        let node = NodeRef { link, hello: None, leases: BTreeSet::new(), seen: Instant::now() };
        self.nodes.insert(self.next, node);
        self.next
    }

    /// Every gen holding a lease.
    pub(crate) fn gens(&self) -> Vec<GenId> {
        self.leases.keys().copied().collect()
    }

    /// The node for `lease`, or `None` to wait.
    fn pick(&self, lease: &Lease) -> Option<u64> {
        let ids: Vec<u64> = self.nodes.keys().copied().collect();
        let offers: Vec<(Offer, usize)> = ids
            .iter()
            .map(|id| (offer(&self.nodes[id], &self.leases), self.nodes[id].leases.len()))
            .collect();
        place(&offers, &lease.env.workers, VERSION).map(|i| ids[i])
    }

    pub(crate) fn publish(&mut self, id: StreamId, stream: Arc<Stream>) {
        self.publish.insert(id, stream);
    }

    /// Forgets a publish stream that ended, unless a newer one replaced it.
    pub(crate) fn unpublish(&mut self, id: StreamId, stream: &Arc<Stream>) {
        if self.publish.get(&id).is_some_and(|s| Arc::ptr_eq(s, stream)) {
            self.publish.remove(&id);
        }
    }
}

impl Shared {
    /// Places `lease` on a node and sends it on a new `lease/<gen>` stream; with no node that
    /// fits, it waits for one.
    pub(crate) async fn grant(self: &Arc<Self>, lease: Lease) {
        let picked = {
            let mut fleet = self.fleet.lock().unwrap();
            match fleet.pick(&lease) {
                Some(node) => {
                    let link = fleet.nodes[&node].link.clone();
                    fleet.nodes.get_mut(&node).expect("picked").leases.insert(lease.generation);
                    let held = Held { node, stream: None, lease: lease.clone() };
                    fleet.leases.insert(lease.generation, held);
                    Some(link)
                }
                None => {
                    fleet.waiting.push_back(lease.clone());
                    None
                }
            }
        };
        let Some(link) = picked else { return };
        let g = lease.generation;
        let opened = match link.open(&format!("lease/{}", g.0)).await {
            Ok(stream) => stream.send(Msg::Lease(Box::new(lease))).await.map(|_| Arc::new(stream)),
            Err(e) => Err(e),
        };
        // On an error the node is going: its accept loop ends and fences the gen.
        if let Ok(stream) = opened {
            if let Some(held) = self.fleet.lock().unwrap().leases.get_mut(&g) {
                held.stream = Some(stream.clone());
            }
            tokio::spawn(lease_stream(self.clone(), stream));
        }
    }

    /// Sends the leases that waited for a node.
    pub(crate) async fn place_waiting(self: &Arc<Self>) {
        let waiting: Vec<Lease> = self.fleet.lock().unwrap().waiting.drain(..).collect();
        for lease in waiting {
            self.grant(lease).await;
        }
    }

    /// Acks stream `(g, t)` up to `seq`, with a new id block when `ids` is not empty.
    pub(crate) async fn ack(&self, g: GenId, t: fg_model::ids::TableId, seq: u64, ids: std::ops::Range<u64>) {
        let stream = self.fleet.lock().unwrap().publish.get(&(g, t)).cloned();
        if let Some(stream) = stream {
            let _ = stream.send(Msg::Ack { seq, ids, blocks: 0..0 }).await;
        }
    }

    /// A drained gen gives its lease back: its streams close.
    pub(crate) async fn release(&self, g: GenId) {
        let (held, publish) = {
            let mut fleet = self.fleet.lock().unwrap();
            let held = fleet.leases.remove(&g);
            if let Some(n) = held.as_ref().and_then(|h| fleet.nodes.get_mut(&h.node)) {
                n.leases.remove(&g);
            }
            let ids: Vec<StreamId> = fleet.publish.keys().filter(|id| id.0 == g).copied().collect();
            (held, ids.into_iter().filter_map(|id| fleet.publish.remove(&id)).collect::<Vec<_>>())
        };
        if let Some(stream) = held.and_then(|h| h.stream) {
            stream.close().await;
        }
        for s in publish {
            s.close().await;
        }
    }

    /// The stream of gen `g`'s lease, while it is held.
    pub(crate) fn lease_stream(&self, g: GenId) -> Option<Arc<Stream>> {
        self.fleet.lock().unwrap().leases.get(&g).and_then(|h| h.stream.clone())
    }
}

/// Reads what a node sends back on a lease stream.
async fn lease_stream(s: Arc<Shared>, stream: Arc<Stream>) {
    while let Ok(Some(msg)) = stream.recv().await {
        match msg {
            Msg::Ended(e) => s.ended(e),
            // Steals are MVP 2's shrink; a node that answers one gave nothing up yet.
            Msg::Stolen(_) => {}
            _ => {
                stream.fail("lease streams carry Ended and Stolen").await;
                return;
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/leases.rs"]
pub(crate) mod tests;
