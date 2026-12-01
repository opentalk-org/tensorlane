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
use fg_model::ids::{GenId, TableId};
use fg_model::rpc::WorkerDef;
use fg_model::wire::{Follower, Followers, Hello, Lease, Msg, NodeLoad};
use fg_store::serve::{LeaseSet, NodeLease};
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
    /// The load of its last Beat.
    pub(crate) load: NodeLoad,
    /// Removed by `fg cluster rm`: it gets no new leases.
    pub(crate) draining: bool,
    /// No Beat for the lease TTL: its leases were fenced, and it gets none until it beats again.
    pub(crate) silent: bool,
    /// The workers of its last Beat that changed `fg.workers`.
    pub(crate) workers: Vec<fg_model::wire::WorkerState>,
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
    /// Leases, or rank groups, waiting for room.
    pub(crate) waiting: VecDeque<Vec<Lease>>,
    /// The gens of each rank group with a placed lease.
    pub(crate) groups: Vec<Vec<GenId>>,
    /// Gens asked to `Steal` that have not answered: never asked twice.
    pub(crate) stealing: BTreeSet<GenId>,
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
    Offer { cpu, gpu, memory, labels: names(h), version: h.version.clone() }
}

/// What `hosts=` patterns match: the node's id, its host and its labels.
fn names(h: &Hello) -> Vec<String> {
    [&[h.node.clone(), h.host.clone()][..], &h.labels].concat()
}

impl NodeRef {
    /// How its workers reach the cluster: `tcp+tls` from another machine, else `memfd`.
    pub(crate) fn transport(&self) -> &'static str {
        if self.link.peer().addr.is_empty() { "memfd" } else { "tcp+tls" }
    }

    /// The worker definitions of the leases it holds.
    pub(crate) fn defs(&self, leases: &HashMap<GenId, Held>) -> Vec<WorkerDef> {
        self.leases.iter().filter_map(|g| leases.get(g)).flat_map(|l| l.lease.env.workers.clone()).collect()
    }
}

impl Fleet {
    pub(crate) fn join(&mut self, link: Arc<Link>) -> u64 {
        self.next += 1;
        let node = NodeRef {
            link,
            hello: None,
            leases: BTreeSet::new(),
            seen: Instant::now(),
            load: NodeLoad::default(),
            draining: false,
            silent: false,
            workers: vec![],
        };
        self.nodes.insert(self.next, node);
        self.next
    }

    /// Every gen holding a lease.
    pub(crate) fn gens(&self) -> Vec<GenId> {
        self.leases.keys().copied().collect()
    }

    /// A node for each of `leases`, all or none.
    pub(crate) fn pick_all(&self, leases: &[Lease]) -> Option<Vec<u64>> {
        let ids: Vec<u64> =
            self.nodes.iter().filter(|(_, n)| !n.draining && !n.silent).map(|(id, _)| *id).collect();
        let offers: Vec<(Offer, usize)> = ids
            .iter()
            .map(|id| (offer(&self.nodes[id], &self.leases), self.nodes[id].leases.len()))
            .collect();
        let each: Vec<&[WorkerDef]> = leases.iter().map(|l| &l.env.workers[..]).collect();
        let picked = crate::groups::place_all(&offers, &each, VERSION)?;
        Some(picked.into_iter().map(|i| ids[i]).collect())
    }

    /// A node's name and data address (O-D5), empty before its Hello.
    fn addr(&self, node: u64) -> (String, String) {
        let hello = self.nodes.get(&node).and_then(|n| n.hello.as_ref());
        hello.map_or_else(Default::default, |h| (h.node.clone(), h.data.clone()))
    }

    /// The gens that read `table` live, oldest first (O-D5).
    pub(crate) fn followers(&self, table: TableId) -> Vec<Follower> {
        let reads = |h: &&Held| h.lease.inputs.iter().any(|i| i.table == table);
        let mut out: Vec<Follower> = (self.leases.values().filter(reads))
            .map(|h| {
                let (node, addr) = self.addr(h.node);
                Follower { generation: h.lease.generation, node, addr }
            })
            .collect();
        out.sort_by_key(|f| f.generation);
        out
    }

    /// Fills a lease being placed on `node`: who follows its table, and who writes its inputs.
    fn wire(&self, lease: &mut Lease) {
        lease.followers = self.followers(lease.table);
        for input in &mut lease.inputs {
            let writes = |h: &&Held| h.lease.table == input.table;
            let producers =
                self.leases.values().filter(writes).map(|h| (h.lease.generation, self.addr(h.node).1));
            input.producers = producers.collect();
        }
    }

    /// `Followers` for each held writer of `tables`.
    pub(crate) fn refollow(&self, tables: &BTreeSet<TableId>) -> Vec<(Arc<Stream>, Followers)> {
        let writers = self.leases.values().filter(|h| tables.contains(&h.lease.table));
        let with = |h: &Held| Some((h.stream.clone()?, h.lease.table));
        let out = writers
            .filter_map(with)
            .map(|(s, table)| (s, Followers { table, followers: self.followers(table) }));
        out.collect()
    }

    /// Records `lease` as held on `node`; returns the node's link.
    pub(crate) fn hold(&mut self, node: u64, lease: &mut Lease) -> Arc<Link> {
        self.wire(lease);
        let n = self.nodes.get_mut(&node).expect("picked");
        n.leases.insert(lease.generation);
        let held = Held { node, stream: None, lease: lease.clone() };
        self.leases.insert(lease.generation, held);
        n.link.clone()
    }

    /// Each node's whole capacity, from its Hello.
    pub(crate) fn capacities(&self) -> Vec<Offer> {
        let hellos = self.nodes.values().filter_map(|n| n.hello.as_ref());
        let offer = |h: &Hello| (h.cpu, h.gpu, h.memory, names(h), h.version.clone());
        hellos
            .map(offer)
            .map(|(cpu, gpu, memory, labels, version)| Offer { cpu, gpu, memory, labels, version })
            .collect()
    }

    /// The live leases, as `fg.nodes.leases` lists them: each region's rank, bucket and fragment
    /// range.
    pub(crate) fn node_leases(&self, org: &str, project: &str) -> Vec<NodeLease> {
        let lease = |h: &Held| {
            let r = &h.lease.region;
            let set = |name: &str, (lo, hi): (u32, u32)| LeaseSet { set: name.into(), lo, hi };
            let ids = r.fragments.as_ref().filter(|f| !f.is_empty());
            let range = ids.map(|f| {
                (
                    f.iter().map(|i| i.0 as u32).min().unwrap_or(0),
                    f.iter().map(|i| i.0 as u32).max().unwrap_or(0),
                )
            });
            let sets = [
                r.rank.map(|x| set("rank", x)),
                r.bucket.map(|x| set("bucket", x)),
                range.map(|x| set("fragments", x)),
            ];
            let node = self.addr(h.node).0;
            let (org, project) = (org.to_owned(), project.to_owned());
            NodeLease {
                node,
                org,
                project,
                job: h.lease.job,
                generation: h.lease.generation.0,
                sets: sets.into_iter().flatten().collect(),
            }
        };
        self.leases.values().map(lease).collect()
    }

    /// Marks silent the nodes that said Hello and have not beaten for `ttl`, and takes their
    /// leases: the gens to fence.
    pub(crate) fn silence(&mut self, now: Instant, ttl: std::time::Duration) -> Vec<GenId> {
        let quiet =
            |n: &&mut NodeRef| !n.silent && n.hello.is_some() && now.saturating_duration_since(n.seen) > ttl;
        let mut gens = vec![];
        for n in self.nodes.values_mut().filter(quiet) {
            n.silent = true;
            gens.extend(std::mem::take(&mut n.leases));
        }
        gens
    }

    pub(crate) fn publish(&mut self, id: StreamId, stream: Arc<Stream>) {
        self.publish.insert(id, stream);
    }

    pub(crate) fn publish_stream(&self, id: StreamId) -> Option<Arc<Stream>> {
        self.publish.get(&id).cloned()
    }

    /// Forgets a publish stream that ended, unless a newer one replaced it.
    pub(crate) fn unpublish(&mut self, id: StreamId, stream: &Arc<Stream>) {
        if self.publish.get(&id).is_some_and(|s| Arc::ptr_eq(s, stream)) {
            self.publish.remove(&id);
        }
    }
}

impl Shared {
    /// Sends a placed lease on a new `lease/<gen>` stream of its node's link.
    pub(crate) async fn send_lease(self: &Arc<Self>, link: Arc<Link>, lease: Lease) {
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

    /// Tells the writers of `tables` who follows them now.
    pub(crate) async fn send_followers(&self, tables: &BTreeSet<TableId>) {
        let sends = self.fleet.lock().unwrap().refollow(tables);
        for (stream, followers) in sends {
            let _ = stream.send(Msg::Followers(followers)).await;
        }
    }

    /// Sends the leases that waited for a node.
    pub(crate) async fn place_waiting(self: &Arc<Self>) {
        let waiting: Vec<Vec<Lease>> = self.fleet.lock().unwrap().waiting.drain(..).collect();
        for leases in waiting {
            self.grant_group(leases).await;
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
            fleet.groups.retain_mut(|m| {
                m.retain(|x| *x != g);
                m.len() > 1
            });
            if let Some(n) = held.as_ref().and_then(|h| fleet.nodes.get_mut(&h.node)) {
                n.leases.remove(&g);
            }
            let ids: Vec<StreamId> = fleet.publish.keys().filter(|id| id.0 == g).copied().collect();
            (held, ids.into_iter().filter_map(|id| fleet.publish.remove(&id)).collect::<Vec<_>>())
        };
        let read: BTreeSet<TableId> = held.iter().flat_map(|h| &h.lease.inputs).map(|i| i.table).collect();
        self.send_followers(&read).await;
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
            Msg::Ended(e) => s.ended(e).await,
            Msg::Stolen(stolen) => s.stolen(stolen).await,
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
