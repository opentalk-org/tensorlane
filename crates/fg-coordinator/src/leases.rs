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
use fg_model::wire::{Ended, Follower, Followers, Hello, Lease, LiveInput, Msg, NodeLoad, Outcome, Push};
use fg_store::serve::{LeaseSet, NodeLease};
use std::{collections::BTreeMap, collections::BTreeSet, collections::HashMap, collections::VecDeque};
use std::{sync::Arc, time::Instant};

/// The cluster version: nodes on another version get no leases.
pub(crate) const VERSION: &str = env!("CARGO_PKG_VERSION");
use crate::placement::{Offer, Procs, need};

pub(crate) struct NodeRef {
    pub(crate) link: Arc<Link>,
    pub(crate) hello: Option<Hello>,
    pub(crate) leases: BTreeSet<GenId>,
    pub(crate) seen: Instant,
    /// The load of its last Beat.
    pub(crate) load: NodeLoad,
    /// Removed by `fg cluster rm`: it gets no new leases.
    pub(crate) draining: bool,
    /// No Beat for the lease TTL: its leases were fenced, and it gets none until it beats again.
    pub(crate) silent: bool,
    /// Whether `fg.nodes` shows it alive: after a failed write it differs from `!silent` till a beat.
    pub(crate) listed: bool,
    /// The workers `fg.workers` shows: set only once their rows land.
    pub(crate) workers: Vec<fg_model::wire::WorkerState>,
    /// Its `node` stream, once it said hello: control commands (`Scale`) go there.
    pub(crate) control: Option<Arc<Stream>>,
}

/// A granted lease: where it runs and its stream. The lease is kept for a relet.
pub(crate) struct Held {
    pub(crate) node: u64,
    pub(crate) stream: Option<Arc<Stream>>,
    pub(crate) lease: Lease,
}

/// A gen's steal state: an ask in flight, or fenced (never asked again).
pub(crate) enum Stealing {
    Asking(tokio::task::AbortHandle),
    Fenced,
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
    /// Gens asked to `Steal` that have not answered, with the asking task: never asked twice.
    pub(crate) stealing: BTreeMap<GenId, Stealing>,
    pub(crate) publish: HashMap<StreamId, Arc<Stream>>,
    /// Lease streams whose `Lease` is being sent: a fence fails them too (`streams_of`).
    sending: HashMap<GenId, Arc<Stream>>,
    /// Lost gens waiting for a relet, with the latest round started when they were fenced.
    pub(crate) relets: Vec<(GenId, u64)>,
}

/// What a node offers now: its Hello less the workers of the leases it holds.
fn offer(n: &NodeRef, leases: &HashMap<GenId, Held>) -> Offer {
    let Some(h) = &n.hello else {
        // A node that has not said Hello yet (local mode) offers what any lease asks.
        let version = VERSION.to_owned();
        return Offer { cpu: f64::MAX, gpu: f64::MAX, memory: u64::MAX, labels: vec![], version };
    };
    let held = n.leases.iter().filter_map(|g| leases.get(g)).map(|l| &l.lease);
    let (mut cpu, mut gpu, mut memory) = (h.cpu, h.gpu, h.memory);
    for (c, g, m) in held.map(|l| need(&l.env.workers, Procs::of(l).most())) {
        (cpu, gpu, memory) = (cpu - c, gpu - g, memory.saturating_sub(m.unwrap_or(0)));
    }
    Offer { cpu, gpu, memory, ..whole(h) }
}

/// A node's whole capacity, from its Hello; `hosts=` patterns match its id, host and labels.
fn whole(h: &Hello) -> Offer {
    let labels = [&[h.node.clone(), h.host.clone()][..], &h.labels].concat();
    Offer { cpu: h.cpu, gpu: h.gpu, memory: h.memory, labels, version: h.version.clone() }
}

impl NodeRef {
    /// How its workers reach the cluster: `tcp+tls` from another machine, else `memfd`.
    pub(crate) fn transport(&self) -> &'static str {
        if self.link.peer().addr.is_empty() { "memfd" } else { "tcp+tls" }
    }

    /// The worker definitions of the leases it holds.
    pub(crate) fn defs(&self, leases: &HashMap<GenId, Held>) -> Vec<fg_model::rpc::WorkerDef> {
        self.leases.iter().filter_map(|g| leases.get(g)).flat_map(|l| l.lease.env.workers.clone()).collect()
    }
}

impl Fleet {
    pub(crate) fn join(&mut self, link: Arc<Link>) -> u64 {
        self.next += 1;
        let (hello, control, leases, workers, seen) = (None, None, BTreeSet::new(), vec![], Instant::now());
        let (draining, silent, listed, load) = (false, false, false, NodeLoad::default());
        let node = NodeRef { link, hello, leases, seen, load, draining, silent, listed, workers, control };
        self.nodes.insert(self.next, node);
        self.next
    }

    /// Every gen holding a lease.
    pub(crate) fn gens(&self) -> Vec<GenId> {
        self.leases.keys().copied().collect()
    }

    /// Each node that takes leases: its id, what it offers now and how many leases it holds.
    pub(crate) fn offers(&self) -> Vec<(u64, (Offer, usize))> {
        let open = self.nodes.iter().filter(|(_, n)| !n.draining && !n.silent);
        open.map(|(id, n)| (*id, (offer(n, &self.leases), n.leases.len()))).collect()
    }

    /// A node for each of `leases`, all or none.
    pub(crate) fn pick_all(&self, leases: &[Lease]) -> Option<Vec<u64>> {
        let (ids, offers): (Vec<u64>, Vec<_>) = self.offers().into_iter().unzip();
        let each: Vec<_> = leases.iter().map(|l| (&l.env.workers[..], Procs::of(l))).collect();
        let picked = crate::placement::place_all(&offers, &each, VERSION)?;
        Some(picked.into_iter().map(|i| ids[i]).collect())
    }

    /// A node's name and data address (O-D5), empty before its Hello.
    pub(crate) fn addr(&self, node: u64) -> (String, String) {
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
            let writes = |h: &&Held| crate::facts::writes(&h.lease).contains(&input.table);
            let producers =
                self.leases.values().filter(writes).map(|h| (h.lease.generation, self.addr(h.node).1));
            input.producers = producers.collect();
        }
    }

    /// `Followers` for each held writer of `tables`.
    pub(crate) fn refollow(&self, tables: &BTreeSet<TableId>) -> Vec<(Arc<Stream>, Followers)> {
        let writes = |h: &Held| Some((h.stream.clone()?, crate::facts::writes(&h.lease)));
        let each = self.leases.values().filter_map(writes);
        let each =
            each.flat_map(|(s, w)| w.into_iter().filter(|t| tables.contains(t)).map(move |t| (s.clone(), t)));
        each.map(|(stream, table)| (stream, Followers { table, followers: self.followers(table) })).collect()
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
        self.nodes.values().filter_map(|n| n.hello.as_ref()).map(whole).collect()
    }

    /// The live leases, as `fg.nodes.leases` lists them: each region's rank, bucket and fragment
    /// range.
    pub(crate) fn node_leases(&self, org: &str, project: &str) -> Vec<NodeLease> {
        let lease = |h: &Held| {
            let r = &h.lease.region;
            let set = |name: &str, (lo, hi): (u32, u32)| LeaseSet { set: name.into(), lo, hi };
            let ids = r.fragments.iter().flatten().map(|i| i.0 as u32);
            let range = ids.clone().min().zip(ids.max());
            let sets = [("rank", r.rank), ("bucket", r.bucket), ("fragments", range)];
            let sets = sets.into_iter().filter_map(|(name, x)| Some(set(name, x?))).collect();
            let (node, org, project) = (self.addr(h.node).0, org.to_owned(), project.to_owned());
            NodeLease { node, org, project, job: h.lease.job, generation: h.lease.generation.0, sets }
        };
        self.leases.values().map(lease).collect()
    }

    /// Marks silent the nodes that said Hello and have not beaten for `ttl`, and takes their
    /// leases: the gens to fence, and the silenced nodes' Hellos.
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

    /// The nodes whose `fg.nodes` row is stale: `(node, hello, alive)`.
    pub(crate) fn unlisted(&self) -> Vec<(u64, Hello, bool)> {
        let stale = self.nodes.iter().filter(|(_, n)| n.listed == n.silent);
        stale.filter_map(|(id, n)| Some((*id, n.hello.clone()?, !n.silent))).collect()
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
    /// Every lease names the placed tables (`store=`), so its node reads and writes them there.
    pub(crate) async fn send_lease(self: &Arc<Self>, link: Arc<Link>, mut lease: Lease) {
        let (g, table) = (lease.generation, lease.table);
        let Ok(tables) = self.catalog.tables().await else { return }; // unsent: the lease expires and is relet
        lease.state.stores = tables.into_iter().filter_map(|t| Some((t.id, t.store?))).collect();
        lease.state.manifests = fg_store::tables::manifest_files(&self.store, &lease.lance).await;
        let node = self.fleet.lock().unwrap().leases.get(&g).map(|h| h.node);
        if let Some(h) = lease.env.bundle.as_deref()
            && lease.env.bundle_at.is_none()
        {
            lease.env.bundle_at = self.blob_at(h).await.ok().flatten(); // stored since the job began
        }
        let located = lease.env.bundle_at.is_some();
        lease.env.bundle_bytes = lease.env.bundle.as_deref().and_then(|h| self.carried(h, node?, g, located));
        let Ok(stream) = link.open(&format!("lease/{}", g.0)).await.map(Arc::new) else { return };
        let fenced = {
            let mut fleet = self.fleet.lock().unwrap();
            fleet.sending.insert(g, stream.clone()); // a fence fails it while its node holds the send
            !fleet.leases.contains_key(&g) || matches!(fleet.stealing.get(&g), Some(Stealing::Fenced))
        };
        if fenced {
            stream.fail("its generation is fenced").await;
        }
        let producers: BTreeSet<_> = lease.inputs.iter().flat_map(|i| &i.producers).map(|p| p.0).collect();
        eprintln!("PROBE lease send {g:?}");
        let sent = stream.send(Msg::Lease(Box::new(lease))).await;
        eprintln!("PROBE lease sent {g:?} {}", sent.is_ok());
        self.fleet.lock().unwrap().sending.remove(&g);
        // On an error the gen is fenced, or its node is going: its accept loop ends and fences it.
        if sent.is_ok() {
            // The lease names its table's followers; those of the other tables it writes follow.
            // Its writers released before its stream was held here end now, as `release` ends them.
            let mut others = BTreeSet::new();
            let ended: Vec<GenId> = {
                let mut fleet = self.fleet.lock().unwrap(); // a block: a guard is never held across an await
                if let Some(held) = fleet.leases.get_mut(&g) {
                    held.stream = Some(stream.clone());
                    others.extend(crate::facts::writes(&held.lease).into_iter().filter(|t| *t != table));
                }
                producers.into_iter().filter(|p| !fleet.leases.contains_key(p)).collect()
            };
            eprintln!("PROBE lease {g:?} late ends {ended:?}");
            for generation in ended {
                let ended = Ended { generation, last: vec![], outcome: Outcome::Done };
                let _ = stream.send(Msg::Ended(ended)).await;
            }
            self.send_followers(&others).await;
            tokio::spawn(lease_stream(self.clone(), stream));
        }
    }

    /// Tells the writers of `tables` who follows them now.
    pub(crate) async fn send_followers(&self, tables: &BTreeSet<TableId>) {
        let sends = self.fleet.lock().unwrap().refollow(tables);
        for (stream, followers) in sends {
            eprintln!("PROBE followers to {}", stream.name());
            let _ = stream.send(Msg::Followers(followers)).await;
        }
    }

    /// Tells each held lease that reads a table one of `granted` writes about that writer, so
    /// its live edge waits for the writer's end (`Ended` on release).
    pub(crate) async fn announce(&self, granted: &[(GenId, Vec<TableId>)]) {
        let sends: Vec<(Arc<Stream>, Push)> = {
            let fleet = self.fleet.lock().unwrap();
            let mut out = vec![];
            for (writer, tables) in granted {
                for h in fleet.leases.values().filter(|h| h.lease.generation != *writer) {
                    let read = h.lease.inputs.iter().filter(|i| tables.contains(&i.table));
                    let push = |i: &LiveInput| Push { table: i.table, writer: *writer };
                    out.extend(read.filter_map(|i| Some((h.stream.clone()?, push(i)))));
                }
            }
            out
        };
        for (stream, push) in sends {
            let _ = stream.send(Msg::Push(push)).await;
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
    pub(crate) async fn ack(&self, g: GenId, t: TableId, seq: u64, ids: std::ops::Range<u64>) {
        let stream = self.fleet.lock().unwrap().publish.get(&(g, t)).cloned();
        if let Some(stream) = stream {
            let _ = stream.send(Msg::Ack { seq, ids, blocks: 0..0 }).await;
        }
    }

    /// The lease streams of the gens that read a table in `writes`.
    pub(crate) fn readers(&self, writes: &[TableId]) -> Vec<Arc<Stream>> {
        let fleet = self.fleet.lock().unwrap();
        let reads = |h: &&Held| h.lease.inputs.iter().any(|i| writes.contains(&i.table));
        fleet.leases.values().filter(reads).filter_map(|h| h.stream.clone()).collect()
    }

    /// A drained gen gives its lease back: its streams close.
    pub(crate) async fn release(self: &Arc<Self>, g: GenId) {
        let (held, publish) = {
            let mut fleet = self.fleet.lock().unwrap();
            let held = fleet.leases.remove(&g);
            fleet.stealing.remove(&g);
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
        eprintln!("PROBE release {g:?}");
        let read: BTreeSet<TableId> = held.iter().flat_map(|h| &h.lease.inputs).map(|i| i.table).collect();
        self.send_followers(&read).await;
        // Its followers wait for every writer's end: one whose edge never opened ends here.
        let writes = held.as_ref().map(|h| crate::facts::writes(&h.lease)).unwrap_or_default();
        for f in self.readers(&writes) {
            let ended = Ended { generation: g, last: vec![], outcome: Outcome::Done };
            let _ = f.send(Msg::Ended(ended)).await;
        }
        // A silent node's streams may hold no credit: their close waits a beat at most.
        let close =
            |s: Arc<Stream>| async move { drop(tokio::time::timeout(self.config.beat, s.close()).await) };
        for s in held.and_then(|h| h.stream).into_iter().chain(publish) {
            close(s).await;
        }
        eprintln!("PROBE release {g:?} closed");
        self.place_waiting().await; // its node's capacity is free
        eprintln!("PROBE release {g:?} done");
    }

    /// The lease and publish streams of gen `g`, its lease stream also while the lease is sent.
    pub(crate) fn streams_of(&self, g: GenId) -> Vec<Arc<Stream>> {
        let fleet = self.fleet.lock().unwrap();
        let publish = fleet.publish.iter().filter(|(id, _)| id.0 == g).map(|(_, s)| s.clone());
        let lease = fleet.leases.get(&g).and_then(|h| h.stream.clone()).or(fleet.sending.get(&g).cloned());
        lease.into_iter().chain(publish).collect()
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
