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
use fg_model::ids::{GenId, JobId, TableId};
use fg_model::wire::{Ended, Follower, Followers, Hello, Lease, Msg, NodeLoad, Outcome, Push};
use std::{collections::BTreeMap, collections::BTreeSet, collections::HashMap, collections::VecDeque};
use std::{ops::Range, sync::Arc, time::Instant};

/// The cluster version: nodes on another version get no leases.
pub(crate) const VERSION: &str = env!("CARGO_PKG_VERSION");
use crate::placement::{Offer, Procs};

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
    /// The workers of its last Beat, and whether a tick saw them unwritten: the next round, or
    /// else the tick after, writes their rows (`metrics::list_workers`).
    pub(crate) beat: Vec<fg_model::wire::WorkerState>,
    pub(crate) waited: bool,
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
    /// Messages to held leases whose `Lease` is on its way: they follow it (`route`).
    unsent: HashMap<GenId, Vec<Msg>>,
    /// Lost gens waiting for a relet, with the latest round started when they were fenced.
    pub(crate) relets: Vec<(GenId, u64)>,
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
        let (hello, control, leases, (workers, beat), seen) =
            (None, None, BTreeSet::new(), Default::default(), Instant::now());
        let (draining, silent, listed, waited, load) = (false, false, false, false, NodeLoad::default());
        let node = NodeRef {
            link,
            hello,
            leases,
            seen,
            load,
            draining,
            silent,
            listed,
            workers,
            beat,
            waited,
            control,
        };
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
        open.map(|(id, n)| (*id, (crate::placement::offer(n, &self.leases), n.leases.len()))).collect()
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

    /// Whether a lease of `job` held, waiting or in `relet` writes `table`. A relet's live input that
    /// none writes is read whole from the store: its writers ended, and their parts all committed.
    pub(crate) fn written(&self, job: JobId, table: TableId, relet: &[&Lease]) -> bool {
        let held = self.leases.values().map(|h| &h.lease).chain(self.waiting.iter().flatten());
        held.chain(relet.iter().copied()).any(|l| l.job == job && crate::facts::writes(l).contains(&table))
    }

    /// Where a message to held gen `g` goes: its stream, or none while its `Lease` is on its way,
    /// and then `msg` waits to follow it.
    pub(crate) fn route(&mut self, g: GenId, msg: Msg) -> Option<(Arc<Stream>, Msg)> {
        let Some(stream) = self.leases.get(&g)?.stream.clone() else {
            self.unsent.entry(g).or_default().push(msg);
            return None;
        };
        Some((stream, msg))
    }

    /// `Followers` for each held writer of `tables`.
    pub(crate) fn refollow(&mut self, tables: &BTreeSet<TableId>) -> Vec<(Arc<Stream>, Msg)> {
        let writes = |h: &Held| (h.lease.generation, crate::facts::writes(&h.lease));
        let mut msgs = vec![];
        for (g, written) in self.leases.values().map(writes) {
            for table in written.into_iter().filter(|t| tables.contains(t)) {
                msgs.push((g, Msg::Followers(Followers { table, followers: self.followers(table) })));
            }
        }
        msgs.into_iter().filter_map(|(g, msg)| self.route(g, msg)).collect()
    }

    /// `msg` to each held lease other than `g` that reads a table in `writes`.
    pub(crate) fn readers(&mut self, writes: &[TableId], g: GenId, msg: &Msg) -> Vec<(Arc<Stream>, Msg)> {
        let reads =
            |h: &&Held| h.lease.generation != g && h.lease.inputs.iter().any(|i| writes.contains(&i.table));
        let gens: Vec<GenId> = self.leases.values().filter(reads).map(|h| h.lease.generation).collect();
        gens.into_iter().filter_map(|r| self.route(r, msg.clone())).collect()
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
        self.nodes.values().filter_map(|n| n.hello.as_ref()).map(crate::placement::whole).collect()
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
    pub(crate) async fn send_lease(self: Arc<Self>, link: Arc<Link>, mut lease: Lease) {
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
        let mut sent = stream.send(Msg::Lease(Box::new(lease))).await.is_ok();
        // What was routed to it meanwhile follows the lease; once nothing waits, its stream is held.
        let mut others = BTreeSet::new();
        loop {
            let unsent = {
                let mut fleet = self.fleet.lock().unwrap(); // a block: a guard is never held across an await
                let unsent = fleet.unsent.remove(&g).filter(|_| sent).unwrap_or_default();
                if let Some(held) = fleet.leases.get_mut(&g).filter(|_| sent && unsent.is_empty()) {
                    held.stream = Some(stream.clone());
                    others.extend(crate::facts::writes(&held.lease).into_iter().filter(|t| *t != table));
                }
                unsent
            };
            if unsent.is_empty() {
                break;
            }
            for msg in unsent {
                sent &= stream.send(msg).await.is_ok();
            }
        }
        self.fleet.lock().unwrap().sending.remove(&g);
        // On an error the gen is fenced, or its node is going: its accept loop ends and fences it.
        if sent {
            // The lease names its table's followers; those of the other tables it writes follow.
            self.send_followers(&others).await;
            tokio::spawn(lease_stream(self.clone(), stream));
        }
    }

    /// Tells the writers of `tables` who follows them now.
    pub(crate) async fn send_followers(&self, tables: &BTreeSet<TableId>) {
        let sends = self.fleet.lock().unwrap().refollow(tables);
        send_all(sends).await;
    }

    /// Tells each held lease that reads a table one of `granted` writes about that writer, so
    /// its live edge waits for the writer's end (`Ended` on release).
    pub(crate) async fn announce(&self, granted: &[(GenId, Vec<TableId>)]) {
        let sends: Vec<_> = {
            let mut fleet = self.fleet.lock().unwrap();
            let each =
                granted.iter().flat_map(|(w, ts)| ts.iter().map(move |&table| Push { table, writer: *w }));
            each.flat_map(|p| fleet.readers(&[p.table], p.writer, &Msg::Push(p))).collect()
        };
        send_all(sends).await;
    }

    /// Sends the leases that waited for a node.
    pub(crate) async fn place_waiting(self: &Arc<Self>) {
        let waiting: Vec<Vec<Lease>> = self.fleet.lock().unwrap().waiting.drain(..).collect();
        for leases in waiting {
            self.grant_group(leases).await;
        }
    }

    /// Acks stream `(g, t)` up to `seq` and the gen's `siblings` streams, with a new id block when
    /// `ids` is not empty.
    pub(crate) async fn ack(
        &self,
        g: GenId,
        t: TableId,
        seq: u64,
        ids: Range<u64>,
        siblings: Vec<(TableId, u64)>,
    ) {
        let stream = self.fleet.lock().unwrap().publish.get(&(g, t)).cloned();
        if let Some(stream) = stream {
            let _ = stream.send(Msg::Ack { seq, ids, blocks: 0..0, siblings }).await;
        }
    }

    /// A drained gen gives its lease back: its streams close.
    pub(crate) async fn release(self: &Arc<Self>, g: GenId) {
        let (held, publish) = {
            let mut fleet = self.fleet.lock().unwrap();
            let held = fleet.leases.remove(&g);
            fleet.stealing.remove(&g);
            fleet.unsent.remove(&g);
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
        // Its followers wait for every writer's end: one whose edge never opened ends here.
        let writes = held.as_ref().map(|h| crate::facts::writes(&h.lease)).unwrap_or_default();
        let ended = Msg::Ended(Ended { generation: g, last: vec![], outcome: Outcome::Done });
        let sends = self.fleet.lock().unwrap().readers(&writes, g, &ended);
        send_all(sends).await;
        // A silent node's streams may hold no credit: their close waits a beat at most.
        let close =
            |s: Arc<Stream>| async move { drop(tokio::time::timeout(self.config.beat, s.close()).await) };
        for s in held.and_then(|h| h.stream).into_iter().chain(publish) {
            close(s).await;
        }
        self.place_waiting().await; // its node's capacity is free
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

/// Sends each message on its stream, in order.
async fn send_all(sends: Vec<(Arc<Stream>, Msg)>) {
    for (stream, msg) in sends {
        let _ = stream.send(msg).await;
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
