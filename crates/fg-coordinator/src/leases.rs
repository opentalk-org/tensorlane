//! Leases on nodes: registry, placement, `lease/<gen>` streams, `publish/*` acks, and liveness.

use crate::Shared;
use crate::intake::StreamId;
use crate::placement::{Offer, Procs};
use fg_link::{Link, Stream};
use fg_model::ids::{GenId, JobId, TableId};
use fg_model::wire::{Ended, Follower, Followers, Hello, Lease, Msg, NodeLoad, Outcome, Push, WorkerState};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::{ops::Range, sync::Arc, time::Instant};

pub(crate) const VERSION: &str = env!("CARGO_PKG_VERSION");

pub(crate) struct NodeRef {
    pub(crate) link: Arc<Link>,
    pub(crate) hello: Option<Hello>,
    pub(crate) leases: BTreeSet<GenId>,
    pub(crate) seen: Instant,
    pub(crate) load: NodeLoad,
    pub(crate) draining: bool,
    pub(crate) silent: bool,
    pub(crate) listed: bool,
    pub(crate) workers: Vec<WorkerState>,
    pub(crate) beat: (Vec<WorkerState>, Option<Instant>),
    pub(crate) control: Option<Arc<Stream>>,
}

pub(crate) struct Held {
    pub(crate) node: u64,
    pub(crate) stream: Option<Arc<Stream>>,
    pub(crate) lease: Lease,
}

pub(crate) enum Stealing {
    Asking(tokio::task::AbortHandle),
    Fenced,
}

#[derive(Default)]
pub(crate) struct Fleet {
    next: u64,
    pub(crate) nodes: BTreeMap<u64, NodeRef>,
    pub(crate) leases: HashMap<GenId, Held>,
    pub(crate) waiting: VecDeque<Vec<Lease>>,
    pub(crate) groups: Vec<Vec<GenId>>,
    pub(crate) stealing: BTreeMap<GenId, Stealing>,
    pub(crate) publish: HashMap<StreamId, Arc<Stream>>,
    sending: HashMap<GenId, Arc<Stream>>,
    unsent: HashMap<GenId, Vec<Msg>>,
    pub(crate) relets: Vec<(GenId, u64)>,
}

impl NodeRef {
    pub(crate) fn transport(&self) -> &'static str {
        if self.link.peer().addr.is_empty() { "memfd" } else { "tcp+tls" }
    }

    pub(crate) fn defs(&self, leases: &HashMap<GenId, Held>) -> Vec<fg_model::rpc::WorkerDef> {
        self.leases.iter().filter_map(|g| leases.get(g)).flat_map(|l| l.lease.env.workers.clone()).collect()
    }
}

impl Fleet {
    pub(crate) fn join(&mut self, link: Arc<Link>) -> u64 {
        self.next += 1;
        let (hello, control, leases, (workers, beat), seen) =
            (None, None, BTreeSet::new(), Default::default(), Instant::now());
        let (draining, silent, listed, load) = (false, false, false, NodeLoad::default());
        self.nodes.insert(
            self.next,
            NodeRef { link, hello, leases, seen, load, draining, silent, listed, workers, beat, control },
        );
        self.next
    }

    pub(crate) fn gens(&self) -> Vec<GenId> {
        self.leases.keys().copied().collect()
    }

    pub(crate) fn offers(&self) -> Vec<(u64, (Offer, usize))> {
        let open = self.nodes.iter().filter(|(_, n)| !n.draining && !n.silent);
        open.map(|(id, n)| (*id, (crate::placement::offer(n, &self.leases), n.leases.len()))).collect()
    }

    pub(crate) fn pick_all(&self, leases: &[Lease]) -> Option<Vec<u64>> {
        let (ids, offers): (Vec<u64>, Vec<_>) = self.offers().into_iter().unzip();
        let each: Vec<_> = leases.iter().map(|l| (&l.env.workers[..], Procs::of(l))).collect();
        Some(crate::placement::place_all(&offers, &each, VERSION)?.into_iter().map(|i| ids[i]).collect())
    }

    pub(crate) fn addr(&self, node: u64) -> (String, String) {
        let hello = self.nodes.get(&node).and_then(|n| n.hello.as_ref());
        hello.map_or_else(Default::default, |h| (h.node.clone(), h.data.clone()))
    }

    pub(crate) fn followers(&self, table: TableId) -> Vec<Follower> {
        let reads = |h: &&Held| h.lease.inputs.iter().any(|i| i.table == table);
        let mut out: Vec<Follower> = self
            .leases
            .values()
            .filter(reads)
            .map(|h| {
                let (node, addr) = self.addr(h.node);
                Follower { generation: h.lease.generation, node, addr }
            })
            .collect();
        out.sort_by_key(|f| f.generation);
        out
    }

    pub(crate) fn wire(&self, lease: &mut Lease) {
        lease.followers = self.followers(lease.table);
        for input in &mut lease.inputs {
            let writes = |h: &&Held| crate::facts::writes(&h.lease).contains(&input.table);
            let prods =
                self.leases.values().filter(writes).map(|h| (h.lease.generation, self.addr(h.node).1));
            input.producers = prods.collect();
        }
    }

    pub(crate) fn written(&self, job: JobId, table: TableId, relet: &[&Lease]) -> bool {
        let held = self.leases.values().map(|h| &h.lease).chain(self.waiting.iter().flatten());
        held.chain(relet.iter().copied()).any(|l| l.job == job && crate::facts::writes(l).contains(&table))
    }

    pub(crate) fn route(&mut self, g: GenId, msg: Msg) -> Option<(Arc<Stream>, Msg)> {
        let Some(stream) = self.leases.get(&g)?.stream.clone() else {
            self.unsent.entry(g).or_default().push(msg);
            return None;
        };
        Some((stream, msg))
    }

    pub(crate) fn refollow(&mut self, tables: &BTreeSet<TableId>) -> Vec<(Arc<Stream>, Msg)> {
        let mut msgs = vec![];
        for (g, written) in self.leases.values().map(|h| (h.lease.generation, crate::facts::writes(&h.lease)))
        {
            for table in written.into_iter().filter(|t| tables.contains(t)) {
                msgs.push((g, Msg::Followers(Followers { table, followers: self.followers(table) })));
            }
        }
        msgs.into_iter().filter_map(|(g, msg)| self.route(g, msg)).collect()
    }

    pub(crate) fn readers(&mut self, writes: &[TableId], g: GenId, msg: &Msg) -> Vec<(Arc<Stream>, Msg)> {
        let reads =
            |h: &&Held| h.lease.generation != g && h.lease.inputs.iter().any(|i| writes.contains(&i.table));
        let gens: Vec<GenId> = self.leases.values().filter(reads).map(|h| h.lease.generation).collect();
        gens.into_iter().filter_map(|r| self.route(r, msg.clone())).collect()
    }

    pub(crate) fn hold(&mut self, node: u64, lease: &mut Lease) -> Arc<Link> {
        self.wire(lease);
        let n = self.nodes.get_mut(&node).expect("picked");
        n.leases.insert(lease.generation);
        self.leases.insert(lease.generation, Held { node, stream: None, lease: lease.clone() });
        n.link.clone()
    }

    pub(crate) fn capacities(&self) -> Vec<Offer> {
        self.nodes.values().filter_map(|n| n.hello.as_ref()).map(crate::placement::whole).collect()
    }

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

    pub(crate) fn unlisted(&self) -> Vec<(u64, Hello, bool)> {
        self.nodes
            .iter()
            .filter(|(_, n)| n.listed == n.silent)
            .filter_map(|(id, n)| Some((*id, n.hello.clone()?, !n.silent)))
            .collect()
    }

    pub(crate) fn unpublish(&mut self, id: StreamId, stream: &Arc<Stream>) {
        if self.publish.get(&id).is_some_and(|s| Arc::ptr_eq(s, stream)) {
            self.publish.remove(&id);
        }
    }
}

impl Shared {
    pub(crate) async fn send_lease(self: Arc<Self>, link: Arc<Link>, mut lease: Lease) {
        let (g, table) = (lease.generation, lease.table);
        let Ok(tables) = self.catalog.tables().await else { return };
        lease.state.stores = tables.into_iter().filter_map(|t| Some((t.id, t.store?))).collect();
        if !lease.lance.is_empty() {
            lease.state.manifests = crate::scan::manifest_files(&self.store, &lease.lance).await;
        }
        populate_root_fences(&mut lease.state);
        let node = self.fleet.lock().unwrap().leases.get(&g).map(|h| h.node);
        if let Some(h) = lease.env.bundle.as_deref()
            && lease.env.bundle_at.is_none()
        {
            lease.env.bundle_at = self.blob_at(h).await.ok().flatten();
        }
        let located = lease.env.bundle_at.is_some();
        lease.env.bundle_bytes = lease.env.bundle.as_deref().and_then(|h| self.carried(h, node?, g, located));
        let Ok(stream) = link.open(&format!("lease/{}", g.0)).await.map(Arc::new) else { return };
        let fenced = {
            let mut fleet = self.fleet.lock().unwrap();
            fleet.sending.insert(g, stream.clone());
            fleet.wire(&mut lease);
            !fleet.leases.contains_key(&g) || matches!(fleet.stealing.get(&g), Some(Stealing::Fenced))
        };
        if fenced {
            stream.fail("its generation is fenced").await;
        }
        let mut sent = stream.send(Msg::Lease(Box::new(lease))).await.is_ok();
        let mut others = BTreeSet::new();
        loop {
            let unsent = {
                let mut fleet = self.fleet.lock().unwrap();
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
        if sent {
            self.send_followers(&others).await;
            tokio::spawn(lease_stream(self.clone(), stream));
        }
    }

    pub(crate) async fn send_followers(&self, tables: &BTreeSet<TableId>) {
        let sends = self.fleet.lock().unwrap().refollow(tables);
        send_all(sends).await;
    }

    pub(crate) async fn announce(&self, granted: &[(GenId, Vec<TableId>)]) {
        let sends: Vec<_> = {
            let mut fleet = self.fleet.lock().unwrap();
            let each =
                granted.iter().flat_map(|(w, ts)| ts.iter().map(move |&table| Push { table, writer: *w }));
            each.flat_map(|p| fleet.readers(&[p.table], p.writer, &Msg::Push(p))).collect()
        };
        send_all(sends).await;
    }

    pub(crate) async fn place_waiting(self: &Arc<Self>) {
        let waiting: Vec<Vec<Lease>> = self.fleet.lock().unwrap().waiting.drain(..).collect();
        for leases in waiting {
            self.grant_group(leases).await;
        }
    }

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
        let writes = held.as_ref().map(|h| crate::facts::writes(&h.lease)).unwrap_or_default();
        let ended = Msg::Ended(Ended { generation: g, last: vec![], outcome: Outcome::Done });
        let sends = self.fleet.lock().unwrap().readers(&writes, g, &ended);
        send_all(sends).await;
        for s in held.and_then(|h| h.stream).into_iter().chain(publish) {
            drop(tokio::time::timeout(self.config.beat, s.close()).await);
        }
        self.place_waiting().await;
    }

    pub(crate) fn streams_of(&self, g: GenId) -> Vec<Arc<Stream>> {
        let fleet = self.fleet.lock().unwrap();
        let publish = fleet.publish.iter().filter(|(id, _)| id.0 == g).map(|(_, s)| s.clone());
        let lease = fleet.leases.get(&g).and_then(|h| h.stream.clone()).or(fleet.sending.get(&g).cloned());
        lease.into_iter().chain(publish).collect()
    }

    pub(crate) fn lease_stream(&self, g: GenId) -> Option<Arc<Stream>> {
        self.fleet.lock().unwrap().leases.get(&g).and_then(|h| h.stream.clone())
    }
}

fn populate_root_fences(s: &mut fg_model::wire::LeaseState) {
    s.root_fences.clear();
    let enc = |r: &fg_model::wire::RunRef| {
        Some(
            format!(
                "{{\"file_id\":{},\"tail_start\":{},\"tail_end\":{},\"rows\":{}}}",
                r.file.0, r.tail.start, r.tail.end, r.rows
            )
            .into_bytes(),
        )
    };
    let ids = s.id_runs.iter().map(|r| (format!("_id/{}/{}", r.table.0, r.file.0), r));
    let cache =
        s.cache.iter().flat_map(|(k, rs)| rs.iter().map(move |r| (format!("cache/{k}/{}", r.file.0), r)));
    s.root_fences.extend(ids.chain(cache).filter_map(|(k, r)| Some((k, enc(r)?))));
}

async fn send_all(sends: Vec<(Arc<Stream>, Msg)>) {
    for (stream, msg) in sends {
        let _ = stream.send(msg).await;
    }
}

async fn lease_stream(s: Arc<Shared>, stream: Arc<Stream>) {
    while let Ok(Some(msg)) = stream.recv().await {
        match msg {
            Msg::Ended(e) => s.ended(e).await,
            Msg::Stolen(stolen) => s.stolen(stolen).await,
            _ => return stream.fail("lease streams carry Ended and Stolen").await,
        }
    }
}

pub(crate) fn pushdown_where(table: &str, slice: &fg_model::rpc::Slice) -> Option<String> {
    if table.is_empty() || (!slice.params.is_empty() && slice.params.trim() != "{}") {
        return None;
    }
    let raw = slice.sql.trim().trim_end_matches(';').trim();
    let norm = raw.split_whitespace().collect::<Vec<_>>().join(" ").to_ascii_lowercase();
    let tbl_low = table.to_ascii_lowercase();
    for bad in [
        " join ",
        " union ",
        " except ",
        " intersect ",
        " group ",
        " order ",
        " limit ",
        " offset ",
        " fetch ",
        " having ",
    ] {
        if norm.contains(bad) {
            return None;
        }
    }
    let where_idx = norm.find(" where ")?;
    let tail_low = &norm[where_idx + 7..];
    if tail_low.contains("select ")
        || tail_low.contains(&format!("{tbl_low}."))
        || tail_low.contains(&format!("\"{tbl_low}\"."))
    {
        return None;
    }
    let head: Vec<&str> = norm[..where_idx].split_whitespace().collect();
    let tbl_ok = |t: &str| t == tbl_low || t == format!("\"{tbl_low}\"");
    if !(head.len() == 4 && head[0] == "select" && head[1] == "_id" && head[2] == "from" && tbl_ok(head[3])) {
        return None;
    }
    // Locate the WHERE keyword in `raw` directly so string-literal whitespace is preserved verbatim.
    let bytes = raw.as_bytes();
    let raw_idx = (0..bytes.len().saturating_sub(6)).find(|&i| {
        bytes[i].is_ascii_whitespace()
            && bytes[i + 1..i + 6].eq_ignore_ascii_case(b"where")
            && bytes[i + 6].is_ascii_whitespace()
    })?;
    Some(raw[raw_idx + 6..].trim().to_owned())
}

#[cfg(test)]
#[path = "tests/leases.rs"]
pub(crate) mod tests;
