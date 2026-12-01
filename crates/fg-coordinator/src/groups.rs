//! How leases split: rank groups and steals.
//!
//! Rank groups (`count=N`, K14): a `Rows` op with stream params and no `by`, or an actor, with a
//! worker whose `count` N is above 1.
//!
//! - A rows op's group is one lease with a block per rank (`world`) where one node can hold it:
//!   it reads its input once, deals row j to rank `j mod N` (fg-node `ranks.rs`), commits once.
//!   Else it is spread as below, and rank 0 deals to the others over `edge/` (`Region.deal`).
//! - An actor's group is N leases, one per rank (`Region.rank = (r, N)`), each with its own gen,
//!   ids and block, all persisted before the grant: every call runs on every rank.
//! - A group is placed all at once or not at all: with room for N − 1 ranks nothing starts, and
//!   the group waits whole. A single lease is a group of one.
//! - Fencing one rank fences all N (`fence.rs`, through `fg_logic::fence::cascade`); the ranks
//!   are relet together.
//!
//! Steals (shrink, not a fence): `Steal{take}` asks a node to give up the part of `take` it has
//! not started; it answers `Stolen{gave}` (`gave.fragments == Some([])`: nothing) and keeps the
//! rest, ending the lease once its in-flight parts are published when nothing is left. The held
//! lease keeps its region less `gave`, and `gave` goes out under a new gen.
//!
//! - A joining node with no lease takes half of the largest fragment-partitioned lease.
//! - `fg cluster rm NODE` marks the node draining (no new leases) and steals each of its leases
//!   whole; a whole steal of an unpartitioned lease gives all of it.

use crate::Shared;
use crate::blocks::IdGrant;
use crate::leases::{Held, NodeRef, Stealing, VERSION};
use crate::placement::{Procs, cut, peers, place_all, shares};
use fg_logic::ir::{GraphSpec, Name, Node};
use fg_model::ids::{GenId, JobId, TableId};
use fg_model::record::VersionKind;
use fg_model::rpc::WorkerDef;
use fg_model::wire::Lease;
use fg_model::wire::{Msg, Region, Steal, Stolen};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use std::collections::BTreeSet;
use std::sync::Arc;

/// K14: the rank count of a lease running `names` with `workers`.
pub fn size(graph: &GraphSpec, names: &[Name], workers: &[WorkerDef]) -> u32 {
    let ranked = |n: &Name| match graph.nodes.get(n)? {
        node @ Node::Rows { op, by: None, .. } if !node.streams().is_empty() => Some(op.name.as_str()),
        Node::Actor { op, .. } => Some(op.name.as_str()),
        _ => None,
    };
    let lists = |op: &str, w: &WorkerDef| w.ops.iter().any(|l| l.op == op);
    let counts = names.iter().filter_map(ranked).flat_map(|op| workers.iter().filter(move |w| lists(op, w)));
    counts.map(|w| w.count).max().unwrap_or(1).max(1)
}

/// The ranks a lease runs: its blocks, one per rank of a rows op's group, else 1.
pub fn world(lease: &Lease) -> u32 {
    (lease.blocks.end - lease.blocks.start).max(1) as u32
}

/// Whether a region gives nothing: an empty fragment list.
pub fn nothing(r: &Region) -> bool {
    r.fragments.as_ref().is_some_and(Vec::is_empty)
}

/// The second half of a region of two or more fragments.
pub fn half(r: &Region) -> Option<Region> {
    let f = r.fragments.as_ref().filter(|f| f.len() >= 2)?;
    Some(Region { fragments: Some(f[f.len() / 2..].to_vec()), ..r.clone() })
}

/// `r` less `gave`; nothing is left when `gave` names no fragments (it was all of `r`).
pub fn less(r: &Region, gave: &Region) -> Region {
    let left = match (&r.fragments, &gave.fragments) {
        (Some(f), Some(g)) => f.iter().filter(|x| !g.contains(x)).copied().collect(),
        _ => vec![],
    };
    Region { fragments: Some(left), ..r.clone() }
}

impl Shared {
    /// Asks the node of gen `g` to give up `take`.
    pub(crate) async fn steal(&self, g: GenId, take: Region) {
        if let Some(stream) = self.lease_stream(g) {
            let _ = stream.send(Msg::Steal(Steal { generation: g, take })).await;
        }
    }

    /// A node gave up `gave` of its gen: the rest stays, `gave` goes out under a new gen. Boxed:
    /// the new lease's reader (`lease_stream`) is what calls this.
    pub(crate) fn stolen(self: &Arc<Self>, s: Stolen) -> BoxFuture<'static, ()> {
        let this = self.clone();
        Box::pin(async move {
            let g = s.generation;
            this.take_stolen(s).await;
            // Only now, with `gave` placed, may an idle node ask this gen again.
            this.fleet.lock().unwrap().stealing.retain(|h, s| *h != g || matches!(s, Stealing::Fenced));
        })
    }

    async fn take_stolen(self: &Arc<Self>, s: Stolen) {
        eprintln!("REQPROBE stolen {:?} gave {:?}", s.generation, s.gave);
        if self.intake.lock().unwrap().fenced(s.generation) {
            return; // its relet, or its cancel, covers the whole region
        }
        let old = {
            let mut fleet = self.fleet.lock().unwrap();
            let held = fleet.leases.get_mut(&s.generation).filter(|_| !nothing(&s.gave));
            let Some(held) = held else { return };
            held.lease.region = less(&held.lease.region, &s.gave);
            held.lease.clone()
        };
        self.grant_part(Lease { region: s.gave, ..old }).await
    }

    /// `part` of gen `part.generation`'s work (a steal's, or a share of a spread count) under a
    /// new gen, as one more open lease of its job. Boxed: granting may spread again.
    fn grant_part(self: &Arc<Self>, part: Lease) -> BoxFuture<'static, ()> {
        let this = self.clone();
        Box::pin(async move {
            let (job, g) = (part.job, part.generation);
            if this.runs.lock().unwrap().get_mut(&job).map(|r| r.open += 1).is_none() {
                return;
            }
            match this.relet(part).await {
                Ok(lease) => this.grant_group(vec![lease]).await,
                Err(e) => this.fail(job, format!("a part of gen {}: {e}", g.0)).await,
            }
        })
    }

    /// A lease (not a rank) whose counts no one node holds keeps the first of its `shares`, and
    /// the others go out over their parts of its fragments (`cut`); one that cannot be cut keeps
    /// only the first share. The other parts, to grant once it is placed: under the same lock as
    /// its placement, so a split always places its first share and no part is dropped.
    fn spread_count(fleet: &crate::leases::Fleet, lease: &mut Lease) -> Vec<Lease> {
        let whole = Procs::of(lease) == Procs::One || world(lease) > 1; // a group's ranks share a node
        if whole || fleet.pick_all(std::slice::from_ref(lease)).is_some() {
            return vec![];
        }
        let offers: Vec<_> = fleet.offers().into_iter().map(|o| o.1).collect();
        let counts: Vec<u32> = shares(&offers, &lease.env.workers, VERSION).iter().map(|s| s.1).collect();
        let share = |mut l: Lease, n: u32| {
            l.env.workers.iter_mut().for_each(|w| w.count = w.count.clamp(1, n));
            l
        };
        let regions = cut(&lease.region, &counts);
        let mut parts: Vec<Lease> = regions
            .into_iter()
            .zip(counts)
            .map(|(region, n)| share(Lease { region, ..lease.clone() }, n))
            .collect();
        if parts.is_empty() {
            return vec![]; // no node holds one: it waits
        }
        *lease = parts.remove(0);
        parts
    }

    /// Node `to` takes half of the largest fragment-partitioned lease of another node whose
    /// workers fit what `to` has free, whatever leases it holds (core-model §6: leases spread by
    /// steal). The ask runs in its own task, so a held lease stream never stalls the caller.
    pub(crate) fn spread(self: &Arc<Self>, to: u64) {
        let mut fleet = self.fleet.lock().unwrap();
        let Some((_, (offer, _))) = fleet.offers().into_iter().find(|o| o.0 == to) else { return };
        let size = |h: &&Held| h.lease.region.fragments.as_ref().map_or(0, Vec::len);
        let fits =
            |h: &Held| crate::placement::fits(&offer, &h.lease.env.workers, Procs::of(&h.lease), VERSION);
        let free = fleet.leases.values().filter(|h| h.node != to && fits(h));
        let free = free.filter(|h| !fleet.stealing.contains_key(&h.lease.generation));
        let largest = free.max_by_key(size);
        let Some((g, take)) = largest.and_then(|h| Some((h.lease.generation, half(&h.lease.region)?))) else {
            return;
        };
        let this = self.clone();
        let ask = tokio::spawn(async move { this.steal(g, take).await });
        fleet.stealing.insert(g, Stealing::Asking(ask.abort_handle()));
    }

    /// `fg cluster rm NODE`: no new leases go to it, and each of its leases is stolen whole.
    pub(crate) async fn remove_node(&self, name: &str) -> Result<()> {
        let leases = {
            let mut fleet = self.fleet.lock().unwrap();
            let named = |n: &&mut NodeRef| n.hello.as_ref().is_some_and(|h| h.node == name);
            let node = fleet.nodes.values_mut().find(named);
            let node = node.ok_or_else(|| Error::NotFound(format!("node {name:?}")))?;
            node.draining = true;
            let (control, gens) = (node.control.clone(), node.leases.iter().copied().collect::<Vec<GenId>>());
            let cert = node.link.peer().cert;
            let leases =
                gens.into_iter().filter_map(|g| Some((g, fleet.leases.get(&g)?.lease.region.clone())));
            (control, leases.collect::<Vec<_>>(), cert)
        };
        // It may not join again: its certificate and the token it joined with stop admitting it.
        if let (Some(fleet), Some(cert)) = (self.projects.get(), &leases.2) {
            fleet.forget(cert).await?;
        }
        for (g, region) in leases.1 {
            self.steal(g, region).await;
        }
        // It ends its leases, then leaves (`fg node` exits once drained).
        let drain = fg_model::lease::Drain { node: name.into() };
        futures::future::OptionFuture::from(leases.0.map(|c| async move { c.send(Msg::Drain(drain)).await }))
            .await;
        Ok(())
    }

    /// `fg worker scale NAME N`: each node keeps N workers of NAME per stage, growing on the next
    /// call and draining the newest beyond N without killing calls. N = 0 is `fg worker stop
    /// NAME`: refused while a job's lease uses NAME; a node `fg worker start NAME` started leaves.
    pub(crate) async fn scale_workers(&self, name: &str, count: u32) -> Result<()> {
        {
            let fleet = self.fleet.lock().unwrap();
            let uses = |l: &Lease| l.env.workers.iter().any(|w| w.name == name);
            let queued = fleet.waiting.iter().flatten();
            let using = fleet.leases.values().map(|h| &h.lease).chain(queued).find(|l| uses(l));
            if let Some(l) = using.filter(|_| count == 0) {
                let job = String::from(l.job);
                return Err(Error::Invalid(format!("worker {name:?} is held by job {job}")));
            }
            let hand =
                |n: &NodeRef| n.hello.as_ref().is_some_and(|h| h.labels.contains(&format!("worker:{name}")));
            let has = |n: &NodeRef| hand(n) || n.workers.iter().any(|w| w.name == name);
            if using.is_none() && !fleet.nodes.values().any(has) {
                return Err(Error::NotFound(format!("worker {name:?}")));
            }
        }
        let scale = fg_model::lease::Scale { worker: name.into(), count };
        for (_, _, control) in self.controls() {
            drop(control.send(Msg::Scale(scale.clone())).await); // a node gone is not running NAME
        }
        Ok(())
    }

    /// Each node that said hello: its number, name and `node` stream.
    pub(crate) fn controls(&self) -> Vec<(u64, String, Arc<fg_link::Stream>)> {
        let fleet = self.fleet.lock().unwrap();
        let control =
            |(n, r): (&u64, &NodeRef)| Some((*n, r.hello.as_ref()?.node.clone(), r.control.clone()?));
        fleet.nodes.iter().filter_map(control).collect()
    }

    /// Splits `lease` into `n` ranks: rank 0 keeps its gen; the others get a new gen, ids and block.
    pub(crate) async fn ranks(&self, lease: Lease, ids: IdGrant, n: u32) -> Result<Vec<(Lease, IdGrant)>> {
        let mut out = vec![];
        for r in 0..n {
            let mut rank = lease.clone();
            rank.blocks = if r == 0 { rank.blocks } else { 0..1 }; // rank 0 deals; a rank needs one block
            let ids = if r == 0 { ids.clone() } else { self.regen(&mut rank).await? };
            rank.region.rank = (n > 1).then_some((r, n)); // a lone lease's workers stay reusable
            rank.state.stale.retain(|_| r == 0); // rank 0 supersedes an old key's rows
            out.push((rank, ids));
        }
        Ok(out)
    }

    /// A group no one node holds, split: a rows group's one lease into a lease per rank, or a
    /// lone lease's counts (`spread_count`, at its placement).
    async fn split(&self, mut leases: Vec<Lease>) -> Result<Vec<Lease>> {
        let offers: Vec<_> = self.fleet.lock().unwrap().capacities().into_iter().map(|o| (o, 0)).collect();
        let [one] = &mut leases[..] else { return Ok(leases) };
        if world(one) == 1 || place_all(&offers, &[(&one.env.workers[..], Procs::Count)], VERSION).is_some() {
            return Ok(leases);
        }
        let ids = self.intake.lock().unwrap().grant(one.generation).cloned();
        let lease = leases.remove(0);
        let (job, n) = (lease.job, world(&lease));
        let ranks = self.ranks(lease, ids.unwrap_or_default(), n).await?;
        for (l, ids) in &ranks[1..] {
            self.intake.lock().unwrap().lease(l.generation, job, ids.clone());
        }
        self.runs.lock().unwrap().entry(job).and_modify(|r| r.open += ranks.len() - 1); // the job waits for each
        Ok(ranks.into_iter().map(|r| r.0).collect())
    }

    /// Places every lease of a group and sends them in order on a task of its own, or queues the group.
    pub(crate) async fn grant_group(self: &Arc<Self>, leases: Vec<Lease>) {
        leases
            .iter()
            .for_each(|l| eprintln!("REQPROBE grant {:?} job {:?} heads {:?}", l.generation, l.job, l.heads));
        let job = leases[0].job;
        let mut leases = match self.split(leases).await {
            Ok(split) => split,
            Err(e) => return self.fail(job, format!("spreading the ranks over nodes: {e}")).await,
        };
        let (links, parts) = {
            let mut fleet = self.fleet.lock().unwrap();
            let parts = if let [one] = &mut leases[..] { Self::spread_count(&fleet, one) } else { vec![] };
            let Some(nodes) = fleet.pick_all(&leases) else {
                fleet.waiting.push_back(leases);
                return;
            };
            if leases.len() > 1 || world(&leases[0]) > 1 || crate::facts::writes(&leases[0]).len() > 1 {
                fleet.groups.push(leases.iter().map(|l| l.generation).collect());
            }
            let start = u64::from_str_radix(&fg_store::auth::random_hex(8), 16).unwrap_or(0);
            let free = |p: u16| std::net::TcpListener::bind(("127.0.0.1", p)).is_ok();
            let peers = peers(&leases, nodes.iter().map(|n| fleet.addr(*n).1), (start, free));
            let rows = |l: &Lease| l.region.rank.is_some() && l.region.session.is_none() && leases.len() > 1;
            let deal = |(n, l): (&u64, &Lease)| {
                let (node, addr) = fleet.addr(*n);
                fg_model::lease::Follower { generation: l.generation, node, addr }
            };
            let deal: Vec<_> =
                if rows(&leases[0]) { nodes.iter().zip(&leases).map(deal).collect() } else { vec![] };
            for l in leases.iter_mut().filter(|l| l.region.rank.is_some() || world(l) > 1) {
                (l.region.peers, l.region.deal) = (peers.clone(), deal.clone());
            }
            (nodes.iter().zip(&mut leases).map(|(n, l)| fleet.hold(*n, l)).collect::<Vec<_>>(), parts)
        };
        let dealt: Vec<GenId> =
            leases.iter().filter(|l| !l.region.deal.is_empty()).map(|l| l.generation).collect();
        self.intake.lock().unwrap().group(&dealt);
        let read: BTreeSet<TableId> = leases.iter().flat_map(|l| &l.inputs).map(|i| i.table).collect();
        let granted: Vec<_> = leases.iter().map(|l| (l.generation, crate::facts::writes(l))).collect();
        let sends: Vec<_> =
            links.into_iter().zip(leases).map(|(k, l)| self.clone().send_lease(k, l)).collect();
        tokio::spawn(futures::StreamExt::for_each(futures::stream::iter(sends), |send| send));
        self.send_followers(&read).await;
        self.announce(&granted).await;
        for part in parts {
            self.grant_part(part).await;
        }
    }
}

impl Shared {
    /// Gen `g` of a rank group failed with `f` (the node ends a rank's lease on any call failure,
    /// as collectives keep per-process state): the whole group is fenced as lost and relet in new
    /// processes with fresh `PEERS`, up to the op's `retries` attempts per job. False when `g` is
    /// not a rank or the attempts are spent, so the job fails.
    pub(crate) async fn rank_failed(&self, g: GenId, f: &fg_model::wire::Failure) -> bool {
        let retries = {
            let fleet = self.fleet.lock().unwrap();
            let grouped = fleet.groups.iter().any(|m| m.contains(&g));
            let lease = fleet.leases.get(&g).map(|h| &h.lease).filter(|_| grouped);
            let Some(fg_model::wire::Work::Graph(ir)) = lease.map(|l| &l.work) else { return false };
            let Ok(ir) = fg_logic::ir::LeaseIr::decode(ir) else { return false };
            let op = |n: &Name| match ir.graph.nodes.get(n)? {
                Node::Column { op, .. } | Node::Rows { op, .. } | Node::Actor { op, .. } => {
                    Some(op.exec.retries)
                }
                _ => None,
            };
            ir.run.iter().filter_map(op).max().unwrap_or(1)
        };
        let job = {
            let intake = self.intake.lock().unwrap();
            intake.job(g).filter(|_| !intake.fenced(g)) // a fenced gen's failure is moot
        };
        let Some(job) = job else { return false };
        let attempts = self.runs.lock().unwrap().get_mut(&job).map(|r| (r.restarts += 1, r.restarts).1);
        if f.kind != fg_model::wire::ErrorKind::Transient || attempts.is_none_or(|a| a >= retries) {
            return false;
        }
        self.fence(g, crate::fence::Why::Lost).await;
        true
    }
}

#[cfg(test)]
#[path = "tests/groups.rs"]
mod tests;

impl Shared {
    /// Once its leases drained, a job runs its targets that waited for the others (`edges::later`),
    /// or, when its editable target tables were edited since it read them, again over what the
    /// edits changed (execution.md: a listed editable input is live), in more leases; whether it did.
    pub(crate) async fn caught_up(self: &Arc<Self>, job: JobId) -> bool {
        let again = self.runs.lock().unwrap().get(&job).and_then(|r| r.again.clone());
        let Some(again) = again else { return false };
        match self.again(job, again).await {
            Ok(started) => started,
            Err(e) => (self.fail(job, format!("catching up with edits: {e}")).await, true).1,
        }
    }

    async fn again(self: &Arc<Self>, job: JobId, (submit, read, later): crate::Again) -> Result<bool> {
        let mut edited = false;
        for &(t, v) in &read {
            let after = self.catalog.versions_after(t, v).await?;
            edited |= after.iter().any(|v| matches!(v.kind, VersionKind::Edit | VersionKind::Restore));
        }
        if !edited && later.is_empty() {
            return Ok(false);
        }
        let (plan, mut targets, _) =
            self.targets(&submit).await.map_err(|e| Error::Invalid(e.to_string()))?;
        let heads = self.editable(&plan, &targets).await?;
        targets.retain(|t| edited || later.contains(&t.table));
        let Some(mut record) = self.runs.lock().unwrap().get(&job).map(|r| r.record.clone()) else {
            return Ok(false);
        };
        let (grants, later) = self.start(&mut record, &plan, targets, &submit).await?;
        if let Some(run) = self.runs.lock().unwrap().get_mut(&job) {
            run.open += grants.iter().map(Vec::len).sum::<usize>();
            run.again = Some((submit, heads, later));
        }
        for (l, ids) in grants.iter().flatten() {
            self.intake.lock().unwrap().lease(l.generation, job, ids.clone());
        }
        let started = !grants.is_empty();
        for group in grants {
            self.grant_group(group.into_iter().map(|g| g.0).collect()).await;
        }
        Ok(started)
    }
}
