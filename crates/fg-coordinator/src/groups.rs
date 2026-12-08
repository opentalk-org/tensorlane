//! Lease splitting: rank groups (`count=N`, K14), work stealing, node drain, worker scaling, and catch-up.

use crate::Shared;
use crate::blocks::IdGrant;
use crate::leases::{Held, NodeRef, Stealing, VERSION};
use crate::placement::{Procs, cut, peers, place_all, shares};
use fg_logic::ir::{GraphSpec, Name, Node};
use fg_model::ids::{GenId, JobId, TableId};
use fg_model::record::VersionKind;
use fg_model::rpc::WorkerDef;
use fg_model::wire::{Lease, Msg, Region, Steal, Stolen};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use std::collections::BTreeSet;
use std::sync::Arc;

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

pub fn world(lease: &Lease) -> u32 {
    (lease.blocks.end - lease.blocks.start).max(1) as u32
}

pub fn nothing(r: &Region) -> bool {
    r.fragments.as_ref().is_some_and(Vec::is_empty)
}

pub fn half(r: &Region) -> Option<Region> {
    let f = r.fragments.as_ref().filter(|f| f.len() >= 2)?;
    Some(Region { fragments: Some(f[f.len() / 2..].to_vec()), ..r.clone() })
}

pub fn less(r: &Region, gave: &Region) -> Region {
    let left = match (&r.fragments, &gave.fragments) {
        (Some(f), Some(g)) => f.iter().filter(|x| !g.contains(x)).copied().collect(),
        _ => vec![],
    };
    Region { fragments: Some(left), ..r.clone() }
}

impl Shared {
    pub(crate) async fn steal(&self, g: GenId, take: Region) {
        if let Some(stream) = self.lease_stream(g) {
            let _ = stream.send(Msg::Steal(Steal { generation: g, take })).await;
        }
    }

    pub(crate) fn stolen(self: &Arc<Self>, s: Stolen) -> BoxFuture<'static, ()> {
        let this = self.clone();
        Box::pin(async move {
            let g = s.generation;
            this.take_stolen(s).await;
            this.fleet.lock().unwrap().stealing.retain(|h, s| *h != g || matches!(s, Stealing::Fenced));
        })
    }

    async fn take_stolen(self: &Arc<Self>, s: Stolen) {
        if self.intake.lock().unwrap().fenced(s.generation) {
            return;
        }
        let old = {
            let mut fleet = self.fleet.lock().unwrap();
            let Some(held) = fleet.leases.get_mut(&s.generation).filter(|_| !nothing(&s.gave)) else {
                return;
            };
            held.lease.region = less(&held.lease.region, &s.gave);
            held.lease.clone()
        };
        self.grant_part(Lease { region: s.gave, ..old }).await
    }

    fn grant_part(self: &Arc<Self>, part: Lease) -> BoxFuture<'static, ()> {
        let this = self.clone();
        Box::pin(async move {
            let (job, g) = (part.job, part.generation);
            if this.runs.lock().unwrap().get_mut(&job).map(|r| r.open += 1).is_none() {
                return;
            }
            match this.relet(part).await {
                Ok(lease) => this.grant_groups_inner(vec![vec![lease]], false).await,
                Err(e) => this.fail(job, format!("a part of gen {}: {e}", g.0)).await,
            }
        })
    }

    fn spread_count(fleet: &crate::leases::Fleet, lease: &mut Lease, split_idle: bool) -> Vec<Lease> {
        let whole = Procs::of(lease) == Procs::One || world(lease) > 1;
        if whole {
            return vec![];
        }
        let offers: Vec<_> = fleet.offers().into_iter().map(|o| o.1).collect();
        let counts: Vec<u32> = if fleet.pick_all(std::slice::from_ref(lease)).is_some() {
            let n_frags = lease.region.fragments.as_ref().map_or(0, Vec::len);
            let fit = offers
                .iter()
                .filter(|(o, h)| {
                    *h == 0 && crate::placement::fits(o, &lease.env.workers, Procs::of(lease), VERSION)
                })
                .count();
            if !split_idle || fit < 2 || n_frags < 2 {
                return vec![];
            }
            let max_c = lease.env.workers.iter().map(|w| w.count).max().unwrap_or(1).max(1);
            vec![max_c; fit.min(n_frags)]
        } else {
            shares(&offers, &lease.env.workers, VERSION).iter().map(|s| s.1).collect()
        };
        let share = |mut l: Lease, n: u32| {
            l.env.workers.iter_mut().for_each(|w| w.count = w.count.clamp(1, n));
            l
        };
        let mut parts: Vec<Lease> = cut(&lease.region, &counts)
            .into_iter()
            .zip(counts)
            .map(|(region, n)| share(Lease { region, ..lease.clone() }, n))
            .collect();
        if parts.is_empty() {
            return vec![];
        }
        *lease = parts.remove(0);
        parts
    }

    pub(crate) fn spread(self: &Arc<Self>, to: u64) {
        let mut fleet = self.fleet.lock().unwrap();
        let Some((_, (offer, _))) = fleet.offers().into_iter().find(|o| o.0 == to) else { return };
        let size = |h: &&Held| h.lease.region.fragments.as_ref().map_or(0, Vec::len);
        let fits =
            |h: &Held| crate::placement::fits(&offer, &h.lease.env.workers, Procs::of(&h.lease), VERSION);
        let free = fleet
            .leases
            .values()
            .filter(|h| h.node != to && fits(h) && !fleet.stealing.contains_key(&h.lease.generation));
        let Some((g, take)) =
            free.max_by_key(size).and_then(|h| Some((h.lease.generation, half(&h.lease.region)?)))
        else {
            return;
        };
        let this = self.clone();
        let ask = tokio::spawn(async move { this.steal(g, take).await });
        fleet.stealing.insert(g, Stealing::Asking(ask.abort_handle()));
    }

    pub(crate) async fn remove_node(&self, name: &str) -> Result<()> {
        let leases = {
            let mut fleet = self.fleet.lock().unwrap();
            let named = |n: &&mut NodeRef| n.hello.as_ref().is_some_and(|h| h.node == name);
            let node = fleet
                .nodes
                .values_mut()
                .find(named)
                .ok_or_else(|| Error::NotFound(format!("node {name:?}")))?;
            node.draining = true;
            let (control, gens, cert) = (
                node.control.clone(),
                node.leases.iter().copied().collect::<Vec<_>>(),
                node.link.peer().cert,
            );
            let ls = gens
                .into_iter()
                .filter_map(|g| Some((g, fleet.leases.get(&g)?.lease.region.clone())))
                .collect::<Vec<_>>();
            (control, ls, cert)
        };
        if let (Some(fleet), Some(cert)) = (self.projects.get(), &leases.2) {
            fleet.forget(cert).await?;
        }
        for (g, region) in leases.1 {
            self.steal(g, region).await;
        }
        let drain = fg_model::lease::Drain { node: name.into() };
        futures::future::OptionFuture::from(leases.0.map(|c| async move { c.send(Msg::Drain(drain)).await }))
            .await;
        Ok(())
    }

    pub(crate) async fn scale_workers(&self, name: &str, count: u32) -> Result<()> {
        {
            let fleet = self.fleet.lock().unwrap();
            let uses = |l: &Lease| l.env.workers.iter().any(|w| w.name == name);
            let using = fleet
                .leases
                .values()
                .map(|h| &h.lease)
                .chain(fleet.waiting.iter().flatten())
                .find(|l| uses(l));
            if let Some(l) = using.filter(|_| count == 0) {
                return Err(Error::Invalid(format!(
                    "worker {name:?} is held by job {}",
                    String::from(l.job)
                )));
            }
            let hand =
                |n: &NodeRef| n.hello.as_ref().is_some_and(|h| h.labels.contains(&format!("worker:{name}")));
            if using.is_none()
                && !fleet.nodes.values().any(|n| hand(n) || n.workers.iter().any(|w| w.name == name))
            {
                return Err(Error::NotFound(format!("worker {name:?}")));
            }
        }
        let scale = fg_model::lease::Scale { worker: name.into(), count };
        for (_, _, control) in self.controls() {
            drop(control.send(Msg::Scale(scale.clone())).await);
        }
        Ok(())
    }

    pub(crate) fn controls(&self) -> Vec<(u64, String, Arc<fg_link::Stream>)> {
        let fleet = self.fleet.lock().unwrap();
        let control =
            |(n, r): (&u64, &NodeRef)| Some((*n, r.hello.as_ref()?.node.clone(), r.control.clone()?));
        fleet.nodes.iter().filter_map(control).collect()
    }

    pub(crate) async fn ranks(&self, lease: Lease, ids: IdGrant, n: u32) -> Result<Vec<(Lease, IdGrant)>> {
        let mut out = vec![];
        for r in 0..n {
            let mut rank = lease.clone();
            rank.blocks = if r == 0 { rank.blocks } else { 0..1 };
            let ids = if r == 0 { ids.clone() } else { self.regen(&mut rank).await? };
            rank.region.rank = (n > 1).then_some((r, n));
            rank.state.stale.retain(|_| r == 0);
            out.push((rank, ids));
        }
        Ok(out)
    }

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
        self.runs.lock().unwrap().entry(job).and_modify(|r| r.open += ranks.len() - 1);
        Ok(ranks.into_iter().map(|r| r.0).collect())
    }

    pub(crate) async fn grant_groups(self: &Arc<Self>, groups: Vec<Vec<Lease>>) {
        self.grant_groups_inner(groups, true).await;
    }

    async fn grant_groups_inner(self: &Arc<Self>, groups: Vec<Vec<Lease>>, split_idle: bool) {
        let mut ready = Vec::with_capacity(groups.len());
        for leases in groups {
            let job = leases[0].job;
            match self.split(leases).await {
                Ok(split) => ready.push(split),
                Err(e) => return self.fail(job, format!("spreading the ranks over nodes: {e}")).await,
            }
        }
        let mut held = Vec::with_capacity(ready.len());
        {
            let mut fleet = self.fleet.lock().unwrap();
            for mut leases in ready {
                let parts = if let [one] = &mut leases[..] {
                    Self::spread_count(&fleet, one, split_idle)
                } else {
                    vec![]
                };
                let Some(nodes) = fleet.pick_all(&leases) else {
                    fleet.waiting.push_back(leases);
                    continue;
                };
                if leases.len() > 1 || world(&leases[0]) > 1 || crate::facts::writes(&leases[0]).len() > 1 {
                    fleet.groups.push(leases.iter().map(|l| l.generation).collect());
                }
                let start = u64::from_str_radix(&fg_store::auth::random_hex(8), 16).unwrap_or(0);
                let free = |p: u16| std::net::TcpListener::bind(("127.0.0.1", p)).is_ok();
                let peers = peers(&leases, nodes.iter().map(|n| fleet.addr(*n).1), (start, free));
                let rows =
                    |l: &Lease| l.region.rank.is_some() && l.region.session.is_none() && leases.len() > 1;
                let deal = |(n, l): (&u64, &Lease)| {
                    let (node, addr) = fleet.addr(*n);
                    fg_model::lease::Follower { generation: l.generation, node, addr }
                };
                let deal: Vec<_> =
                    if rows(&leases[0]) { nodes.iter().zip(&leases).map(deal).collect() } else { vec![] };
                for l in leases.iter_mut().filter(|l| l.region.rank.is_some() || world(l) > 1) {
                    (l.region.peers, l.region.deal) = (peers.clone(), deal.clone());
                }
                let links = nodes.iter().zip(&mut leases).map(|(n, l)| fleet.hold(*n, l)).collect::<Vec<_>>();
                held.push((links, leases, parts));
            }
            for (_, leases, _) in &mut held {
                for l in leases.iter_mut() {
                    fleet.wire(l);
                }
            }
        }
        for (links, leases, parts) in held {
            let dealt: Vec<_> =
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

    pub(crate) async fn grant_group(self: &Arc<Self>, leases: Vec<Lease>) {
        self.grant_groups(vec![leases]).await;
    }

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
            intake.job(g).filter(|_| !intake.fenced(g))
        };
        let Some(job) = job else { return false };
        let attempts = self.runs.lock().unwrap().get_mut(&job).map(|r| (r.restarts += 1, r.restarts).1);
        if f.kind != fg_model::wire::ErrorKind::Transient || attempts.is_none_or(|a| a >= retries) {
            return false;
        }
        self.fence(g, crate::fence::Why::Lost).await;
        true
    }

    pub(crate) async fn caught_up(self: &Arc<Self>, job: JobId) -> bool {
        let Some(again) = self.runs.lock().unwrap().get(&job).and_then(|r| r.again.clone()) else {
            return false;
        };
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
        targets.retain(|t| edited || later.contains(&t.key()));
        let Some(mut record) = self.runs.lock().unwrap().get(&job).map(|r| r.record.clone()) else {
            return Ok(false);
        };
        let (grants, later, _) = self.start(&mut record, &plan, targets, &submit).await?;
        if let Some(run) = self.runs.lock().unwrap().get_mut(&job) {
            run.open += grants.iter().map(Vec::len).sum::<usize>();
            run.again = Some((submit, heads, later));
        }
        for (l, ids) in grants.iter().flatten() {
            self.intake.lock().unwrap().lease(l.generation, job, ids.clone());
        }
        let started = !grants.is_empty();
        let groups = grants.into_iter().map(|g| g.into_iter().map(|x| x.0).collect()).collect();
        self.grant_groups(groups).await;
        Ok(started)
    }
}

#[cfg(test)]
#[path = "tests/groups.rs"]
mod tests;
