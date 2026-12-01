//! Placement: what a lease needs of a node and which nodes take it. A lease runs `count`
//! processes of each worker it lists (one for a rank lease), so it reserves count × cpu, gpu and
//! memory; `count` is the worker's total over the matching hosts, so a count no one node holds
//! is spread (`shares`) over leases of its own, each with a part of the fragments (`cut`).

use crate::leases::{Held, NodeRef, VERSION};
use fg_model::rpc::WorkerDef;
use fg_model::{ids::GenId, wire::Hello, wire::Lease, wire::Region};
use std::collections::HashMap;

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
    let decimal = [("", 1.0), ("B", 1.0), ("KB", 1e3), ("MB", 1e6), ("GB", 1e9), ("TB", 1e12)];
    let binary = [("KIB", 1), ("MIB", 2), ("GIB", 3), ("TIB", 4)].map(|(u, p)| (u, 1024f64.powi(p)));
    Some((n * decimal.iter().chain(&binary).find(|u| u.0 == unit)?.1) as u64)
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

/// How many processes of each worker a lease runs: a rank lease one (its group is `count`
/// leases), any other lease its `count`, which is its share of the worker's total.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Procs {
    One,
    Count,
}

impl Procs {
    pub fn of(lease: &Lease) -> Procs {
        if lease.region.rank.is_some() { Procs::One } else { Procs::Count }
    }

    /// The most processes of one worker.
    pub fn most(self) -> u32 {
        if self == Procs::One { 1 } else { u32::MAX }
    }
}

/// The cpu, gpu and memory bytes of `workers`, each at `count` processes capped at `most`.
pub fn need(workers: &[WorkerDef], most: u32) -> (f64, f64, Option<u64>) {
    let n = |w: &WorkerDef| w.count.clamp(1, most.max(1));
    let cpu = workers.iter().map(|w| w.cpu * f64::from(n(w))).sum();
    let gpu = workers.iter().map(|w| w.gpu * f64::from(n(w))).sum();
    (cpu, gpu, workers.iter().map(|w| Some(bytes(&w.memory)? * u64::from(n(w)))).sum())
}

/// Whether `offer` holds `need`.
fn holds(offer: &Offer, (cpu, gpu, memory): (f64, f64, Option<u64>)) -> bool {
    cpu <= offer.cpu + 1e-9 && gpu <= offer.gpu + 1e-9 && memory.is_some_and(|m| m <= offer.memory)
}

/// Whether `offer`'s node may run `workers` at all: cluster `version`, host patterns, and a
/// hand-started worker's node (`fg worker start NAME`: label `worker:NAME`) runs NAME's leases only.
pub(crate) fn admits(offer: &Offer, workers: &[WorkerDef], version: &str) -> bool {
    let hosts = |w: &WorkerDef| {
        w.hosts.is_empty() || w.hosts.iter().any(|h| offer.labels.iter().any(|l| matches(h, l)))
    };
    let mut hand = offer.labels.iter().filter_map(|l| l.strip_prefix("worker:"));
    let hand = hand.all(|name| workers.iter().any(|w| w.name == name));
    offer.version == version && workers.iter().all(hosts) && hand
}

/// Whether a lease running `procs` of each of `workers` fits `offer` on cluster `version`.
pub fn fits(offer: &Offer, workers: &[WorkerDef], procs: Procs, version: &str) -> bool {
    admits(offer, workers, version) && holds(offer, need(workers, procs.most()))
}

/// The index of the fitting offer with the fewest leases.
pub fn place(offers: &[(Offer, usize)], workers: &[WorkerDef], procs: Procs, version: &str) -> Option<usize> {
    let fitting = offers.iter().enumerate().filter(|(_, (o, _))| fits(o, workers, procs, version));
    fitting.min_by_key(|(_, (_, n))| *n).map(|(i, _)| i)
}

/// `workers`' largest count spread as `(offer, processes)`: the admitting offers, fewest leases
/// first, each taking as many as it holds, until all are placed or the offers run out (the
/// count is then capped at what they hold); empty when no offer holds one.
pub fn shares(offers: &[(Offer, usize)], workers: &[WorkerDef], version: &str) -> Vec<(usize, u32)> {
    let mut left = workers.iter().map(|w| w.count).max().unwrap_or(1).max(1);
    let mut order: Vec<usize> =
        (0..offers.len()).filter(|i| admits(&offers[*i].0, workers, version)).collect();
    order.sort_by_key(|i| offers[*i].1);
    let mut out = vec![];
    for i in order {
        if let Some(n) = (1..=left).rev().find(|n| holds(&offers[i].0, need(workers, *n))) {
            out.push((i, n));
            left -= n;
        }
        if left == 0 {
            break;
        }
    }
    out
}

/// `r` cut into one region per share, its fragments in proportion and at least one each; a
/// region listing fewer fragments than shares, or none, stays one part.
pub fn cut(r: &Region, shares: &[u32]) -> Vec<Region> {
    let Some(f) = r.fragments.as_ref().filter(|f| shares.len() > 1 && f.len() >= shares.len()) else {
        return vec![r.clone()];
    };
    let total = u64::from(shares.iter().sum::<u32>());
    let (mut at, mut out) = (0, vec![]);
    for (k, s) in shares.iter().enumerate() {
        let after = shares.len() - k - 1; // the parts after this one take one fragment each
        let take = ((f.len() as u64 * u64::from(*s) / total) as usize).clamp(1, f.len() - at - after);
        let end = if after == 0 { f.len() } else { at + take };
        out.push(Region { fragments: Some(f[at..end].to_vec()), ..r.clone() });
        at = end;
    }
    out
}

/// The offer index for each lease of a group (`each`: its workers), all or none.
pub fn place_all(
    offers: &[(Offer, usize)],
    each: &[(&[WorkerDef], Procs)],
    version: &str,
) -> Option<Vec<usize>> {
    let mut offers = offers.to_vec();
    let mut picks = vec![];
    for (workers, procs) in each {
        let i = place(&offers, workers, *procs, version)?;
        let (o, n) = &mut offers[i];
        let (cpu, gpu, memory) = need(workers, procs.most());
        (o.cpu, o.gpu, o.memory) = (o.cpu - cpu, o.gpu - gpu, o.memory.saturating_sub(memory.unwrap_or(0)));
        *n += 1;
        picks.push(i);
    }
    Some(picks)
}

/// `PEERS` of a rank group (or a rows group's one lease) placed on nodes with data addresses `addrs`: `host:port` by rank,
/// rank 0's being `MASTER_ADDR:MASTER_PORT`. The ports are a block of 64 below Linux's ephemeral
/// range, from block `start` (random per grant) on: the first whose ports on this machine are
/// `free`, so groups of other jobs or stores here never meet. A unix address gives `127.0.0.1`.
pub(crate) fn peers(
    leases: &[Lease],
    addrs: impl Iterator<Item = String>,
    (start, free): (u64, impl Fn(u16) -> bool),
) -> Vec<String> {
    const BLOCKS: u64 = 12_000 / 64;
    let host = |a: &str| match a.rsplit_once(':') {
        Some((host, _)) if !a.starts_with("unix:") && !a.starts_with('/') => host.to_string(),
        _ => "127.0.0.1".into(),
    };
    // A rank lease has its rank; a rows group's one lease on one node, all of them.
    let ranks = |(l, a): (&Lease, String)| match (l.region.rank, crate::groups::world(l)) {
        (Some((r, _)), _) => vec![(r as u16, host(&a))],
        (None, n) => (0..n as u16).filter(|_| n > 1).map(|r| (r, host(&a))).collect(),
    };
    let mut ranked: Vec<(u16, String)> = leases.iter().zip(addrs).flat_map(ranks).collect();
    ranked.sort();
    let at = |b: u64| 20_000 + (b % BLOCKS) as u16 * 64;
    let here = |b: u64| ranked.iter().all(|(r, h)| h != "127.0.0.1" || free(at(b) + r));
    let block = (start..start + BLOCKS).find(|b| here(*b)).unwrap_or(start);
    match ranked.first() {
        Some((0, _)) => ranked.iter().map(|(r, h)| format!("{h}:{}", at(block) + r)).collect(),
        _ => vec![],
    }
}

/// What a node offers now: its Hello less the workers of the leases it holds.
pub(crate) fn offer(n: &NodeRef, leases: &HashMap<GenId, Held>) -> Offer {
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
pub(crate) fn whole(h: &Hello) -> Offer {
    let labels = [&[h.node.clone(), h.host.clone()][..], &h.labels].concat();
    Offer { cpu: h.cpu, gpu: h.gpu, memory: h.memory, labels, version: h.version.clone() }
}

#[cfg(test)]
#[path = "tests/placement.rs"]
mod tests;
