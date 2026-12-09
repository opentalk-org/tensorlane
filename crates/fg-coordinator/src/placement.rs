//! Lease placement, node capacity accounting, fragment share cutting, and rank peer ports.

use crate::leases::{Held, NodeRef, VERSION};
use fg_model::rpc::WorkerDef;
use fg_model::{ids::GenId, wire::Hello, wire::Lease, wire::Region};
use std::collections::HashMap;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Offer {
    pub cpu: f64,
    pub gpu: f64,
    pub memory: u64,
    pub labels: Vec<String>,
    pub version: String,
}

/// Parses `memory` text (`512MB`, `2GB`, `1.5GiB`, or bytes); empty is 0.
pub fn bytes(text: &str) -> Option<u64> {
    let t = text.trim();
    let split = t.find(|c: char| c.is_ascii_alphabetic()).unwrap_or(t.len());
    let (n, unit) = (t[..split].trim(), t[split..].to_ascii_uppercase());
    let n: f64 = if n.is_empty() { 0.0 } else { n.parse().ok()? };
    let dec = [("", 1.0), ("B", 1.0), ("KB", 1e3), ("MB", 1e6), ("GB", 1e9), ("TB", 1e12)];
    let bin = [("KIB", 1), ("MIB", 2), ("GIB", 3), ("TIB", 4)].map(|(u, p)| (u, 1024f64.powi(p)));
    Some((n * dec.iter().chain(&bin).find(|u| u.0 == unit)?.1) as u64)
}

fn matches(pattern: &str, label: &str) -> bool {
    match pattern.split_once('*') {
        None => pattern == label,
        Some((h, r)) => {
            label.starts_with(h) && (0..=label.len() - h.len()).any(|i| matches(r, &label[h.len() + i..]))
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Procs {
    One,
    Count,
}

impl Procs {
    pub fn of(lease: &Lease) -> Procs {
        if lease.region.rank.is_some() { Procs::One } else { Procs::Count }
    }

    pub fn most(self) -> u32 {
        if self == Procs::One { 1 } else { u32::MAX }
    }
}

pub fn need(workers: &[WorkerDef], most: u32) -> (f64, f64, Option<u64>) {
    let n = |w: &WorkerDef| w.count.clamp(1, most.max(1));
    let cpu = workers.iter().map(|w| w.cpu * f64::from(n(w))).sum();
    let gpu = workers.iter().map(|w| w.gpu * f64::from(n(w))).sum();
    (cpu, gpu, workers.iter().map(|w| Some(bytes(&w.memory)? * u64::from(n(w)))).sum())
}

fn holds(offer: &Offer, (cpu, gpu, memory): (f64, f64, Option<u64>)) -> bool {
    cpu <= offer.cpu + 1e-9 && gpu <= offer.gpu + 1e-9 && memory.is_some_and(|m| m <= offer.memory)
}

pub(crate) fn admits(offer: &Offer, workers: &[WorkerDef], version: &str) -> bool {
    let hosts = |w: &WorkerDef| {
        w.hosts.is_empty() || w.hosts.iter().any(|h| offer.labels.iter().any(|l| matches(h, l)))
    };
    let hand = offer
        .labels
        .iter()
        .filter_map(|l| l.strip_prefix("worker:"))
        .all(|n| workers.iter().any(|w| w.name == n));
    offer.version == version && workers.iter().all(hosts) && hand
}

pub fn fits(offer: &Offer, workers: &[WorkerDef], procs: Procs, version: &str) -> bool {
    admits(offer, workers, version) && holds(offer, need(workers, procs.most()))
}

pub fn place(offers: &[(Offer, usize)], workers: &[WorkerDef], procs: Procs, version: &str) -> Option<usize> {
    offers
        .iter()
        .enumerate()
        .filter(|(_, (o, _))| fits(o, workers, procs, version))
        .min_by_key(|(_, (_, n))| *n)
        .map(|(i, _)| i)
}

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

pub fn cut(r: &Region, shares: &[u32]) -> Vec<Region> {
    let Some(f) = r.fragments.as_ref().filter(|f| shares.len() > 1 && f.len() >= shares.len()) else {
        return vec![r.clone()];
    };
    let (total, mut at, mut out) = (u64::from(shares.iter().sum::<u32>()), 0, vec![]);
    for (k, s) in shares.iter().enumerate() {
        let after = shares.len() - k - 1;
        let take = ((f.len() as u64 * u64::from(*s) / total) as usize).clamp(1, f.len() - at - after);
        let end = if after == 0 { f.len() } else { at + take };
        out.push(Region { fragments: Some(f[at..end].to_vec()), ..r.clone() });
        at = end;
    }
    out
}

pub fn place_all(
    offers: &[(Offer, usize)],
    each: &[(&[WorkerDef], Procs)],
    version: &str,
) -> Option<Vec<usize>> {
    let (mut offers, mut picks) = (offers.to_vec(), vec![]);
    for (workers, procs) in each {
        let i = place(&offers, workers, *procs, version)?;
        let ((o, n), (cpu, gpu, mem)) = (&mut offers[i], need(workers, procs.most()));
        (o.cpu, o.gpu, o.memory) = (o.cpu - cpu, o.gpu - gpu, o.memory.saturating_sub(mem.unwrap_or(0)));
        *n += 1;
        picks.push(i);
    }
    Some(picks)
}

pub(crate) fn peers(
    leases: &[Lease],
    addrs: impl Iterator<Item = String>,
    (start, free): (u64, impl Fn(u16) -> bool),
) -> Vec<String> {
    const BLOCKS: u64 = 12_000 / 64;
    let host = |a: &str| match a.rsplit_once(':') {
        Some((h, _)) if !a.starts_with("unix:") && !a.starts_with('/') => h.to_string(),
        _ => "127.0.0.1".into(),
    };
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

pub(crate) fn offer(n: &NodeRef, leases: &HashMap<GenId, Held>) -> Offer {
    let Some(h) = &n.hello else {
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

pub(crate) fn whole(h: &Hello) -> Offer {
    let labels = [&[h.node.clone(), h.host.clone()][..], &h.labels].concat();
    Offer { cpu: h.cpu, gpu: h.gpu, memory: h.memory, labels, version: h.version.clone() }
}

pub(crate) async fn fast_check_view(
    store: &fg_store::objstore::Store,
    catalog: &crate::catalog::Catalog,
    graph: &fg_logic::ir::GraphSpec,
) -> fg_model::Result<Option<std::collections::BTreeMap<String, std::collections::BTreeSet<(String, String)>>>>
{
    use fg_logic::ir::{Name, Node};
    use fg_store::sqltext::{self, Params};
    use lance::deps::datafusion::datasource::empty::EmptyTable;
    let mut views = graph.nodes.iter().filter_map(|(n, nd)| match (n, nd) {
        (Name::View(v), Node::View { sql, params }) => Some((v, sql, params)),
        _ => None,
    });
    let (Some((v, sql, params)), None) = (views.next(), views.next()) else { return Ok(None) };
    if graph.nodes.values().any(|n| matches!(n, Node::Column { .. })) {
        return Ok(None);
    }
    let p = Params::from_json(params)?;
    if !sqltext::pinned(sql, &p)?.is_empty() {
        return Ok(None);
    }
    let rw = sqltext::rewrite(sql, &p)?;
    let Some(refs) = sqltext::referenced_tables(&rw) else { return Ok(None) };
    if refs.is_empty() || refs.iter().any(|r| r.starts_with("fg.") || r.contains('@')) {
        return Ok(None);
    }
    let mut schemas = Vec::with_capacity(refs.len());
    for r in &refs {
        let Some(tid) = catalog.table_id(r).await? else { return Ok(None) };
        let Some(h) = catalog.head(tid).await? else { return Ok(None) };
        schemas.push((r.clone(), crate::sql_tbl::table_schema_with(store, catalog, tid, h, &[]).await?));
    }
    let ctx = fg_store::functions::plan_ctx().lock().await;
    for (name, schema) in &schemas {
        let tbl = std::sync::Arc::new(EmptyTable::new(schema.clone()));
        let _ = ctx.register_table(crate::sql_srv::table_ref(name), tbl);
    }
    let names: Vec<String> = schemas.iter().map(|(n, _)| n.clone()).collect();
    if let Some(sc) = ctx.catalog("datafusion").and_then(|c| c.schema("public")) {
        fg_store::functions::register_dotted_catalogs(&ctx, &sc, &names);
    }
    let plan = ctx.state().create_logical_plan(&rw).await;
    for (name, _) in &schemas {
        let _ = ctx.deregister_table(crate::sql_srv::table_ref(name));
    }
    let Ok(plan) = plan else { return Ok(None) };
    let cols =
        plan.schema().iter().filter_map(|(q, f)| Some((q?.table().to_owned(), f.name().clone()))).collect();
    Ok(Some([(v.clone(), cols)].into_iter().collect()))
}

#[cfg(test)]
#[path = "tests/placement.rs"]
mod tests;
