//! Preflight: checks of a submitted job that run in one pass before any lease, so a job that
//! cannot run fails in well under a second with no worker started.
//!
//! - Every `fg.secret(name)` the graph passes is set and opens with the coordinator's key.
//! - Every worker definition fits one node's capacity (cpu, gpu, memory, host patterns). With no
//!   node connected yet this is only a warning: one may still join.
//! - Placement matching (`fits`, `place`) is shared with lease placement.
//! - A worker whose environment is pinned to a local working directory names one that exists.
//!
//! Admission, before any stream of a TCP link: its token (`admit`).

use fg_logic::ir::{GraphSpec, Node, Param};
use fg_model::rpc::WorkerDef;
use std::collections::BTreeSet;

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
    // A hand-started worker's node (`fg worker start NAME`: label `worker:NAME`) runs NAME's leases only.
    let mut hand = offer.labels.iter().filter_map(|l| l.strip_prefix("worker:"));
    let hand = hand.all(|name| workers.iter().any(|w| w.name == name));
    offer.version == version && workers.iter().all(hosts) && fit && hand
}

/// The index of the fitting offer with the fewest leases.
pub fn place(offers: &[(Offer, usize)], workers: &[WorkerDef], version: &str) -> Option<usize> {
    let fitting = offers.iter().enumerate().filter(|(_, (o, _))| fits(o, workers, version));
    fitting.min_by_key(|(_, (_, n))| *n).map(|(i, _)| i)
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Finding {
    Fail(String),
    Warn(String),
}

/// What preflight reads: the secrets that are set and open, and the nodes' total capacities.
#[derive(Clone, Debug, Default)]
pub struct Facts {
    pub secrets: BTreeSet<String>,
    pub nodes: Vec<Offer>,
}

/// The secrets a parameter passes.
fn secrets<'a>(p: &'a Param, out: &mut BTreeSet<&'a str>) {
    match p {
        Param::Secret(name) => _ = out.insert(name),
        Param::List(ps) => ps.iter().for_each(|p| secrets(p, out)),
        Param::Map(ps) => ps.values().for_each(|p| secrets(p, out)),
        _ => {}
    }
}

/// The secrets a graph's ops take, as arguments or init arguments.
fn used(graph: &GraphSpec) -> BTreeSet<&str> {
    let mut out = BTreeSet::new();
    for n in graph.nodes.values() {
        let init = match n {
            Node::Column { op, .. }
            | Node::Value { op, .. }
            | Node::Rows { op, .. }
            | Node::Actor { op, .. } => Some(&op.init),
            Node::Writer { .. } | Node::View { .. } => None,
        };
        n.params()
            .values()
            .chain(init.into_iter().flat_map(|i| i.values()))
            .for_each(|p| secrets(p, &mut out));
    }
    out
}

impl crate::Shared {
    /// The values of the secrets `graph` takes, for its leases (`LeaseState.secrets`).
    pub(crate) async fn lease_secrets(&self, graph: &GraphSpec) -> fg_model::Result<Vec<(String, String)>> {
        let used = used(graph);
        if used.is_empty() {
            return Ok(vec![]);
        }
        Ok(self.open_secrets().await?.into_iter().filter(|(name, _)| used.contains(name.as_str())).collect())
    }
}

/// Every finding of one pass over the job.
pub fn check(
    graph: &GraphSpec,
    workers: &[WorkerDef],
    facts: &Facts,
    version: &str,
    dir_exists: impl Fn(&str) -> bool,
) -> Vec<Finding> {
    let mut out = vec![];
    for name in used(graph).into_iter().filter(|n| !facts.secrets.contains(*n)) {
        out.push(Finding::Fail(format!(
            "secret {name:?} is not set, or does not open with this cluster's key"
        )));
    }
    for w in workers {
        let fit = facts.nodes.iter().any(|n| fits(n, std::slice::from_ref(w), version));
        match (fit, facts.nodes.is_empty()) {
            (true, _) => {}
            (false, true) => {
                out.push(Finding::Warn(format!("no node is connected yet to run worker {:?}", w.name)))
            }
            (false, false) => out.push(Finding::Fail(format!(
                "worker {:?} needs cpu {}, gpu {}, memory {:?}, hosts {:?}: no node has that",
                w.name, w.cpu, w.gpu, w.memory, w.hosts
            ))),
        }
        if let Some(dir) = w.env.as_deref().filter(|e| e.starts_with('/'))
            && !dir_exists(dir)
        {
            out.push(Finding::Fail(format!("worker {:?} is pinned to {dir}, which does not exist", w.name)));
        }
    }
    out
}

/// The failures of `findings` as one error text, or `None`.
pub fn failures(findings: &[Finding]) -> Option<String> {
    let fails: Vec<&str> = findings
        .iter()
        .filter_map(|f| match f {
            Finding::Fail(why) => Some(why.as_str()),
            Finding::Warn(_) => None,
        })
        .collect();
    (!fails.is_empty()).then(|| format!("preflight: {}", fails.join("; ")))
}

/// A TCP link's token check: any link while the cluster has no tokens; else a live token, and a
/// node token for a node. Links inside this machine (no peer address) need none.
pub(crate) async fn admit(
    s: &std::sync::Arc<crate::Shared>,
    link: &fg_link::Link,
    node: bool,
) -> std::result::Result<Option<fg_store::auth::Grant>, String> {
    let peer = link.peer();
    let tokens =
        s.catalog.rows::<fg_model::fleet::Token>(Default::default()).await.map_err(|e| e.to_string())?;
    if peer.addr.is_empty() || tokens.is_empty() {
        return Ok(None);
    }
    let secret = peer.token.ok_or("this cluster needs a token: set FG_TOKEN")?;
    let id = fg_store::auth::token_id(&secret).ok_or("a token is <id>.<secret>")?;
    let row = tokens.iter().find(|t| t.id == id).ok_or_else(|| format!("unknown token {id}"))?;
    let grant = fg_store::auth::open(row, &secret).map_err(|e| e.to_string())?;
    match node && grant.kind != fg_model::rpc::TokenKind::Node {
        true => Err(format!("token {id} is not a node token: a node joins with a node token")),
        false => Ok(Some(grant)),
    }
}

/// Answers every stream the refused peer opens with `Denied` and why.
pub(crate) async fn refuse(link: &fg_link::Link, why: &str) -> fg_model::Result<()> {
    use fg_model::wire::{ErrorKind, Failure, Msg};
    while let Some(stream) = link.accept().await {
        let failure = Failure { kind: ErrorKind::Denied, message: format!("permission denied: {why}") };
        let _ = stream.send(Msg::Failed(failure)).await;
        stream.close().await;
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/preflight.rs"]
mod tests;
