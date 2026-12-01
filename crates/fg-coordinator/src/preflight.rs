//! Preflight: checks of a submitted job that run in one pass before any lease, so a job that
//! cannot run fails in well under a second with no worker started.
//!
//! - Every `fg.secret(name)` the graph passes is set and opens with the coordinator's key.
//! - One process of every worker definition fits a node's capacity (cpu, gpu, memory, host
//!   patterns); its `count` may spread over nodes (`shares`). With no node connected yet this is
//!   only a warning: one may still join.
//! - A worker whose environment is pinned to a local working directory names one that exists.
//!
//! Admission, before any stream of a TCP link: its token (`admit`).

use crate::placement::{Offer, Procs, admits, fits, need, place_all};
use fg_link::Link;
use fg_logic::ir::{GraphSpec, Param};
use fg_model::Result;
use fg_model::rpc::WorkerDef;
use fg_store::auth::Grant;
use std::collections::BTreeSet;
use std::sync::Arc;

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Finding {
    Fail(String),
    Warn(String),
    /// Worker NAME waits for a node that holds it (design.md §2): its `fg.workers` row says why.
    Wait(String, String),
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
        let init = crate::op_spec(n).map(|op| &op.init);
        n.params()
            .values()
            .chain(init.into_iter().flat_map(|i| i.values()))
            .for_each(|p| secrets(p, &mut out));
    }
    out
}

impl crate::Shared {
    /// The values of the secrets `graph` takes, for its leases (`LeaseState.secrets`).
    pub(crate) async fn lease_secrets(&self, graph: &GraphSpec) -> Result<Vec<(String, String)>> {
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
    // A rows op's `count=N` ranks: one lease where a node holds them all, else one per rank (`groups`).
    let ranked = graph.nodes.values().filter_map(|n| match n {
        fg_logic::ir::Node::Rows { op, by: None, .. } if !n.streams().is_empty() => Some(op.name.as_str()),
        _ => None,
    });
    let ranked: BTreeSet<&str> = ranked.collect();
    for w in workers {
        let fit = facts.nodes.iter().any(|n| fits(n, std::slice::from_ref(w), Procs::One, version));
        let ranks = w.count as usize * w.ops.iter().any(|l| ranked.contains(l.op.as_str())) as usize;
        let offers: Vec<(Offer, usize)> = facts.nodes.iter().map(|n| (n.clone(), 0)).collect();
        let spread = |n| place_all(&offers, &vec![(std::slice::from_ref(w), Procs::One); n], version);
        match (fit, facts.nodes.is_empty()) {
            (true, _) if ranks > 1 && spread(ranks).is_none() => out.push(Finding::Wait(
                w.name.clone(),
                format!(
                    "capacity: {ranks} ranks need cpu {}, gpu {}, memory {:?} each",
                    w.cpu, w.gpu, w.memory
                ),
            )),
            (true, _) => {}
            (false, true) => {
                out.push(Finding::Warn(format!("no node is connected yet to run worker {:?}", w.name)))
            }
            (false, false) => out.push(match short(&facts.nodes, w, version) {
                Some(why) => Finding::Wait(w.name.clone(), why),
                None => Finding::Fail(format!(
                    "worker {:?} needs cpu {}, gpu {}, memory {:?}, hosts {:?}: no node has that",
                    w.name, w.cpu, w.gpu, w.memory, w.hosts
                )),
            }),
        }
        if let Some(dir) = w.env.as_deref().filter(|e| e.starts_with('/'))
            && !dir_exists(dir)
        {
            out.push(Finding::Fail(format!("worker {:?} is pinned to {dir}, which does not exist", w.name)));
        }
    }
    out
}

/// Why no node that may run `w` holds it, or `None` when no node may run it (hosts, version).
fn short(nodes: &[Offer], w: &WorkerDef, version: &str) -> Option<String> {
    let may: Vec<&Offer> = nodes.iter().filter(|n| admits(n, std::slice::from_ref(w), version)).collect();
    let most = |f: fn(&Offer) -> f64| {
        may.iter().map(|o| f(o)).fold(None, |m: Option<f64>, v| Some(m.map_or(v, |m| m.max(v))))
    };
    let (cpu, gpu, memory) = need(std::slice::from_ref(w), 1);
    let gb = |b: f64| format!("{:.1}GB", b / 1e9);
    match (most(|o| o.memory as f64)?, memory) {
        (m, Some(need)) if need as f64 > m => {
            Some(format!("memory: needs {}, the largest node has {}", w.memory, gb(m)))
        }
        _ if gpu > most(|o| o.gpu)? => {
            Some(format!("gpu: needs {gpu}, the largest node has {}", most(|o| o.gpu)?))
        }
        _ if cpu > most(|o| o.cpu)? => {
            Some(format!("cpu: needs {cpu}, the largest node has {}", most(|o| o.cpu)?))
        }
        _ => Some(format!(
            "capacity: {} processes need cpu {cpu}, gpu {gpu}, memory {:?} on one node",
            w.count, w.memory
        )),
    }
}

/// Records each waiting worker in `fg.workers`, then the failures of `findings` as an error.
pub(crate) async fn settle(s: &crate::Shared, findings: &[Finding], workers: &[WorkerDef]) -> Result<()> {
    let row = |name: &str, why: &str| {
        let def = workers.iter().find(|w| w.name == name)?;
        let ops: Vec<&str> = def.ops.iter().map(|o| o.op.as_str()).collect();
        Some(fg_model::fleet::Worker {
            node_id: String::new(),
            process: 0,
            name: name.into(),
            env: def.env.clone(),
            cpu: def.cpu,
            gpu: def.gpu,
            memory: def.memory.clone(),
            ops: serde_json::to_string(&ops).expect("names serialize"),
            transport: String::new(),
            started: crate::jobs::now(),
            alive: false,
            status: "waiting".into(),
            reason: Some(why.into()),
        })
    };
    let waiting: Vec<_> = findings
        .iter()
        .filter_map(|f| if let Finding::Wait(n, why) = f { row(n, why) } else { None })
        .collect();
    if !waiting.is_empty() {
        s.catalog.put(&waiting).await?;
    }
    failures(findings).map_or(Ok(()), |why| Err(fg_model::Error::Invalid(why)))
}

/// The failures of `findings` as one error text, or `None`.
pub fn failures(findings: &[Finding]) -> Option<String> {
    let fails: Vec<&str> = findings
        .iter()
        .filter_map(|f| match f {
            Finding::Fail(why) => Some(why.as_str()),
            Finding::Warn(_) | Finding::Wait(..) => None,
        })
        .collect();
    (!fails.is_empty()).then(|| format!("preflight: {}", fails.join("; ")))
}

impl crate::Coordinator {
    /// Serves one client link: `rpc/*` and `notice` streams, until the client is gone; as
    /// `grant` when given (a cluster router checked its token), else as its token grants here.
    pub async fn serve_client(&self, link: Link, grant: Option<Grant>) -> Result<()> {
        let link = Arc::new(link);
        let grant = Arc::new(match grant {
            Some(g) => g,
            None => match self.admit(&link, false).await {
                Ok(g) => g.unwrap_or_else(|| crate::server::LOCAL.clone()),
                Err(why) => return Self::refuse(&link, &why).await,
            },
        });
        while let Some(stream) = link.accept().await {
            let (s, grant) = (self.0.clone(), grant.clone());
            tokio::spawn(async move { crate::server::route(&s, stream, &grant).await });
        }
        Ok(())
    }

    /// Serves one node link: `node`, `publish/*` and `notice` streams; leases go out on it.
    pub async fn serve_node(&self, link: Link) -> Result<()> {
        let (s, link) = (&self.0, Arc::new(link));
        if let Err(why) = self.admit(&link, true).await {
            return Self::refuse(&link, &why).await;
        }
        let node = s.fleet.lock().unwrap().join(link.clone());
        s.place_waiting().await;
        while let Some(stream) = link.accept().await {
            let s = s.clone();
            tokio::spawn(async move {
                match stream.name() {
                    "node" => crate::server::hello(&s, node, stream).await,
                    _ => crate::server::route(&s, stream, &crate::server::LOCAL).await,
                }
            });
        }
        s.node_lost(node).await;
        Ok(())
    }
    /// A TCP link's token check: its grant, `None` when the cluster has no tokens or the link is
    /// inside this machine (no peer address); else a live token, and a node token for a node. A
    /// refused link has every stream answered with why (`refuse`).
    pub async fn admit(&self, link: &Link, node: bool) -> std::result::Result<Option<Grant>, String> {
        let (s, peer) = (&self.0, link.peer());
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
    pub async fn refuse(link: &Link, why: &str) -> Result<()> {
        use fg_model::wire::{ErrorKind, Failure, Msg};
        while let Some(stream) = link.accept().await {
            let failure = Failure { kind: ErrorKind::Denied, message: format!("permission denied: {why}") };
            let _ = stream.send(Msg::Failed(failure)).await;
            stream.close().await;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/preflight.rs"]
mod tests;

/// Free bytes under `dir`, from `df` (no libc binding in this crate).
fn free_bytes(dir: &std::path::Path) -> Option<u64> {
    let out = std::process::Command::new("df").arg("-Pk").arg(dir).output().ok()?;
    let text = String::from_utf8(out.stdout).ok()?;
    Some(text.lines().nth(1)?.split_whitespace().nth(3)?.parse::<u64>().ok()? * 1024)
}

/// `f`, failed when it takes over 5 s (a store that does not answer).
async fn within<T>(f: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    let late = || fg_model::Error::Failed("no answer in 5 s".into());
    tokio::time::timeout(std::time::Duration::from_secs(5), f).await.map_err(|_| late())?
}

/// Disk headroom `doctor` asks for: below it a node's spills and the cache's writes start failing.
const HEADROOM: u64 = 1 << 30;

impl crate::Shared {
    /// `fg doctor`: one line per check (docs/contract/cli.md), in a fixed order; nothing is written.
    pub(crate) async fn doctor(&self) -> Vec<fg_model::rpc::Check> {
        use fg_model::fleet::Secret;
        use fg_model::record::{File, Query};
        let check = |name: &str, r: Result<String, String>| match r {
            Ok(detail) => fg_model::rpc::Check { name: name.into(), ok: true, detail },
            Err(detail) => fg_model::rpc::Check { name: name.into(), ok: false, detail },
        };
        let text = |e: fg_model::Error| e.to_string();
        let mut out = vec![];
        out.push(check("store", self.stores_answer().await));
        let ok = !self.closed.load(std::sync::atomic::Ordering::Relaxed);
        let owns =
            format!("serves the project (round {})", self.round.load(std::sync::atomic::Ordering::Relaxed));
        out.push(check("coordinator", if ok { Ok(owns) } else { Err("closed".into()) }));
        let secrets = async {
            let all = self.catalog.rows::<Secret>(Query::default()).await.map_err(text)?.len();
            let open = self.open_secrets().await.map_err(text)?.len();
            if open == all {
                Ok(format!("{all} secret(s) open"))
            } else {
                Err(format!("{} of {all} secret(s) do not open", all - open))
            }
        };
        out.push(check("secret", secrets.await));
        let (nodes, over) = {
            let fleet = self.fleet.lock().unwrap();
            let over = fleet.nodes.values().filter_map(|n| Some((n.hello.as_ref()?, n.load)));
            let over: Vec<String> =
                over.filter(|(h, l)| l.budget_used > h.budget).map(|(h, _)| h.node.clone()).collect();
            (fleet.capacities().len(), over)
        };
        out.push(check("tls", Ok(format!("{nodes} node(s) connected over mutual TLS"))));
        let cgroup = format!("nodes over their memory budget: {over:?}");
        out.push(check("cgroup", if over.is_empty() { Ok(cgroup) } else { Err(cgroup) }));
        let dir = std::env::temp_dir();
        let disk = match free_bytes(&dir) {
            Some(free) if free >= HEADROOM => Ok(format!("{} MiB free in {}", free >> 20, dir.display())),
            Some(free) => Err(format!("{} MiB free in {} (under 1 GiB)", free >> 20, dir.display())),
            None => Err(format!("cannot read free space of {}", dir.display())),
        };
        out.push(check("disk", disk));
        let stalled = self.stalled();
        out.push(check(
            "stale commits",
            if stalled.is_empty() {
                Ok("none".into())
            } else {
                Err(format!("no commit for 60 s: {stalled:?}"))
            },
        ));
        let orphans = Query {
            filter: Some(
                "op_key IS NOT NULL AND retired IS NULL AND op_key NOT IN (SELECT op_key FROM ops)".into(),
            ),
            limit: Some(1000),
            ..Query::default()
        };
        let orphans = self.catalog.rows::<File>(orphans).await.map(|f| f.len()).map_err(text);
        out.push(check(
            "orphaned caches",
            orphans.map(|n| format!("{n} cache file(s) of no op (gc removes them)")),
        ));
        out
    }

    /// The project's store and every configured store answer a read within 5 s.
    async fn stores_answer(&self) -> Result<String, String> {
        use fg_model::fleet::StoreRow;
        within(fg_store::placement::probe(&self.store))
            .await
            .map_err(|e| format!("the project store: {e}"))?;
        let rows = self.catalog.rows::<StoreRow>(Default::default()).await.map_err(|e| e.to_string())?;
        for row in &rows {
            let secret = match &row.secret_sealed {
                Some(sealed) => Some(self.unsealed(sealed).map_err(|e| format!("{}: {e}", row.target))?),
                None => None,
            };
            let mut options = vec![];
            let pairs = [
                ("aws_endpoint", row.endpoint.clone()),
                ("aws_region", row.region.clone()),
                ("aws_access_key_id", row.access_key.clone()),
                ("aws_secret_access_key", secret),
                ("aws_allow_http", row.allow_http.then(|| "true".to_owned())),
            ];
            options.extend(pairs.iter().filter_map(|(k, v)| Some((*k, v.as_deref()?))));
            let store = fg_store::objstore::Store::connect(&row.target, &options);
            let answered = async { fg_store::placement::probe(&store?).await };
            within(answered).await.map_err(|e| format!("{}: {e}", row.target))?;
        }
        Ok(format!("{} store(s) answer", rows.len() + 1))
    }
}
