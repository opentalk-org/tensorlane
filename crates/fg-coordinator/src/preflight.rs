//! Preflight checks before leases, TCP token admission, and `fg doctor` diagnostics.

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
    Wait(String, String),
}

#[derive(Clone, Debug, Default)]
pub struct Facts {
    pub secrets: BTreeSet<String>,
    pub nodes: Vec<Offer>,
}

fn secrets<'a>(p: &'a Param, out: &mut BTreeSet<&'a str>) {
    match p {
        Param::Secret(name) => _ = out.insert(name),
        Param::List(ps) => ps.iter().for_each(|p| secrets(p, out)),
        Param::Map(ps) => ps.values().for_each(|p| secrets(p, out)),
        _ => {}
    }
}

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
    pub(crate) async fn preflight(&self, graph: &GraphSpec, workers: &[WorkerDef]) -> Result<()> {
        let nodes = self.fleet.lock().unwrap().capacities();
        let facts = Facts { secrets: self.open_secrets().await?.into_keys().collect(), nodes };
        let findings =
            check(graph, workers, &facts, crate::leases::VERSION, |d| std::path::Path::new(d).is_dir());
        settle(self, &findings, workers).await
    }

    pub(crate) async fn lease_secrets(&self, graph: &GraphSpec) -> Result<Vec<(String, String)>> {
        let used = used(graph);
        if used.is_empty() {
            return Ok(vec![]);
        }
        Ok(self.open_secrets().await?.into_iter().filter(|(n, _)| used.contains(n.as_str())).collect())
    }
}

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
    let ranked: BTreeSet<&str> = graph
        .nodes
        .values()
        .filter_map(|n| match n {
            fg_logic::ir::Node::Rows { op, by: None, .. } if !n.streams().is_empty() => {
                Some(op.name.as_str())
            }
            _ => None,
        })
        .collect();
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

fn short(nodes: &[Offer], w: &WorkerDef, version: &str) -> Option<String> {
    let may: Vec<&Offer> = nodes.iter().filter(|n| admits(n, std::slice::from_ref(w), version)).collect();
    let most = |f: fn(&Offer) -> f64| may.iter().map(|o| f(o)).reduce(f64::max);
    let (cpu, gpu, memory) = need(std::slice::from_ref(w), 1);
    match (most(|o| o.memory as f64)?, memory) {
        (m, Some(need)) if need as f64 > m => {
            Some(format!("memory: needs {}, the largest node has {:.1}GB", w.memory, m / 1e9))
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

pub(crate) async fn settle(s: &crate::Shared, findings: &[Finding], workers: &[WorkerDef]) -> Result<()> {
    let row = |name: &str, why: &str| {
        let def = workers.iter().find(|w| w.name == name)?;
        let ops: Vec<&str> = def.ops.iter().map(|o| o.op.as_str()).collect();
        Some(fg_model::fleet::Worker {
            name: name.into(),
            env: def.env.clone(),
            cpu: def.cpu,
            gpu: def.gpu,
            memory: def.memory.clone(),
            ops: serde_json::to_string(&ops).expect("names serialize"),
            started: crate::jobs::now(),
            status: "waiting".into(),
            reason: Some(why.into()),
            ..Default::default()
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

pub fn failures(findings: &[Finding]) -> Option<String> {
    let fails: Vec<_> = findings
        .iter()
        .filter_map(|f| if let Finding::Fail(why) = f { Some(why.as_str()) } else { None })
        .collect();
    (!fails.is_empty()).then(|| format!("preflight: {}", fails.join("; ")))
}

impl crate::Coordinator {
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
                    "notice" => crate::server::notices(&s, stream, Some(node)).await,
                    _ => crate::server::route(&s, stream, &crate::server::LOCAL).await,
                }
            });
        }
        s.node_lost(node).await;
        Ok(())
    }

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

fn free_bytes(dir: &std::path::Path) -> Option<u64> {
    let out = std::process::Command::new("df").arg("-Pk").arg(dir).output().ok()?;
    Some(
        String::from_utf8(out.stdout).ok()?.lines().nth(1)?.split_whitespace().nth(3)?.parse::<u64>().ok()?
            * 1024,
    )
}

async fn within<T>(f: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    let late = || fg_model::Error::Failed("no answer in 5 s".into());
    tokio::time::timeout(std::time::Duration::from_secs(5), f).await.map_err(|_| late())?
}

const HEADROOM: u64 = 1 << 30;

impl crate::Shared {
    pub(crate) async fn doctor(&self) -> Vec<fg_model::rpc::Check> {
        use fg_model::{fleet::Secret, record::Query, rpc::Check};
        use std::sync::atomic::Ordering::Relaxed;
        let check = |name: &str, r: Result<String, String>| Check {
            name: name.into(),
            ok: r.is_ok(),
            detail: r.unwrap_or_else(|e| e),
        };
        let text = |e: fg_model::Error| e.to_string();
        let (ok, round) = (!self.closed.load(Relaxed), self.round.load(Relaxed));
        let coord = if ok { Ok(format!("serves the project (round {round})")) } else { Err("closed".into()) };
        let secrets = async {
            let all = self.catalog.rows::<Secret>(Query::default()).await.map_err(text)?.len();
            let open = self.open_secrets().await.map_err(text)?.len();
            if open == all {
                Ok(format!("{all} secret(s) open"))
            } else {
                Err(format!("{} of {all} secret(s) do not open", all - open))
            }
        };
        let (nodes, over) = {
            let fleet = self.fleet.lock().unwrap();
            let over: Vec<String> = fleet
                .nodes
                .values()
                .filter_map(|n| Some((n.hello.as_ref()?, n.load)))
                .filter(|(h, l)| l.budget_used > h.budget)
                .map(|(h, _)| h.node.clone())
                .collect();
            (fleet.capacities().len(), over)
        };
        let cgroup = format!("nodes over their memory budget: {over:?}");
        let dir = std::env::temp_dir();
        let disk = match free_bytes(&dir) {
            Some(free) if free >= HEADROOM => Ok(format!("{} MiB free in {}", free >> 20, dir.display())),
            Some(free) => Err(format!("{} MiB free in {} (under 1 GiB)", free >> 20, dir.display())),
            None => Err(format!("cannot read free space of {}", dir.display())),
        };
        let stalled = self.stalled();
        let stale = if stalled.is_empty() {
            Ok("none".into())
        } else {
            Err(format!("no commit for 60 s: {stalled:?}"))
        };
        let ops: std::collections::BTreeSet<_> = self
            .catalog
            .rows::<fg_model::fleet::Op>(Query::default())
            .await
            .map(|os| os.into_iter().map(|o| o.op_key).collect())
            .unwrap_or_default();
        let orphans: std::result::Result<usize, String> = Ok(self
            .catalog
            .all_files()
            .into_iter()
            .filter(|f| f.retired.is_none() && f.op_key.is_some_and(|k| !ops.contains(&k)))
            .count());
        vec![
            check("store", self.stores_answer().await),
            check("coordinator", coord),
            check("secret", secrets.await),
            check("tls", Ok(format!("{nodes} node(s) connected over mutual TLS"))),
            check("cgroup", if over.is_empty() { Ok(cgroup) } else { Err(cgroup) }),
            check("disk", disk),
            check("stale commits", stale),
            check(
                "orphaned caches",
                orphans.map(|n| format!("{n} cache file(s) of no op (gc removes them)")),
            ),
        ]
    }

    async fn stores_answer(&self) -> Result<String, String> {
        use fg_model::fleet::StoreRow;
        within(crate::gc::placement::probe(&self.store))
            .await
            .map_err(|e| format!("the project store: {e}"))?;
        let rows = self.catalog.rows::<StoreRow>(Default::default()).await.map_err(|e| e.to_string())?;
        for row in &rows {
            let secret = match &row.secret_sealed {
                Some(s) => Some(self.unsealed(s).map_err(|e| format!("{}: {e}", row.target))?),
                None => None,
            };
            let pairs = [
                ("aws_endpoint", row.endpoint.clone()),
                ("aws_region", row.region.clone()),
                ("aws_access_key_id", row.access_key.clone()),
                ("aws_secret_access_key", secret),
                ("aws_allow_http", row.allow_http.then(|| "true".to_owned())),
            ];
            let opts: Vec<_> = pairs.iter().filter_map(|(k, v)| Some((*k, v.as_deref()?))).collect();
            let store = fg_store::objstore::Store::connect(&row.target, &opts);
            within(async { crate::gc::placement::probe(&store?).await })
                .await
                .map_err(|e| format!("{}: {e}", row.target))?;
        }
        Ok(format!("{} store(s) answer", rows.len() + 1))
    }
}

pub(crate) async fn outputs_by(
    catalog: &crate::catalog::Catalog,
    graph: &fg_logic::ir::GraphSpec,
) -> fg_model::Result<Vec<(fg_logic::ir::Name, fg_model::ids::Key)>> {
    use fg_logic::ir::{Name, Node};
    let mut out = vec![];
    for (name, node) in &graph.nodes {
        match (name, node) {
            (Name::Rows(rows), Node::Rows { over: Some(over), .. }) => {
                let Some(t) = catalog.table_id(over).await? else { continue };
                let cov = catalog.coverage(t).await?;
                let last = cov.iter().filter(|c| &c.column_name == rows).max_by_key(|c| c.fragment);
                out.extend(last.map(|c| (name.clone(), c.op_key)));
            }
            (Name::Rows(_), Node::Rows { over: None, op, .. }) => {
                let Some(n) = fg_logic::loops::output_table(graph, name) else { continue };
                let Some(t) = catalog.table_id(n).await? else { continue };
                let q = fg_model::record::Query {
                    filter: Some(
                        "op_key <> ? AND op_key IN (SELECT op_key FROM chains WHERE owner_edge = ? AND links > 0)"
                            .into(),
                    ),
                    binds: vec![op.op_key.to_string().into(), catalog.source_id(t).into()],
                    ..Default::default()
                };
                out.extend(
                    catalog.rows::<fg_model::fleet::Op>(q).await?.last().map(|o| (name.clone(), o.op_key)),
                );
            }
            _ => {}
        }
    }
    Ok(out)
}

#[cfg(test)]
#[path = "tests/preflight.rs"]
mod tests;
