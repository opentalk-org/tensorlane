use super::stores::{roots_of, store_error};
use super::*;

/// The planning error for a worker no host accepts, with each host's reason.
pub(super) fn no_host_accepts(
    spec: &WorkerSpec,
    plan: &JobPlan,
    nodes: &[&Arc<NodeEntry>],
) -> Error {
    let reasons: Vec<String> = nodes
        .iter()
        .filter_map(|n| policy_rejects(&n.policy, spec, plan).map(|r| format!("{}: {r}", n.host)))
        .collect();
    Error::Planning(format!(
        "p.worker({:?}): no host accepts it ({})",
        spec.name,
        if reasons.is_empty() {
            "no host".into()
        } else {
            reasons.join("; ")
        }
    ))
}

/// Place `spec`'s processes one by one. Each goes to a node running its producers (`near`),
/// then to the node with the most free GPUs (memory for a CPU worker), the home node first
/// on ties. A GPU worker whose processes do not all fit the free GPUs is a planning error.
pub(super) fn deal(
    spec: &WorkerSpec,
    candidates: &[Candidate<'_>],
    home: &str,
    near: &std::collections::BTreeSet<String>,
    specs: &[WorkerSpec],
    out: &mut Vec<Placement>,
) -> Result<()> {
    for _ in 0..spec.count {
        let free = |n: &Candidate<'_>| free_capacity(n, specs, out);
        let Some(n) = candidates
            .iter()
            .filter(|n| spec.gpu <= 0.0 || free(n).0 + 1e-9 >= spec.gpu)
            .min_by_key(|n| {
                let (gpu, memory) = free(n);
                let room = if spec.gpu > 0.0 {
                    (gpu * 1000.0) as u64
                } else {
                    memory
                };
                (
                    !near.contains(n.id),
                    std::cmp::Reverse(room),
                    n.id != home,
                    n.id,
                )
            })
        else {
            let free: Vec<String> = candidates
                .iter()
                .map(|n| format!("{} {}", n.host, free(n).0))
                .collect();
            return Err(Error::Planning(format!(
                "p.worker({:?}): count={} with gpu={} needs {} GPUs; the hosts it may run on have {} free",
                spec.name,
                spec.count,
                spec.gpu,
                spec.count as f64 * spec.gpu,
                free.join(", ")
            )));
        };
        match out
            .iter_mut()
            .find(|p| p.worker == spec.name && p.node == n.id)
        {
            Some(p) => p.count += 1,
            None => out.push(Placement {
                worker: spec.name.clone(),
                node: n.id.to_string(),
                host: n.host.to_string(),
                addr: n.addr.map(str::to_string),
                count: 1,
                unplaced: None,
            }),
        }
    }
    Ok(())
}

/// Free GPUs and memory of a node once the processes placed so far hold theirs (a node
/// with no memory limit has room for any memory).
pub(super) fn free_capacity(
    n: &Candidate<'_>,
    specs: &[WorkerSpec],
    placed: &[Placement],
) -> (f64, u64) {
    let (mut gpu, mut memory) = (0.0, 0u64);
    for p in placed.iter().filter(|p| p.node == n.id) {
        if let Some(s) = specs.iter().find(|s| s.name == p.worker) {
            gpu += s.gpu * p.count as f64;
            memory += parse_memory(&s.memory).unwrap_or(0) * p.count as u64;
        }
    }
    let limit = match n.resources.memory_bytes {
        0 => u64::MAX,
        m => m,
    };
    (n.resources.gpu - gpu, limit.saturating_sub(memory))
}

/// The nodes running the producers of the steps a worker serves, among those placed.
/// A job failure no node runtime recorded (one that came before its steps ran): its row
/// in `fg.errors`.
pub(super) async fn record_failure(host: &ProjectHost, job: &str, error_type: &str, message: &str) {
    let system = fg_store::system::SystemWriter::new(host.tables.clone(), None);
    system.error(fg_store::system::ErrorEvent {
        job: job.to_string(),
        op: String::new(),
        call: None,
        row_id: None,
        attempts: 1,
        error_type: error_type.to_string(),
        message: message.to_string(),
        traceback: String::new(),
        time: fg_store::catalog::now_micros(),
    });
    if let Err(e) = system.settle().await {
        tracing::warn!(%job, "recording the failure of a job: {e}");
    }
}

pub(super) fn producer_nodes(
    index: &fg_graph::GraphIndex<'_>,
    plan: &JobPlan,
    spec: &WorkerSpec,
    specs: &[WorkerSpec],
    placed: &[Placement],
) -> std::collections::BTreeSet<String> {
    let producers: std::collections::BTreeSet<&str> = plan
        .graph
        .nodes
        .iter()
        .filter(|n| index.op_of(n).is_some_and(|o| spec.ops.contains(&o.name)))
        .flat_map(|n| index.deps(n))
        .filter_map(|d| index.node(d).ok().and_then(|n| index.op_of(n)))
        .map(|o| o.name.as_str())
        .collect();
    placed
        .iter()
        .filter(|p| {
            p.worker != spec.name
                && specs.iter().any(|s| {
                    s.name == p.worker && s.ops.iter().any(|o| producers.contains(o.as_str()))
                })
        })
        .map(|p| p.node.clone())
        .collect()
}

impl Server {
    /// Where each worker of a plan runs (planning errors name the worker).
    pub(super) fn place(
        &self,
        plan: &JobPlan,
        home: &NodeEntry,
        nodes: &[Arc<NodeEntry>],
    ) -> Result<Vec<Placement>> {
        self.place_serving(plan, home, nodes, None)
    }

    /// `place` for the workers serving `ops` only (`None`: every worker).
    pub(super) fn place_serving(
        &self,
        plan: &JobPlan,
        home: &NodeEntry,
        nodes: &[Arc<NodeEntry>],
        ops: Option<&BTreeSet<String>>,
    ) -> Result<Vec<Placement>> {
        let mut out: Vec<Placement> = Vec::new();
        let index = fg_graph::GraphIndex::new(&plan.graph)?;
        let mut specs = worker_specs(plan);
        if let Some(ops) = ops {
            for s in &mut specs {
                s.ops.retain(|o| ops.contains(o));
            }
            specs.retain(|s| !s.ops.is_empty());
        }
        // The default worker (on the home node) first, then the others in graph order, so a
        // step's producers are placed before it.
        let first_use = |s: &WorkerSpec| {
            plan.graph
                .nodes
                .iter()
                .position(|n| index.op_of(n).is_some_and(|o| s.ops.contains(&o.name)))
                .unwrap_or(usize::MAX)
        };
        specs.sort_by_key(|s| (s.name != DEFAULT_WORKER, first_use(s)));
        let all = specs.clone();
        for spec in specs {
            // Each step runs only on a host whose policy accepts it (design §6).
            let accepting: Vec<&Arc<NodeEntry>> = nodes
                .iter()
                .filter(|n| policy_rejects(&n.policy, &spec, plan).is_none())
                .collect();
            // Each step runs only where its data is: on a node that sees the store roots
            // of the tables it reads and writes (design §7).
            let roots = roots_of(plan, Some(&spec.ops));
            if spec.name == DEFAULT_WORKER {
                if spec.ops.is_empty() {
                    continue;
                }
                if accepting.is_empty() {
                    return Err(no_host_accepts(
                        &spec,
                        plan,
                        &nodes.iter().collect::<Vec<_>>(),
                    ));
                }
                let seeing: Vec<&Arc<NodeEntry>> = accepting
                    .iter()
                    .copied()
                    .filter(|n| sees(n, &roots))
                    .collect();
                let n = seeing
                    .iter()
                    .find(|n| n.id == home.id)
                    .or(seeing.first())
                    .ok_or_else(|| {
                        store_error(
                            &format!("p.worker({:?})", spec.name),
                            &roots,
                            &accepting,
                            nodes,
                        )
                    })?;
                out.push(Placement {
                    worker: spec.name.clone(),
                    node: n.id.clone(),
                    host: n.host.clone(),
                    addr: n.addr.clone(),
                    count: 1,
                    unplaced: None,
                });
                continue;
            }
            let memory = parse_memory(&spec.memory)?;
            let labelled: Vec<&Arc<NodeEntry>> = nodes
                .iter()
                .filter(|n| host_matches(&spec.hosts, &n.labels))
                .collect();
            let held = (|| {
                if labelled.is_empty() {
                    return Err(Error::Planning(format!(
                        "p.worker({:?}): no host labelled {:?}",
                        spec.name, spec.hosts
                    )));
                }
                let mut fits: Vec<&Arc<NodeEntry>> = labelled
                    .iter()
                    .copied()
                    .filter(|n| accepting.iter().any(|a| a.id == n.id))
                    .collect();
                if fits.is_empty() {
                    return Ok(Err(no_host_accepts(&spec, plan, &labelled)));
                }
                fits.retain(|n| n.resources.gpu >= spec.gpu);
                if fits.is_empty() {
                    return Err(Error::Planning(format!(
                        "p.worker({:?}): no host with gpu >= {} among {:?}",
                        spec.name, spec.gpu, spec.hosts
                    )));
                }
                let limits: Vec<String> = fits
                    .iter()
                    .map(|n| {
                        format!(
                            "{} {:.1} GB",
                            n.host,
                            n.resources.memory_bytes as f64 / (1u64 << 30) as f64
                        )
                    })
                    .collect();
                fits.retain(|n| {
                    n.resources.memory_bytes == 0 || n.resources.memory_bytes >= memory
                });
                if fits.is_empty() {
                    return Err(Error::Planning(format!(
                        "p.worker({:?}): memory={} is more than the memory limit of every node it may run on ({})",
                        spec.name,
                        spec.memory,
                        limits.join(", ")
                    )));
                }
                let able = fits.clone();
                fits.retain(|n| sees(n, &roots));
                if fits.is_empty() {
                    return Ok(Err(store_error(
                        &format!("p.worker({:?})", spec.name),
                        &roots,
                        &able,
                        nodes,
                    )));
                }
                let near = producer_nodes(&index, plan, &spec, &all, &out);
                let candidates: Vec<Candidate<'_>> = fits
                    .iter()
                    .map(|n| Candidate {
                        id: &n.id,
                        host: &n.host,
                        addr: n.addr.as_deref(),
                        resources: &n.resources,
                    })
                    .collect();
                let mut dealt = out.clone();
                deal(&spec, &candidates, &home.id, &near, &all, &mut dealt)?;
                Ok(Ok(dealt))
            })();
            // A worker no node can hold (labels, GPUs, memory) fails a whole job only once
            // one of its ops has rows to compute: a fully cached run needs no such host.
            // Host policies and store roots fail planning.
            match held {
                Ok(Ok(dealt)) => out = dealt,
                Ok(Err(e)) => return Err(e),
                Err(Error::Planning(why)) if ops.is_none() => out.push(Placement {
                    worker: spec.name.clone(),
                    node: String::new(),
                    host: String::new(),
                    addr: None,
                    count: 0,
                    unplaced: Some(why),
                }),
                Err(e) => return Err(e),
            }
        }
        // The job's processes on a node hold their memory= while it runs: together they must
        // fit the node's limit, else the last of them would wait for memory forever.
        let specs = worker_specs(plan);
        for n in nodes {
            let limit = n.resources.memory_bytes;
            let mut need = 0u64;
            let mut names = Vec::new();
            for p in out.iter().filter(|p| p.node == n.id) {
                if let Some(spec) = specs.iter().find(|s| s.name == p.worker) {
                    need += parse_memory(&spec.memory)? * p.count as u64;
                    names.push(format!("{} ({} x {})", spec.name, p.count, spec.memory));
                }
            }
            let room = limit
                .saturating_sub(fg_core::headroom(limit as usize) as u64)
                .saturating_sub(fg_core::MIN_BUFFERS);
            if limit > 0 && need > room {
                return Err(Error::Planning(format!(
                    "the workers this job places on {} need {:.1} GB, more than the {:.1} GB its memory limit leaves for workers: {}",
                    n.host,
                    need as f64 / (1u64 << 30) as f64,
                    room as f64 / (1u64 << 30) as f64,
                    names.join(", ")
                )));
            }
        }
        Ok(out)
    }

    /// Pick a home node for a job and check its workers fit the cluster.
    pub(super) fn plan_placement(
        &self,
        project: &str,
        plan: &JobPlan,
        nodes: Vec<Arc<NodeEntry>>,
    ) -> Result<(Arc<NodeEntry>, Vec<Placement>)> {
        let busy: HashMap<String, usize> = {
            let jobs = self.jobs.lock().unwrap();
            let mut m = HashMap::new();
            for j in jobs.values() {
                if let Some(h) = &j.home {
                    *m.entry(h.clone()).or_default() += 1;
                }
            }
            m
        };
        let mut homes: Vec<&Arc<NodeEntry>> = nodes.iter().collect();
        if homes.is_empty() {
            return Err(Error::Planning(format!(
                "no node runtime serving project {project:?} is connected (start `fg node`)"
            )));
        }
        // The home node commits and streams every step: it sees all the job's stores.
        let roots = roots_of(plan, None);
        homes.retain(|n| sees(n, &roots));
        if homes.is_empty() {
            return Err(store_error(
                "the job's home node",
                &roots,
                &nodes.iter().collect::<Vec<_>>(),
                &nodes,
            ));
        }
        homes.sort_by_key(|n| (busy.get(&n.id).copied().unwrap_or(0), n.id.clone()));
        // Generator calls run on workers of the home node: the least busy node that holds
        // a worker of every generator op is home (with host policies, often the only one).
        let generators: Vec<&str> = plan
            .graph
            .ops
            .iter()
            .filter(|o| o.is_generator)
            .map(|o| o.name.as_str())
            .collect();
        let mut first = None;
        for home in homes {
            let placement = self.place(plan, home, &nodes)?;
            let holds = |op: &str| {
                placement.iter().any(|p| {
                    p.node == home.id
                        && worker_specs(plan)
                            .iter()
                            .any(|w| w.name == p.worker && w.ops.iter().any(|o| o == op))
                })
            };
            if generators.iter().all(|g| holds(g)) {
                return Ok((home.clone(), placement));
            }
            first.get_or_insert((home.clone(), placement));
        }
        Ok(first.expect("at least one node"))
    }
}
