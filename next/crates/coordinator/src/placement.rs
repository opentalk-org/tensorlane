//! Where each worker of a job runs (spec 6.39): labels, host policies, store roots, memory,
//! GPUs per device; producers' node first, home on ties.
// plan gap: `JobPlan` holds no graph (it travels as `LeaseSpec.graph`): every function that
// needs workers, op keys or graph nodes takes the job's `GraphSpec` beside the plan.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use fg_core::{Error, Result, parse_memory};
use fg_graph::GraphIndex;
use fg_protocol::{
    DEFAULT_WORKER, GraphSpec, JobPlan, NodeKind, Shape, StoreUse, WorkerSpec, worker_specs,
};
use fg_protocol::{GpuDevice, LeaseSpec, Placement, Resources};
use fg_store::auth::policy::{Policy, policy_rejects};

use crate::nodes::{NodeEntry, roots_of, store_error};

/// Start of the error text when GPUs are only held now: the job stays queued (6.39).
const BUSY: &str = "gpu: needs";

// changed: + `addr` (for `Placement.addr`), `reserved` (device → share held by running jobs), `reserved_memory`.
pub(crate) struct Candidate<'a> {
    pub id: &'a str,
    pub host: &'a str,
    pub labels: &'a [String],
    pub resources: &'a Resources,
    pub policy: &'a Option<Policy>,
    pub addr: Option<String>,
    pub reserved: &'a BTreeMap<u32, f64>,
    pub reserved_memory: u64,
}

fn placed(
    worker: &str,
    node: &str,
    host: &str,
    addr: Option<String>,
    count: u32,
    unplaced: Option<String>,
    devices: Vec<u32>,
) -> Placement {
    let (worker, node, host) = (worker.to_string(), node.to_string(), host.to_string());
    Placement {
        worker,
        node,
        host,
        addr,
        count,
        unplaced,
        start: false,
        devices,
    }
}

// changed: + `graph`, + `held` (node → device → share of running jobs), + `held_mem` (node → memory bytes held).
#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_placement(
    nodes: &[Arc<NodeEntry>],
    plan: &JobPlan,
    graph: &GraphSpec,
    home_jobs: &HashMap<String, usize>,
    previous: &[Placement],
    held: &BTreeMap<String, BTreeMap<u32, f64>>,
    held_mem: &BTreeMap<String, u64>,
) -> Result<Option<Vec<Placement>>> {
    if nodes.is_empty() {
        return Ok(None);
    }
    let (_, mut homes) = roots_of(plan, nodes);
    if homes.is_empty() {
        let roots: Vec<(&str, &StoreUse)> =
            plan.stores.iter().map(|(u, s)| (u.as_str(), s)).collect();
        let all_refs: Vec<&Arc<NodeEntry>> = nodes.iter().collect();
        return Err(store_error("this job", &roots, &all_refs, nodes));
    }
    let was_home = previous
        .iter()
        .find(|p| p.worker == DEFAULT_WORKER || p.worker.is_empty())
        .map(|p| p.node.as_str());
    homes.sort_by_key(|n| {
        (
            was_home != Some(n.id.as_str()),
            home_jobs.get(&n.id).copied().unwrap_or(0),
            n.id.clone(),
        )
    });
    // Generator calls run on the home node's workers: prefer a home holding all of them.
    let generators: Vec<&str> = graph
        .ops
        .iter()
        .filter(|o| o.is_generator)
        .map(|o| o.name.as_str())
        .collect();
    let specs = worker_specs(graph);
    let mut first = None;
    for home in &homes {
        let placement = match place_serving(plan, graph, home, nodes, None, previous, held, held_mem)
        {
            Err(Error::Planning(why)) if why.starts_with(BUSY) => return Ok(None),
            p => p?,
        };
        let serves = |p: &Placement, op: &str| {
            specs
                .iter()
                .any(|w| w.name == p.worker && w.ops.iter().any(|o| o == op))
        };
        if generators
            .iter()
            .all(|g| placement.iter().any(|p| p.node == home.id && serves(p, g)))
        {
            return Ok(Some(placement));
        }
        first.get_or_insert(placement);
    }
    Ok(first)
}

// changed: + `graph`, + `held`, + `held_mem`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn place_serving(
    plan: &JobPlan,
    graph: &GraphSpec,
    home: &NodeEntry,
    nodes: &[Arc<NodeEntry>],
    ops: Option<&BTreeSet<String>>,
    previous: &[Placement],
    held: &BTreeMap<String, BTreeMap<u32, f64>>,
    held_mem: &BTreeMap<String, u64>,
) -> Result<Vec<Placement>> {
    let index = GraphIndex::new(graph)?;
    let mut specs = worker_specs(graph);
    if let Some(ops) = ops {
        specs
            .iter_mut()
            .for_each(|s| s.ops.retain(|o| ops.contains(o)));
        specs.retain(|s| !s.ops.is_empty());
    }
    // Default worker first, then graph order: a step's producers are placed before it.
    let first_use = |s: &WorkerSpec| {
        graph
            .nodes
            .iter()
            .position(|n| index.op_of(&n.id).is_some_and(|o| s.ops.contains(&o.name)))
    };
    specs.sort_by_key(|s| (s.name != DEFAULT_WORKER, first_use(s).unwrap_or(usize::MAX)));
    let all = specs.clone();
    let (_, seeing) = roots_of(plan, nodes);
    let roots: Vec<(&str, &StoreUse)> = plan.stores.iter().map(|(u, s)| (u.as_str(), s)).collect();
    let none = BTreeMap::new();
    let mut out: Vec<Placement> = Vec::new();
    for spec in specs {
        let accepting: Vec<&Arc<NodeEntry>> = nodes
            .iter()
            .filter(|n| policy_rejects(&n.policy, &spec, plan, graph).is_none())
            .collect();
        let sees = |n: &NodeEntry| seeing.iter().any(|s| s.id == n.id);
        if spec.name == DEFAULT_WORKER {
            if spec.ops.is_empty() {
                continue;
            }
            if accepting.is_empty() {
                return Err(no_host_accepts(
                    &spec,
                    plan,
                    graph,
                    &nodes.iter().collect::<Vec<_>>(),
                ));
            }
            let ok: Vec<&&Arc<NodeEntry>> = accepting.iter().filter(|n| sees(n)).collect();
            let n = ok.iter().find(|n| n.id == home.id).or(ok.first());
            let n = n.ok_or_else(|| {
                store_error("the default worker", &roots, &accepting, nodes)
            })?;
            out.push(placed(
                &spec.name,
                &n.id,
                &n.host,
                n.addr.lock().unwrap().clone(),
                1,
                None,
                vec![],
            ));
            continue;
        }
        let memory = parse_memory(&spec.memory)?;
        let labelled: Vec<&Arc<NodeEntry>> = nodes
            .iter()
            .filter(|n| host_matches(&spec.hosts, &n.host, &n.labels))
            .collect();
        let w = &spec.name;
        // Ok(Ok): placed; Ok(Err): policy or store refusal; Err: no node can hold it.
        let dealt = (|| {
            let mut fits: Vec<&Arc<NodeEntry>> = labelled
                .iter()
                .copied()
                .filter(|n| accepting.iter().any(|a| a.id == n.id))
                .collect();
            if labelled.is_empty() {
                return Err(Error::Planning(format!(
                    "p.worker({w:?}): no host labelled {:?}",
                    spec.hosts
                )));
            }
            if fits.is_empty() {
                return Ok(Err(no_host_accepts(&spec, plan, graph, &labelled)));
            }
            fits.retain(|n| n.resources.gpu >= spec.gpu);
            if fits.is_empty() {
                return Err(Error::Planning(format!(
                    "p.worker({w:?}): no host with gpu >= {} among {:?}",
                    spec.gpu, spec.hosts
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
            fits.retain(|n| n.resources.memory_bytes == 0 || n.resources.memory_bytes >= memory);
            if fits.is_empty() {
                return Err(Error::Planning(format!(
                    "p.worker({w:?}): memory={} is more than the memory limit of every node it may run on ({})",
                    spec.memory,
                    limits.join(", ")
                )));
            }
            let able: Vec<&Arc<NodeEntry>> = fits.clone();
            fits.retain(|n| sees(n));
            if fits.is_empty() {
                return Ok(Err(store_error(
                    &format!("p.worker({w:?})"),
                    &roots,
                    &able,
                    nodes,
                )));
            }
            let near = producer_nodes(&index, plan, &spec, &all, &out);
            fn candidate<'a>(
                n: &'a Arc<NodeEntry>,
                reserved: &'a BTreeMap<u32, f64>,
                reserved_memory: u64,
            ) -> Candidate<'a> {
                Candidate {
                    id: &n.id,
                    host: &n.host,
                    labels: &n.labels,
                    resources: &n.resources,
                    policy: &n.policy,
                    addr: n.addr.lock().unwrap().clone(),
                    reserved,
                    reserved_memory,
                }
            }
            // A re-leased job's worker goes back to its previous nodes when it still fits.
            let before: Vec<Candidate<'_>> = fits
                .iter()
                .filter(|n| previous.iter().any(|p| &p.worker == w && p.node == n.id))
                .map(|n| {
                    candidate(
                        n,
                        held.get(&n.id).unwrap_or(&none),
                        held_mem.get(&n.id).copied().unwrap_or(0),
                    )
                })
                .collect();
            let mut again = out.clone();
            if !before.is_empty() && deal(&spec, &before, &home.id, &near, &all, &mut again).is_ok()
            {
                return Ok(Ok(again));
            }
            let mut dealt = out.clone();
            deal(
                &spec,
                &fits
                    .iter()
                    .map(|n| {
                        candidate(
                            n,
                            held.get(&n.id).unwrap_or(&none),
                            held_mem.get(&n.id).copied().unwrap_or(0),
                        )
                    })
                    .collect::<Vec<_>>(),
                &home.id,
                &near,
                &all,
                &mut dealt,
            )?;
            Ok(Ok(dealt))
        })();
        // A worker no node can hold fails the job only once its ops have rows to compute.
        match dealt {
            Ok(Ok(dealt)) => out = dealt,
            Err(Error::Planning(why)) if ops.is_none() && !why.starts_with(BUSY) => {
                out.push(placed(w, "", "", None, 0, Some(why), vec![]))
            }
            Ok(Err(e)) | Err(e) => return Err(e),
        }
    }
    // The job's own processes on a node must fit its memory limit; cross-job memory waits are
    // admitted by the node runtime so `fg.workers` reports `status = 'waiting'` and its reason.
    for n in nodes.iter().filter(|n| n.resources.memory_bytes > 0) {
        let limit = n.resources.memory_bytes;
        let mut need = 0u64;
        let mut names = Vec::new();
        for p in out.iter().filter(|p| p.node == n.id) {
            if let Some(s) = all.iter().find(|s| s.name == p.worker) {
                need += parse_memory(&s.memory).unwrap_or(0) * p.count as u64;
                names.push(format!("{} ({} x {})", s.name, p.count, s.memory));
            }
        }
        let room = limit
            .saturating_sub(fg_core::headroom(limit as usize) as u64)
            .saturating_sub(fg_core::MIN_BUFFERS);
        if need > room {
            let gb = |b: u64| b as f64 / (1u64 << 30) as f64;
            let msg = format!(
                "the workers this job places on {} need {:.1} GB, more than the {:.1} GB its memory limit leaves for workers: {}",
                n.host,
                gb(need),
                gb(room),
                names.join(", ")
            );
            return Err(Error::Planning(msg));
        }
    }
    if !out.iter().any(|p| p.unplaced.is_none()) && !plan.listed.is_empty() {
        let all_refs: Vec<&Arc<NodeEntry>> = nodes.iter().collect();
        let n = seeing
            .iter()
            .find(|n| n.id == home.id)
            .or_else(|| seeing.first())
            .ok_or_else(|| store_error("this job", &roots, &all_refs, nodes))?;
        out.push(placed(
            "",
            &n.id,
            &n.host,
            n.addr.lock().unwrap().clone(),
            0,
            None,
            vec![],
        ));
    }
    Ok(out)
}

/// One process at a time: producers' node first, most free GPU share (memory for CPU), home
/// on ties. Error "gpu: needs …" when GPUs are only held now, `WorkerTooBig` when never.
pub(crate) fn deal(
    spec: &WorkerSpec,
    candidates: &[Candidate<'_>],
    home: &str,
    near: &BTreeSet<String>,
    specs: &[WorkerSpec],
    out: &mut Vec<Placement>,
) -> Result<()> {
    for _ in 0..spec.count {
        let fit = |n: &Candidate<'_>| -> Option<Vec<u32>> {
            if spec.gpu <= 0.0 {
                return Some(vec![]);
            }
            if n.resources.gpus.is_empty() {
                return (free_capacity(n, specs, out).0 + 1e-9 >= spec.gpu).then(Vec::new);
            }
            let mut r = n.reserved.clone();
            for p in out.iter().filter(|p| p.node == n.id) {
                let gpu = specs
                    .iter()
                    .find(|s| s.name == p.worker)
                    .map_or(0.0, |s| s.gpu.min(1.0));
                p.devices
                    .iter()
                    .for_each(|d| *r.entry(*d).or_default() += gpu);
            }
            fit_devices(&n.resources.gpus, &r, spec.gpu)
        };
        let chosen = candidates
            .iter()
            .filter_map(|n| fit(n).map(|d| (n, d)))
            .min_by_key(|(n, _)| {
                let (gpu, memory) = free_capacity(n, specs, out);
                let room = if spec.gpu > 0.0 {
                    (gpu.max(0.0) * 1000.0) as u64
                } else {
                    memory
                };
                (
                    !near.contains(n.id),
                    std::cmp::Reverse(room),
                    n.id != home,
                    n.id,
                )
            });
        let Some((n, devices)) = chosen else {
            // Check whether the ENTIRE `spec.count` can fit on an empty fleet; if not, fail
            // permanently with `WorkerTooBig` instead of returning `BUSY` and wedging the queue.
            if can_ever_fit(spec, candidates) {
                return Err(Error::Planning(format!(
                    "{BUSY} {} of a device, every GPU of the fleet is held",
                    spec.gpu
                )));
            }
            let need = format!("count={} with gpu={}", spec.count, spec.gpu);
            return Err(fg_graph::PlanError::WorkerTooBig {
                worker: spec.name.clone(),
                need,
            }
            .into());
        };
        match out
            .iter_mut()
            .find(|p| p.worker == spec.name && p.node == n.id)
        {
            Some(p) => {
                p.count += 1;
                p.devices.extend(devices);
            }
            None => out.push(placed(
                &spec.name,
                n.id,
                n.host,
                n.addr.clone(),
                1,
                None,
                devices,
            )),
        }
    }
    Ok(())
}

/// Whether all `spec.count` processes can fit across `candidates` when no other jobs hold GPUs.
fn can_ever_fit(spec: &WorkerSpec, candidates: &[Candidate<'_>]) -> bool {
    if spec.gpu <= 0.0 {
        return !candidates.is_empty();
    }
    let mut cap: Vec<(f64, BTreeMap<u32, f64>)> = candidates
        .iter()
        .map(|n| (n.resources.gpu, BTreeMap::new()))
        .collect();
    for _ in 0..spec.count {
        let mut placed_one = false;
        for (i, n) in candidates.iter().enumerate() {
            if n.resources.gpus.is_empty() {
                if cap[i].0 + 1e-9 >= spec.gpu {
                    cap[i].0 -= spec.gpu;
                    placed_one = true;
                    break;
                }
            } else if let Some(devs) = fit_devices(&n.resources.gpus, &cap[i].1, spec.gpu) {
                let share = spec.gpu.min(1.0);
                for d in devs {
                    *cap[i].1.entry(d).or_default() += share;
                }
                placed_one = true;
                break;
            }
        }
        if !placed_one {
            return false;
        }
    }
    true
}

/// Free GPU share and memory once running jobs and the processes placed so far hold theirs.
pub(crate) fn free_capacity(
    n: &Candidate<'_>,
    specs: &[WorkerSpec],
    placed: &[Placement],
) -> (f64, u64) {
    let (mut gpu, mut memory) = (n.reserved.values().sum::<f64>(), n.reserved_memory);
    for p in placed.iter().filter(|p| p.node == n.id) {
        if let Some(s) = specs.iter().find(|s| s.name == p.worker) {
            gpu += s.gpu * p.count as f64;
            memory += parse_memory(&s.memory).unwrap_or(0) * p.count as u64;
        }
    }
    let limit = if n.resources.memory_bytes == 0 {
        u64::MAX
    } else {
        n.resources.memory_bytes
    };
    (n.resources.gpu - gpu, limit.saturating_sub(memory))
}

// changed: + `graph` (policy op keys).
pub(crate) fn no_host_accepts(
    spec: &WorkerSpec,
    plan: &JobPlan,
    graph: &GraphSpec,
    nodes: &[&Arc<NodeEntry>],
) -> Error {
    let reasons: Vec<String> = nodes
        .iter()
        .filter_map(|n| {
            policy_rejects(&n.policy, spec, plan, graph).map(|r| format!("{}: {r}", n.host))
        })
        .collect();
    let why = if reasons.is_empty() {
        "no host".into()
    } else {
        reasons.join("; ")
    };
    Error::Planning(format!(
        "p.worker({:?}): no host accepts it ({why})",
        spec.name
    ))
}

/// The nodes running the producers of the steps a worker serves, among those placed.
pub(crate) fn producer_nodes(
    index: &GraphIndex<'_>,
    plan: &JobPlan,
    spec: &WorkerSpec,
    specs: &[WorkerSpec],
    placed: &[Placement],
) -> BTreeSet<String> {
    let mut producers: BTreeSet<&str> = BTreeSet::new();
    let mine = index.spec.nodes.iter().filter(|n| {
        plan.listed.contains(&n.id)
            && index
                .op_of(&n.id)
                .is_some_and(|o| spec.ops.contains(&o.name))
    });
    for n in mine {
        for i in index.inputs(&n.id) {
            let mut deps: Vec<String> = index.producers(&i.table).to_vec();
            deps.extend(
                i.columns
                    .iter()
                    .filter_map(|c| index.column_node(&i.table, c).map(|d| d.id.clone())),
            );
            producers.extend(
                deps.iter()
                    .filter_map(|d| index.op_of(d))
                    .map(|o| o.name.as_str()),
            );
        }
    }
    let serves = |p: &Placement| {
        specs
            .iter()
            .any(|s| s.name == p.worker && s.ops.iter().any(|o| producers.contains(o.as_str())))
    };
    placed
        .iter()
        .filter(|p| p.worker != spec.name && serves(p))
        .map(|p| p.node.clone())
        .collect()
}

pub(crate) fn host_matches(hosts: &[String], host: &str, labels: &[String]) -> bool {
    hosts
        .iter()
        .any(|h| h == "*" || h == host || labels.contains(h))
}

/// `gpu = k ≥ 1`: k free devices; a fraction f: the first device whose unreserved memory ≥ f × total.
pub(crate) fn fit_devices(
    gpus: &[GpuDevice],
    reserved: &BTreeMap<u32, f64>,
    gpu: f64,
) -> Option<Vec<u32>> {
    let held = |d: &GpuDevice| reserved.get(&d.index).copied().unwrap_or(0.0);
    if gpu <= 0.0 {
        return Some(vec![]);
    }
    if gpu >= 1.0 {
        let k = gpu.ceil() as usize;
        let free: Vec<u32> = gpus
            .iter()
            .filter(|d| held(d) <= 1e-9)
            .map(|d| d.index)
            .take(k)
            .collect();
        return (free.len() == k).then_some(free);
    }
    gpus.iter()
        .find(|d| {
            let avail = 1.0 - held(d);
            if d.memory_total > 0 {
                avail * d.memory_total as f64 + 1e-9 >= gpu * d.memory_total as f64
            } else {
                avail + 1e-9 >= gpu
            }
        })
        .map(|d| vec![d.index])
}

/// A stage reads an edge when an input table is produced by a step this job lists.
fn edge_input(index: &GraphIndex<'_>, plan: &JobPlan, id: &str) -> bool {
    index.inputs(id).iter().any(|i| {
        index
            .producers(&i.table)
            .iter()
            .any(|d| plan.listed.contains(d))
    })
}

pub(crate) fn mark_start(
    placement: &mut [Placement],
    plan: &JobPlan,
    graph: &GraphSpec,
    lease: &LeaseSpec,
) {
    let Ok(index) = GraphIndex::new(graph) else {
        return;
    };
    let specs = worker_specs(graph);
    let uncovered = |id: &str| {
        if let Some((table, col)) = index.column_of(id) {
            let key = crate::plan::coverage_key(table, col);
            return lease.coverage.get(&key).is_none_or(|f| !f.is_empty());
        }
        match plan.calls.get(id) {
            Some(c)
                if c.by.is_none()
                    && c.hits.contains(&0)
                    && !index.op_of(id).is_some_and(|o| plan.refreshes(&o.name)) =>
            {
                false
            }
            _ => true,
        }
    };
    for p in placement.iter_mut() {
        if p.unplaced.is_some() {
            continue;
        }
        let Some(spec) = specs.iter().find(|s| s.name == p.worker) else {
            continue;
        };
        let serves = |id: &str| index.op_of(id).is_some_and(|o| spec.ops.contains(&o.name));
        p.start = plan
            .listed
            .iter()
            .any(|id| serves(id) && (uncovered(id) || edge_input(&index, plan, id)));
    }
}

// changed: + `graph`. Not for sources, `by=` or edge inputs (6.31).
pub(crate) fn rebalanceable(plan: &JobPlan, graph: &GraphSpec, stages: &[String]) -> bool {
    let Ok(index) = GraphIndex::new(graph) else {
        return false;
    };
    let refused = |s: &String| {
        matches!(
            graph.node(s).map(|n| &n.kind),
            Some(NodeKind::Call {
                shape: Shape::Source,
                ..
            })
        ) || index.op_of(s).is_some_and(|o| o.options.by.is_some())
            || edge_input(&index, plan, s)
    };
    !stages.iter().any(refused) && stages.iter().any(|s| !index.inputs(s).is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gpu(index: u32) -> GpuDevice {
        GpuDevice {
            index,
            memory_total: 80 << 30,
            memory_free: 80 << 30,
        }
    }

    #[test]
    fn whole_gpus_take_free_devices_only() {
        let gpus = [gpu(0), gpu(1), gpu(2)];
        let held: BTreeMap<u32, f64> = [(0, 0.5)].into();
        assert_eq!(fit_devices(&gpus, &held, 2.0), Some(vec![1, 2]));
        assert_eq!(fit_devices(&gpus, &held, 3.0), None);
        assert_eq!(fit_devices(&gpus, &held, 0.0), Some(vec![]));
    }

    #[test]
    fn a_fraction_takes_the_first_device_with_room() {
        let gpus = [gpu(0), gpu(1)];
        let held: BTreeMap<u32, f64> = [(0, 0.75), (1, 0.25)].into();
        assert_eq!(fit_devices(&gpus, &held, 0.25), Some(vec![0]));
        assert_eq!(fit_devices(&gpus, &held, 0.5), Some(vec![1]));
        assert_eq!(fit_devices(&gpus, &held, 0.8), None);
    }

    #[test]
    fn labels_match_hosts_or_star() {
        let l = vec!["gpu".to_string()];
        assert!(host_matches(&["*".into()], "h1", &l));
        assert!(host_matches(&["gpu".into()], "h1", &l));
        assert!(host_matches(&["h1".into()], "h1", &l));
        assert!(!host_matches(&["cpu".into()], "h1", &l));
    }

    #[test]
    fn free_capacity_counts_running_jobs_and_placed_processes() {
        let res = Resources {
            cpu: 8.0,
            gpu: 2.0,
            memory_bytes: 16 << 30,
            gpus: vec![],
        };
        let held: BTreeMap<u32, f64> = [(0, 0.5)].into();
        let n = Candidate {
            id: "n1",
            host: "h",
            labels: &[],
            resources: &res,
            policy: &None,
            addr: None,
            reserved: &held,
            reserved_memory: 0,
        };
        let spec = WorkerSpec {
            name: "w".into(),
            ops: vec![],
            env: None,
            cpu: 1.0,
            gpu: 1.0,
            memory: "4GB".into(),
            count: 1,
            hosts: vec!["*".into()],
            fused: false,
        };
        let p = vec![placed("w", "n1", "h", None, 1, None, vec![])];
        let (g, m) = free_capacity(&n, &[spec], &p);
        assert!((g - 0.5).abs() < 1e-9);
        assert_eq!(m, (16u64 << 30) - parse_memory("4GB").unwrap());
    }

    #[test]
    fn deal_returns_worker_too_big_when_total_count_exceeds_empty_fleet() {
        let res = Resources {
            cpu: 8.0,
            gpu: 2.0,
            memory_bytes: 16 << 30,
            gpus: vec![gpu(0), gpu(1)],
        };
        let held = BTreeMap::new();
        let n = Candidate {
            id: "n1",
            host: "h",
            labels: &[],
            resources: &res,
            policy: &None,
            addr: None,
            reserved: &held,
            reserved_memory: 0,
        };
        let spec = WorkerSpec {
            name: "w".into(),
            ops: vec![],
            env: None,
            cpu: 1.0,
            gpu: 1.0,
            memory: "4GB".into(),
            count: 3, // > 2 GPUs on fleet -> must NOT return BUSY!
            hosts: vec!["*".into()],
            fused: false,
        };
        let mut out = Vec::new();
        let err = deal(
            &spec,
            &[n],
            "n1",
            &BTreeSet::new(),
            std::slice::from_ref(&spec),
            &mut out,
        )
        .unwrap_err();
        assert!(!err.to_string().contains(BUSY), "must not wedge FIFO queue with BUSY: {err}");
    }
}
