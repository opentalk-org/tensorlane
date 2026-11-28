//! Leases (spec 6.25-6.39). Nothing here is durable (6.26).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fg_protocol::{
    EdgeId, LeaseReport, LeaseRoute, LeasedRange, LeasedSet, Peers, Placement, SetRange,
    ShrunkUnits, SplitMode, WireError,
};
use fg_store::catalog::records::LeaseRow;
use futures::future::BoxFuture;
use tokio::sync::Notify;
use tracing::{info, warn};

use crate::ProjectHost;
use crate::jobs::JobOutcome;
use crate::nodes::NodeEntry;
use crate::plan::{LeaseShape, Planned};
use crate::publish::FenceWhy;
use crate::server::{ControlPush, JobEntry, JobLine, Server, rejoin_grace};

pub(crate) const DEAD_PEER: Duration = Duration::from_secs(10); // plan gap: fg_protocol's DEAD_PEER is crate-private
const CANCEL_DEADLINE: Duration = Duration::from_secs(30);
const PRODUCER_RANGE: u64 = 1 << 32; // plan gap: a producer's `_pos` range size is not given

pub struct Jobs {
    pub(crate) inner: Mutex<HashMap<String, JobState>>,
    pub(crate) clock: Arc<LeaseClock>,
    pub(crate) changed: Notify,
    queue: tokio::sync::Mutex<()>, // plan gap: one queue run at a time, so no job is leased twice
}

pub(crate) struct JobState {
    pub project: String,
    pub entry: Arc<JobEntry>,
    pub plan: Arc<Planned>,
    pub placement: Vec<Placement>,
    pub leases: BTreeMap<u64, LeaseRecord>,
    pub routes: Vec<LeaseRoute>,
    pub cancel: Option<Duration>,
    pub releasing: bool,
    pub handoffs: BTreeMap<(String, u32, u32), u32>,
    pub previous: BTreeMap<String, BTreeMap<String, (u32, u32)>>,
    pub failed: Option<WireError>,
    pub ending: bool, // plan gap: set while `end_job` runs, so a job ends once
    pub recovered: bool,
    pub colocate: bool,
}

#[derive(Clone)] // changed: Clone, for `Jobs::leases_of`
pub(crate) struct LeaseRecord {
    pub generation: u64,
    pub node: String,
    pub sets: Vec<SetRange>,
    pub status: LeaseStatus,
    pub started: Duration,
    pub started_at: i64,
    pub progressed: Duration,
    pub done_failed: u64,
    pub units_left: BTreeMap<String, u32>,
    pub shrink: Option<(Duration, String)>,
    pub edges_down: Vec<EdgeId>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum LeaseStatus {
    Running,
    Done,
    Fenced,
}

use LeaseStatus::{Done, Fenced, Running};

impl JobState {
    pub(crate) fn new(entry: JobEntry, planned: Planned) -> JobState {
        let (project, entry, plan, (leases, handoffs, previous)) = (
            entry.project.clone(),
            Arc::new(entry),
            Arc::new(planned),
            Default::default(),
        );
        JobState {
            project,
            entry,
            plan,
            placement: vec![],
            leases,
            routes: vec![],
            cancel: None,
            releasing: false,
            handoffs,
            previous,
            failed: None,
            ending: false,
            recovered: false,
            colocate: false,
        }
    }

    fn queued(&self) -> bool {
        self.cancel.is_none()
            && !self.releasing
            && !self.ending
            && self.leases.values().all(|l| l.status == Fenced)
    }

    pub(crate) fn running_nodes(&self) -> BTreeSet<String> {
        self.leases
            .values()
            .filter(|l| l.status == Running)
            .map(|l| l.node.clone())
            .collect()
    }
}

pub(crate) struct LeaseClock {
    micros: AtomicU64,
}

impl LeaseClock {
    pub(crate) const TICK: Duration = Duration::from_millis(100);

    pub(crate) fn start() -> Arc<LeaseClock> {
        let clock = Arc::new(LeaseClock {
            micros: AtomicU64::new(0),
        });
        let c = clock.clone();
        tokio::spawn(async move {
            let mut last = std::time::Instant::now();
            loop {
                tokio::time::sleep(Self::TICK).await;
                let step = std::mem::replace(&mut last, std::time::Instant::now())
                    .elapsed()
                    .min(2 * Self::TICK);
                c.micros
                    .fetch_add(step.as_micros() as u64, Ordering::Relaxed);
            }
        });
        clock
    }

    pub(crate) fn now(&self) -> Duration {
        Duration::from_micros(self.micros.load(Ordering::Relaxed))
    }
}

pub(crate) fn handoff_after() -> Duration {
    Duration::from_millis(
        std::env::var("FG_HANDOFF_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(30_000),
    )
}

pub fn partition_leases(
    fragments: &[u64],
    nodes: &[String],
    previous: &BTreeMap<String, (u32, u32)>,
    p: u32,
) -> (SplitMode, BTreeMap<String, (u32, u32)>) {
    let nodes: Vec<String> = nodes
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .take(p as usize)
        .collect();
    let n = nodes.len();
    if n == 0 {
        return (SplitMode::Home, BTreeMap::new());
    }
    let mode = if fragments.len() >= 2 * n {
        SplitMode::Fragments
    } else {
        SplitMode::Rows
    };
    let mut units = vec![u64::from(mode == SplitMode::Rows); p as usize];
    fragments
        .iter()
        .filter(|_| mode == SplitMode::Fragments)
        .for_each(|f| units[(fg_core::fragment_class(*f) % p) as usize] += 1);
    let total: u64 = units.iter().sum();
    // plan gap: "where counts allow": the same nodes tile [0, P − 1], each with half to twice its share.
    let fair = total as f64 / n as f64;
    let weight =
        |&(lo, hi): &(u32, u32)| units[lo as usize..=hi as usize].iter().sum::<u64>() as f64;
    let fits =
        |r: &(u32, u32)| weight(r) >= (fair / 2.0).floor() && weight(r) <= (fair * 2.0).ceil();
    if tiles(previous, &nodes, p) && previous.values().all(fits) {
        return (mode, previous.clone());
    }
    let (mut out, mut lo, mut acc, mut i) = (BTreeMap::new(), 0u32, 0u64, 0usize);
    for part in 0..p {
        acc += units[part as usize];
        let (nodes_left, parts_left) = (n - i - 1, (p - part - 1) as usize);
        if i + 1 < n
            && parts_left >= nodes_left
            && (acc >= total * (i as u64 + 1) / n as u64 || parts_left == nodes_left)
        {
            out.insert(nodes[i].clone(), (lo, part));
            (i, lo) = (i + 1, part + 1);
        }
    }
    out.insert(nodes[n - 1].clone(), (lo, p - 1));
    (mode, out)
}

fn tiles(previous: &BTreeMap<String, (u32, u32)>, nodes: &[String], p: u32) -> bool {
    let mut ranges: Vec<(u32, u32)> = previous.values().copied().collect();
    ranges.sort();
    let end = ranges.iter().try_fold(0, |next, &(lo, hi)| {
        (lo == next && hi >= lo).then_some(hi + 1)
    });
    end == Some(p)
        && previous.len() == nodes.len()
        && nodes.iter().all(|n| previous.contains_key(n))
}

impl Jobs {
    pub(crate) fn new(clock: Arc<LeaseClock>) -> Self {
        Jobs {
            inner: Mutex::default(),
            clock,
            changed: Notify::new(),
            queue: tokio::sync::Mutex::new(()),
        }
    }

    pub(crate) fn with<R>(&self, job: &str, f: impl FnOnce(&mut JobState) -> R) -> Option<R> {
        self.inner.lock().unwrap().get_mut(job).map(f)
    }

    pub(crate) fn insert(&self, job: &str, state: JobState) {
        self.inner.lock().unwrap().insert(job.to_string(), state);
        self.changed.notify_waiters()
    }

    pub(crate) fn remove(&self, job: &str) -> Option<JobState> {
        let s = self.inner.lock().unwrap().remove(job);
        self.changed.notify_waiters();
        s
    }

    pub(crate) fn leases_of(&self, node: &str) -> Vec<(String, LeaseRecord)> {
        let inner = self.inner.lock().unwrap();
        let of = |(j, s): (&String, &JobState)| {
            s.leases
                .values()
                .filter(|l| l.node == node && l.status == Running)
                .map(|l| (j.clone(), l.clone()))
                .collect::<Vec<_>>()
        };
        inner.iter().flat_map(of).collect()
    }

    pub(crate) fn scan<R>(&self, mut f: impl FnMut(&str, &JobState) -> Option<R>) -> Vec<R> {
        self.inner
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(j, s)| f(j, s))
            .collect()
    }

    pub(crate) fn busy(
        &self,
    ) -> (
        HashMap<String, usize>,
        BTreeMap<String, BTreeMap<u32, f64>>,
        BTreeMap<String, u64>,
    ) {
        let (mut jobs, mut held, mut held_mem) = (HashMap::new(), BTreeMap::new(), BTreeMap::new());
        for s in self
            .inner
            .lock()
            .unwrap()
            .values()
            .filter(|s| !s.running_nodes().is_empty())
        {
            let specs = fg_protocol::worker_specs(&s.plan.graph);
            for p in &s.placement {
                if p.node.is_empty() || p.count == 0 {
                    continue;
                }
                if let Some(w) = specs.iter().find(|w| w.name == p.worker) {
                    let gpu = w.gpu.min(1.0);
                    p.devices.iter().for_each(|d| {
                        *held
                            .entry(p.node.clone())
                            .or_insert_with(BTreeMap::new)
                            .entry(*d)
                            .or_insert(0.0) += gpu
                    });
                    let mem = fg_core::parse_memory(&w.memory).unwrap_or(0) * p.count as u64;
                    *held_mem.entry(p.node.clone()).or_insert(0) += mem;
                }
            }
            s.running_nodes()
                .into_iter()
                .for_each(|n| *jobs.entry(n).or_insert(0) += 1);
        }
        (jobs, held, held_mem)
    }
}

fn record(generation: u64, node: &str, sets: Vec<SetRange>, now: Duration) -> LeaseRecord {
    let (node, units_left, edges_down) = (node.to_string(), BTreeMap::new(), Vec::new());
    LeaseRecord {
        generation,
        node,
        sets,
        status: Running,
        started: now,
        started_at: fg_store::catalog::db::now_micros(),
        progressed: now,
        done_failed: 0,
        units_left,
        shrink: None,
        edges_down,
    }
}

fn lease_row(job: &str, l: &LeaseRecord, status: &str) -> LeaseRow {
    let (now, sets) = (
        fg_store::catalog::db::now_micros(),
        serde_json::to_string(&l.sets).unwrap_or_default(),
    );
    let (job, node, finished) = (
        job.to_string(),
        l.node.clone(),
        (status != "running").then_some(now),
    );
    LeaseRow {
        job,
        generation: l.generation,
        node,
        sets,
        status: status.to_string(),
        started: l.started_at,
        finished,
    }
}

fn set_input(
    index: &fg_graph::GraphIndex<'_>,
    planned: &Planned,
    stages: &[String],
) -> (Option<String>, Vec<u64>) {
    let internal = |t: &str| {
        index
            .producers(t)
            .iter()
            .any(|p| stages.iter().any(|s| s == p))
    };
    let rows = |s: &String| {
        index
            .inputs(s)
            .into_iter()
            .find(|i| i.kind == fg_graph::InputKind::Rows && !internal(&i.table))
            .map(|i| i.table)
    };
    let table = stages.iter().find_map(rows).or_else(|| {
        stages.first().and_then(|s| {
            index
                .inputs(s)
                .into_iter()
                .find(|i| i.kind == fg_graph::InputKind::Rows)
                .map(|i| i.table)
        })
    });
    let frags = table
        .as_ref()
        .zip(planned.work.as_ref())
        .and_then(|(t, w)| w.fragments.get(t).cloned());
    (table, frags.unwrap_or_default())
}

fn splittable_set(
    index: &fg_graph::GraphIndex<'_>,
    plan: &fg_protocol::JobPlan,
    stages: &[String],
) -> bool {
    if plan.follow || plan.limit.is_some() || stages.is_empty() {
        return false;
    }
    stages.iter().all(|s| {
        matches!(
            index.try_node(s).map(|n| &n.kind),
            Ok(fg_protocol::NodeKind::Call {
                shape: fg_protocol::Shape::Row | fg_protocol::Shape::Expand,
                ..
            })
        ) && plan.loop_of(s).is_none()
            && index.op_of(s).is_none_or(|o| o.options.by.is_none())
    })
}

fn worker_nodes_for(
    spec: &fg_protocol::WorkerSpec,
    nodes: &[Arc<NodeEntry>],
    plan: &fg_protocol::JobPlan,
    graph: &fg_protocol::GraphSpec,
    placement: &[Placement],
    held_mem: &BTreeMap<String, u64>,
) -> Vec<Arc<NodeEntry>> {
    if spec.ops.is_empty() {
        return Vec::new();
    }
    let specs = fg_protocol::worker_specs(graph);
    let spec_mem = fg_core::parse_memory(&spec.memory).unwrap_or(0);
    let (_, seeing) = crate::nodes::roots_of(plan, nodes);
    nodes
        .iter()
        .filter(|n| {
            if placement
                .iter()
                .any(|p| p.worker == spec.name && p.node == n.id)
            {
                return true;
            }
            if !crate::placement::host_matches(&spec.hosts, &n.host, &n.labels) {
                return false;
            }
            if n.resources.gpu < spec.gpu {
                return false;
            }
            if !seeing.iter().any(|s| s.id == n.id) {
                return false;
            }
            if fg_store::auth::policy::policy_rejects(&n.policy, spec, plan, graph).is_some() {
                return false;
            }
            if n.resources.memory_bytes > 0 {
                let limit = n.resources.memory_bytes;
                let room = limit
                    .saturating_sub(fg_core::headroom(limit as usize) as u64)
                    .saturating_sub(fg_core::MIN_BUFFERS);
                let mine: u64 = placement
                    .iter()
                    .filter(|p| p.node == n.id)
                    .filter_map(|p| {
                        specs.iter().find(|s| s.name == p.worker).map(|s| {
                            fg_core::parse_memory(&s.memory).unwrap_or(0) * p.count as u64
                        })
                    })
                    .sum();
                let other = held_mem.get(&n.id).copied().unwrap_or(0);
                if mine.saturating_add(spec_mem).saturating_add(other) > room {
                    return false;
                }
            }
            true
        })
        .cloned()
        .collect()
}

fn set_fragments(
    mode: SplitMode,
    input: &Option<String>,
    frags: &[u64],
    p: u32,
    lo: u32,
    hi: u32,
) -> BTreeMap<String, Vec<u64>> {
    let Some(t) = input.as_ref() else {
        return BTreeMap::new();
    };
    if mode == SplitMode::Home {
        if frags.is_empty() {
            return BTreeMap::new();
        }
        return [(t.clone(), frags.to_vec())].into();
    }
    let mine = |f: &&u64| {
        mode == SplitMode::Rows || (lo..=hi).contains(&(fg_core::fragment_class(**f) % p))
    };
    [(t.clone(), frags.iter().filter(mine).copied().collect())].into()
}

fn give(ranges: &mut BTreeMap<String, (u32, u32)>, to: &str, lo: u32, hi: u32) {
    let Some((holder, range)) = ranges
        .iter()
        .find(|(_, r)| **r == (lo, hi))
        .or_else(|| ranges.iter().find(|(_, r)| r.0 <= lo && hi <= r.1))
        .map(|(n, r)| (n.clone(), *r))
    else {
        return;
    };
    if holder == to {
        return;
    }
    let old = ranges.insert(to.to_string(), range);
    if let Some(r) = old {
        ranges.insert(holder, r);
    } else {
        ranges.remove(&holder);
    }
}

fn narrow(sets: &mut [SetRange], set: &str, m: u32) {
    sets.iter_mut()
        .filter(|sr| sr.set == set)
        .for_each(|sr| sr.hi = m.saturating_sub(1).max(sr.lo));
}

impl Server {
    pub(crate) fn kick_queue(self: &Arc<Self>) {
        let me = self.clone();
        tokio::spawn(Box::pin(async move { me.lease_queued().await }) as BoxFuture<'static, ()>);
    }

    fn spawn_release(
        self: &Arc<Self>,
        job: &str,
        why: FenceWhy,
        given: Option<(String, Vec<SetRange>)>,
    ) {
        let (me, job) = (self.clone(), job.to_string());
        tokio::spawn(
            Box::pin(async move { me.release(&job, why, given).await }) as BoxFuture<'static, ()>
        );
    }

    async fn record_leases(&self, host: &Arc<ProjectHost>, rows: Vec<LeaseRow>) {
        if rows.is_empty() {
            return;
        }
        let r = async {
            let mut tx = host.catalog.begin().await?;
            tx.record_leases(&host.name, &rows).await?;
            tx.commit().await
        };
        if let Err(e) = r.await {
            warn!("recording leases: {e}")
        }
    }

    pub(crate) async fn lease_queued(self: &Arc<Self>) {
        let waiting = self
            .rejoin_until
            .lock()
            .unwrap()
            .is_some_and(|t| self.jobs.clock.now() < t);
        if waiting {
            return;
        }
        *self.rejoin_until.lock().unwrap() = None;
        let _one = self.jobs.queue.lock().await;
        let mut queued = self
            .jobs
            .scan(|job, s| s.queued().then(|| (s.entry.submit_order, job.to_string())));
        queued.sort();
        for (_, job) in queued {
            match self.lease_job(&job, None).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(e) => self.end_job(&job, JobOutcome::Failed(e.to_string())).await,
            }
        }
    }

    pub(crate) async fn lease_job(
        self: &Arc<Self>,
        job: &str,
        given: Option<(String, Vec<SetRange>)>,
    ) -> fg_core::Result<bool> {
        let got = self.jobs.with(job, |s| {
            (
                s.project.clone(),
                s.plan.clone(),
                s.placement.clone(),
                s.previous.clone(),
                s.cancel.is_some(),
                s.recovered || !s.leases.is_empty(),
                s.colocate,
            )
        });
        let Some((project, planned, previous_place, previous, false, rerun, colocate)) = got else {
            return Ok(false);
        };
        let (host, nodes) = (self.project(&project).await?, self.project_nodes(&project));
        self.ensure_seen(&nodes, &planned.plan, fg_store::auth::registry::org_of(&project))
            .await?; // 3.33: every store root the plan needs is seen by a node
        let ((home_jobs, held, held_mem), graph) = (self.jobs.busy(), &*planned.graph);
        let place = if colocate {
            let mut colocated = Ok(None);
            for n in &nodes {
                let one = std::slice::from_ref(n);
                match crate::placement::plan_placement(
                    one,
                    &planned.plan,
                    graph,
                    &home_jobs,
                    &previous_place,
                    &held,
                    &held_mem,
                ) {
                    Ok(Some(p)) if p.iter().any(|x| !x.node.is_empty() && x.count > 0) => {
                        colocated = Ok(Some(p));
                        break;
                    }
                    Ok(None) => {}
                    Err(e) => {
                        if colocated.is_ok() {
                            colocated = Err(e);
                        }
                    }
                    Ok(Some(_)) => {}
                }
            }
            colocated?
        } else {
            crate::placement::plan_placement(
                &nodes,
                &planned.plan,
                graph,
                &home_jobs,
                &previous_place,
                &held,
                &held_mem,
            )?
        };
        let Some(mut placement) = place else {
            if !nodes.is_empty() {
                host.mark_queued(job);
                if let Ok(mut tx) = host.catalog.begin().await
                    && tx
                        .set_job_status(&host.name, job, "queued", None)
                        .await
                        .is_ok()
                {
                    let _ = tx.commit().await;
                }
            }
            return Ok(false);
        };
        let (p, index) = (host.partitions, fg_graph::GraphIndex::new(graph)?);
        let uses_default = |n: &fg_protocol::NodeSpec| match &n.kind {
            fg_protocol::NodeKind::Call { op, .. } => !graph
                .workers
                .iter()
                .any(|w| w.name != fg_protocol::DEFAULT_WORKER && w.ops.iter().any(|o| o == op)),
            fg_protocol::NodeKind::Graph { .. } => false,
            _ => true,
        };
        if !colocate {
            for spec in fg_protocol::worker_specs(graph) {
                if spec.gpu > 0.0 || (spec.name != fg_protocol::DEFAULT_WORKER && spec.count != 1) {
                    continue;
                }
                if !placement
                    .iter()
                    .any(|p| p.worker == spec.name && p.unplaced.is_none())
                {
                    continue;
                }
                let stages: Vec<String> = graph
                    .nodes
                    .iter()
                    .filter(|n| {
                        planned.plan.listed.contains(&n.id)
                            && if spec.name == fg_protocol::DEFAULT_WORKER {
                                uses_default(n)
                            } else {
                                matches!(
                                    &n.kind,
                                    fg_protocol::NodeKind::Call { op, .. } if spec.ops.contains(op)
                                )
                            }
                    })
                    .map(|n| n.id.clone())
                    .collect();
                let committed_input = set_input(&index, &planned, &stages).0.is_some_and(|t| {
                    !index
                        .producers(&t)
                        .iter()
                        .any(|p| planned.plan.listed.contains(p))
                });
                if !splittable_set(&index, &planned.plan, &stages) || !committed_input {
                    continue;
                }
                for n in worker_nodes_for(&spec, &nodes, &planned.plan, graph, &placement, &held_mem)
                {
                    if !placement
                        .iter()
                        .any(|p| p.worker == spec.name && p.node == n.id)
                    {
                        placement.push(Placement {
                            worker: spec.name.clone(),
                            node: n.id.clone(),
                            host: n.host.clone(),
                            addr: n.addr.lock().unwrap().clone(),
                            count: 1,
                            unplaced: None,
                            start: false,
                            devices: vec![],
                        });
                    }
                }
            }
        }
        let ops_log = graph
            .ops
            .iter()
            .map(|o| format!("{}={}", o.name, o.op_key.to_hex()))
            .collect::<Vec<_>>()
            .join(",");
        let place_log = placement
            .iter()
            .map(|p| format!("{}@{}x{}", p.worker, p.host, p.count))
            .collect::<Vec<_>>()
            .join(",");
        info!(job = %job, ops = %ops_log, placement = %place_log, "planned");
        let (mut per_node, mut bounds) = (
            BTreeMap::<String, (Vec<LeasedSet>, Vec<SetRange>)>::new(),
            BTreeMap::new(),
        );
        let active: Option<BTreeSet<&str>> = planned
            .work
            .as_ref()
            .map(|w| w.stages.iter().map(String::as_str).collect());
        for (set, (mut stages, set_nodes)) in fg_graph::stage_sets(graph, &planned.plan, &placement) {
            if let Some(a) = &active {
                stages.retain(|s| a.contains(s.as_str()));
            }
            if stages.is_empty() {
                continue;
            }
            let (input, frags) = set_input(&index, &planned, &stages);
            let split = set_nodes.len() > 1
                && input.is_some()
                && splittable_set(&index, &planned.plan, &stages);
            let (mode, mut ranges) = match split {
                true => partition_leases(
                    &frags,
                    &set_nodes,
                    previous.get(&set).unwrap_or(&BTreeMap::new()),
                    p,
                ),
                false => (
                    SplitMode::Home,
                    set_nodes
                        .first()
                        .map(|n| (n.clone(), (0, p - 1)))
                        .into_iter()
                        .collect(),
                ),
            };
            let mut after = BTreeMap::new();
            for (to, g) in given
                .iter()
                .flat_map(|(to, gs)| gs.iter().filter(|g| g.set == set).map(move |g| (to, g)))
            {
                give(&mut ranges, to, g.lo, g.hi);
                after.insert(to.clone(), g.after.clone());
            }
            if split {
                bounds.insert(set.clone(), ranges.clone());
            }
            for (node, (lo, hi)) in ranges {
                let (fragments, e) = (
                    set_fragments(mode, &input, &frags, p, lo, hi),
                    per_node.entry(node.clone()).or_default(),
                );
                e.0.push(LeasedSet {
                    set: set.clone(),
                    stages: stages.clone(),
                    mode,
                    fragments,
                });
                e.1.push(SetRange {
                    set: set.clone(),
                    lo,
                    hi,
                    after: after.remove(&node).flatten(),
                    row_mode: mode == SplitMode::Rows,
                });
            }
        }
        let mut leases = Vec::new();
        for (node, sets) in per_node {
            let Some(n) = nodes.iter().find(|x| x.id == node).cloned() else {
                continue;
            };
            leases.push((n, self.generations.take(1).await?.start, sets));
        }
        if leases.is_empty() {
            let reasons: Vec<&str> = placement
                .iter()
                .filter_map(|p| p.unplaced.as_deref())
                .collect();
            let why = if reasons.is_empty() {
                "no node could place any worker of this job".into()
            } else {
                reasons.join("; ")
            };
            return Err(fg_core::Error::Planning(why));
        }
        let route = |(n, g, (_, r)): &(Arc<NodeEntry>, u64, _)| LeaseRoute {
            node: n.id.clone(),
            generation: *g,
            address: n.addr.lock().unwrap().clone().unwrap_or_default(),
            sets: Vec::clone(r),
        };
        let routes: Vec<LeaseRoute> = leases.iter().map(route).collect();
        self.jobs.with(job, |s| {
            (
                (s.routes, s.placement) = (routes.clone(), placement.clone()),
                s.previous.extend(bounds),
            )
        });
        let mut old = if rerun {
            host.publisher.ranges(job)
        } else {
            BTreeMap::new()
        };
        let shared = host.prepare_lease(&planned.plan, &planned.graph).await?;
        for (n, generation, sets) in leases {
            self.start_lease(
                &host,
                job,
                &planned,
                &n,
                generation,
                sets,
                (&routes, &placement, rerun),
                &mut old,
                &shared,
            )
            .await?
        }
        Ok(true)
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_lease(
        self: &Arc<Self>,
        host: &Arc<ProjectHost>,
        job: &str,
        planned: &Planned,
        n: &NodeEntry,
        generation: u64,
        (sets, ranges): (Vec<LeasedSet>, Vec<SetRange>),
        (routes, placement, rerun): (&[LeaseRoute], &[Placement], bool),
        old: &mut BTreeMap<String, Vec<LeasedRange>>,
        shared: &crate::plan::LeaseShared,
    ) -> fg_core::Result<()> {
        let index = fg_graph::GraphIndex::new(&planned.graph)?;
        let (mut writes, mut positions) =
            (BTreeSet::new(), BTreeMap::<String, Vec<LeasedRange>>::new());
        for stage in sets.iter().flat_map(|s| &s.stages) {
            let table = index
                .column_of(stage)
                .map(|(t, _)| t)
                .or_else(|| index.table_of(stage));
            let Some(table) = table.map(str::to_string) else {
                continue;
            };
            writes.insert(table.clone());
            let out = positions.entry(table.clone()).or_default();
            // plan gap: producer ids `<stage>@<generation>`; a re-lease takes over its stages' old producers.
            let mine = |r: &LeasedRange| r.producer.split('@').next() == Some(stage.as_str());
            if let Some(rs) = old.get_mut(&table) {
                out.extend(rs.iter().filter(|r| mine(r)).cloned());
                rs.retain(|r| !mine(r))
            }
            let range = host.positions.take(PRODUCER_RANGE).await?;
            out.push(LeasedRange {
                producer: format!("{stage}@{generation}"),
                committed: range.start,
                range,
            });
        }
        let (routes, placement, seal_key) = (
            routes.to_vec(),
            placement.to_vec(),
            *n.seal_key.lock().unwrap(),
        );
        let shape = LeaseShape {
            generation,
            sets,
            routes,
            positions,
            placement,
            rerun,
            send_graph: true,
            seal_key,
        };
        let (mut spec, body) = host
            .build_lease_with(&planned.plan, &planned.graph, shape, shared)
            .await?;
        // plan gap: `send_graph` needs the hash `lease_spec` computes, so the graph is stripped here.
        if !n.graphs.lock().unwrap().insert(spec.graph_hash) {
            (spec.graph, spec.bundle) = (None, None)
        }
        let leased_frags: BTreeMap<String, Vec<u64>> = {
            let mut m: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
            for s in &spec.sets {
                for (t, fs) in &s.fragments {
                    m.entry(t.clone()).or_default().extend(fs.iter().copied());
                }
            }
            for t in &writes {
                if !m.contains_key(t)
                    && let Some(h) = host.tables.held(t)
                {
                    let fs: BTreeSet<u64> = h
                        .dataset
                        .manifest()
                        .fragments
                        .iter()
                        .map(|f| f.id)
                        .collect();
                    if !fs.is_empty() {
                        m.insert(t.clone(), fs);
                    }
                }
            }
            m.into_iter()
                .map(|(t, fs)| (t, fs.into_iter().collect()))
                .collect()
        };
        host.publisher
            .lease(job, generation, &writes, &spec.positions);
        host.clear_recovered_running(job);
        host.clear_queued(job);
        if !leased_frags.is_empty() {
            host.publisher
                .set_lease_fragments(job, generation, leased_frags);
        }
        let r = record(generation, &n.id, ranges, self.jobs.clock.now());
        let row = lease_row(job, &r, "running");
        self.jobs.with(job, |s| s.leases.insert(generation, r));
        self.jobs.changed.notify_waiters();
        info!(%job, node = %n.id, generation, "leased");
        self.record_leases(host, vec![row]).await;
        self.push(&n.id, ControlPush::Lease(Box::new(spec), Arc::new(body)))
            .await;
        Ok(())
    }

    /// 6.27; a cancelled job stops after the drain (6.25).
    pub(crate) async fn release(
        self: &Arc<Self>,
        job: &str,
        why: FenceWhy,
        given: Option<(String, Vec<SetRange>)>,
    ) {
        let got = self.jobs.with(job, |s| {
            if s.releasing || s.ending {
                return None;
            }
            s.releasing = true;
            s.routes.clear();
            let mut rows = Vec::new();
            let status = if why == FenceWhy::Cancel {
                "cancelled"
            } else {
                "moved"
            };
            for l in s.leases.values_mut().filter(|l| l.status != Fenced) {
                let was_running = l.status == Running;
                (l.status, l.shrink) = (Fenced, None);
                if was_running {
                    rows.push(lease_row(job, l, status));
                }
            }
            for g in given.iter().flat_map(|g| &g.1) {
                *s.handoffs.entry((g.set.clone(), g.lo, g.hi)).or_insert(0) += 1
            }
            Some((
                s.project.clone(),
                s.leases.keys().copied().collect::<Vec<_>>(),
                rows,
            ))
        });
        let Some((project, all, rows)) = got.flatten() else {
            return;
        };
        let r: fg_core::Result<Option<JobOutcome>> = async {
            let host = self.project(&project).await?;
            host.publisher.fence(job, &all, why);
            info!(%job, ?why, "fenced");
            self.record_leases(&host, rows).await;
            host.publisher.settled(job).await;
            let Some((false, entry)) = self
                .jobs
                .with(job, |s| (s.cancel.is_some(), s.entry.clone()))
            else {
                return Ok(None);
            };
            let mut planned = host.replan(&entry.request, &entry.inputs).await?;
            planned.plan.job_id = entry.job.clone();
            if planned.work.is_none() {
                return Ok(Some(JobOutcome::Succeeded));
            }
            self.jobs.with(job, |s| s.plan = Arc::new(planned));
            self.lease_job(job, given).await?;
            Ok(None)
        }
        .await;
        self.jobs.with(job, |s| s.releasing = false);
        match r {
            Ok(Some(o)) => self.end_job(job, o).await,
            Ok(None) => self.maybe_end(job).await,
            Err(e) => self.end_job(job, JobOutcome::Failed(e.to_string())).await,
        }
        self.kick_queue();
    }

    pub(crate) async fn rejoin(
        self: &Arc<Self>,
        node: &str,
        reports: &[LeaseReport],
        address_changed: bool,
    ) -> (Vec<(String, u64)>, Vec<(String, u64)>) {
        let addr = self
            .nodes
            .lock()
            .unwrap()
            .get(node)
            .and_then(|n| n.addr.lock().unwrap().clone())
            .unwrap_or_default();
        let (mut adopted, mut cancelled) = (Vec::new(), Vec::new());
        for r in reports {
            let found = self.jobs.with(&r.job, |s| {
                let ours = s
                    .leases
                    .get(&r.generation)
                    .is_some_and(|l| l.status == Running && l.node == node);
                s.routes
                    .iter_mut()
                    .filter(|x| address_changed && x.node == node)
                    .for_each(|x| x.address = addr.clone());
                (ours && s.cancel.is_none()).then(|| (s.routes.clone(), s.running_nodes()))
            });
            let Some((routes, nodes)) = found.flatten() else {
                self.push(
                    node,
                    ControlPush::Cancel {
                        job: r.job.clone(),
                        calls: None,
                        lease: Some(r.generation),
                    },
                )
                .await;
                cancelled.push((r.job.clone(), r.generation));
                continue;
            };
            adopted.push((r.job.clone(), r.generation));
            for n in nodes.iter().filter(|_| address_changed) {
                self.push(
                    n,
                    ControlPush::Peers(Peers {
                        job: r.job.clone(),
                        routes: routes.clone(),
                    }),
                )
                .await
            }
        }
        (adopted, cancelled)
    }

    pub(crate) async fn lease_done(self: &Arc<Self>, job: &str, generation: u64) {
        let got = self.jobs.with(job, |s| {
            let l = s
                .leases
                .get_mut(&generation)
                .filter(|l| l.status == Running)?;
            (l.status, l.shrink) = (Done, None);
            let (node, row) = (l.node.clone(), lease_row(job, l, "done"));
            s.routes.retain(|r| r.generation != generation);
            Some((
                s.cancel.is_some() || s.running_nodes().contains(&node),
                node,
                row,
                s.project.clone(),
            ))
        });
        let Some((busy, node, row, project)) = got.flatten() else {
            return;
        };
        if let Ok(host) = self.project(&project).await {
            self.record_leases(&host, vec![row]).await;
        }
        if !busy {
            self.rebalance(job, &node).await
        }
        self.maybe_end(job).await;
        self.kick_queue();
    }

    async fn maybe_end(self: &Arc<Self>, job: &str) {
        let outcome = self.jobs.with(job, |s| {
            let idle = s
                .leases
                .values()
                .all(|l| l.status != Running && l.shrink.is_none());
            let done = s.cancel.is_some() || s.leases.values().any(|l| l.status == Done);
            (idle && done && !s.releasing && !s.ending).then(|| match (&s.failed, s.cancel) {
                (Some(e), _) => JobOutcome::Failed(e.message.clone()),
                (None, Some(_)) => JobOutcome::Cancelled,
                (None, None) => JobOutcome::Succeeded,
            })
        });
        if let Some(o) = outcome.flatten() {
            self.end_job(job, o).await
        }
    }

    async fn rebalance(self: &Arc<Self>, job: &str, idle: &str) {
        let now = self.jobs.clock.now();
        let pick = self.jobs.with(job, |s| {
            if s.releasing
                || s.leases
                    .values()
                    .any(|l| l.shrink.as_ref().is_some_and(|(_, n)| n == idle))
            {
                return None;
            }
            let active: Option<BTreeSet<&str>> = s
                .plan
                .work
                .as_ref()
                .map(|w| w.stages.iter().map(String::as_str).collect());
            let sets = fg_graph::stage_sets(&s.plan.graph, &s.plan.plan, &s.placement);
            let ok = |set: &String| {
                sets.get(set).is_some_and(|(st, nodes)| {
                    let st: Vec<String> = match &active {
                        Some(a) => st.iter().filter(|x| a.contains(x.as_str())).cloned().collect(),
                        None => st.clone(),
                    };
                    !st.is_empty()
                        && nodes.iter().any(|n| n == idle)
                        && crate::placement::rebalanceable(&s.plan.plan, &s.plan.graph, &st)
                })
            };
            let running = s
                .leases
                .values()
                .filter(|l| l.status == Running && l.shrink.is_none());
            let units = running.flat_map(|l| {
                l.units_left
                    .iter()
                    .map(move |(set, u)| (*u, l.generation, set.clone()))
            });
            let (u, g, set) = units
                .filter(|(u, _, set)| *u >= 2 && ok(set))
                .max_by_key(|x| x.0)?;
            let l = s.leases.get_mut(&g)?;
            l.shrink = Some((now, idle.to_string()));
            Some((l.node.clone(), g, set, u / 2))
        });
        let Some((node, generation, set, give)) = pick.flatten() else {
            return;
        };
        self.push(
            &node,
            ControlPush::Shrink {
                job: job.to_string(),
                generation,
                set,
                give,
            },
        )
        .await;
    }

    pub(crate) async fn shrunk(self: &Arc<Self>, job: &str, holder: u64, units: ShrunkUnits) {
        let got = self.jobs.with(job, |s| {
            let l = s.leases.get_mut(&holder).filter(|l| l.status == Running)?;
            let idle = l.shrink.as_ref()?.1.clone();
            if units.range.is_none() || s.cancel.is_some() || s.releasing {
                l.shrink = None;
                if units.range.is_none() {
                    l.units_left.remove(&units.set);
                }
                return None;
            }
            Some((idle, s.project.clone(), s.plan.clone(), s.placement.clone()))
        });
        let (Some((idle, project, planned, placement)), Some((m, h))) =
            (got.flatten(), units.range)
        else {
            self.maybe_end(job).await;
            return;
        };
        let clear_shrink = || {
            self.jobs.with(job, |s| {
                if let Some(l) = s.leases.get_mut(&holder) {
                    l.shrink = None;
                }
            });
        };
        let Some(n) = self.nodes.lock().unwrap().get(&idle).cloned() else {
            clear_shrink();
            warn!(%job, %idle, "rebalance target node gone after shrink; re-leasing");
            self.spawn_release(job, FenceWhy::Relet, None);
            return;
        };
        let r: fg_core::Result<()> = async {
            let (host, index) = (
                self.project(&project).await?,
                fg_graph::GraphIndex::new(&planned.graph)?,
            );
            let sets = fg_graph::stage_sets(&planned.graph, &planned.plan, &placement);
            let Some((raw_stages, _)) = sets.get(&units.set) else {
                return Ok(());
            };
            let active: Option<BTreeSet<&str>> = planned
                .work
                .as_ref()
                .map(|w| w.stages.iter().map(String::as_str).collect());
            let stages: Vec<String> = match &active {
                Some(a) => raw_stages
                    .iter()
                    .filter(|x| a.contains(x.as_str()))
                    .cloned()
                    .collect(),
                None => raw_stages.clone(),
            };
            if stages.is_empty() {
                return Ok(());
            }
            let (input, frags) = set_input(&index, &planned, &stages);
            let mode = if units.after.is_some() {
                SplitMode::Rows
            } else {
                SplitMode::Fragments
            };
            let fragments = set_fragments(mode, &input, &frags, host.partitions, m, h);
            let generation = self.generations.take(1).await?.start;
            let range = SetRange {
                set: units.set.clone(),
                lo: m,
                hi: h,
                after: units.after.clone(),
                row_mode: mode == SplitMode::Rows,
            };
            let route = LeaseRoute {
                node: n.id.clone(),
                generation,
                address: n.addr.lock().unwrap().clone().unwrap_or_default(),
                sets: vec![range.clone()],
            };
            let narrowed = |s: &mut JobState| {
                if mode == SplitMode::Fragments {
                    s.routes
                        .iter_mut()
                        .filter(|r| r.generation == holder)
                        .for_each(|r| narrow(&mut r.sets, &units.set, m));
                    s.leases
                        .get_mut(&holder)
                        .into_iter()
                        .for_each(|l| narrow(&mut l.sets, &units.set, m));
                }
                s.routes.push(route);
                (s.routes.clone(), s.running_nodes())
            };
            let (routes, nodes) = self.jobs.with(job, narrowed).unwrap_or_default();
            let sets = (
                vec![LeasedSet {
                    set: units.set.clone(),
                    stages: stages.clone(),
                    mode,
                    fragments,
                }],
                vec![range],
            );
            let shared = host.prepare_lease(&planned.plan, &planned.graph).await?;
            self.start_lease(
                &host,
                job,
                &planned,
                &n,
                generation,
                sets,
                (&routes, &placement, false),
                &mut BTreeMap::new(),
                &shared,
            )
            .await?;
            for node in nodes.iter().filter(|x| **x != n.id) {
                self.push(
                    node,
                    ControlPush::Peers(Peers {
                        job: job.to_string(),
                        routes: routes.clone(),
                    }),
                )
                .await
            }
            Ok(())
        }
        .await;
        clear_shrink();
        if let Err(e) = r {
            warn!(%job, "rebalance lease failed after shrink; re-leasing: {e}");
            self.spawn_release(job, FenceWhy::Relet, None);
        } else {
            self.maybe_end(job).await;
        }
    }

    pub(crate) fn progressed(
        &self,
        job: &str,
        generation: u64,
        done_failed: u64,
        units_left: BTreeMap<String, u32>,
        edges_down: Vec<EdgeId>,
    ) {
        let now = self.jobs.clock.now();
        self.jobs.with(job, |s| {
            let Some(l) = s.leases.get_mut(&generation) else {
                return;
            };
            if done_failed > l.done_failed {
                (l.done_failed, l.progressed) = (done_failed, now)
            }
            (l.units_left, l.edges_down) = (units_left, edges_down);
        });
    }

    pub(crate) async fn watch_leases(self: Arc<Self>) {
        let mut tick = tokio::time::interval(LeaseClock::TICK);
        loop {
            tick.tick().await;
            let (now, late) = (self.jobs.clock.now(), DEAD_PEER + rejoin_grace());
            let nodes: Vec<Arc<NodeEntry>> = self.nodes.lock().unwrap().values().cloned().collect();
            for n in nodes {
                let unacked = n.control.unacked().len(); // acks are cumulative: the unacked pushes are the newest
                let oldest = {
                    let mut p = n.pushes.lock().unwrap();
                    let extra = p.len().saturating_sub(unacked);
                    drop(p.drain(..extra));
                    p.front().map(|x| x.1)
                };
                let closed = n
                    .closed
                    .lock()
                    .unwrap()
                    .is_some_and(|t| now.saturating_sub(t) > rejoin_grace());
                let last_age = now.saturating_sub(*n.last_frame.lock().unwrap());
                let unacked_age = oldest.map(|t| now.saturating_sub(t));
                let silent = node_is_silent(last_age, unacked_age, late);
                let (lost, me) = (
                    closed || (silent && !self.jobs.leases_of(&n.id).is_empty()),
                    self.clone(),
                );
                if lost {
                    let last_age_ms = last_age.as_millis();
                    let unacked_age_ms = unacked_age.map(|d| d.as_millis());
                    warn!(
                        node = %n.id,
                        closed,
                        silent,
                        last_age_ms,
                        ?unacked_age_ms,
                        "watch_leases evicting node"
                    );
                    tokio::spawn(async move { me.node_lost(&n.id).await });
                }
            }
            for (job, generation, idle) in self.stalled(now) {
                let sets = self
                    .jobs
                    .with(&job, |s| s.leases.get(&generation).map(|l| l.sets.clone()))
                    .flatten();
                info!(%job, generation, %idle, "hand-off");
                self.spawn_release(&job, FenceWhy::Handoff, sets.map(|s| (idle, s)));
            }
            let idle_rebalance: Vec<(String, String)> = self
                .jobs
                .scan(|job, s| {
                    if s.cancel.is_some() || s.releasing || s.ending {
                        return None;
                    }
                    let running = s.running_nodes();
                    if running.is_empty() {
                        return None;
                    }
                    let has_work = s.leases.values().any(|l| {
                        l.status == Running
                            && l.shrink.is_none()
                            && l.units_left.values().any(|&u| u >= 2)
                    });
                    if !has_work {
                        return None;
                    }
                    let idles: Vec<(String, String)> = s
                        .leases
                        .values()
                        .filter(|l| l.status == Done && !running.contains(&l.node))
                        .map(|l| l.node.clone())
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .filter(|idle| {
                            !s.leases
                                .values()
                                .any(|l| l.shrink.as_ref().is_some_and(|(_, n)| n == idle))
                        })
                        .map(|idle| (job.to_string(), idle))
                        .collect();
                    (!idles.is_empty()).then_some(idles)
                })
                .into_iter()
                .flatten()
                .collect();
            for (job, idle) in idle_rebalance {
                let me = self.clone();
                tokio::spawn(async move { me.rebalance(&job, &idle).await });
            }
            let due = |s: &JobState| {
                s.cancel
                    .is_some_and(|t| now.saturating_sub(t) > CANCEL_DEADLINE)
            };
            let cut = |s: &JobState| {
                s.cancel.is_none()
                    && s.leases
                        .values()
                        .any(|l| l.status == Running && !l.edges_down.is_empty())
            };
            let fence = |job: &str, s: &JobState| {
                let is_due = due(s);
                let is_cut = cut(s);
                ((is_due || is_cut) && !s.releasing && !s.ending && !s.running_nodes().is_empty())
                    .then(|| {
                        let why = if is_due {
                            FenceWhy::Cancel
                        } else {
                            FenceWhy::Relet
                        };
                        (job.to_string(), why, is_cut && !is_due)
                    })
            };
            for (job, why, is_cut) in self.jobs.scan(fence) {
                if is_cut {
                    let already_colocated = self
                        .jobs
                        .with(&job, |s| {
                            let multi = s.running_nodes().len() > 1;
                            if multi {
                                s.colocate = true;
                                false
                            } else {
                                s.colocate
                            }
                        })
                        .unwrap_or(false);
                    if already_colocated {
                        let me = self.clone();
                        tokio::spawn(async move {
                            me.end_job(
                                &job,
                                JobOutcome::Failed(
                                    "inter-node edges down and colocated retry failed".into(),
                                ),
                            )
                            .await;
                        });
                        continue;
                    }
                }
                self.spawn_release(&job, why, None);
            }
            if self.rejoin_until.lock().unwrap().is_some_and(|t| now >= t) {
                self.kick_queue()
            }
        }
    }

    pub(crate) async fn node_lost(self: &Arc<Self>, node: &str) {
        let Some(entry) = self.nodes.lock().unwrap().remove(node) else {
            return;
        };
        let peer = entry.peer.lock().unwrap().clone();
        entry.control.close();
        // Close the underlying TCP session so a still-running node sees EOF and rejoins
        // instead of staying connected as an orphaned zombie.
        peer.abort();
        self.depart(&entry);
        warn!(%node, "node lost (node left)");
        for (job, _) in self.jobs.leases_of(node) {
            let why = if self.jobs.with(&job, |s| s.cancel.is_some()) == Some(true) {
                FenceWhy::Cancel
            } else {
                FenceWhy::Relet
            };
            self.spawn_release(&job, why, None);
        }
    }

    fn stalled(&self, now: Duration) -> Vec<(String, u64, String)> {
        let after = handoff_after();
        self.jobs.scan(|job, s| {
            if s.cancel.is_some() || s.releasing || s.ending {
                return None;
            }
            let running = s.running_nodes();
            let young = |node: &str| {
                s.leases.values().any(|x| {
                    x.shrink
                        .as_ref()
                        .is_some_and(|(t, n)| n == node && now.saturating_sub(*t) < after)
                })
            };
            s.leases
                .values()
                .filter(|l| l.status == Running)
                .find_map(|l| {
                    let h = l
                        .sets
                        .iter()
                        .filter_map(|r| s.handoffs.get(&(r.set.clone(), r.lo, r.hi)))
                        .max()
                        .copied()
                        .unwrap_or(0);
                    let shares = |d: &&LeaseRecord| {
                        d.sets
                            .iter()
                            .any(|ds| l.sets.iter().any(|ls| ls.set == ds.set))
                    };
                    let idle = |d: &&LeaseRecord| {
                        d.status == Done
                            && !running.contains(&d.node)
                            && shares(d)
                            && !young(&d.node)
                    };
                    let tried = |node: &str| {
                        s.leases.values().any(|x| {
                            x.status == Fenced
                                && x.node == node
                                && x.sets.iter().any(|xs| {
                                    l.sets.iter().any(|ls| {
                                        ls.set == xs.set && ls.lo == xs.lo && ls.hi == xs.hi
                                    })
                                })
                        })
                    };
                    let stalled =
                        now.saturating_sub(l.progressed) > after.saturating_mul(1 << h.min(16));
                    stalled
                        .then(|| {
                            s.leases
                                .values()
                                .filter(idle)
                                .min_by_key(|d| (tried(&d.node), d.generation))
                        })
                        .flatten()
                        .map(|d| (job.to_string(), l.generation, d.node.clone()))
                })
        })
    }

    pub(crate) async fn cancel_job(self: &Arc<Self>, job: &str) {
        let now = self.jobs.clock.now();
        let got = self.jobs.with(job, |s| {
            (*s.cancel.get_or_insert(now), s.running_nodes(), s.releasing)
        });
        let Some((_, holders, releasing)) = got else {
            return;
        };
        if holders.is_empty() && !releasing {
            return self.end_job(job, JobOutcome::Cancelled).await;
        }
        for n in holders {
            self.push(
                &n,
                ControlPush::Cancel {
                    job: job.to_string(),
                    calls: None,
                    lease: None,
                },
            )
            .await
        }
    }

    pub(crate) async fn end_job(self: &Arc<Self>, job: &str, outcome: JobOutcome) {
        let got = self.jobs.with(job, |s| {
            let first = !std::mem::replace(&mut s.ending, true);
            first.then(|| {
                (
                    s.project.clone(),
                    s.leases
                        .values()
                        .map(|l| l.node.clone())
                        .collect::<BTreeSet<_>>(),
                )
            })
        });
        let Some((project, nodes)) = got.flatten() else {
            return;
        };
        if let Ok(host) = self.project(&project).await {
            host.clear_recovered_running(job);
            host.clear_queued(job);
            if let Err(e) = host.finish(job, outcome).await {
                warn!(%job, "finish: {e}");
            }
        }
        if let Err(e) = self.log.append(
            &JobLine::Ended {
                job: job.to_string(),
            },
            false,
        ) {
            warn!(%job, "jobs.json: {e}")
        }
        for n in nodes {
            self.push(
                &n,
                ControlPush::JobDone {
                    job: job.to_string(),
                },
            )
            .await
        }
        self.jobs.remove(job);
        info!(%job, "ended");
        self.kick_queue();
    }
}

/// Grace multiplier on unacked control pushes while the node is still actively sending frames
/// (`last_age <= late`): absorbs transient WAN/startup stalls without evicting live nodes,
/// while still evicting a genuinely wedged control loop.
const CONTROL_ACK_GRACE_FACTOR: u32 = 3;

fn node_is_silent(last_age: Duration, unacked_age: Option<Duration>, late: Duration) -> bool {
    last_age > late || unacked_age.is_some_and(|age| age > late * CONTROL_ACK_GRACE_FACTOR)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("n{i}")).collect()
    }

    fn tiled(r: &BTreeMap<String, (u32, u32)>, p: u32) -> bool {
        let names: Vec<String> = r.keys().cloned().collect();
        tiles(r, &names, p)
    }

    #[test]
    fn few_fragments_split_by_row_into_equal_partition_counts() {
        let (mode, r) = partition_leases(&[1, 2, 3], &nodes(2), &BTreeMap::new(), 1024);
        assert_eq!(mode, SplitMode::Rows);
        assert_eq!(r["n0"], (0, 511));
        assert_eq!(r["n1"], (512, 1023));
    }

    #[test]
    fn fragment_mode_tiles_and_balances_counts() {
        let frags: Vec<u64> = (0..400).collect();
        let (mode, r) = partition_leases(&frags, &nodes(4), &BTreeMap::new(), 1024);
        assert_eq!(mode, SplitMode::Fragments);
        assert!(tiled(&r, 1024));
        let t = Some("t".to_string());
        for (lo, hi) in r.values() {
            let n = set_fragments(SplitMode::Fragments, &t, &frags, 1024, *lo, *hi)["t"].len();
            assert!((80..=120).contains(&n), "{n}");
        }
    }

    #[test]
    fn previous_boundaries_are_kept_when_counts_allow() {
        let frags: Vec<u64> = (0..400).collect();
        let (_, mut prev) = partition_leases(&frags, &nodes(2), &BTreeMap::new(), 1024);
        let shift = prev["n0"].1 + 3;
        prev.insert("n0".into(), (0, shift));
        prev.insert("n1".into(), (shift + 1, 1023));
        let (_, again) = partition_leases(&frags, &nodes(2), &prev, 1024);
        assert_eq!(again, prev);
    }

    #[test]
    fn more_nodes_than_partitions_leave_some_out() {
        let (_, r) = partition_leases(&[], &nodes(3), &BTreeMap::new(), 2);
        assert_eq!(r.len(), 2);
        assert!(tiled(&r, 2));
    }

    #[test]
    fn a_hand_off_swaps_ranges() {
        let mut r: BTreeMap<String, (u32, u32)> =
            [("a".to_string(), (0, 9)), ("b".to_string(), (10, 19))].into();
        give(&mut r, "b", 0, 9);
        assert_eq!((r["a"], r["b"]), ((10, 19), (0, 9)));
        give(&mut r, "c", 10, 19);
        assert_eq!((r.get("a"), r["c"]), (None, (10, 19)));
        give(&mut r, "b", 10, 14);
        assert_eq!((r["b"], r["c"]), ((10, 19), (0, 9)));
    }

    #[test]
    fn watch_leases_eviction_requires_wider_unacked_grace_while_node_is_active() {
        let late = Duration::from_secs(20);
        // Active nodes with transient control ACK lag just over `late` are not evicted.
        assert!(!node_is_silent(
            Duration::from_millis(1826),
            Some(Duration::from_millis(20_086)),
            late,
        ));
        assert!(!node_is_silent(
            Duration::from_millis(303),
            Some(Duration::from_millis(20_010)),
            late,
        ));
        assert!(!node_is_silent(
            Duration::from_secs(1),
            Some(Duration::from_secs(59)),
            late,
        ));
        // A genuinely wedged control loop past 3 * late is still evicted even if heartbeats arrive.
        assert!(node_is_silent(
            Duration::from_millis(500),
            Some(Duration::from_secs(61)),
            late,
        ));
        // A truly silent node is still evicted immediately once `last_age > late`.
        assert!(node_is_silent(Duration::from_secs(21), None, late));
        assert!(node_is_silent(
            Duration::from_secs(21),
            Some(Duration::from_secs(5)),
            late,
        ));
    }
}
