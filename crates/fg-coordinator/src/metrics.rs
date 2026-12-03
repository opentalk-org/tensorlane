//! Observed fleet rows (`fg.nodes`, `fg.workers`), rolling rate/ETA/stall meters, and progress tables.

use crate::jobs::Count;
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, UInt64Array};
use fg_logic::ir::{GraphSpec, Name, Node};
use fg_model::ids::{GenId, JobId, TableId};
use fg_model::wire::WorkerState;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub const STEP: Duration = Duration::from_secs(5);
pub const STALL: Duration = Duration::from_secs(60);
const KEEP: Duration = Duration::from_secs(15 * 60);

#[derive(Clone, Debug, Default)]
pub struct Meter {
    samples: VecDeque<(Duration, u64)>,
    last_commit: Option<Duration>,
}

impl Meter {
    pub fn sample(&mut self, now: Duration, done: u64) {
        self.last_commit = Some(now);
        match self.samples.back_mut() {
            Some(last) if now.saturating_sub(last.0) < STEP => last.1 = done,
            _ => self.samples.push_back((now, done)),
        }
        while self.samples.front().is_some_and(|s| now.saturating_sub(s.0) > KEEP) {
            self.samples.pop_front();
        }
    }

    pub fn rate(&self, now: Duration, window: Duration) -> f64 {
        let Some(&(t1, n1)) = self.samples.back() else { return 0.0 };
        match self.samples.iter().find(|s| now.saturating_sub(s.0) <= window) {
            Some(&(t0, n0)) if t1 > t0 => (n1 - n0) as f64 / (t1 - t0).as_secs_f64(),
            _ => 0.0,
        }
    }

    pub fn eta(&self, now: Duration, total: Option<u64>) -> Option<Duration> {
        let (rate, done) = (self.rate(now, Duration::from_secs(300)), self.samples.back()?.1);
        let left = total?.saturating_sub(done);
        (rate > 0.0).then(|| Duration::from_secs_f64(left as f64 / rate))
    }

    pub fn stalled(&self, now: Duration, since: Duration, active: bool) -> bool {
        active && now.saturating_sub(self.last_commit.unwrap_or(since)) >= STALL
    }
}

pub struct Progress<'a> {
    pub op: &'a str,
    pub done: u64,
    pub cached: u64,
    pub failed: u64,
    pub total: Option<u64>,
    pub workers: u64,
    pub meter: &'a Meter,
    pub stalled: bool,
}

pub fn rows(now: Duration, progress: &[Progress]) -> RecordBatch {
    let i = |f: &dyn Fn(&Progress) -> u64| -> ArrayRef {
        Arc::new(progress.iter().map(|p| f(p) as i64).collect::<Int64Array>())
    };
    let seen = |p: &Progress| p.done + p.cached + p.failed;
    let rows_in = |p: &Progress| p.total.unwrap_or(0).max(seen(p));
    let secs = now.as_secs_f64();
    RecordBatch::try_from_iter([
        ("op", texts(progress, &|p| p.op.to_owned())),
        ("rows_in", i(&rows_in)),
        ("done", i(&|p| p.done)),
        ("cached", i(&|p| p.cached)),
        ("pending", i(&|p| rows_in(p) - seen(p))),
        ("failed", i(&|p| p.failed)),
        ("throughput", floats(progress, &|p| Some(if secs > 0.0 { p.done as f64 / secs } else { 0.0 }))),
        ("workers", i(&|p| p.workers)),
    ])
    .expect("progress columns agree")
}

pub fn status_rows(now: Duration, progress: &[Progress]) -> RecordBatch {
    let n = |f: &dyn Fn(&Progress) -> Option<u64>| -> ArrayRef {
        Arc::new(progress.iter().map(f).collect::<UInt64Array>())
    };
    let (m5, m15) = (Duration::from_secs(300), Duration::from_secs(900));
    RecordBatch::try_from_iter([
        ("op", texts(progress, &|p| p.op.to_owned())),
        ("total", n(&|p| p.total)),
        ("rate_5m", floats(progress, &|p| Some(p.meter.rate(now, m5)))),
        ("rate_15m", floats(progress, &|p| Some(p.meter.rate(now, m15)))),
        ("eta_s", floats(progress, &|p| p.meter.eta(now, p.total).map(|d| d.as_secs_f64()))),
        ("status", texts(progress, &|p| if p.stalled { "STALL DETECTED".into() } else { "ok".into() })),
    ])
    .expect("progress columns agree")
}

fn progress<'a>(op: &'a str, c: Count, workers: u64, meter: &'a Meter, stalled: bool) -> Progress<'a> {
    let Count { done, cached, failed, total } = c;
    Progress { op, done, cached, failed, total, workers, meter, stalled }
}

pub(crate) fn final_counts(run: &crate::Run, counts: &BTreeMap<String, Count>) -> String {
    let c = |k: &String| counts.get(k).copied().unwrap_or_default();
    let ops: Vec<_> =
        run.ops.iter().map(|(k, o)| (o, c(k).done, c(k).cached, c(k).failed, c(k).total)).collect();
    serde_json::to_string(&(run.since.elapsed().as_secs_f64(), ops)).expect("serializes")
}

fn of_final(json: &str) -> RecordBatch {
    type Ops = Vec<(String, u64, u64, u64, Option<u64>)>;
    let ((secs, ops), meter) =
        (serde_json::from_str::<(f64, Ops)>(json).unwrap_or_default(), &Meter::default());
    let ps: Vec<_> = ops
        .iter()
        .map(|(op, done, cached, failed, total)| {
            progress(
                op,
                Count { done: *done, cached: *cached, failed: *failed, total: *total },
                0,
                meter,
                false,
            )
        })
        .collect();
    rows(Duration::from_secs_f64(secs.max(0.0)), &ps)
}

fn floats(progress: &[Progress], f: &dyn Fn(&Progress) -> Option<f64>) -> ArrayRef {
    Arc::new(progress.iter().map(f).collect::<Float64Array>())
}

fn texts(progress: &[Progress], f: &dyn Fn(&Progress) -> String) -> ArrayRef {
    Arc::new(progress.iter().map(f).map(Some).collect::<StringArray>())
}

type Rows = fn(Duration, &[Progress]) -> RecordBatch;

pub(crate) fn of_run(run: &crate::Run, workers: u64, to: Rows) -> RecordBatch {
    let (now, idle) = (run.since.elapsed(), Meter::default());
    let ops: Vec<_> = run
        .ops
        .iter()
        .map(|(col, op)| {
            let (c, m) =
                (run.counts.get(col).copied().unwrap_or_default(), run.meters.get(col).unwrap_or(&idle));
            progress(op, c, workers, m, m.stalled(now, Duration::ZERO, run.open > 0))
        })
        .collect();
    to(now, &ops)
}

impl crate::Shared {
    pub(crate) async fn progress(&self, job: JobId) -> RecordBatch {
        let workers = self.workers_of(job);
        if let Some(live) = self.runs.lock().unwrap().get(&job).map(|run| of_run(run, workers, rows)) {
            return live;
        }
        match self.catalog.job(job).await {
            Ok(Some(fg_model::record::Job { progress: Some(json), .. })) => of_final(&json),
            _ => rows(Duration::ZERO, &[]),
        }
    }

    pub(crate) fn status_rows(&self, job: JobId) -> RecordBatch {
        match self.runs.lock().unwrap().get(&job) {
            Some(run) => of_run(run, 0, status_rows),
            None => status_rows(Duration::ZERO, &[]),
        }
    }

    fn workers_of(&self, job: JobId) -> u64 {
        let fleet = self.fleet.lock().unwrap();
        let nodes: BTreeSet<u64> =
            fleet.leases.values().filter(|h| h.lease.job == job).map(|h| h.node).collect();
        let alive = |n: &crate::leases::NodeRef| n.workers.iter().filter(|w| w.alive).count() as u64;
        nodes.iter().filter_map(|n| fleet.nodes.get(n)).map(alive).sum()
    }
}

pub(crate) fn node_row(h: &fg_model::wire::Hello, alive: bool) -> fg_model::fleet::Node {
    let (now, labels) = (crate::jobs::now(), serde_json::to_string(&h.labels).expect("labels serialize"));
    let (id, host, version) = (h.node.clone(), h.host.clone(), h.version.clone());
    let (cpu, gpu, memory, budget) = (h.cpu, h.gpu, h.memory.to_string(), h.budget.to_string());
    fg_model::fleet::Node {
        id,
        host,
        labels,
        cpu,
        gpu,
        memory,
        budget,
        version,
        token: String::new(),
        started: now,
        seen: now,
        alive,
    }
}

pub(crate) fn worker_rows(
    n: &mut crate::leases::NodeRef,
    defs: &[fg_model::rpc::WorkerDef],
    now: &[WorkerState],
) -> Vec<fg_model::fleet::Worker> {
    if now == n.workers.as_slice() {
        return vec![];
    }
    let node = n.hello.as_ref().map_or_else(String::new, |h| h.node.clone());
    let row = |w: &WorkerState, alive: bool| {
        let def = defs.iter().find(|d| d.name == w.name);
        let ops: Vec<&str> = def.map_or_else(
            || w.ops.iter().map(String::as_str).collect(),
            |d| d.ops.iter().map(|o| o.op.as_str()).collect(),
        );
        fg_model::fleet::Worker {
            node_id: node.clone(),
            process: w.process.into(),
            name: w.name.clone(),
            env: def.and_then(|d| d.env.clone()),
            cpu: def.map_or(1.0, |d| d.cpu),
            gpu: def.map_or(0.0, |d| d.gpu),
            memory: def.map_or_else(String::new, |d| d.memory.clone()),
            ops: serde_json::to_string(&ops).expect("names serialize"),
            transport: n.transport().into(),
            started: crate::jobs::now(),
            alive,
            status: (if alive { shown_status(&w.status) } else { "exited" }).into(),
            reason: None,
        }
    };
    let gone = n.workers.iter().filter(|w| !now.iter().any(|x| x.process == w.process));
    let mut rows: Vec<_> = gone.map(|w| row(w, false)).collect();
    rows.extend(now.iter().filter(|w| !n.workers.contains(w)).map(|w| row(w, w.alive)));
    rows
}

pub(crate) fn shown_status(status: &str) -> &str {
    if matches!(status, "idle" | "draining") { "running" } else { status }
}

pub(crate) type Shown = Vec<(u64, Vec<WorkerState>)>;

pub(crate) fn changed_workers(
    s: &crate::Shared,
    due: impl Fn(&mut crate::leases::NodeRef) -> bool,
) -> (Vec<fg_model::fleet::Worker>, Shown) {
    let (mut rows, mut shown, mut guard) = (vec![], vec![], s.fleet.lock().unwrap());
    let f = &mut *guard;
    for (id, n) in f.nodes.iter_mut().filter(|n| n.1.beat.0 != n.1.workers) {
        if !due(n) {
            continue;
        }
        let (defs, beat) = (n.defs(&f.leases), n.beat.0.clone());
        rows.extend(worker_rows(n, &defs, &beat));
        shown.push((*id, beat));
    }
    (rows, shown)
}

pub(crate) fn shown(s: &crate::Shared, shown: Shown) {
    let mut f = s.fleet.lock().unwrap();
    shown.into_iter().for_each(|(id, w)| _ = f.nodes.get_mut(&id).map(|n| (n.workers, n.beat.1) = (w, None)));
}

pub(crate) async fn list_workers(s: &crate::Shared) -> fg_model::Result<()> {
    if s.intake.lock().unwrap().streams().any(|(_, st)| !st.pending.is_empty()) {
        return Ok(());
    }
    let leased = !s.fleet.lock().unwrap().leases.is_empty();
    let wait = if leased { crate::blocks::unrecorded_wait(s) } else { Duration::ZERO };
    let now = Instant::now();
    let (rows, marks) = changed_workers(s, |n| now >= *n.beat.1.get_or_insert(now) + wait);
    if !rows.is_empty() {
        s.catalog.put(&rows).await?;
        shown(s, marks);
    }
    Ok(())
}

pub(crate) async fn list_nodes(s: &crate::Shared) -> fg_model::Result<()> {
    let stale = s.fleet.lock().unwrap().unlisted();
    if stale.is_empty() {
        return Ok(());
    }
    let rows: Vec<_> = stale.iter().map(|(_, h, alive)| node_row(h, *alive)).collect();
    s.catalog.put(&rows).await?;
    let mut f = s.fleet.lock().unwrap();
    for (id, _, alive) in stale {
        f.nodes.get_mut(&id).into_iter().filter(|n| n.silent != alive).for_each(|n| n.listed = alive);
    }
    Ok(())
}

const CALLS: &str = "fg.errors";
pub(crate) type SystemTables = Vec<(bool, TableId)>;

pub(crate) fn system_tables<'a>(s: &crate::Shared, gens: impl Iterator<Item = &'a GenId>) -> SystemTables {
    let fleet = s.fleet.lock().unwrap();
    gens.filter_map(|g| fleet.leases.get(g))
        .flat_map(|h| h.lease.system.iter().map(|(n, t, _)| (n == fg_store::system::ERRORS, *t)))
        .collect()
}

pub(crate) fn made(graph: &GraphSpec, names: &[Name]) -> impl Iterator<Item = (String, String)> {
    names.iter().filter_map(|n| match graph.nodes.get(n) {
        Some(Node::Rows { op, .. } | Node::Value { op, .. }) => Some((CALLS.into(), op.name.clone())),
        _ => None,
    })
}

impl crate::Run {
    pub(crate) fn tally<'a>(
        &mut self,
        parts: impl Iterator<Item = &'a fg_model::part::Part>,
        t: TableId,
        system: &SystemTables,
    ) {
        let now = self.since.elapsed();
        for p in parts {
            self.edges.add(p);
            for c in &p.cells {
                let done = crate::fence::tally(&mut self.counts, c);
                self.meters.entry(c.column.clone()).or_default().sample(now, done);
            }
            let cells = p.cells.iter().map(|c| c.rows.saturating_sub(c.failed));
            let made = p.files.iter().map(|f| f.rows).chain(cells).sum::<u64>();
            let failed = p.errors.iter().map(|f| f.rows).sum::<u64>();
            let count = self.counts.entry(CALLS.into()).or_default();
            match system.iter().find(|s| s.1 == t).map(|s| s.0) {
                Some(true) => count.failed += made + failed,
                Some(false) => {}
                None => (count.done, count.failed) = (count.done + made, count.failed + failed),
            }
        }
    }
}

impl crate::leases::Fleet {
    pub(crate) fn node_leases(&self, org: &str, project: &str) -> Vec<fg_store::serve::NodeLease> {
        let lease = |h: &crate::leases::Held| {
            let r = &h.lease.region;
            let ids = r.fragments.iter().flatten().map(|i| i.0 as u32);
            let sets =
                [("rank", r.rank), ("bucket", r.bucket), ("fragments", ids.clone().min().zip(ids.max()))]
                    .into_iter()
                    .filter_map(|(name, x)| {
                        x.map(|(lo, hi)| fg_store::serve::LeaseSet { set: name.into(), lo, hi })
                    })
                    .collect();
            fg_store::serve::NodeLease {
                node: self.addr(h.node).0,
                org: org.to_owned(),
                project: project.to_owned(),
                job: h.lease.job,
                generation: h.lease.generation.0,
                sets,
            }
        };
        self.leases.values().map(lease).collect()
    }
}

#[cfg(test)]
#[path = "tests/metrics.rs"]
mod tests;
