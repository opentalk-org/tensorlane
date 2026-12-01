//! Observed rows: `fg.nodes` and `fg.workers` from hellos and beats, and job progress: rolling
//! rates, the measured ETA and stall detection from counters the rounds sample, as durations since
//! the coordinator started. A meter keeps one sample per `STEP` over 15 minutes, never per row; a
//! rate is rows/s between the window's oldest and newest sample, the ETA rows left over the 5-minute
//! rate. A table with work in flight and no commit for `STALL` is stalled. An ended job's final
//! counts live in its catalog row (`Job.progress`); `fg status` rows come from `status_rows`.

use crate::jobs::Count;
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, UInt64Array};
use fg_logic::ir::{GraphSpec, Name, Node};
use fg_model::ids::{GenId, JobId};
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

pub const STEP: Duration = Duration::from_secs(5);
pub const STALL: Duration = Duration::from_secs(60);
const KEEP: Duration = Duration::from_secs(15 * 60);

#[derive(Clone, Debug, Default)]
pub struct Meter {
    samples: VecDeque<(Duration, u64)>,
    last_commit: Option<Duration>,
}

impl Meter {
    /// Records `done` rows at `now`, a commit.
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

    /// Rows per second over the last `window`.
    pub fn rate(&self, now: Duration, window: Duration) -> f64 {
        let Some(&(t1, n1)) = self.samples.back() else { return 0.0 };
        let first = self.samples.iter().find(|s| now.saturating_sub(s.0) <= window);
        match first {
            Some(&(t0, n0)) if t1 > t0 => (n1 - n0) as f64 / (t1 - t0).as_secs_f64(),
            _ => 0.0,
        }
    }

    /// Time to finish `total` rows at the 5-minute rate.
    pub fn eta(&self, now: Duration, total: Option<u64>) -> Option<Duration> {
        let (rate, done) = (self.rate(now, Duration::from_secs(300)), self.samples.back()?.1);
        let left = total?.saturating_sub(done);
        (rate > 0.0).then(|| Duration::from_secs_f64(left as f64 / rate))
    }

    /// Whether a table with work in flight went `STALL` without a commit (since `since` if none).
    pub fn stalled(&self, now: Duration, since: Duration, active: bool) -> bool {
        active && now.saturating_sub(self.last_commit.unwrap_or(since)) >= STALL
    }
}

/// One progress row per op of a job.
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

/// `Job.progress` rows (execution.md): op, rows_in, done, cached, pending, failed, throughput, workers.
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

/// `fg status` rows: op, the known total, the 5- and 15-minute rates, the measured ETA and status.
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

/// An ended job's final counts (`Job.progress`): seconds run and per op done, cached and failed.
pub(crate) fn final_counts(run: &crate::Run, counts: &std::collections::BTreeMap<String, Count>) -> String {
    let count = |c: &String| counts.get(c).copied().unwrap_or_default();
    let ops =
        run.ops.iter().map(|(c, o)| (o, count(c).done, count(c).cached, count(c).failed, count(c).total));
    serde_json::to_string(&(run.since.elapsed().as_secs_f64(), ops.collect::<Vec<_>>())).expect("serializes")
}

/// The `Job.progress` rows of final counts (`final_counts`): no workers, as the job ended.
fn of_final(json: &str) -> RecordBatch {
    type Ops = Vec<(String, u64, u64, u64, Option<u64>)>;
    let ((secs, ops), meter) =
        (serde_json::from_str::<(f64, Ops)>(json).unwrap_or_default(), &Meter::default());
    let progress = ops.iter().map(|(op, done, cached, failed, total)| {
        let (done, cached, failed, total) = (*done, *cached, *failed, *total);
        Progress { op, done, cached, failed, total, workers: 0, meter, stalled: false }
    });
    rows(Duration::from_secs_f64(secs.max(0.0)), &progress.collect::<Vec<_>>())
}

fn floats(progress: &[Progress], f: &dyn Fn(&Progress) -> Option<f64>) -> ArrayRef {
    Arc::new(progress.iter().map(f).collect::<Float64Array>())
}

fn texts(progress: &[Progress], f: &dyn Fn(&Progress) -> String) -> ArrayRef {
    Arc::new(progress.iter().map(f).map(Some).collect::<StringArray>())
}

type Rows = fn(Duration, &[Progress]) -> RecordBatch;

/// The `to` rows (`rows` or `status_rows`) of `run`, whose job holds `workers` live processes.
pub(crate) fn of_run(run: &crate::Run, workers: u64, to: Rows) -> RecordBatch {
    let (now, idle) = (run.since.elapsed(), Meter::default());
    let ops = run.ops.iter().map(|(column, op)| {
        let count = run.counts.get(column).copied().unwrap_or_default();
        let meter = run.meters.get(column).unwrap_or(&idle);
        let stalled = meter.stalled(now, Duration::ZERO, run.open > 0);
        let (done, cached, failed) = (count.done, count.cached, count.failed);
        Progress { op, done, cached, failed, total: count.total, workers, meter, stalled }
    });
    to(now, &ops.collect::<Vec<_>>())
}

impl crate::Shared {
    /// `Job.progress` rows: live while the job runs, then the final counts its catalog row keeps.
    pub(crate) async fn progress(&self, job: JobId) -> RecordBatch {
        let workers = self.workers_of(job);
        let live = self.runs.lock().unwrap().get(&job).map(|run| of_run(run, workers, rows));
        if let Some(live) = live {
            return live;
        }
        match self.catalog.job(job).await {
            Ok(Some(fg_model::record::Job { progress: Some(json), .. })) => of_final(&json),
            _ => rows(Duration::ZERO, &[]),
        }
    }

    /// `fg status` rows of a running job (rates, ETA, stall), none once it ended.
    pub(crate) fn status_rows(&self, job: JobId) -> RecordBatch {
        match self.runs.lock().unwrap().get(&job) {
            Some(run) => of_run(run, 0, status_rows),
            None => status_rows(Duration::ZERO, &[]),
        }
    }

    /// Live worker processes on the nodes holding the job's leases.
    fn workers_of(&self, job: JobId) -> u64 {
        let fleet = self.fleet.lock().unwrap();
        let nodes: std::collections::BTreeSet<u64> =
            fleet.leases.values().filter(|h| h.lease.job == job).map(|h| h.node).collect();
        let alive = |n: &crate::leases::NodeRef| n.workers.iter().filter(|w| w.alive).count() as u64;
        nodes.iter().filter_map(|n| fleet.nodes.get(n)).map(alive).sum()
    }
}

/// The `fg.nodes` row of a node that said `h`.
pub(crate) fn node_row(h: &fg_model::wire::Hello, alive: bool) -> fg_model::fleet::Node {
    let now = crate::jobs::now();
    let json = |v: &Vec<String>| serde_json::to_string(v).expect("labels serialize");
    let (id, host, labels, version) = (h.node.clone(), h.host.clone(), json(&h.labels), h.version.clone());
    let (cpu, gpu, memory, budget) = (h.cpu, h.gpu, h.memory.to_string(), h.budget.to_string());
    let (token, started, seen) = (String::new(), now, now);
    fg_model::fleet::Node { id, host, labels, cpu, gpu, memory, budget, version, token, started, seen, alive }
}

/// The `fg.workers` rows changed since the node's last beat; gone workers as exited.
pub(crate) fn worker_rows(
    n: &mut crate::leases::NodeRef,
    defs: &[fg_model::rpc::WorkerDef],
    now: &[fg_model::wire::WorkerState],
) -> Vec<fg_model::fleet::Worker> {
    if now == n.workers.as_slice() {
        return vec![];
    }
    let node = n.hello.as_ref().map_or_else(String::new, |h| h.node.clone());
    let row = |w: &fg_model::wire::WorkerState, alive: bool| {
        let def = defs.iter().find(|d| d.name == w.name);
        let ops: Vec<&str> = def.map_or_else(
            || w.ops.iter().map(String::as_str).collect(),
            |d| d.ops.iter().map(|o| o.op.as_str()).collect(),
        );
        let status = if alive { shown_status(&w.status) } else { "exited" };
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
            status: status.into(),
            reason: None,
        }
    };
    let gone = n.workers.iter().filter(|w| !now.iter().any(|x| x.process == w.process));
    let mut rows: Vec<_> = gone.map(|w| row(w, false)).collect();
    rows.extend(now.iter().filter(|w| !n.workers.contains(w)).map(|w| row(w, w.alive)));
    rows
}

/// A live worker's `fg.workers` status: idle and draining show "running", so such beats change no row.
pub(crate) fn shown_status(status: &str) -> &str {
    if matches!(status, "idle" | "draining") { "running" } else { status }
}

/// Each node whose last beat changed its workers, with that beat's workers (`shown` marks them).
pub(crate) type Shown = Vec<(u64, Vec<fg_model::wire::WorkerState>)>;

/// The `fg.workers` rows the nodes' last beats changed: rounds carry them (`pipeline::commit`).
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

/// Marks the workers of `shown` as `fg.workers` shows them, once their rows landed.
pub(crate) fn shown(s: &crate::Shared, shown: Shown) {
    let mut f = s.fleet.lock().unwrap();
    shown.into_iter().for_each(|(id, w)| _ = f.nodes.get_mut(&id).map(|n| (n.workers, n.beat.1) = (w, None)));
}

/// Writes changed `fg.workers` rows no round carried: now with no lease, else after `unrecorded_wait`.
pub(crate) async fn list_workers(s: &crate::Shared) -> fg_model::Result<()> {
    if s.intake.lock().unwrap().streams().any(|(_, st)| !st.pending.is_empty()) {
        return Ok(()); // that round carries them
    }
    // While a lease runs, rows wait as unrecorded edits do: its round carries them (requests.md
    // `run.*`). With none, no round will: they go at once.
    let leased = !s.fleet.lock().unwrap().leases.is_empty();
    let wait = if leased { crate::blocks::unrecorded_wait(s) } else { std::time::Duration::ZERO };
    let now = std::time::Instant::now();
    let (rows, marks) = changed_workers(s, |n| now >= *n.beat.1.get_or_insert(now) + wait);
    if !rows.is_empty() {
        s.catalog.put(&rows).await?;
        shown(s, marks);
    }
    Ok(())
}

/// Writes the stale `fg.nodes` rows (`Fleet::unlisted`), marking each listed once it lands.
pub(crate) async fn list_nodes(s: &crate::Shared) -> fg_model::Result<()> {
    let stale = s.fleet.lock().unwrap().unlisted();
    if stale.is_empty() {
        return Ok(());
    }
    s.catalog.put(&stale.iter().map(|(_, h, alive)| node_row(h, *alive)).collect::<Vec<_>>()).await?;
    let mut f = s.fleet.lock().unwrap();
    for (id, _, alive) in stale {
        f.nodes.get_mut(&id).into_iter().filter(|n| n.silent != alive).for_each(|n| n.listed = alive);
    }
    Ok(())
}

/// The key counting a job's failed calls against its rows: a failure without a cell makes the job
/// partial, or failed when it made nothing (errors.md). No column name holds a `.`.
const CALLS: &str = "fg.errors";

/// The system tables of a round's gens, each with whether it is `fg.errors`, for `Run::tally`.
pub(crate) type SystemTables = Vec<(bool, fg_model::ids::TableId)>;

/// The `SystemTables` of `gens`, from their leases (a client writer's gen has none).
pub(crate) fn system_tables<'a>(s: &crate::Shared, gens: impl Iterator<Item = &'a GenId>) -> SystemTables {
    let fleet = s.fleet.lock().unwrap();
    let leases = gens.filter_map(|g| fleet.leases.get(g));
    leases.flat_map(|h| h.lease.system.iter().map(|(n, t, _)| (n == fg_store::system::ERRORS, *t))).collect()
}

/// The `Job.progress` entries of the row and value ops among `names` (`Run::tally`, under `CALLS`).
pub(crate) fn made(graph: &GraphSpec, names: &[Name]) -> impl Iterator<Item = (String, String)> {
    names.iter().filter_map(|n| match graph.nodes.get(n) {
        Some(Node::Rows { op, .. } | Node::Value { op, .. }) => Some((CALLS.into(), op.name.clone())),
        _ => None,
    })
}

impl crate::Run {
    /// Counts `t`'s committed parts: cells by column (`fence::tally`), failures and rows under `CALLS`.
    pub(crate) fn tally<'a>(
        &mut self,
        parts: impl Iterator<Item = &'a fg_model::part::Part>,
        t: fg_model::ids::TableId,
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

#[cfg(test)]
#[path = "tests/metrics.rs"]
mod tests;

impl crate::leases::Fleet {
    /// The live leases as `fg.nodes.leases` lists them: rank, bucket and fragment range.
    pub(crate) fn node_leases(&self, org: &str, project: &str) -> Vec<fg_store::serve::NodeLease> {
        let lease = |h: &crate::leases::Held| {
            let r = &h.lease.region;
            let set =
                |name: &str, (lo, hi): (u32, u32)| fg_store::serve::LeaseSet { set: name.into(), lo, hi };
            let ids = r.fragments.iter().flatten().map(|i| i.0 as u32);
            let range = ids.clone().min().zip(ids.max());
            let sets = [("rank", r.rank), ("bucket", r.bucket), ("fragments", range)];
            let sets = sets.into_iter().filter_map(|(name, x)| Some(set(name, x?))).collect();
            let (node, org, project) = (self.addr(h.node).0, org.to_owned(), project.to_owned());
            let (job, generation) = (h.lease.job, h.lease.generation.0);
            fg_store::serve::NodeLease { node, org, project, job, generation, sets }
        };
        self.leases.values().map(lease).collect()
    }
}
