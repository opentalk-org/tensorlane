//! Observed rows: `fg.nodes` and `fg.workers` rows from hellos and beats, and job progress metrics: rolling rates, the measured ETA and stall detection, from counters the
//! rounds sample. Times are durations since the coordinator started (a `FakeClock` in tests).
//!
//! - A meter keeps at most one sample per `STEP` over the last 15 minutes: bounded, never per row.
//! - The 5- and 15-minute rates are rows per second between the oldest sample in the window and
//!   the newest; the ETA divides the rows left by the 5-minute rate, and is unknown at rate 0 or
//!   with an unknown total.
//! - A table with work in flight and no commit for `STALL` is stalled (`STALL DETECTED`); an idle
//!   one never is.
//! - `Job.progress` (execution.md) comes first: op, rows_in, done, cached, pending, failed,
//!   throughput, workers; an ended job's final counts live in its catalog row (`Job.progress`), so
//!   they outlive the coordinator's memory and a restart. `fg status`
//!   rows (`status_rows`) carry the total, rates, ETA and stall status.

use crate::jobs::Count;
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, UInt64Array};
use fg_model::ids::JobId;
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

    /// Whether a table with work in flight (`active`) has gone `STALL` without a commit, counted
    /// from `since` when it never committed.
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

/// `Job.progress` rows (execution.md): op, rows_in, done, cached, pending, failed, throughput,
/// workers.
pub fn rows(now: Duration, progress: &[Progress]) -> RecordBatch {
    let col = |f: &dyn Fn(&Progress) -> Option<f64>| -> ArrayRef {
        Arc::new(progress.iter().map(f).collect::<Float64Array>())
    };
    let i = |f: &dyn Fn(&Progress) -> u64| -> ArrayRef {
        Arc::new(progress.iter().map(|p| f(p) as i64).collect::<Int64Array>())
    };
    let text = |f: &dyn Fn(&Progress) -> String| -> ArrayRef {
        Arc::new(progress.iter().map(f).map(Some).collect::<StringArray>())
    };
    let seen = |p: &Progress| p.done + p.cached + p.failed;
    let rows_in = |p: &Progress| p.total.unwrap_or(0).max(seen(p));
    let secs = now.as_secs_f64();
    RecordBatch::try_from_iter([
        ("op", text(&|p| p.op.to_owned())),
        ("rows_in", i(&rows_in)),
        ("done", i(&|p| p.done)),
        ("cached", i(&|p| p.cached)),
        ("pending", i(&|p| rows_in(p) - seen(p))),
        ("failed", i(&|p| p.failed)),
        ("throughput", col(&|p| Some(if secs > 0.0 { p.done as f64 / secs } else { 0.0 }))),
        ("workers", i(&|p| p.workers)),
    ])
    .expect("progress columns agree")
}

/// `fg status` rows: op, the known total, the 5- and 15-minute rates, the measured ETA and status.
pub fn status_rows(now: Duration, progress: &[Progress]) -> RecordBatch {
    let col = |f: &dyn Fn(&Progress) -> Option<f64>| -> ArrayRef {
        Arc::new(progress.iter().map(f).collect::<Float64Array>())
    };
    let n = |f: &dyn Fn(&Progress) -> Option<u64>| -> ArrayRef {
        Arc::new(progress.iter().map(f).collect::<UInt64Array>())
    };
    let text = |f: &dyn Fn(&Progress) -> String| -> ArrayRef {
        Arc::new(progress.iter().map(f).map(Some).collect::<StringArray>())
    };
    let (m5, m15) = (Duration::from_secs(300), Duration::from_secs(900));
    RecordBatch::try_from_iter([
        ("op", text(&|p| p.op.to_owned())),
        ("total", n(&|p| p.total)),
        ("rate_5m", col(&|p| Some(p.meter.rate(now, m5)))),
        ("rate_15m", col(&|p| Some(p.meter.rate(now, m15)))),
        ("eta_s", col(&|p| p.meter.eta(now, p.total).map(|d| d.as_secs_f64()))),
        ("status", text(&|p| if p.stalled { "STALL DETECTED".into() } else { "ok".into() })),
    ])
    .expect("progress columns agree")
}

/// An ended job's final counts, as its catalog row keeps them (`Job.progress`): the seconds it
/// ran and, per op, done, cached and failed. `counts` are `run`'s with its last parts tallied.
pub(crate) fn final_counts(run: &crate::Run, counts: &std::collections::BTreeMap<String, Count>) -> String {
    let op = |(column, op): (&String, &String)| {
        let c = counts.get(column).copied().unwrap_or_default();
        serde_json::json!([op, c.done, c.cached, c.failed])
    };
    let ops: Vec<_> = run.ops.iter().map(op).collect();
    serde_json::json!({"secs": run.since.elapsed().as_secs_f64(), "ops": ops}).to_string()
}

/// The `Job.progress` rows of final counts (`final_counts`): no workers, as the job ended.
fn of_final(json: &str) -> RecordBatch {
    let (v, idle) = (serde_json::from_str::<serde_json::Value>(json).unwrap_or_default(), Meter::default());
    let n = |o: &serde_json::Value, i: usize| o[i].as_u64().unwrap_or(0);
    let ops = v["ops"].as_array().map(Vec::as_slice).unwrap_or_default();
    let row =
        |o: &serde_json::Value| (o[0].as_str().unwrap_or_default().to_owned(), n(o, 1), n(o, 2), n(o, 3));
    let ops: Vec<(String, u64, u64, u64)> = ops.iter().map(row).collect();
    let progress: Vec<Progress> = ops
        .iter()
        .map(|(op, done, cached, failed)| {
            let (done, cached, failed) = (*done, *cached, *failed);
            Progress { op, done, cached, failed, total: None, workers: 0, meter: &idle, stalled: false }
        })
        .collect();
    let secs = Duration::from_secs_f64(v["secs"].as_f64().unwrap_or(0.0).max(0.0));
    rows(secs, &progress)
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
        Progress { op, done, cached, failed, total: None, workers, meter, stalled }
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
    #[expect(dead_code, reason = "`fg status` (CLI, MVP 5) serves these rows")]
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
    fg_model::fleet::Node {
        id: h.node.clone(),
        host: h.host.clone(),
        labels: json(&h.labels),
        cpu: h.cpu,
        gpu: h.gpu,
        memory: h.memory.to_string(),
        budget: h.budget.to_string(),
        version: h.version.clone(),
        token: String::new(),
        started: now,
        seen: now,
        alive,
    }
}

/// The `fg.workers` rows that changed since the node's last beat: new or changed workers, and
/// gone ones as exited.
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
        let status = match (alive, w.status.as_str()) {
            (false, _) => "exited",
            (true, "idle" | "running" | "draining") => "running",
            (true, other) => other,
        };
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

#[cfg(test)]
#[path = "tests/metrics.rs"]
mod tests;
