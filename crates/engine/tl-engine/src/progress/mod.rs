//! What the runs of this process have done so far, and streams of it. Every change wakes whoever follows a run, and
//! one that is slow only misses the states in between.
mod follow;

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tl_api::{OpProgress, OpState, Progress, RunInfo};
use tl_core::{Hash, Map};
use tl_graph::NodeId;
use tl_run::CommitId;
use tl_types::{RunStatus, WorkVolume};
use tokio::sync::watch;

pub use follow::RunEvents;

/// The rates of a run look back this far, in seconds.
const SHORT: u64 = 300;
const LONG: u64 = 900;
/// A run without a finished unit for so long has stalled.
const STALL: Duration = Duration::from_secs(60);

/// What one operation took in this run.
#[derive(Clone, Copy, Default)]
pub(crate) struct Totals {
    pub calls: u64,
    pub rows: u64,
    pub worker_s: f64,
}

/// The stages of a plan, as they are at some time of the run.
#[derive(Clone, Copy, Default)]
pub(crate) struct Outline {
    pub pending: usize,
    pub cached: usize,
    pub known_rows: u64,
    pub dynamic: usize,
}

impl Outline {
    pub fn add(&mut self, volume: &WorkVolume) {
        self.pending += 1;
        match volume {
            WorkVolume::Exact { rows_upper_bound, .. } => {
                self.known_rows = self.known_rows.saturating_add(*rows_upper_bound);
            }
            WorkVolume::Dynamic { .. } => self.dynamic += 1,
        }
    }
}

struct State {
    plan_hash: Hash,
    /// The first outline tells what the run was going to read, and the latest one what is left.
    planned: Outline,
    outline: Outline,
    ops: Map<NodeId, (OpProgress, Totals)>,
    /// Units that each worker has now.
    workers: Map<String, u32>,
    units: u64,
    rows: u64,
    failed_rows: u64,
    failed_node: Option<String>,
    completed_stages: usize,
    sealed: u64,
    latency: Duration,
    started: Instant,
    last: Option<Instant>,
    /// Rows by second: one sample for each with a change, and the last one before the longest window.
    samples: VecDeque<(u64, u64)>,
    ended: Option<(RunStatus, Option<CommitId>)>,
}

/// The state of one run, which its units report to.
pub(crate) struct Live(watch::Sender<State>);

impl Live {
    pub fn new(plan_hash: Hash, outline: Outline) -> Self {
        Self(watch::Sender::new(State {
            plan_hash,
            planned: outline,
            outline,
            ops: Map::new(),
            workers: Map::new(),
            units: 0,
            rows: 0,
            failed_rows: 0,
            failed_node: None,
            completed_stages: 0,
            sealed: 0,
            latency: Duration::ZERO,
            started: Instant::now(),
            last: None,
            samples: VecDeque::new(),
            ended: None,
        }))
    }

    /// A worker got a unit.
    pub fn assigned(self: &Arc<Self>, node: &NodeId, worker: &str) -> Assigned {
        self.0.send_modify(|state| {
            state.lease(node);
            state.occupy(node, worker);
        });
        Assigned { live: self.clone(), worker: Some(worker.to_owned()) }
    }

    /// A worker got a unit that may turn out to be no use. It counts only once `delivered` says so.
    pub fn tried(self: &Arc<Self>, node: &NodeId, worker: &str) -> Assigned {
        self.0.send_modify(|state| state.occupy(node, worker));
        Assigned { live: self.clone(), worker: Some(worker.to_owned()) }
    }

    /// Something was finished that does not count yet.
    pub fn stirred(&self) {
        self.0.send_modify(|state| state.last = Some(Instant::now()));
    }

    /// Count a unit that was `tried`.
    pub fn delivered(&self, node: &NodeId, counted: (u64, u64), took: Duration) {
        self.0.send_modify(|state| {
            state.lease(node);
            state.seal(node, counted, took);
        });
    }

    /// An operation has its result, which some run stored before if it was `reused`.
    pub fn complete(&self, node: &NodeId, reused: bool, outline: Outline) {
        self.0.send_modify(|state| {
            let done = if reused { OpState::Reused } else { OpState::Done };
            state.ops.entry(node.clone()).or_default().0.state = done;
            state.completed_stages += 1;
            state.outline = outline;
        });
    }

    pub fn failed(&self, node: &NodeId, name: &str, outline: Outline) {
        self.0.send_modify(|state| {
            state.ops.entry(node.clone()).or_default().0.state = OpState::Failed;
            state.failed_node.get_or_insert_with(|| name.to_owned());
            state.outline = outline;
        });
    }

    pub fn ended(&self, status: RunStatus, commit: Option<CommitId>) {
        self.0.send_modify(|state| state.ended = Some((status, commit)));
    }

    /// What some operations took together.
    pub fn totals<'a>(&self, nodes: impl IntoIterator<Item = &'a NodeId>) -> Totals {
        let state = self.0.borrow();
        let known = nodes.into_iter().filter_map(|node| state.ops.get(node));
        known.fold(Totals::default(), |sum, (_, own)| Totals {
            calls: sum.calls + own.calls,
            rows: sum.rows + own.rows,
            worker_s: sum.worker_s + own.worker_s,
        })
    }

    /// Add what the run did so far to a description of it.
    pub fn describe(&self, info: &mut RunInfo) {
        self.0.borrow().describe(info);
    }

    /// The operation that failed first.
    pub fn failed_node(&self) -> Option<String> {
        self.0.borrow().failed_node.clone()
    }

    fn follow(&self) -> watch::Receiver<State> {
        self.0.subscribe()
    }
}

/// A unit that a worker has. The worker is free again when this goes, however the unit ended.
pub(crate) struct Assigned {
    live: Arc<Live>,
    worker: Option<String>,
}

impl Assigned {
    /// The worker finished the unit with so many rows, and calls that failed.
    pub fn sealed(mut self, node: &NodeId, counted: (u64, u64), took: Duration) {
        let worker = self.worker.take();
        self.live.0.send_modify(|state| {
            worker.iter().for_each(|worker| state.release(worker));
            state.seal(node, counted, took);
        });
    }
}

impl Drop for Assigned {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            self.live.0.send_modify(|state| state.release(&worker));
        }
    }
}

impl State {
    fn lease(&mut self, node: &NodeId) {
        self.ops.entry(node.clone()).or_default().0.calls += 1;
        self.units += 1;
    }

    fn occupy(&mut self, node: &NodeId, worker: &str) {
        self.ops.entry(node.clone()).or_default().0.state = OpState::Running;
        *self.workers.entry(worker.to_owned()).or_default() += 1;
    }

    fn seal(&mut self, node: &NodeId, (rows, failed): (u64, u64), took: Duration) {
        let (op, totals) = self.ops.entry(node.clone()).or_default();
        op.rows_sealed += rows;
        totals.calls += 1;
        totals.rows += rows;
        totals.worker_s += took.as_secs_f64();
        self.failed_rows += failed;
        self.rows += rows;
        (self.sealed, self.latency) = (self.sealed + 1, took);
        let now = Instant::now();
        self.last = Some(now);
        self.sample(now);
    }

    fn release(&mut self, worker: &str) {
        if let Some(units) = self.workers.get_mut(worker) {
            *units -= 1;
            if *units == 0 {
                self.workers.remove(worker);
            }
        }
    }

    fn sample(&mut self, now: Instant) {
        let second = (now - self.started).as_secs();
        if self.samples.back().is_some_and(|(last, _)| *last == second) {
            self.samples.pop_back();
        }
        self.samples.push_back((second, self.rows));
        while self.samples.get(1).is_some_and(|(next, _)| next + LONG <= second) {
            self.samples.pop_front();
        }
    }

    fn progress(&self, now: Instant) -> Progress {
        let elapsed = now - self.started;
        let (seconds, idle) = (elapsed.as_secs_f64(), self.last.map(|last| now - last));
        let per_s = |count: f64, seconds: f64| if seconds > 0.0 { count / seconds } else { 0.0 };
        let rate = |window: u64| {
            let at = self.samples.partition_point(|(second, _)| second + window <= elapsed.as_secs());
            let before = at.checked_sub(1).map_or(0, |at| self.samples[at].1);
            per_s((self.rows - before) as f64, seconds.min(window as f64))
        };
        let millis = |time: Duration| u64::try_from(time.as_millis()).unwrap_or(u64::MAX);
        let (done, left) = (self.completed_stages, self.outline.pending);
        Progress {
            nodes: Map::new(),
            known_input_rows_upper_bound: self.planned.known_rows,
            dynamic_inputs: self.planned.dynamic,
            completed_stages: done,
            pending_stages: left,
            elapsed_ms: millis(elapsed),
            last_commit_age_ms: idle.map(millis),
            commits: self.sealed,
            commit_latency_ms: idle.map(|_| self.latency.as_secs_f64() * 1000.0),
            commits_per_s: per_s(self.sealed as f64, seconds),
            rows_per_s_5m: rate(SHORT),
            rows_per_s_15m: rate(LONG),
            stage_eta_s: (done > 0).then(|| seconds * left as f64 / done as f64),
            stalled: idle.unwrap_or(elapsed) >= STALL,
            ops: self.ops.iter().map(|(node, (op, _))| (node.0.clone(), op.clone())).collect(),
        }
    }

    fn describe(&self, info: &mut RunInfo) {
        info.plan_hash.clone_from(&self.plan_hash);
        info.cached = self.outline.cached;
        info.failed_node.clone_from(&self.failed_node);
        info.workers.clone_from(&self.workers);
        info.leases = self.units;
        info.progress.completed_rows = self.rows;
        info.progress.failed_rows = self.failed_rows;
        if self.ended.is_none() {
            info.live = Some(self.progress(Instant::now()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_worker_is_free_however_its_unit_ends_and_a_try_counts_only_once_it_delivers() {
        let live = Arc::new(Live::new("plan".into(), Outline::default()));
        let node: NodeId = tl_graph::LineageId("n".into());
        let told = || {
            let mut info = crate::RunDetails::new("r".into(), "main", RunStatus::Active, None).info;
            live.describe(&mut info);
            (info.workers.get("w").copied(), info.leases, info.progress.completed_rows)
        };
        let (lost, done) = (live.assigned(&node, "w"), live.assigned(&node, "w"));
        assert_eq!(told(), (Some(2), 2, 0));
        drop(lost);
        done.sealed(&node, (5, 0), Duration::ZERO);
        assert_eq!(told(), (None, 2, 5));
        let tried = live.tried(&node, "w");
        assert_eq!(told(), (Some(1), 2, 5));
        drop(tried);
        live.delivered(&node, (7, 0), Duration::ZERO);
        assert_eq!((told(), live.totals([&node]).calls), ((None, 3, 12), 2));
    }

    #[test]
    fn rates_forget_what_is_older_than_their_window() {
        let live = Live::new("plan".into(), Outline::default());
        let at = |seconds| live.0.borrow().started + Duration::from_secs(seconds);
        let progress = |seconds| live.0.borrow().progress(at(seconds));
        assert!(progress(60).stalled && progress(60).last_commit_age_ms.is_none());
        let sealed = at(61);
        live.0.send_modify(|state| {
            (state.rows, state.last) = (900, Some(sealed));
            state.sample(sealed);
        });
        assert!(!progress(62).stalled && progress(62).last_commit_age_ms == Some(1000));
        let idle = progress(370);
        assert!(idle.stalled && idle.rows_per_s_5m == 0.0 && idle.rows_per_s_15m > 0.0);
        assert_eq!(progress(967).rows_per_s_15m, 0.0);
    }
}
