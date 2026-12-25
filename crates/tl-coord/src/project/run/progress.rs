//! One monotonic clock per active run, independent of observer count.
use std::{collections::VecDeque, time::Duration};
use tl_api::{Progress, RunInfo};
use tl_plan::ExecutionPlan;
use tl_work::WorkVolume;
use tokio::time::Instant;

// Worker accounting and the observer sequence change together.
impl<S> super::Admitted<S> {
    /// A compute `stage` marks its operation running. Builds have none.
    pub(super) fn assigned(&mut self, worker: &str, stage: Option<usize>) {
        if let (Some(stage), Some(live)) = (stage, self.info.live.as_mut()) {
            let op = live.ops.entry(self.plan.stages[stage].node_id.0.clone()).or_default();
            op.state = tl_api::OpState::Running;
            op.calls += 1;
        }
        *self.info.workers.entry(worker.to_owned()).or_default() += 1;
        *self.placements.entry(worker.to_owned()).or_default() += 1;
        self.info.leases += 1;
        self.changed();
    }

    pub(super) fn released(&mut self, worker: &str) -> tl_core::Result<()> {
        let active = self.info.workers.get_mut(worker).ok_or(tl_core::Error::PlanStale)?;
        *active -= 1;
        if *active == 0 {
            self.info.workers.remove(worker);
        }
        self.changed();
        Ok(())
    }

    pub(super) fn changed(&mut self) {
        if let Some(p) = &mut self.info.live {
            let newly_cached = self.plan.report.cached - self.info.cached;
            p.pending_stages = p.pending_stages.saturating_sub(newly_cached);
            self.info.cached = self.plan.report.cached;
        }
        self.clock.update(&mut self.info);
        self.info.progress.sequence += 1;
        self.recording.notify(&self.info);
    }
}

pub(super) fn initial(plan: &ExecutionPlan) -> Progress {
    let mut p = Progress::default();
    for stage in &plan.stages {
        if matches!(stage.work, tl_work::WorkKind::Actor(_)) {
            continue;
        }
        p.pending_stages += 1;
        match stage.volume {
            WorkVolume::Exact { rows_upper_bound, .. } => {
                p.known_input_rows_upper_bound =
                    p.known_input_rows_upper_bound.saturating_add(rows_upper_bound)
            }
            WorkVolume::Dynamic { .. } => p.dynamic_inputs += 1,
        }
    }
    p
}

pub(super) struct Clock {
    start: Instant,
    last: Option<Instant>,
    // At most one cumulative sample per second plus the oldest baseline.
    samples: VecDeque<(u64, u64)>,
}

impl Clock {
    pub(super) fn new() -> Self {
        Self { start: Instant::now(), last: None, samples: VecDeque::new() }
    }

    pub(super) fn sealed(&mut self, p: &mut Progress, latency: Duration) {
        self.last = Some(Instant::now());
        p.commits += 1;
        p.commit_latency_ms = Some(latency.as_secs_f64() * 1000.);
    }

    pub(super) fn update(&mut self, info: &mut RunInfo) {
        let Some(p) = info.live.as_mut() else { return };
        self.sample(p, info.progress.completed_rows, Instant::now());
    }

    fn sample(&mut self, p: &mut Progress, rows: u64, now: Instant) {
        let elapsed = now - self.start;
        p.elapsed_ms = elapsed.as_millis() as u64;
        p.last_commit_age_ms = self.last.map(|last| (now - last).as_millis() as u64);
        p.stalled = p.last_commit_age_ms.unwrap_or(p.elapsed_ms) >= 60_000;
        let second = elapsed.as_secs();
        if self.samples.back().is_some_and(|s| s.0 == second) {
            self.samples.pop_back();
        }
        self.samples.push_back((second, rows));
        while self.samples.get(1).is_some_and(|s| s.0 + 900 <= second) {
            self.samples.pop_front();
        }
        let seconds = elapsed.as_secs_f64();
        if seconds == 0. {
            return;
        }
        let rate = |window: u64| {
            let at = self.samples.partition_point(|(s, _)| *s + window <= second);
            let base = at.checked_sub(1).map_or(0, |i| self.samples[i].1);
            (rows - base) as f64 / seconds.min(window as f64)
        };
        p.rows_per_s_5m = rate(300);
        p.rows_per_s_15m = rate(900);
        p.commits_per_s = p.commits as f64 / seconds;
        p.stage_eta_s =
            (p.completed_stages != 0).then(|| seconds * p.pending_stages as f64 / p.completed_stages as f64);
    }
}

#[test]
fn idle_periods_drop_out_of_the_correct_window() {
    let mut time = Clock::new();
    let mut p = Progress::default();
    let at = time.start;
    time.sample(&mut p, 0, at + Duration::from_secs(60));
    assert!(p.stalled && p.last_commit_age_ms.is_none());
    time.last = Some(at + Duration::from_secs(61));
    time.sample(&mut p, 900, at + Duration::from_secs(62));
    assert!(!p.stalled && p.last_commit_age_ms == Some(1000));
    time.sample(&mut p, 900, at + Duration::from_secs(370));
    assert!(p.stalled && p.rows_per_s_5m == 0. && p.rows_per_s_15m > 0.);
    time.sample(&mut p, 900, at + Duration::from_secs(967));
    assert_eq!(p.rows_per_s_15m, 0.);
}
