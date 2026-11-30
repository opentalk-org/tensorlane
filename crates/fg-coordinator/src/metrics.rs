//! Job progress metrics: rolling rates, the measured ETA and stall detection, from counters the
//! rounds sample. Times are durations since the coordinator started (a `FakeClock` in tests).
//!
//! - A meter keeps at most one sample per `STEP` over the last 15 minutes: bounded, never per row.
//! - The 5- and 15-minute rates are rows per second between the oldest sample in the window and
//!   the newest; the ETA divides the rows left by the 5-minute rate, and is unknown at rate 0 or
//!   with an unknown total.
//! - A table with work in flight and no commit for `STALL` is stalled (`STALL DETECTED`); an idle
//!   one never is.

use arrow_array::{ArrayRef, Float64Array, RecordBatch, StringArray, UInt64Array};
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
    pub failed: u64,
    pub total: Option<u64>,
    pub meter: &'a Meter,
    pub stalled: bool,
}

/// `fg progress` rows: op, done, failed, total, rates, ETA and status.
pub fn rows(now: Duration, progress: &[Progress]) -> RecordBatch {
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
        ("done", n(&|p| Some(p.done))),
        ("failed", n(&|p| Some(p.failed))),
        ("total", n(&|p| p.total)),
        ("rate_5m", col(&|p| Some(p.meter.rate(now, m5)))),
        ("rate_15m", col(&|p| Some(p.meter.rate(now, m15)))),
        ("eta_s", col(&|p| p.meter.eta(now, p.total).map(|d| d.as_secs_f64()))),
        ("status", text(&|p| if p.stalled { "STALL DETECTED".into() } else { "ok".into() })),
    ])
    .expect("progress columns agree")
}

#[cfg(test)]
#[path = "tests/metrics.rs"]
mod tests;
