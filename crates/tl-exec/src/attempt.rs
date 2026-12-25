//! Retry one already admitted call. The same row range must be invoked
//! each time. Only the host can report that it verified a replay boundary.
use crate::{Action, InputEvent, Machine, Task};
use std::time::Duration;
use tl_core::{Result, invalid, runtime};

enum Phase {
    New,
    Running(u32),
    Sleeping(u32),
    Closed,
}

pub struct Attempts {
    phase: Phase,
    remaining: u32,
    delay: u64,
    resumed: bool,
    pub timeout: Option<Duration>,
}

impl Attempts {
    /// Charge attempts already used by the same rows in an earlier call.
    /// `u32::MAX` asks for a single attempt with no earlier failure.
    pub fn spend(mut self, spent: u32) -> Result<Self> {
        if spent == u32::MAX {
            self.remaining = 1;
            return Ok(self);
        }
        self.remaining = self
            .remaining
            .checked_sub(spent)
            .filter(|n| *n > 0)
            .ok_or_else(|| invalid("attempt budget exhausted"))?;
        // A retry of a failed earlier call still waits its backoff first.
        if spent > 0 {
            self.delay = (100u64 << (spent - 1).min(7)).min(10_000);
            self.resumed = true;
        }
        Ok(self)
    }
}

/// The admitted `retries` budget, counting the first attempt.
pub(crate) fn budget(op: &tl_graph::OpNode) -> Result<u32> {
    op.hints.get("retries").map_or(Ok(1), |v| v.parse()).map_err(runtime)
}

impl Machine for Attempts {
    fn start(task: Task<'_>) -> Result<Self> {
        let hints = &task.operation.hints;
        let remaining = budget(task.operation)?;
        let timeout = hints
            .get("timeout")
            .map(|v| Duration::try_from_secs_f64(v.parse().map_err(runtime)?).map_err(runtime))
            .transpose()?;
        if remaining == 0 || timeout.is_some_and(|t| t.is_zero()) {
            return Err(invalid("attempt count and timeout must be positive"));
        }
        Ok(Self { phase: Phase::New, remaining, delay: 100, resumed: false, timeout })
    }

    fn step(&mut self, event: InputEvent) -> Result<Vec<Action>> {
        let (phase, action) = match (&self.phase, event) {
            (Phase::New, InputEvent::Ready { rows, .. }) => {
                let rows = u32::try_from(rows).map_err(runtime)?;
                if std::mem::take(&mut self.resumed) {
                    let delay = self.delay;
                    self.delay = (delay * 2).min(10_000);
                    (Phase::Sleeping(rows), Action::RetryAfterMs(delay))
                } else {
                    (Phase::Running(rows), Action::Invoke { rows })
                }
            }
            (Phase::Running(rows), InputEvent::Failed(_)) if self.remaining > 1 => {
                self.remaining -= 1;
                let delay = self.delay;
                self.delay = (delay * 2).min(10_000);
                (Phase::Sleeping(*rows), Action::RetryAfterMs(delay))
            }
            (Phase::Sleeping(rows), InputEvent::RetryDue) => {
                (Phase::Running(*rows), Action::Invoke { rows: *rows })
            }
            (Phase::Running(_), InputEvent::Failed(error)) => (Phase::Closed, Action::Fail(error)),
            (Phase::Running(_), InputEvent::End) => (Phase::Closed, Action::Finish),
            (Phase::Running(_) | Phase::Sleeping(_), InputEvent::Cancel) => {
                (Phase::Closed, Action::Fail(runtime("execution cancelled")))
            }
            _ => return Err(invalid("invalid attempt transition")),
        };
        self.phase = phase;
        Ok(vec![action])
    }
}
