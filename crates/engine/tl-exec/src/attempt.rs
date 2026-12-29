//! Retry one already admitted call. The same row range must be invoked
//! each time. Only the host can report that it verified a replay boundary.
use crate::Task;
use std::time::Duration;
use tl_core::{Error, Result, invalid, runtime};

/// Facts about one call. The host measures elapsed time and reports it.
#[derive(Clone, Debug)]
pub enum InputEvent {
    Ready {
        rows: u64,
    },
    /// `divided` is the answer of `CheckedOutput::divide` for this call.
    OutOfMemory {
        divided: bool,
    },
    Failed(Error),
    RetryDue,
    Cancel,
    End,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Invoke {
        rows: u32,
    },
    /// End this call with an error. The driver calls its rows again in
    /// smaller parts, each with the attempts that this call had left.
    Divide,
    RetryAfterMs(u64),
    Finish,
    Fail(Error),
}

enum Phase {
    New,
    Running(u32),
    Sleeping(u32),
    Closed,
}

/// Consumes one fact at a time. Equal state and event give equal actions,
/// and deadlines are durations.
pub struct Attempts {
    phase: Phase,
    remaining: u32,
    spent: u32,
    delay: u64,
    resumed: bool,
    pub timeout: Option<Duration>,
}

/// The admitted `retries` budget, counting the first attempt.
pub(crate) fn budget(op: &tl_graph::OpNode) -> Result<u32> {
    op.hints.get("retries").map_or(Ok(1), |v| v.parse()).map_err(runtime)
}

impl Attempts {
    pub fn start(task: Task<'_>) -> Result<Self> {
        let remaining = budget(task.operation)?;
        let timeout = task
            .operation
            .hints
            .get("timeout")
            .map(|v| Duration::try_from_secs_f64(v.parse().map_err(runtime)?).map_err(runtime))
            .transpose()?;
        if remaining == 0 || timeout.is_some_and(|t| t.is_zero()) {
            return Err(invalid("attempt count and timeout must be positive"));
        }
        Ok(Self { phase: Phase::New, remaining, spent: 0, delay: 100, resumed: false, timeout })
    }

    /// Charge attempts already used by the same rows in an earlier call.
    /// `u32::MAX` asks for a single attempt with no earlier failure.
    pub fn spend(mut self, spent: u32) -> Result<Self> {
        self.spent = spent;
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

    /// Whether these rows may be called again after the next attempt fails.
    pub fn repeats(&self) -> bool {
        self.remaining > 1
    }

    /// Failed attempts of these rows so far, for `CheckedOutput::divide`.
    pub fn spent(&self) -> u32 {
        self.spent
    }

    pub fn step(&mut self, event: InputEvent) -> Result<Action> {
        let (phase, action) = match (&self.phase, event) {
            (Phase::New, InputEvent::Ready { rows }) => {
                let rows = u32::try_from(rows).map_err(runtime)?;
                if std::mem::take(&mut self.resumed) {
                    (Phase::Sleeping(rows), self.backoff())
                } else {
                    (Phase::Running(rows), Action::Invoke { rows })
                }
            }
            (Phase::Running(_), InputEvent::OutOfMemory { divided: true }) => (Phase::Closed, Action::Divide),
            (Phase::Running(rows), InputEvent::OutOfMemory { divided: false }) => {
                self.failed(*rows, Error::Call("worker ran out of memory".into()))
            }
            (Phase::Running(rows), InputEvent::Failed(error)) => self.failed(*rows, error),
            (Phase::Sleeping(rows), InputEvent::RetryDue) => {
                (Phase::Running(*rows), Action::Invoke { rows: *rows })
            }
            (Phase::Running(_), InputEvent::End) => (Phase::Closed, Action::Finish),
            (Phase::New | Phase::Running(_) | Phase::Sleeping(_), InputEvent::Cancel) => {
                (Phase::Closed, Action::Fail(runtime("execution cancelled")))
            }
            _ => return Err(invalid("invalid attempt transition")),
        };
        self.phase = phase;
        Ok(action)
    }

    fn failed(&mut self, rows: u32, error: Error) -> (Phase, Action) {
        if self.remaining == 1 {
            return (Phase::Closed, Action::Fail(error));
        }
        self.remaining -= 1;
        self.spent += 1;
        (Phase::Sleeping(rows), self.backoff())
    }

    fn backoff(&mut self) -> Action {
        let delay = self.delay;
        self.delay = (delay * 2).min(10_000);
        Action::RetryAfterMs(delay)
    }
}
