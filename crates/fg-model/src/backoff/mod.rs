//! The one retry schedule: uploads, Link redial, catalog transactions and call attempts.

pub mod config;

pub use config::{Config, Mode};

use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Backoff {
    pub first: Duration,
    pub cap: Duration,
    /// Time from the first attempt after which no attempt starts.
    pub deadline: Duration,
}

impl Default for Backoff {
    fn default() -> Backoff {
        let s = Duration::from_secs;
        Backoff {
            first: Duration::from_millis(100),
            cap: s(10),
            deadline: s(120),
        }
    }
}

impl Backoff {
    /// The wait before retry `n` (from 0), given the time since the first attempt started
    /// (attempts included); `None` once the deadline is reached.
    pub fn wait(&self, n: u32, elapsed: Duration) -> Option<Duration> {
        let left = self
            .deadline
            .checked_sub(elapsed)
            .filter(|left| !left.is_zero())?;
        let wait = self.first.saturating_mul(1 << n.min(31)).min(self.cap);
        Some(wait.min(left))
    }
}

#[cfg(test)]
mod tests;
