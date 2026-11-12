//! Waits with no deadline (a process for an op, memory for a process, room in the commit
//! log) warn once they last `LONG`, naming what they wait for: a stalled job shows in the
//! node's log.

use std::time::{Duration, Instant};

pub(crate) const LONG: Duration = Duration::from_secs(60);

pub(crate) struct LongWait {
    since: Instant,
    warned: bool,
}

impl LongWait {
    pub fn start() -> LongWait {
        LongWait {
            since: Instant::now(),
            warned: false,
        }
    }

    /// One more round of the wait: once it has lasted `LONG`, warn with `what`, once.
    pub fn round(&mut self, what: impl FnOnce() -> String) {
        self.round_at(Instant::now(), what);
    }

    fn round_at(&mut self, now: Instant, what: impl FnOnce() -> String) -> bool {
        let waited = now.saturating_duration_since(self.since);
        if self.warned || waited < LONG {
            return false;
        }
        self.warned = true;
        tracing::warn!("waiting for {} s: {}", waited.as_secs(), what());
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn warns_once_after_a_minute() {
        let mut w = LongWait::start();
        let at = |s| w.since + Duration::from_secs(s);
        let (early, late, later) = (at(59), at(60), at(120));
        assert!(!w.round_at(early, || "a process".into()));
        assert!(w.round_at(late, || "a process".into()));
        assert!(!w.round_at(later, || "a process".into()));
    }
}
