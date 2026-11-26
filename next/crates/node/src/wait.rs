//! Waits with no deadline (a busy process for an op, room in the commit log) warn once they
//! last `LONG`, naming what they wait for: a stalled job shows in the node's log. A wait for
//! a worker process to start has a deadline (`StartWait`).

use std::time::{Duration, Instant};

use fg_core::{Error, Result};

pub(crate) const LONG: Duration = Duration::from_secs(60);

/// How long a batch waits for a process of its op to start (admission, a process that never
/// connects) before its job fails.
pub(crate) const START: Duration = Duration::from_secs(600);

/// A wait for a worker process to start: it fails once no process has been connected for
/// `START`.
pub(crate) struct StartWait {
    since: Instant,
}

impl StartWait {
    pub fn start() -> StartWait {
        StartWait {
            since: Instant::now(),
        }
    }

    /// One more round: `connected` when a process that may take the work is up (busy or
    /// not); `why` says why none is.
    pub fn round(&mut self, connected: bool, why: impl FnOnce() -> String) -> Result<()> {
        self.round_at(Instant::now(), connected, why)
    }

    fn round_at(
        &mut self,
        now: Instant,
        connected: bool,
        why: impl FnOnce() -> String,
    ) -> Result<()> {
        if connected {
            self.since = now;
            return Ok(());
        }
        let waited = now.saturating_duration_since(self.since);
        if waited < START {
            return Ok(());
        }
        Err(Error::Worker(format!(
            "no worker process started in {} s: {}",
            waited.as_secs(),
            why()
        )))
    }
}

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

    #[test]
    fn a_worker_start_fails_after_its_deadline_unless_a_process_connected() {
        let mut w = StartWait::start();
        let at = |s| w.since + Duration::from_secs(s);
        let (early, mid, after, late) = (at(599), at(700), at(1000), at(1300));
        assert!(w.round_at(early, false, || "memory".into()).is_ok());
        assert!(
            w.round_at(mid, true, || "memory".into()).is_ok(),
            "connected: no wait"
        );
        assert!(w.round_at(after, false, || "memory".into()).is_ok());
        let e = w
            .round_at(late, false, || "memory: needs 4 GB".into())
            .unwrap_err();
        assert!(e.to_string().contains("memory: needs 4 GB"), "{e}");
    }
}
