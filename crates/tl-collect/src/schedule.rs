//! When a store with an `auto` policy next cleans up by itself. The time is
//! in the catalog, so a restart neither skips a cleanup nor repeats one.
//! These are pure decisions over supplied time; the project runs them.
use crate::collector::Collector;
use serde::{Deserialize, Serialize};
use tl_core::Result;
use tl_db::{Relation, Transaction};

const KEY: &str = "gc-schedule";
/// Between two cleanups, and before the first one after a policy is saved:
/// saving a policy never deletes anything by itself.
const PERIOD_S: u64 = 86_400;
/// The first wait after a cleanup that failed; it doubles up to one period.
const RETRY_S: u64 = 600;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Schedule {
    pub next_at: u64,
    /// Failures since the last complete cleanup, and the last one's message.
    pub failures: u32,
    pub error: Option<String>,
}

impl Schedule {
    pub(crate) fn new(now: u64) -> Self {
        Self { next_at: now.saturating_add(PERIOD_S), failures: 0, error: None }
    }

    pub fn due(&self, now: u64) -> bool {
        self.next_at <= now
    }

    /// The schedule after a cleanup at `now` that failed with `error`, if any.
    #[must_use]
    pub fn after(&self, now: u64, error: Option<String>) -> Self {
        if error.is_none() {
            return Self::new(now);
        }
        let wait = RETRY_S.saturating_mul(1 << self.failures.min(8)).min(PERIOD_S);
        Self { next_at: now.saturating_add(wait), failures: self.failures.saturating_add(1), error }
    }

    /// The schedule after a cleanup at `now` that made way for other work.
    #[must_use]
    pub fn yielded(&self, now: u64) -> Self {
        Self { next_at: now.saturating_add(RETRY_S), ..self.clone() }
    }
}

/// Follow a policy change in its own transaction.
pub(crate) fn follow(tx: &dyn Transaction, auto: bool, now: u64) -> Result<()> {
    if auto {
        tx.put(Relation::Authority, KEY, &Schedule::new(now))
    } else {
        tx.remove(Relation::Authority, KEY)
    }
}

impl<S> Collector<'_, S> {
    /// `None` without an `auto` policy.
    pub fn schedule(self) -> Result<Option<Schedule>> {
        self.owner.read(|tx, _| tx.get(Relation::Authority, KEY))
    }

    /// Store the outcome of the cleanup that ran under `ran`. A policy saved
    /// meanwhile has set its own time, or none, and keeps it.
    pub fn reschedule(self, ran: &Schedule, next: &Schedule) -> Result<()> {
        self.owner.write(|tx, _| {
            if tx.get::<Schedule>(Relation::Authority, KEY)?.as_ref() == Some(ran) {
                tx.put(Relation::Authority, KEY, next)?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cleanup_waits_a_day_and_a_failed_one_retries_sooner_each_time_later() {
        let first = Schedule::new(1000);
        assert!(!first.due(1000) && !first.due(1000 + PERIOD_S - 1));
        // An owner that was away for a week runs it once, then waits again.
        let late = 1000 + 7 * PERIOD_S;
        assert!(first.due(late));
        assert_eq!(first.after(late, None), Schedule::new(late));
        let mut next = first;
        let mut waits = Vec::new();
        for _ in 0..10 {
            let failed = next.after(late, Some("busy".into()));
            waits.push(failed.next_at - late);
            assert_eq!(failed.error.as_deref(), Some("busy"));
            next = failed;
        }
        assert_eq!(waits[..3], [600, 1200, 2400]);
        assert_eq!(waits[9], PERIOD_S);
        assert_eq!(next.after(late, None).failures, 0);
        // Making way for a run is no failure and forgets none.
        let yielded = next.yielded(late);
        assert_eq!((yielded.next_at - late, yielded.failures), (600, next.failures));
    }
}
