//! The limit of a run on the units that are at work at once, which it shares with work outside of its owner.
use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Default)]
pub(super) struct Permits {
    limit: Option<Arc<Semaphore>>,
    /// One for each unit that a peer has.
    used: Vec<OwnedSemaphorePermit>,
    /// For the next unit. Nobody keeps it beyond a deal, since others could use it.
    spare: Option<OwnedSemaphorePermit>,
    /// A unit could go out if the limit allowed it.
    short: bool,
    /// Somebody waits for a permit on behalf of this run.
    waiting: bool,
}

impl Permits {
    pub fn limit(&mut self, limit: Arc<Semaphore>) {
        self.limit = Some(limit);
    }

    /// Get a permit for one more unit, if there is a limit. Returns false if that is reached.
    pub fn obtain(&mut self) -> bool {
        let Some(limit) = self.limit.as_ref().filter(|_| self.spare.is_none()) else { return true };
        self.spare = limit.clone().try_acquire_owned().ok();
        self.short = self.spare.is_none();
        !self.short
    }

    /// Use what `obtain` got.
    pub fn use_spare(&mut self) {
        self.used.extend(self.spare.take());
    }

    pub fn put_back(&mut self) {
        self.spare = None;
    }

    /// Give back what more than `units` at work have.
    pub fn shrink(&mut self, units: usize) {
        self.used.truncate(units);
    }

    /// The limit to wait for, if a unit needs that and nobody does so yet. `arrived` has to follow.
    pub fn wait(&mut self) -> Option<Arc<Semaphore>> {
        if !std::mem::take(&mut self.short) || std::mem::replace(&mut self.waiting, true) {
            return None;
        }
        self.limit.clone()
    }

    pub fn arrived(&mut self, permit: Option<OwnedSemaphorePermit>) {
        (self.waiting, self.spare) = (false, permit);
    }
}
