//! How many chains may run at once, which can change while they do.
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tl_core::{Error, Result};
use tokio::sync::Notify;

/// When an owner may ask again whether a closed node takes work.
const RETRY_MS: u64 = 1000;

struct State {
    limit: usize,
    inside: usize,
    closed: bool,
}

struct Shared {
    state: Mutex<State>,
    changed: Notify,
}

#[derive(Clone)]
pub(crate) struct Gate(Arc<Shared>);

/// Somebody inside. Leaves when this is dropped.
pub(crate) struct Place(Arc<Shared>);

impl Drop for Place {
    fn drop(&mut self) {
        self.0.state().inside -= 1;
        self.0.changed.notify_waiters();
    }
}

impl Default for Gate {
    fn default() -> Self {
        let state = State { limit: usize::MAX, inside: 0, closed: false };
        Self(Arc::new(Shared { state: Mutex::new(state), changed: Notify::new() }))
    }
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn wait<T>(&self, mut ready: impl FnMut(&mut State) -> Option<T>) -> T {
        loop {
            let mut changed = std::pin::pin!(self.changed.notified());
            // Before the check, so that no change is missed after it.
            changed.as_mut().enable();
            if let Some(done) = ready(&mut self.state()) {
                return done;
            }
            changed.await;
        }
    }
}

impl Gate {
    /// Wait for a place. Fails once the gate is closed, also for those who already wait.
    pub async fn enter(&self) -> Result<Place> {
        let open = self.0.wait(|state| match state {
            State { closed: true, .. } => Some(false),
            State { limit, inside, .. } if *inside < *limit => {
                *inside += 1;
                Some(true)
            }
            _ => None,
        });
        if open.await { Ok(Place(self.0.clone())) } else { Err(Error::RateLimited(RETRY_MS)) }
    }

    /// Whoever is inside may stay.
    pub fn limit(&self, limit: usize) {
        self.0.state().limit = limit;
        self.0.changed.notify_waiters();
    }

    /// Let nobody in any more.
    pub fn close(&self) {
        self.0.state().closed = true;
        self.0.changed.notify_waiters();
    }

    pub fn is_open(&self) -> bool {
        let state = self.0.state();
        !state.closed && state.limit > 0
    }

    /// Wait until everybody has left.
    pub async fn emptied(&self) {
        self.0.wait(|state| (state.inside == 0).then_some(())).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;

    #[tokio::test]
    async fn the_limit_applies_to_whoever_comes_next() {
        let gate = Gate::default();
        gate.limit(1);
        let first = gate.enter().await.unwrap();
        let mut second = Box::pin(gate.enter());
        assert!((&mut second).now_or_never().is_none());
        gate.limit(2);
        let second = second.await.unwrap();
        let mut empty = Box::pin(gate.emptied());
        assert!((&mut empty).now_or_never().is_none());
        drop((first, second));
        empty.await;
    }

    #[tokio::test]
    async fn a_closed_gate_turns_away_those_who_wait() {
        let gate = Gate::default();
        gate.limit(1);
        let _first = gate.enter().await.unwrap();
        let mut second = Box::pin(gate.enter());
        assert!((&mut second).now_or_never().is_none());
        gate.close();
        assert!(matches!(second.await, Err(Error::RateLimited(_))));
        assert!(gate.enter().await.is_err() && !gate.is_open());
    }
}
