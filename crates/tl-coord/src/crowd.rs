//! Who waits for a worker slot. An actor session keeps its slot between two
//! calls, also when its caller never returns, so it makes room when it is idle.
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;

/// How long a session may be idle before a waiting job outranks it.
const IDLE: Duration = Duration::from_millis(if cfg!(test) { 100 } else { 5000 });

#[derive(Default)]
struct State {
    waiting: usize,
    closing: bool,
}

#[derive(Clone)]
pub struct Crowd(Arc<watch::Sender<State>>);

impl Default for Crowd {
    fn default() -> Self {
        Self(Arc::new(watch::Sender::new(State::default())))
    }
}

struct Waiting<'a>(&'a Crowd);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.0.send_modify(|state| state.waiting -= 1);
    }
}

impl Crowd {
    /// Wait for a slot. One that is free at once troubles nobody.
    pub async fn wait<T>(&self, slot: impl Future<Output = T>) -> T {
        let mut slot = std::pin::pin!(slot);
        tokio::select! {
            biased;
            slot = &mut slot => return slot,
            () = std::future::ready(()) => {}
        }
        self.0.send_modify(|state| state.waiting += 1);
        let _waiting = Waiting(self);
        slot.await
    }

    /// The owner stops: idle sessions end now.
    pub fn close(&self) {
        self.0.send_modify(|state| state.closing = true);
    }

    /// Resolves once the caller, idle from now on, should make room.
    pub async fn wanted(&self) {
        let mut state = self.0.subscribe();
        // The sender lives in `self`, so neither wait can fail.
        let _ = tokio::time::timeout(IDLE, state.wait_for(|state| state.closing)).await;
        let _ = state.wait_for(|state| state.closing || state.waiting > 0).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_idle_session_makes_room_only_when_a_job_waits() {
        let crowd = Crowd::default();
        crowd.wait(async {}).await;
        let long = IDLE * 3;
        assert!(tokio::time::timeout(long, crowd.wanted()).await.is_err());
        let started = tokio::time::Instant::now();
        tokio::select! {
            () = crowd.wait(std::future::pending()) => unreachable!(),
            () = crowd.wanted() => assert!(started.elapsed() >= IDLE),
        }
        assert!(tokio::time::timeout(long, crowd.wanted()).await.is_err());
        crowd.close();
        let started = tokio::time::Instant::now();
        crowd.wanted().await;
        assert!(started.elapsed() < IDLE);
    }
}
