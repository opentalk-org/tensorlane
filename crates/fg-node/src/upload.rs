//! The upload window, which is also the outbox (core-model §3, S23).
//!
//! A file holds its bytes of the node-wide window from before its write until the coordinator acks
//! the part that published it, so the window bounds both uploads and unacked parts with no second
//! queue. When a file does not fit, the pending part asks for a round `now`, whose ack frees room.
//! A gen's file ids come from its id blocks: the lease grants the first, acks refill.
//!
//! Every wait here (window room, id refills, acks) is on the coordinator, so the outbox clocks it:
//! `stalled` resolves once a wait has gone a deadline with no ack, and the engine then fails the
//! lease (a lost coordinator never hangs a lease).

use fg_model::ids::FileId;
use fg_model::wire::Round;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

/// The node-wide upload window; clones share it.
#[derive(Clone)]
pub struct Window {
    bytes: Arc<Semaphore>,
    budget: u32,
}

/// Bytes of the window, held until the part that holds them is acked.
pub struct Held(#[allow(dead_code)] OwnedSemaphorePermit);

impl Window {
    /// `budget` bytes, at most 4 GiB; nodes size it with `fg_store::objstore::window`.
    pub fn new(budget: u64) -> Window {
        let budget = u32::try_from(budget).unwrap_or(u32::MAX);
        Window { bytes: Arc::new(Semaphore::new(budget as usize)), budget }
    }

    /// A file over the whole window holds all of it.
    fn clamp(&self, bytes: u64) -> u32 {
        u32::try_from(bytes).unwrap_or(u32::MAX).min(self.budget)
    }

    pub fn try_hold(&self, bytes: u64) -> Option<Held> {
        self.bytes.clone().try_acquire_many_owned(self.clamp(bytes)).ok().map(Held)
    }

    pub async fn hold(&self, bytes: u64) -> Held {
        let permit = self.bytes.clone().acquire_many_owned(self.clamp(bytes)).await;
        Held(permit.expect("the window never closes"))
    }
}

/// One publish stream's share: the bytes each sent part holds, its file ids and its acks.
pub struct Outbox {
    window: Window,
    state: Mutex<State>,
    acked: Notify,
}

#[derive(Default)]
struct State {
    held: BTreeMap<u64, Vec<Held>>,
    ids: VecDeque<Range<u64>>,
    acked: u64,
    /// A file waited for room since the last part was sent.
    full: bool,
    /// Waits on the coordinator in progress, and since when they have had no ack.
    waits: usize,
    since: Option<Instant>,
}

/// One wait on the coordinator; it ends when dropped, so a cancelled wait ends too.
struct Wait<'a>(&'a Outbox);

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        let mut s = self.0.state();
        s.waits -= 1;
        if s.waits == 0 {
            s.since = None;
        }
    }
}

impl Outbox {
    pub fn new(window: Window, ids: Range<u64>) -> Arc<Outbox> {
        let state = State { ids: VecDeque::from([ids]), ..State::default() };
        Arc::new(Outbox { window, state: Mutex::new(state), acked: Notify::new() })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Holds `bytes` for a file; when they do not fit, `round` asks for `Now` until a part is sent.
    pub fn try_hold(&self, bytes: u64) -> Option<Held> {
        let held = self.window.try_hold(bytes);
        self.state().full |= held.is_none();
        held
    }

    pub async fn hold(&self, bytes: u64) -> Held {
        let _wait = self.wait();
        self.window.hold(bytes).await
    }

    /// Runs `send` as a wait on the coordinator: a send blocked on credit counts toward the
    /// deadline, and its credit is progress, like an ack.
    pub async fn waiting<T>(&self, send: impl Future<Output = T>) -> T {
        let wait = self.wait();
        let done = send.await;
        self.progress();
        drop(wait);
        done
    }

    /// The coordinator answered: waits in progress start their clock again.
    fn progress(&self) {
        let mut s = self.state();
        if s.waits > 0 {
            s.since = Some(Instant::now());
        }
    }

    fn wait(&self) -> Wait<'_> {
        let mut s = self.state();
        s.waits += 1;
        s.since.get_or_insert_with(Instant::now);
        Wait(self)
    }

    /// Resolves once a wait has gone `deadline` with no ack: the coordinator is lost.
    pub async fn stalled(&self, deadline: Duration) {
        loop {
            let since = self.state().since;
            match since.map(|t| deadline.saturating_sub(t.elapsed())) {
                Some(left) if left.is_zero() => return,
                Some(left) => tokio::time::sleep(left).await,
                None => tokio::time::sleep(deadline).await,
            }
        }
    }

    /// When the next part wants its round.
    pub fn round(&self) -> Round {
        match self.state().full {
            true => Round::Now,
            false => Round::Interval,
        }
    }

    /// Part `seq` was sent holding `held`.
    pub fn sent(&self, seq: u64, held: Vec<Held>) {
        let mut s = self.state();
        s.held.insert(seq, held);
        s.full = false;
    }

    /// The coordinator committed parts up to `seq` and granted `ids`.
    pub fn ack(&self, seq: u64, ids: Range<u64>) {
        let mut s = self.state();
        let rest = s.held.split_off(&(seq + 1));
        drop(std::mem::replace(&mut s.held, rest));
        s.acked = s.acked.max(seq);
        if s.waits > 0 {
            s.since = Some(Instant::now());
        }
        if !ids.is_empty() {
            s.ids.push_back(ids);
        }
        drop(s);
        self.acked.notify_waiters();
    }

    pub fn acked(&self) -> u64 {
        self.state().acked
    }

    /// Waits until parts up to `seq` are committed.
    pub async fn settled(&self, seq: u64) {
        let _wait = self.wait();
        loop {
            let acked = self.acked.notified();
            if self.acked() >= seq {
                return;
            }
            acked.await;
        }
    }

    pub fn try_id(&self) -> Option<FileId> {
        let mut s = self.state();
        while let Some(block) = s.ids.front_mut() {
            if let Some(id) = block.next() {
                return Some(FileId(id));
            }
            s.ids.pop_front();
        }
        None
    }

    /// The next file id, waiting for a refill once the blocks are used up.
    pub async fn id(&self) -> FileId {
        let _wait = self.wait();
        loop {
            let refilled = self.acked.notified();
            if let Some(id) = self.try_id() {
                return id;
            }
            refilled.await;
        }
    }
}

#[cfg(test)]
#[path = "tests/upload.rs"]
mod tests;
