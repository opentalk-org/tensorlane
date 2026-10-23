//! The node's memory for buffered batches (design §7): one budget that every edge, live log
//! and reorder buffer of the node runtime draws from.
//!
//! - **Floors.** A holder always keeps its next [`FLOOR_BATCHES`] batches in memory,
//!   whatever their size. Floor bytes count against the budget but are never refused, so a
//!   batch can always move.
//! - **Above the floor** a holder takes bytes while the budget has room; consumed batches
//!   give theirs back, so idle holders hold nothing.
//! - **Pressure.** When a take does not fit, the holders with the most buffered seconds
//!   (spillable bytes over their read rate) are asked to spill their tails until use is back
//!   under [`LOW_WATERMARK`] of the limit. A holder that cannot spill (a `store=False` edge)
//!   waits for room instead. When floors alone exceed the limit, spilling holders spill
//!   their floors too, down to the batch at their head.
//!
//! Accounting is atomic; holders are only scanned under pressure.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Instant;

use tokio::sync::Notify;

/// Batches each holder keeps in memory whatever their size.
pub const FLOOR_BATCHES: usize = 4;
/// Spilling under pressure goes on until use is this share of the limit.
pub const LOW_WATERMARK: f64 = 0.9;

/// The node's budget. Clones share it.
#[derive(Clone)]
pub struct Budget(Arc<Shared>);

struct Shared {
    limit: AtomicUsize,
    used: AtomicUsize,
    /// Floor bytes of all holders, part of `used`.
    floors: AtomicUsize,
    holders: Mutex<Vec<Weak<State>>>,
    /// Signalled whenever bytes are given back or the limit grows.
    room: Notify,
}

struct State {
    floor: AtomicUsize,
    spillable: AtomicUsize,
    /// Bytes read from this holder, for its read rate.
    read: AtomicU64,
    born: Instant,
    /// Whether it can spill (stored edges, live logs, reorder buffers).
    spills: bool,
    /// Bytes it is asked to spill; floors included when `deep` is set.
    wanted: AtomicUsize,
    deep: std::sync::atomic::AtomicBool,
    asked: Notify,
}

/// What one edge, live log or reorder buffer holds of the budget.
pub struct Holder {
    state: Arc<State>,
    budget: Budget,
}

impl Budget {
    pub fn new(limit: usize) -> Budget {
        Budget(Arc::new(Shared {
            limit: AtomicUsize::new(limit),
            used: AtomicUsize::new(0),
            floors: AtomicUsize::new(0),
            holders: Mutex::new(Vec::new()),
            room: Notify::new(),
        }))
    }

    pub fn limit(&self) -> usize {
        self.0.limit.load(Ordering::Relaxed)
    }

    pub fn used(&self) -> usize {
        self.0.used.load(Ordering::Relaxed)
    }

    /// A new limit (workers started or stopped, memory pressure): a lower one makes holders
    /// spill, a higher one wakes waiting senders.
    pub fn set_limit(&self, limit: usize) {
        let old = self.0.limit.swap(limit, Ordering::Relaxed);
        if limit > old {
            self.0.room.notify_waiters();
        } else {
            self.relieve(0);
        }
    }

    /// A holder that spills under pressure (`spills`) or waits for room.
    pub fn holder(&self, spills: bool) -> Holder {
        let state = Arc::new(State {
            floor: AtomicUsize::new(0),
            spillable: AtomicUsize::new(0),
            read: AtomicU64::new(0),
            born: Instant::now(),
            spills,
            wanted: AtomicUsize::new(0),
            deep: std::sync::atomic::AtomicBool::new(false),
            asked: Notify::new(),
        });
        let mut hs = self.0.holders.lock().unwrap();
        hs.retain(|h| h.strong_count() > 0);
        hs.push(Arc::downgrade(&state));
        Holder {
            state,
            budget: self.clone(),
        }
    }

    /// Ask spilling holders to free enough that `extra` more bytes fit under the low
    /// watermark: those with the most buffered seconds first, floors only when spillable
    /// bytes are not enough.
    fn relieve(&self, extra: usize) {
        let limit = self.limit();
        let target = (limit as f64 * LOW_WATERMARK) as usize;
        let used = self.used() + extra;
        if used <= limit {
            return;
        }
        let mut need = used - target;
        let holders: Vec<Arc<State>> = {
            let mut hs = self.0.holders.lock().unwrap();
            hs.retain(|h| h.strong_count() > 0);
            hs.iter()
                .filter_map(Weak::upgrade)
                .filter(|h| h.spills)
                .collect()
        };
        let mut order: Vec<(f64, Arc<State>)> = holders
            .into_iter()
            .map(|h| {
                let secs = h.born.elapsed().as_secs_f64().max(1e-3);
                let rate = h.read.load(Ordering::Relaxed) as f64 / secs;
                let buffered = h.spillable.load(Ordering::Relaxed) as f64 / rate.max(1.0);
                (buffered, h)
            })
            .collect();
        order.sort_by(|a, b| b.0.total_cmp(&a.0));
        for (_, h) in &order {
            if need == 0 {
                break;
            }
            let free = h
                .spillable
                .load(Ordering::Relaxed)
                .saturating_sub(h.wanted.load(Ordering::Relaxed));
            let take = free.min(need);
            if take > 0 {
                h.wanted.fetch_add(take, Ordering::Relaxed);
                h.asked.notify_one();
                need -= take;
            }
        }
        if need > 0 && self.0.floors.load(Ordering::Relaxed) > target {
            for (_, h) in &order {
                if h.floor.load(Ordering::Relaxed) > 0 {
                    h.deep.store(true, Ordering::Relaxed);
                    h.wanted.fetch_add(need, Ordering::Relaxed);
                    h.asked.notify_one();
                }
            }
        }
    }
}

impl Holder {
    /// Bytes of a batch within the holder's floor: always granted.
    pub fn take_floor(&self, bytes: usize) {
        self.state.floor.fetch_add(bytes, Ordering::Relaxed);
        self.budget.0.floors.fetch_add(bytes, Ordering::Relaxed);
        let used = self.budget.0.used.fetch_add(bytes, Ordering::Relaxed) + bytes;
        if used > self.budget.limit() {
            self.budget.relieve(0);
        }
    }

    /// Bytes of a batch above the floor: granted when they fit; otherwise spilling holders
    /// are asked to make room and `false` comes back.
    pub fn try_take(&self, bytes: usize) -> bool {
        let shared = &self.budget.0;
        let limit = self.budget.limit();
        let mut used = shared.used.load(Ordering::Relaxed);
        loop {
            if used + bytes > limit {
                self.budget.relieve(bytes);
                return false;
            }
            match shared.used.compare_exchange_weak(
                used,
                used + bytes,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(now) => used = now,
            }
        }
        self.state.spillable.fetch_add(bytes, Ordering::Relaxed);
        true
    }

    /// Bytes above the floor, granted whatever the budget holds (a stored edge does not
    /// make its sender wait on disk: its spiller catches up). Spilling is asked for at once.
    pub fn take_over(&self, bytes: usize) {
        self.budget.0.used.fetch_add(bytes, Ordering::Relaxed);
        self.state.spillable.fetch_add(bytes, Ordering::Relaxed);
        self.budget.relieve(0);
    }

    /// Bytes no longer held: a batch read or spilled. `floor`: whether they were floor bytes.
    pub fn release(&self, bytes: usize, floor: bool) {
        let s = &self.state;
        if floor {
            s.floor.fetch_sub(bytes, Ordering::Relaxed);
            self.budget.0.floors.fetch_sub(bytes, Ordering::Relaxed);
        } else {
            s.spillable.fetch_sub(bytes, Ordering::Relaxed);
        }
        self.budget.0.used.fetch_sub(bytes, Ordering::Relaxed);
        self.budget.0.room.notify_waiters();
    }

    /// A floor batch moving above the floor (the head moved on) or back.
    pub fn move_to_floor(&self, bytes: usize, to_floor: bool) {
        let s = &self.state;
        if to_floor {
            s.spillable.fetch_sub(bytes, Ordering::Relaxed);
            s.floor.fetch_add(bytes, Ordering::Relaxed);
            self.budget.0.floors.fetch_add(bytes, Ordering::Relaxed);
        } else {
            s.floor.fetch_sub(bytes, Ordering::Relaxed);
            self.budget.0.floors.fetch_sub(bytes, Ordering::Relaxed);
            s.spillable.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    /// Bytes a reader took, for this holder's read rate.
    pub fn record_read(&self, bytes: usize) {
        self.state.read.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// Bytes this holder is asked to spill, and whether its floor (except its head) goes too.
    pub fn wanted(&self) -> (usize, bool) {
        (
            self.state.wanted.load(Ordering::Relaxed),
            self.state.deep.load(Ordering::Relaxed),
        )
    }

    /// `bytes` were spilled for the request (or the request is void: nothing left to spill).
    pub fn spilled(&self, bytes: usize) {
        let w = &self.state.wanted;
        let mut cur = w.load(Ordering::Relaxed);
        loop {
            let next = cur.saturating_sub(bytes);
            match w.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(now) => cur = now,
            }
        }
        if w.load(Ordering::Relaxed) == 0 {
            self.state.deep.store(false, Ordering::Relaxed);
        }
    }

    /// Wait until this holder is asked to spill.
    pub async fn asked(&self) {
        if self.state.wanted.load(Ordering::Relaxed) > 0 {
            return;
        }
        self.state.asked.notified().await;
    }

    /// Wait until bytes are given back or the limit grows (a waiting `store=False` sender).
    pub async fn room(&self) {
        self.budget.0.room.notified().await;
    }

    /// The registration future for `room`, made before checking the budget so that a
    /// release in between is not missed.
    pub fn room_notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.budget.0.room.notified()
    }

    /// Whether floors alone exceed the limit: a `store=False` edge then keeps one batch.
    pub fn floors_over(&self) -> bool {
        self.budget.0.floors.load(Ordering::Relaxed) > self.budget.limit()
    }

    pub fn budget(&self) -> &Budget {
        &self.budget
    }
}

impl Drop for Holder {
    fn drop(&mut self) {
        let s = &self.state;
        let floor = s.floor.swap(0, Ordering::Relaxed);
        let spillable = s.spillable.swap(0, Ordering::Relaxed);
        self.budget.0.floors.fetch_sub(floor, Ordering::Relaxed);
        self.budget
            .0
            .used
            .fetch_sub(floor + spillable, Ordering::Relaxed);
        self.budget.0.room.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floors_are_granted_and_takes_above_them_fit_the_limit() {
        let b = Budget::new(1000);
        let h = b.holder(true);
        h.take_floor(800);
        h.take_floor(800);
        assert_eq!(b.used(), 1600, "floors are never refused");
        assert!(!h.try_take(1));
        h.release(800, true);
        h.release(800, true);
        assert!(h.try_take(900));
        assert!(!h.try_take(200));
        h.release(900, false);
        assert_eq!(b.used(), 0);
    }

    #[test]
    fn pressure_asks_the_holder_with_the_most_buffered_seconds() {
        let b = Budget::new(1000);
        let (fast, slow) = (b.holder(true), b.holder(true));
        assert!(fast.try_take(400) && slow.try_take(400));
        fast.record_read(1_000_000);
        let waiting = b.holder(false);
        assert!(!waiting.try_take(300));
        // 400 + 400 + 300 over a 900-byte low watermark: 200 must go, from the slow reader.
        assert_eq!(slow.wanted(), (200, false));
        assert_eq!(fast.wanted(), (0, false));
        slow.release(200, false);
        slow.spilled(200);
        assert_eq!(slow.wanted().0, 0);
        assert!(waiting.try_take(300), "room was made");
    }

    #[test]
    fn floors_over_the_limit_ask_spilling_floors_and_a_lower_limit_spills() {
        let b = Budget::new(1000);
        let stored = b.holder(true);
        stored.take_floor(2000);
        assert!(stored.wanted().1, "its floor goes too, down to its head");
        assert!(stored.floors_over());
        let b2 = Budget::new(1000);
        let h = b2.holder(true);
        assert!(h.try_take(800));
        b2.set_limit(500);
        assert!(h.wanted().0 >= 350);
    }

    #[test]
    fn dropping_a_holder_gives_its_bytes_back() {
        let b = Budget::new(100);
        {
            let h = b.holder(true);
            h.take_floor(60);
            assert!(h.try_take(40));
        }
        assert_eq!(b.used(), 0);
    }
}
