//! Bounded flow control. `CreditWindow` decides, `SharedWindow` lets tasks wait for it.
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use serde::{Deserialize, Serialize};
use tl_core::{Result, invalid, runtime};
use tokio::sync::Notify;

/// Wait until `ready` returns a value, asking again after every `notify_waiters`. The task registers before
/// it asks, so a change made in between still wakes it.
pub(crate) async fn until<T>(changed: &Notify, mut ready: impl FnMut() -> Option<T>) -> T {
    let mut notified = pin!(changed.notified());
    loop {
        notified.as_mut().enable();
        if let Some(value) = ready() {
            return value;
        }
        notified.as_mut().await;
        notified.set(changed.notified());
    }
}

/// A number of frames and their payload bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Credit {
    pub frames: u64,
    pub bytes: u64,
}

impl Credit {
    pub(crate) fn add(&mut self, other: Self) {
        self.frames += other.frames;
        self.bytes += other.bytes;
    }

    fn fits(self, limit: Self) -> bool {
        self.frames <= limit.frames && self.bytes <= limit.bytes
    }
}

/// Frames and bytes in flight in one direction, never more than `limit`. No I/O and no waiting.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreditWindow {
    limit: Credit,
    used: Credit,
}

impl CreditWindow {
    pub fn new(limit: Credit) -> Result<Self> {
        if limit.frames == 0 || limit.bytes == 0 {
            return Err(invalid("a credit window needs at least one frame and one byte"));
        }
        Ok(Self { limit, used: Credit::default() })
    }

    pub fn limit(&self) -> Credit {
        self.limit
    }

    pub fn used(&self) -> Credit {
        self.used
    }

    /// What one frame of `bytes` takes. A frame larger than the window takes all of its bytes, so it
    /// waits for an empty window and travels alone.
    pub fn cost(&self, bytes: u64) -> Credit {
        Credit { frames: 1, bytes: bytes.min(self.limit.bytes) }
    }

    /// Spend `credit`, or change nothing and return `false`.
    pub fn take(&mut self, credit: Credit) -> bool {
        let Self { limit, used } = *self;
        // Compare with what is left: a peer may claim sizes whose sum overflows.
        let left = Credit { frames: limit.frames - used.frames, bytes: limit.bytes - used.bytes };
        let fits = credit.fits(left);
        if fits {
            self.used.add(credit);
        }
        fits
    }

    /// Return spent credit. Returning more than was spent is a protocol violation.
    pub fn give(&mut self, credit: Credit) -> Result<()> {
        if !credit.fits(self.used) {
            return Err(runtime("more credit returned than was spent"));
        }
        self.used.frames -= credit.frames;
        self.used.bytes -= credit.bytes;
        Ok(())
    }
}

/// A window whose sender and receiver live in this process.
pub(crate) struct SharedWindow {
    window: Mutex<CreditWindow>,
    returned: Notify,
    open: AtomicBool,
}

impl SharedWindow {
    pub fn new(limit: Credit) -> Result<Self> {
        let window = Mutex::new(CreditWindow::new(limit)?);
        Ok(Self { window, returned: Notify::new(), open: AtomicBool::new(false) })
    }

    /// Stop holding senders back, because the carrier is gone and sending will fail.
    pub fn open(&self) {
        self.open.store(true, Ordering::Release);
        self.returned.notify_waiters();
    }

    /// Wait for room for one frame of `bytes`.
    pub async fn take(self: &Arc<Self>, bytes: u64) -> CreditLease {
        let credit = until(&self.returned, || {
            let mut window = self.window.lock().unwrap_or_else(PoisonError::into_inner);
            let cost = window.cost(bytes);
            let open = || self.open.load(Ordering::Acquire).then(Credit::default);
            if window.take(cost) { Some(cost) } else { open() }
        });
        CreditLease { credit: credit.await, window: self.clone() }
    }

    pub fn give(&self, credit: Credit) -> Result<()> {
        self.window.lock().unwrap_or_else(PoisonError::into_inner).give(credit)?;
        self.returned.notify_waiters();
        Ok(())
    }
}

/// Credit that a frame took. Dropping the lease returns it, whatever became of the frame.
pub(crate) struct CreditLease {
    window: Arc<SharedWindow>,
    credit: Credit,
}

impl CreditLease {
    pub fn credit(&self) -> Credit {
        self.credit
    }

    /// The frame left this process. From now on its receiver returns the credit.
    pub fn commit(mut self) {
        self.credit = Credit::default();
    }
}

impl Drop for CreditLease {
    fn drop(&mut self) {
        // Fails only if the receiver already returned credit that it never got.
        let _ = self.window.give(self.credit);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_change_between_the_check_and_the_wait_is_seen() {
        let (changed, mut asked) = (Notify::new(), 0);
        let wait = until(&changed, || {
            asked += 1;
            // The change arrives after the state was read and before the task waits.
            changed.notify_waiters();
            (asked == 3).then_some(())
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), wait).await.expect("a lost wakeup");
    }

    #[tokio::test]
    async fn a_dropped_lease_returns_its_credit_and_a_committed_one_does_not() {
        let window = Arc::new(SharedWindow::new(one(10)).unwrap());
        let used = || window.window.lock().unwrap().used();
        drop(window.take(7).await);
        assert_eq!(used(), Credit::default());
        let lease = window.take(7).await;
        {
            let mut waiting = pin!(window.take(1));
            assert!(futures_now(waiting.as_mut()).await.is_none(), "the only slot is taken");
        }
        lease.commit();
        assert_eq!(used(), one(7));
        window.open();
        drop(window.take(5).await);
        assert_eq!(used(), one(7), "a closed carrier lends no credit");
    }

    /// The result of `future` if it is ready at once.
    async fn futures_now<T>(future: std::pin::Pin<&mut impl Future<Output = T>>) -> Option<T> {
        let mut future = Some(future);
        std::future::poll_fn(|cx| {
            let polled = future.take().expect("polled once").poll(cx);
            std::task::Poll::Ready(match polled {
                std::task::Poll::Ready(value) => Some(value),
                std::task::Poll::Pending => None,
            })
        })
        .await
    }

    fn window(frames: u64, bytes: u64) -> CreditWindow {
        CreditWindow::new(Credit { frames, bytes }).unwrap()
    }

    fn one(bytes: u64) -> Credit {
        Credit { frames: 1, bytes }
    }

    #[test]
    fn both_bounds_are_exact() {
        let mut w = window(2, 10);
        assert!(w.take(one(10)), "the last byte is usable");
        assert!(!w.take(one(1)));
        assert!(w.take(one(0)), "an empty frame needs no bytes");
        assert!(!w.take(one(0)), "but it needs a slot");
        assert_eq!(w.used(), Credit { frames: 2, bytes: 10 });
        w.give(one(10)).unwrap();
        assert!(!w.take(one(11)) && w.take(one(10)));
        assert!(CreditWindow::new(Credit { frames: 0, bytes: 1 }).is_err());
        assert!(CreditWindow::new(Credit { frames: 1, bytes: 0 }).is_err());
    }

    #[test]
    fn a_window_of_one_frame_alternates() {
        let mut w = window(1, 1 << 20);
        for _ in 0..3 {
            assert!(w.take(one(5)));
            assert!(!w.take(one(5)));
            w.give(one(5)).unwrap();
        }
    }

    #[test]
    fn an_oversized_frame_travels_alone() {
        let mut w = window(4, 100);
        let cost = w.cost(1_000);
        assert_eq!(cost, one(100));
        assert!(w.take(one(1)) && !w.take(cost));
        w.give(one(1)).unwrap();
        assert!(w.take(cost) && !w.take(one(1)));
    }

    #[test]
    fn forged_credit_is_rejected_without_effect() {
        let mut w = window(4, 100);
        assert!(w.take(one(60)));
        assert!(!w.take(Credit { frames: 1, bytes: u64::MAX }), "no overflow");
        for forged in [one(61), Credit { frames: 2, bytes: 1 }, Credit { frames: u64::MAX, bytes: 0 }] {
            assert!(w.give(forged).is_err());
            assert_eq!(w.used(), one(60));
        }
    }

    #[test]
    fn both_directions_conserve_credit() {
        // Each direction has its own window. Whatever the interleaving, what is used equals what is in flight.
        let mut windows = [window(8, 4_096), window(3, 1_000)];
        let mut flying = [Vec::new(), Vec::new()];
        let mut state = 7_u64;
        for _ in 0..20_000 {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            let (way, bytes) = ((state >> 60 & 1) as usize, state >> 33 & 1_023);
            if state >> 61 & 1 == 0 {
                if windows[way].take(one(bytes)) {
                    flying[way].push(bytes);
                }
            } else if !flying[way].is_empty() {
                let at = (state >> 40) as usize % flying[way].len();
                windows[way].give(one(flying[way].swap_remove(at))).unwrap();
            }
            for (window, flying) in windows.iter().zip(&flying) {
                let sum = Credit { frames: flying.len() as u64, bytes: flying.iter().sum() };
                assert_eq!(window.used(), sum);
                assert!(sum.fits(window.limit()));
            }
        }
        for (window, flying) in windows.iter_mut().zip(flying) {
            flying.into_iter().for_each(|bytes| window.give(one(bytes)).unwrap());
            assert_eq!(window.used(), Credit::default());
        }
    }
}
