//! Node-local single-flight for value reuse (docs/requirements.md: "Reuse
//! equal values within a run once per node"). When concurrent pages of one
//! node miss on the same (scope, operation, key), one page leads and computes;
//! the others wait and reuse its verified result row.
//!
//! Bounded-wait rule: a follower waits only until the leader's current page
//! ends. The leader resolves or releases every claim when its page settles,
//! and dropping a claim (error, cancellation, panic) releases it. A released
//! or valueless flight sends each follower back to compute the key itself.
//! Followers wait before claiming anything and a leader never waits, so no
//! cycle of waits can form. There is no timer: the leader's page is the bound.
use arrow_array::RecordBatch;
use std::{
    collections::HashMap,
    future::poll_fn,
    sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError},
    task::{Poll, Waker},
};

type Group = HashMap<Box<[u8]>, Arc<Flight>>;

/// One process hosts one node, so the process-wide registry is node-local.
/// Groups are scoped by the value index (its store) and the operation key.
pub(super) static NODE: LazyLock<Arc<Flights>> = LazyLock::new(Arc::default);

#[derive(Default)]
pub(super) struct Flights {
    groups: Mutex<HashMap<String, Group>>,
}

#[derive(Default)]
pub(super) struct Flight {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// `Some` once settled: the leader's row, or `None` when released.
    done: Option<Option<RecordBatch>>,
    waiters: Vec<Waker>,
}

/// The leader's obligation. Dropping it unresolved releases its followers.
pub(super) struct Claim {
    flights: Arc<Flights>,
    group: String,
    key: Box<[u8]>,
    flight: Arc<Flight>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Every critical section leaves consistent state, so poison is benign.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Flights {
    /// A flight some other page currently leads for this key.
    pub(super) fn running(&self, group: &str, key: &[u8]) -> Option<Arc<Flight>> {
        lock(&self.groups).get(group)?.get(key).cloned()
    }

    /// Lead this key unless another page already does.
    pub(super) fn claim(self: &Arc<Self>, group: &str, key: &[u8]) -> Option<Claim> {
        let mut groups = lock(&self.groups);
        let flights = groups.entry(group.to_owned()).or_default();
        if flights.contains_key(key) {
            return None;
        }
        let flight = Arc::new(Flight::default());
        flights.insert(key.into(), flight.clone());
        Some(Claim { flights: self.clone(), group: group.to_owned(), key: key.into(), flight })
    }

    fn remove(&self, group: &str, key: &[u8], flight: &Arc<Flight>) {
        let mut groups = lock(&self.groups);
        if let Some(flights) = groups.get_mut(group) {
            if flights.get(key).is_some_and(|f| Arc::ptr_eq(f, flight)) {
                flights.remove(key);
            }
            if flights.is_empty() {
                groups.remove(group);
            }
        }
    }
}

impl Flight {
    /// The leader's verified row, or `None` when the follower must compute.
    pub(super) async fn wait(&self) -> Option<RecordBatch> {
        poll_fn(|cx| {
            let mut state = lock(&self.state);
            if let Some(done) = &state.done {
                return Poll::Ready(done.clone());
            }
            if !state.waiters.iter().any(|w| w.will_wake(cx.waker())) {
                state.waiters.push(cx.waker().clone());
            }
            Poll::Pending
        })
        .await
    }

    fn settle(&self, value: Option<RecordBatch>) {
        let waiters = {
            let mut state = lock(&self.state);
            if state.done.is_some() {
                return;
            }
            state.done = Some(value);
            std::mem::take(&mut state.waiters)
        };
        waiters.into_iter().for_each(Waker::wake);
    }
}

impl Claim {
    pub(super) fn key(&self) -> &[u8] {
        &self.key
    }

    /// Publish the leader's verified row, or release followers with `None`.
    pub(super) fn resolve(self, value: Option<RecordBatch>) {
        self.flight.settle(value);
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        // Unregister first so a late arrival claims afresh instead of
        // following a settled flight.
        self.flights.remove(&self.group, &self.key, &self.flight);
        self.flight.settle(None);
    }
}

impl super::Reuse {
    /// After the probe: wait for keys another page leads, holding no claim,
    /// then lead this page's remaining misses. Claims settle in `settle`.
    /// Returns the time spent waiting.
    pub(super) async fn follow(
        &mut self,
        keys: &[Box<[u8]>],
        hits: &mut [Option<RecordBatch>],
        batches: &super::Slots,
        inputs: &impl crate::Streams,
    ) -> tl_core::Result<std::time::Duration> {
        let none = std::time::Duration::ZERO;
        let scope = inputs.value_index().and_then(|index| index.flight_scope());
        let (Some(flights), Some(scope)) = (self.flights.clone(), scope) else { return Ok(none) };
        let Some(op_key) = self.effective_op_hash(batches)? else { return Ok(none) };
        let group = format!("{scope}\n{op_key}");
        let start = std::time::Instant::now();
        // Snapshot first: a leader unregisters its keys when its page settles.
        let running: Vec<_> = (hits.iter().enumerate())
            .filter(|(_, hit)| hit.is_none())
            .filter_map(|(uid, _)| Some((uid, flights.running(&group, &keys[uid])?)))
            .collect();
        for (uid, flight) in running {
            if let Some(row) = flight.wait().await {
                self.cache.insert(keys[uid].clone(), row.clone());
                hits[uid] = Some(row);
            }
        }
        let waited = start.elapsed();
        // Without a fill this page publishes nothing a follower could reuse.
        if self.policy.fill != tl_work::ValueMode::Off {
            let claims = keys.iter().zip(hits.iter()).filter(|(_, hit)| hit.is_none());
            self.claims.extend(claims.filter_map(|(key, _)| flights.claim(&group, key)));
        }
        Ok(waited)
    }

    /// Publish each led key's verified row, which the page's fill put in the
    /// cache, or release it so followers compute it themselves.
    pub(super) fn settle(&mut self) {
        for claim in std::mem::take(&mut self.claims) {
            let row = self.cache.get(claim.key());
            claim.resolve(row);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Int64Array};
    use std::{future::Future, pin::pin, task::Context};

    fn row(v: i64) -> RecordBatch {
        RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![v])) as ArrayRef)]).unwrap()
    }

    fn poll<F: Future>(future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    #[test]
    fn follower_reuses_the_leaders_row() {
        let flights = Arc::new(Flights::default());
        let claim = flights.claim("s/op", b"k").unwrap();
        assert!(flights.claim("s/op", b"k").is_none(), "a second page must not lead");
        assert!(flights.running("other/op", b"k").is_none(), "scopes are disjoint");
        let flight = flights.running("s/op", b"k").unwrap();
        let mut wait = pin!(flight.wait());
        assert!(poll(wait.as_mut()).is_pending());
        claim.resolve(Some(row(7)));
        let Poll::Ready(Some(batch)) = poll(wait.as_mut()) else { panic!("waiter not released") };
        assert_eq!(batch, row(7));
        assert!(flights.running("s/op", b"k").is_none());
        assert!(lock(&flights.groups).is_empty(), "settled flights leave no entry");
    }

    #[test]
    fn failed_leader_releases_waiters_to_compute() {
        let flights = Arc::new(Flights::default());
        let claim = flights.claim("s/op", b"k").unwrap();
        let flight = flights.running("s/op", b"k").unwrap();
        let mut wait = pin!(flight.wait());
        assert!(poll(wait.as_mut()).is_pending());
        drop(claim);
        assert!(matches!(poll(wait.as_mut()), Poll::Ready(None)));
        // The released key can be led again at once.
        assert!(flights.claim("s/op", b"k").is_some());
    }

    #[test]
    fn wait_is_bounded_by_the_leaders_page() {
        // A leader that publishes no row (fill disabled or row uncacheable)
        // still ends every wait when its page settles.
        let flights = Arc::new(Flights::default());
        let claim = flights.claim("s/op", b"k").unwrap();
        let flight = flights.running("s/op", b"k").unwrap();
        let mut first = pin!(flight.wait());
        let mut second = pin!(flight.wait());
        assert!(poll(first.as_mut()).is_pending() && poll(second.as_mut()).is_pending());
        claim.resolve(None);
        assert!(matches!(poll(first.as_mut()), Poll::Ready(None)));
        assert!(matches!(poll(second.as_mut()), Poll::Ready(None)));
    }
}
