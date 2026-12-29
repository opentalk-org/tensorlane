//! Node-local single-flight for value reuse (docs/requirements.md: "Reuse
//! equal values within a run once per node"). When concurrent pages of one
//! node miss on the same (scope, operation, key), one page leads and computes;
//! the others wait and reuse its verified result row.
//!
//! Bounded-wait rule: a follower waits only until the leader's current page
//! ends. The leader resolves or releases every claim when its page settles,
//! and dropping a claim (error, cancellation, panic) releases it. A released
//! or valueless flight sends each follower back to compute the key itself: a
//! page waits at most once per key. Followers wait before claiming anything
//! and a leader never waits, so no cycle of waits can form. There is no
//! timer: the leader's page is the bound.
use arrow_array::RecordBatch;
use std::{
    collections::HashMap,
    future::poll_fn,
    sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError},
    task::{Poll, Waker},
};

use tl_types::ValueMode;

type Group = HashMap<Box<[u8]>, Arc<Flight>>;

/// One process hosts one peer, so the process-wide registry is peer-local.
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

/// Whether this page already waited once for a key.
type Waited = bool;

pub(super) enum Turn {
    /// By position of the key. Empty when there is nothing to wait for.
    Follow(Vec<(usize, Arc<Flight>)>),
    Lead(Vec<Claim>),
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
    /// Flights that other pages lead for `wanted` keys, or the claims of this
    /// page. One lock covers both, so of two pages that miss the same key
    /// exactly one leads. A page with a flight to wait for claims nothing.
    pub(super) fn follow_or_lead<'k>(
        self: &Arc<Self>,
        group: &str,
        wanted: impl Iterator<Item = (usize, &'k [u8], Waited)> + Clone,
        lead: bool,
    ) -> Turn {
        let mut groups = lock(&self.groups);
        let running = groups.get(group);
        let follow: Vec<_> = wanted
            .clone()
            .filter(|(_, _, waited)| !waited)
            .filter_map(|(uid, key, _)| Some((uid, running?.get(key)?.clone())))
            .collect();
        if !follow.is_empty() || !lead {
            return Turn::Follow(follow);
        }
        let mut claims = Vec::new();
        for (_, key, _) in wanted {
            let flights = groups.entry(group.to_owned()).or_default();
            // Still led after this page waited for it: compute it unclaimed.
            if flights.contains_key(key) {
                continue;
            }
            let flight = Arc::new(Flight::default());
            flights.insert(key.into(), flight.clone());
            claims.push(Claim { flights: self.clone(), group: group.to_owned(), key: key.into(), flight });
        }
        Turn::Lead(claims)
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
        let start = inputs.clock();
        // Without a fill this page publishes nothing a follower could reuse.
        let lead = self.policy.fill != ValueMode::Off;
        let mut waited = vec![false; keys.len()];
        loop {
            let missing = (0..keys.len()).filter(|&uid| hits[uid].is_none());
            let wanted = missing.map(|uid| (uid, &*keys[uid], waited[uid]));
            let running = match flights.follow_or_lead(&group, wanted, lead) {
                Turn::Follow(running) if !running.is_empty() => running,
                Turn::Follow(_) => break,
                Turn::Lead(claims) => {
                    self.claims.extend(claims);
                    break;
                }
            };
            for (uid, flight) in running {
                waited[uid] = true;
                if let Some(row) = flight.wait().await.filter(|row| self.shape.accepts(row)) {
                    self.cache.insert(keys[uid].clone(), row.clone());
                    hits[uid] = Some(row);
                }
            }
        }
        Ok(inputs.clock().saturating_sub(start))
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

    fn claim(flights: &Arc<Flights>, group: &str) -> Option<Claim> {
        // A page that already waited for the key does not wait again.
        match flights.follow_or_lead(group, [(0, &b"k"[..], true)].into_iter(), true) {
            Turn::Lead(mut claims) => claims.pop(),
            Turn::Follow(_) => None,
        }
    }

    fn running(flights: &Arc<Flights>, group: &str) -> Option<Arc<Flight>> {
        match flights.follow_or_lead(group, [(0, &b"k"[..], false)].into_iter(), false) {
            Turn::Follow(mut flights) => flights.pop().map(|(_, flight)| flight),
            Turn::Lead(_) => None,
        }
    }

    fn poll<F: Future>(future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    #[test]
    fn follower_reuses_the_leaders_row() {
        let flights = Arc::new(Flights::default());
        let lead = claim(&flights, "s/op").unwrap();
        assert!(claim(&flights, "s/op").is_none(), "a second page must not lead");
        assert!(running(&flights, "other/op").is_none(), "scopes are disjoint");
        let flight = running(&flights, "s/op").unwrap();
        let mut wait = pin!(flight.wait());
        assert!(poll(wait.as_mut()).is_pending());
        lead.resolve(Some(row(7)));
        let Poll::Ready(Some(batch)) = poll(wait.as_mut()) else { panic!("waiter not released") };
        assert_eq!(batch, row(7));
        assert!(running(&flights, "s/op").is_none());
        assert!(lock(&flights.groups).is_empty(), "settled flights leave no entry");
    }

    #[test]
    fn failed_leader_releases_waiters_to_compute() {
        let flights = Arc::new(Flights::default());
        let lead = claim(&flights, "s/op").unwrap();
        let flight = running(&flights, "s/op").unwrap();
        let mut wait = pin!(flight.wait());
        assert!(poll(wait.as_mut()).is_pending());
        drop(lead);
        assert!(matches!(poll(wait.as_mut()), Poll::Ready(None)));
        // The released key can be led again at once.
        assert!(claim(&flights, "s/op").is_some());
    }

    #[test]
    fn wait_is_bounded_by_the_leaders_page() {
        // A leader that publishes no row (fill disabled or row uncacheable)
        // still ends every wait when its page settles.
        let flights = Arc::new(Flights::default());
        let lead = claim(&flights, "s/op").unwrap();
        let flight = running(&flights, "s/op").unwrap();
        let mut first = pin!(flight.wait());
        let mut second = pin!(flight.wait());
        assert!(poll(first.as_mut()).is_pending() && poll(second.as_mut()).is_pending());
        lead.resolve(None);
        assert!(matches!(poll(first.as_mut()), Poll::Ready(None)));
        assert!(matches!(poll(second.as_mut()), Poll::Ready(None)));
    }
}
