//! Changes run to their end even if their sender is gone, and one that is sent again gets the first answer.
//! This is a convenience of one replica. The engine keeps a record of edits and runs, which hold everywhere.
use std::collections::VecDeque;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use tl_core::{Error, Hash, Map, Result, invalid, runtime};
use tl_run::Once;
use tokio::sync::watch;
use tokio::time::Instant;

const KEPT: usize = 1024;
const KEPT_BYTES: usize = 16 << 20;
const KEPT_FOR: Duration = Duration::from_secs(600);

/// When a change ended, and how. The change says so itself, also when nobody waits for it any more.
type Outcome = Option<(Instant, Result<Bytes>)>;

struct Answered {
    request: Hash,
    outcome: watch::Receiver<Outcome>,
}

#[derive(Default)]
struct Known {
    answers: Map<Hash, Answered>,
    /// The oldest one is first.
    order: VecDeque<Hash>,
}

#[derive(Default)]
pub(crate) struct Repeats(Mutex<Known>);

/// Do something to its end, also when nobody waits for it any more.
pub(crate) async fn complete<T: Send + 'static>(
    work: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    tokio::spawn(work).await.map_err(|_| runtime("the operation broke"))?
}

impl Repeats {
    pub async fn run(
        &self,
        once: Option<&Once>,
        work: impl Future<Output = Result<Bytes>> + Send + 'static,
    ) -> Result<Bytes> {
        let Some(once) = once else { return complete(work).await };
        let mut outcome = {
            let mut known = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            known.forget(KEPT, Instant::now());
            match known.answers.get(&once.id) {
                Some(first) if first.request != once.request => {
                    return Err(invalid("this idempotency key belongs to another request"));
                }
                // A failed change did nothing, so it may be tried again.
                Some(first) if !matches!(*first.outcome.borrow(), Some((_, Err(_)))) => first.outcome.clone(),
                _ => {
                    known.remove(&once.id);
                    known.forget(KEPT - 1, Instant::now());
                    if known.order.len() >= KEPT {
                        return Err(Error::RateLimited(1000));
                    }
                    let (say, outcome) = watch::channel(None);
                    tokio::spawn(async move {
                        let answer = complete(work).await;
                        say.send_replace(Some((Instant::now(), answer)));
                    });
                    known.order.push_back(once.id.clone());
                    let answered = Answered { request: once.request.clone(), outcome: outcome.clone() };
                    known.answers.insert(once.id.clone(), answered);
                    outcome
                }
            }
        };
        let ended = outcome.wait_for(Option::is_some).await.map(|ended| ended.clone());
        self.0.lock().unwrap_or_else(PoisonError::into_inner).forget(KEPT, Instant::now());
        // Without an end the process is about to stop.
        ended.ok().flatten().map_or_else(|| Err(runtime("the operation broke")), |(_, answer)| answer)
    }
}

impl Known {
    fn remove(&mut self, id: &Hash) {
        if self.answers.remove(id).is_some() {
            self.order.retain(|known| known != id);
        }
    }

    /// Forget answers that are too old, and the oldest ones while there are more than `most` or while they take
    /// too much space. Changes that still run keep their place, or a repeated one would happen twice.
    fn forget(&mut self, most: usize, now: Instant) {
        let ended = |known: &Answered| {
            let ended = known.outcome.borrow();
            ended.as_ref().map(|(at, answer)| (*at, answer.as_ref().map_or(0, Bytes::len)))
        };
        // Looked at once: a change that ends meanwhile has no part in the sum, so it must not be taken from it.
        let looked: Vec<_> = self.order.iter().map(|id| self.answers.get(id).and_then(ended)).collect();
        let mut bytes: usize = looked.iter().flatten().map(|(_, size)| size).sum();
        let (mut count, mut looked) = (self.order.len(), looked.into_iter());
        self.order.retain(|id| {
            let Some((at, own)) = looked.next().flatten() else { return true };
            if count <= most && bytes <= KEPT_BYTES && now.duration_since(at) < KEPT_FOR {
                return true;
            }
            (count, bytes) = (count - 1, bytes - own);
            self.answers.remove(id);
            false
        });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering::SeqCst};

    use futures::FutureExt;

    use super::*;

    fn once(key: &str, body: &str) -> Option<Once> {
        Some(Once::new("caller", key, "Edit", body.as_bytes()))
    }

    #[tokio::test]
    async fn a_repeated_change_happens_once() {
        let (repeats, count) = (Repeats::default(), Arc::new(AtomicU32::new(0)));
        let work = |fails: bool| {
            let count = count.clone();
            async move {
                let done = count.fetch_add(1, SeqCst);
                if fails { Err(Error::PlanStale) } else { Ok(Bytes::from(done.to_string())) }
            }
        };
        let same = once("k", "a");
        let both =
            tokio::join!(repeats.run(same.as_ref(), work(false)), repeats.run(same.as_ref(), work(false)));
        assert_eq!(both, (Ok("0".into()), Ok("0".into())));
        assert!(repeats.run(once("k", "b").as_ref(), work(false)).await.is_err());
        assert_eq!(repeats.run(None, work(false)).await, Ok("1".into()));
        assert_eq!(repeats.run(once("f", "a").as_ref(), work(true)).await, Err(Error::PlanStale));
        assert_eq!(repeats.run(once("f", "a").as_ref(), work(false)).await, Ok("3".into()));
        for i in 0..KEPT + 10 {
            repeats.run(once(&i.to_string(), "").as_ref(), work(false)).await.unwrap();
        }
        assert_eq!(repeats.0.lock().unwrap().answers.len(), KEPT);
    }

    #[tokio::test]
    async fn answers_take_only_so_much_space_and_time() {
        let repeats = Repeats::default();
        let large = |key: &str| {
            let once = once(key, "");
            let repeats = &repeats;
            async move { repeats.run(once.as_ref(), async { Ok(vec![0; KEPT_BYTES / 3].into()) }).await.unwrap() }
        };
        for key in ["a", "b", "c", "d", "e"] {
            large(key).await;
        }
        let held = || repeats.0.lock().unwrap().answers.len();
        assert_eq!(held(), 3);
        repeats.0.lock().unwrap().forget(KEPT, Instant::now() + KEPT_FOR);
        assert_eq!(held(), 0);
        repeats.run(once("g", "").as_ref(), async { Ok(vec![0; KEPT_BYTES + 1].into()) }).await.unwrap();
        assert_eq!(held(), 0, "not even one that is too large by itself");
    }

    #[test]
    fn changes_that_end_while_others_are_forgotten_do_not_break_the_sum() {
        for round in 0..200 {
            let (mut known, mut ends) = (Known::default(), Vec::new());
            for i in 0..64 {
                let once = once(&format!("{round} {i}"), "").unwrap();
                let (say, outcome) = watch::channel(None);
                known.order.push_back(once.id.clone());
                known.answers.insert(once.id, Answered { request: once.request, outcome });
                ends.push(say);
            }
            let ending = std::thread::spawn(move || {
                for say in &ends {
                    say.send_replace(Some((Instant::now(), Ok(Bytes::from_static(b"answer")))));
                }
            });
            while !known.order.is_empty() {
                known.forget(0, Instant::now());
                assert_eq!(known.order.len(), known.answers.len());
            }
            ending.join().unwrap();
        }
    }

    #[tokio::test]
    async fn clients_that_leave_do_not_fill_it() {
        let repeats = Repeats::default();
        let count = Arc::new(AtomicU32::new(0));
        let (go, gate) = watch::channel(false);
        for i in 0..KEPT {
            let (mut gate, count) = (gate.clone(), count.clone());
            let work = async move {
                gate.wait_for(|open| *open).await.map_err(runtime)?;
                count.fetch_add(1, SeqCst);
                Ok(Bytes::new())
            };
            let once = once(&i.to_string(), "");
            // It starts the change, and nobody ever waits for the end.
            assert!(repeats.run(once.as_ref(), work).now_or_never().is_none());
        }
        let next = once("next", "");
        let full = repeats.run(next.as_ref(), async { Ok(Bytes::new()) }).await;
        assert_eq!(full, Err(Error::RateLimited(1000)), "all of them still run");
        go.send_replace(true);
        let known: Vec<_> = {
            let known = repeats.0.lock().unwrap();
            known.answers.values().map(|known| known.outcome.clone()).collect()
        };
        for mut outcome in known {
            outcome.wait_for(Option::is_some).await.unwrap();
        }
        assert_eq!(count.load(SeqCst), KEPT as u32);
        assert_eq!(repeats.run(next.as_ref(), async { Ok(Bytes::new()) }).await, Ok(Bytes::new()));
        repeats.0.lock().unwrap().forget(KEPT, Instant::now() + KEPT_FOR);
        assert!(repeats.0.lock().unwrap().answers.is_empty());
    }
}
