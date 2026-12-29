//! Changes run to their end even if their sender is gone, and one that is sent again gets the first answer.
//! This is a convenience of one replica. The engine keeps a record of edits and runs, which hold everywhere.
use std::collections::VecDeque;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use tl_core::{Error, Hash, Map, Result, invalid, runtime};
use tl_run::Once;
use tokio::time::Instant;

const KEPT: usize = 1024;
const KEPT_BYTES: usize = 16 << 20;
const KEPT_FOR: Duration = Duration::from_secs(600);

type Outcome = Shared<BoxFuture<'static, Result<Bytes>>>;

struct Answered {
    request: Hash,
    asked: Instant,
    outcome: Outcome,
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
        let outcome = {
            let mut known = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            known.forget(KEPT);
            match known.answers.get(&once.id) {
                Some(first) if first.request != once.request => {
                    return Err(invalid("this idempotency key belongs to another request"));
                }
                // A failed change did nothing, so it may be tried again.
                Some(first) if !matches!(first.outcome.peek(), Some(Err(_))) => first.outcome.clone(),
                _ => {
                    known.remove(&once.id);
                    known.forget(KEPT - 1);
                    if known.order.len() >= KEPT {
                        return Err(Error::RateLimited(1000));
                    }
                    let outcome = tokio::spawn(work);
                    let outcome = async { outcome.await.map_err(|_| runtime("the operation broke"))? };
                    let outcome = outcome.boxed().shared();
                    let (request, asked) = (once.request.clone(), Instant::now());
                    known.order.push_back(once.id.clone());
                    known
                        .answers
                        .insert(once.id.clone(), Answered { request, asked, outcome: outcome.clone() });
                    outcome
                }
            }
        };
        let answer = outcome.await;
        self.0.lock().unwrap_or_else(PoisonError::into_inner).forget(KEPT);
        answer
    }
}

impl Known {
    fn remove(&mut self, id: &Hash) {
        if self.answers.remove(id).is_some() {
            self.order.retain(|known| known != id);
        }
    }

    /// Forget answers that are too old, and the oldest ones while there are more than `most` or while they take
    /// too much space. Changes that still run keep their place.
    fn forget(&mut self, most: usize) {
        let size = |known: &Answered| match known.outcome.peek() {
            Some(Ok(bytes)) => Some(bytes.len()),
            Some(Err(_)) => Some(0),
            None => None,
        };
        let mut bytes: usize = self.answers.values().filter_map(size).sum();
        let mut count = self.order.len();
        self.order.retain(|id| {
            let Some(known) = self.answers.get(id) else { return false };
            let Some(own) = size(known) else { return true };
            if count <= most && bytes <= KEPT_BYTES && known.asked.elapsed() < KEPT_FOR {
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
        repeats.0.lock().unwrap().answers.values_mut().for_each(|known| known.asked -= KEPT_FOR);
        large("f").await;
        assert_eq!(held(), 1);
        repeats.run(once("g", "").as_ref(), async { Ok(vec![0; KEPT_BYTES + 1].into()) }).await.unwrap();
        assert_eq!(held(), 0, "not even one that is too large by itself");
    }
}
