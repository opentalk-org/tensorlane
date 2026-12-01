//! Work in flight (core-model §5 "Attempts"): calls over rows attempted, split and retried
//! (`attempt`), the row of a call that runs too long handing the rows after it to calls of their
//! own (`Running`), and slices released in arrival order (`Ordered`).
//!
//! See `batcher` for packing and the attempt rules.

use crate::batcher::{Failure, Fault, Limit, Policy};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::JoinHandle;

/// What a call over some rows gave.
pub(crate) type Called<T> = Vec<(Vec<usize>, Result<T, Failure>)>;

/// What a call over some rows gave: its value and the rows (by index in the call) whose code raised.
pub(crate) type Answer<T> = Result<(T, Vec<(usize, Fault)>), Fault>;

/// A call over some rows; with a `Running`, the call claims each row as the worker reports it
/// and gives back only the rows still its own (`Running::end`).
pub(crate) type Attempt<'a, T> =
    dyn Fn(Vec<usize>, Option<Arc<Running>>) -> BoxFuture<'a, Answer<T>> + Sync + 'a;

/// Hears a call's rows, their last outcome and the rows (by index) whose value raised.
pub(crate) type Done<'a, T> = dyn Fn(&[usize], &Result<T, Failure>, &[usize]) + Sync + 'a;

/// How a stage's calls are attempted: `call` under `limit` per `policy`; `done` hears each row's
/// last outcome as soon as it is known (with the rows of a value that raised, which go again);
/// with `handoff`, a call of several rows whose running row passes `SLOW` hands the rows after
/// it to calls of their own.
pub(crate) struct Tries<'a, T> {
    pub(crate) policy: &'a Policy,
    pub(crate) limit: &'a Limit,
    pub(crate) call: &'a Attempt<'a, T>,
    pub(crate) done: &'a Done<'a, T>,
    pub(crate) handoff: bool,
}

/// Runs `call` over each group of rows, splitting and retrying per `Tries`.
pub(crate) async fn attempt<'a, T: Send + 'a>(groups: Vec<Vec<usize>>, t: &'a Tries<'a, T>) -> Called<T> {
    let runs = groups.into_iter().map(|rows| one(rows, 0, t));
    futures::future::join_all(runs).await.into_iter().flatten().collect()
}

fn one<'a, T: Send + 'a>(rows: Vec<usize>, tried: u32, t: &'a Tries<'a, T>) -> BoxFuture<'a, Called<T>> {
    Box::pin(async move {
        let run = (t.handoff && rows.len() > 1).then(|| Arc::new(Running::new(rows.len())));
        let called = async {
            let (permit, started) = (t.limit.acquire().await, std::time::Instant::now());
            let got = (t.call)(rows.clone(), run.clone()).await;
            drop(permit);
            if let Some(r) = &run {
                r.end(); // also when the call failed to start
            }
            (got, started)
        };
        let handed = async {
            let Some(r) = &run else { return vec![] };
            let alone =
                rows[r.handed().await].iter().map(|&row| one(vec![row], tried, t)).collect::<Vec<_>>();
            futures::future::join_all(alone).await.into_iter().flatten().collect()
        };
        let ((got, started), handed) = tokio::join!(called, handed);
        let rows = run.map_or(rows.clone(), |r| rows[..r.end()].to_vec());
        let mut out = outcome(rows, tried, got, started, t).await;
        out.extend(handed);
        out
    })
}

/// What became of a call over `rows`: its value, its rows that raised going again, or the rows
/// going again after the call failed.
async fn outcome<'a, T: Send + 'a>(
    rows: Vec<usize>,
    tried: u32,
    got: Answer<T>,
    started: std::time::Instant,
    t: &'a Tries<'a, T>,
) -> Called<T> {
    let fault = match got {
        Ok((_, mut bad)) if rows.len() == 1 && !bad.is_empty() => bad.swap_remove(0).1,
        Ok((value, bad)) => {
            t.limit.success();
            t.limit.timed(rows.len(), started.elapsed());
            let entry = (rows, Ok(value));
            (t.done)(&entry.0, &entry.1, &bad.iter().map(|b| b.0).collect::<Vec<_>>());
            // Rows that raised go again together; their entries come later, so they win.
            let bad = bad.into_iter().map(|(i, f)| (entry.0[i], f)).collect();
            let shared = entry.0.len() > 1;
            return std::iter::once(entry).chain(again(bad, tried, shared, t).await).collect();
        }
        Err(fault) => fault,
    };
    if rows.len() > 1 && fault.timed_out() {
        t.limit.restart(); // halves would each wait out a timeout: rows go alone
        let alone = rows.into_iter().map(|r| one(vec![r], tried, t));
        return futures::future::join_all(alone).await.into_iter().flatten().collect();
    }
    // An OOM halves, as does any failure of a `Batch` call; a row op's rows raise on their own,
    // so its call failing as a whole fails them all alike: they go again together.
    let oom = matches!(fault, Fault::Oom(..));
    if rows.len() > 1 && (oom || !t.handoff) {
        if oom {
            t.limit.oom();
        }
        let (a, b) = rows.split_at(rows.len() / 2);
        let halves = [one(a.to_vec(), tried, t), one(b.to_vec(), tried, t)];
        return futures::future::join_all(halves).await.into_iter().flatten().collect();
    }
    again(rows.into_iter().map(|r| (r, fault.clone())).collect(), tried, false, t).await
}

/// After `failed` rows failed: called again together while attempts remain. An OOM in a call of
/// several rows (`shared`) may fit alone, so it costs no attempt; alone it is final.
fn again<'a, T: Send + 'a>(
    failed: Vec<(usize, Fault)>,
    tried: u32,
    shared: bool,
    t: &'a Tries<'a, T>,
) -> BoxFuture<'a, Called<T>> {
    Box::pin(async move {
        if failed.is_empty() {
            return vec![];
        }
        let oom = failed.iter().any(|f| matches!(f.1, Fault::Oom(..)));
        if oom {
            t.limit.oom();
        }
        let tried = tried + u32::from(!(oom && shared));
        if !(oom && !shared) && tried < t.policy.retries {
            let wait = t.policy.backoff.wait(tried.saturating_sub(1), Duration::ZERO).unwrap_or_default();
            tokio::time::sleep(wait).await;
            return one(failed.into_iter().map(|f| f.0).collect(), tried, t).await;
        }
        let entries = failed
            .into_iter()
            .map(|(row, fault)| (vec![row], Err(Failure { fault, attempts: tried.max(1) })));
        let entries: Called<T> = entries.collect();
        entries.iter().for_each(|e| (t.done)(&e.0, &e.1, &[]));
        entries
    })
}

/// A row (parent) of a call running this long hands the rows after it to calls of their own.
pub(crate) const SLOW: std::time::Duration = std::time::Duration::from_millis(200);

/// `at`, `live`, since when `at` runs, ended, rows `cut` hands.
type State = (usize, usize, Option<tokio::time::Instant>, bool, Range<usize>);

/// Which row (parent) of a call runs (`at`, since when, once the worker took the call), how many
/// are still the call's (`live`), and whether it ended. The call claims a row as the worker starts
/// it; `handed` gives away the rows after a slow one, under the same lock, so no row is ever both's.
pub(crate) struct Running {
    state: std::sync::Mutex<State>,
    moved: tokio::sync::Notify,
}

impl Running {
    pub(crate) fn new(n: usize) -> Running {
        let state = std::sync::Mutex::new((0, n, None, false, 0..0));
        Running { state, moved: tokio::sync::Notify::new() }
    }

    /// The worker took the call: its first row runs from now.
    pub(crate) fn started(&self) {
        self.state.lock().unwrap().2 = Some(tokio::time::Instant::now());
        self.moved.notify_one();
    }

    /// Row `row` answers: whether it is still the call's; a later one runs from now.
    pub(crate) fn claim(&self, row: usize) -> bool {
        let mut s = self.state.lock().unwrap();
        if row >= s.1 {
            return false;
        }
        if row > s.0 {
            (s.0, s.2) = (row, Some(tokio::time::Instant::now()));
            self.moved.notify_one();
        }
        true
    }

    /// How many rows are still the call's.
    pub(crate) fn live(&self) -> usize {
        self.state.lock().unwrap().1
    }

    /// The call failed while row `at` ran: the rows after it are handed; how many stay its own.
    pub(crate) fn cut(&self, at: usize) -> usize {
        let mut s = self.state.lock().unwrap();
        if at + 1 < s.1 {
            (s.4, s.1) = (at + 1..s.1, at + 1);
            self.moved.notify_one();
        }
        s.1
    }

    /// The call ended: how many rows were still its own.
    pub(crate) fn end(&self) -> usize {
        let mut s = self.state.lock().unwrap();
        s.3 = true;
        self.moved.notify_one();
        s.1
    }

    /// The rows (parents) after one that ran past `SLOW` before the call ended: no longer the
    /// call's, to go to calls of their own, or the rows `cut` hands; none once the call ended.
    pub(crate) async fn handed(&self) -> Range<usize> {
        loop {
            let moved = self.moved.notified();
            let (at, live, since, ended, cut) = self.state.lock().unwrap().clone();
            if !cut.is_empty() || ended {
                return cut;
            }
            let Some(since) = since.filter(|_| at + 1 < live) else {
                moved.await;
                continue;
            };
            tokio::select! {
                () = moved => {}
                () = tokio::time::sleep_until(since + SLOW) => {
                    let mut s = self.state.lock().unwrap();
                    if (s.0, s.3) == (at, false) {
                        s.1 = at + 1;
                        return at + 1..live;
                    }
                }
            }
        }
    }
}

/// Work released in arrival order: tasks run concurrently, at most `n` at once, and each one's
/// release step runs after the one before it released.
pub(crate) struct Ordered {
    /// `n` tasks working, and `AHEAD × n` not yet released.
    permits: (Arc<Semaphore>, Arc<Semaphore>),
    n: u32,
    tail: Option<oneshot::Receiver<()>>,
    tasks: VecDeque<JoinHandle<Result<()>>>,
}

/// Tasks not yet released, per task working: a slow task holds back the release, not the work,
/// of this many behind it.
const AHEAD: u32 = 8;

/// A task's room to work (freed when its work ends) and to wait for its release.
pub(crate) type Permit = (OwnedSemaphorePermit, OwnedSemaphorePermit);

impl Ordered {
    pub(crate) fn new(n: usize) -> Ordered {
        let n = n as u32;
        let permits = (Arc::new(Semaphore::new(n as usize)), Arc::new(Semaphore::new((AHEAD * n) as usize)));
        Ordered { permits, n, tail: None, tasks: VecDeque::new() }
    }

    /// Ends when no task runs or waits (each holds its permit to its release); cancel-safe.
    pub(crate) fn idle(&self) -> impl Future<Output = ()> + Send + 'static {
        let (permits, n) = (self.permits.1.clone(), AHEAD * self.n);
        async move { drop(permits.acquire_many_owned(n).await.expect("the permits never close")) }
    }

    /// Room for one more task.
    pub(crate) fn permit(&self) -> impl Future<Output = Permit> + Send + 'static {
        let (work, held) = self.permits.clone();
        async move {
            let held = held.acquire_owned().await.expect("the permits never close");
            (work.acquire_owned().await.expect("the permits never close"), held)
        }
    }

    /// Runs `work`, then `release` on its output once every earlier task released.
    pub(crate) fn spawn<T: Send + 'static>(
        &mut self,
        (permit, held): Permit,
        work: impl Future<Output = Result<T>> + Send + 'static,
        release: impl FnOnce(T) -> BoxFuture<'static, Result<()>> + Send + 'static,
    ) {
        let (done, next) = oneshot::channel();
        let before = self.tail.replace(next);
        self.tasks.push_back(tokio::spawn(async move {
            let out = work.await;
            drop(permit);
            if let Some(before) = before {
                drop(before.await);
            }
            let released = match out {
                Ok(t) => release(t).await,
                Err(e) => Err(e),
            };
            drop((done.send(()), held));
            released
        }));
    }

    /// Takes the released tasks from the front, or waits for all of them when `all`; the first
    /// error fails the lease.
    pub(crate) async fn reap(&mut self, all: bool) -> Result<()> {
        while self.tasks.front().is_some_and(|t| all || t.is_finished()) {
            let task = self.tasks.pop_front().expect("a front task");
            task.await.map_err(|e| Error::Failed(format!("a stage task failed: {e}")))??;
        }
        Ok(())
    }
}

impl Drop for Ordered {
    fn drop(&mut self) {
        self.tasks.iter().for_each(JoinHandle::abort);
    }
}

#[cfg(test)]
#[path = "tests/flight.rs"]
mod tests;
