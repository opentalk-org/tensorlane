//! In-flight call attempts, slow-row handoff (`Running`), and ordered release (`Ordered`).

use crate::batcher::{Failure, Fault, Limit, Policy};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::JoinHandle;

pub(crate) type Called<T> = Vec<(Vec<usize>, Result<T, Failure>)>;
pub(crate) type Answer<T> = Result<(T, Vec<(usize, Fault)>), Fault>;
pub(crate) type Attempt<'a, T> =
    dyn Fn(Vec<usize>, Option<Arc<Running>>) -> BoxFuture<'a, Answer<T>> + Sync + 'a;
pub(crate) type Done<'a, T> = dyn Fn(&[usize], &Result<T, Failure>, &[usize]) + Sync + 'a;

pub(crate) struct Tries<'a, T> {
    pub(crate) policy: &'a Policy,
    pub(crate) limit: &'a Limit,
    pub(crate) call: &'a Attempt<'a, T>,
    pub(crate) done: &'a Done<'a, T>,
    pub(crate) handoff: bool,
}

pub(crate) async fn attempt<'a, T: Send + 'a>(groups: Vec<Vec<usize>>, t: &'a Tries<'a, T>) -> Called<T> {
    futures::future::join_all(groups.into_iter().map(|rows| one(rows, 0, t)))
        .await
        .into_iter()
        .flatten()
        .collect()
}

fn one<'a, T: Send + 'a>(rows: Vec<usize>, tried: u32, t: &'a Tries<'a, T>) -> BoxFuture<'a, Called<T>> {
    Box::pin(async move {
        let run = t.handoff.then(|| Arc::new(Running::new(rows.len())));
        let called = async {
            let permit = t.limit.acquire().await;
            let got = (t.call)(rows.clone(), run.clone()).await;
            drop(permit);
            if let Some(r) = &run {
                r.end();
            }
            got
        };
        let handed = async {
            let Some(r) = &run else { return vec![] };
            let range = r.handed().await;
            if range.start == 0 && !range.is_empty() {
                t.limit.wait_done().await;
            }
            let alone: Vec<_> = rows[range].iter().map(|&row| one(vec![row], tried, t)).collect();
            futures::future::join_all(alone).await.into_iter().flatten().collect()
        };
        let (got, handed) = tokio::join!(called, handed);
        let rows = run.map_or(rows.clone(), |r| rows[..r.end()].to_vec());
        let mut out = outcome(rows, tried, got, t).await;
        (out.extend(handed), out).1
    })
}

async fn outcome<'a, T: Send + 'a>(
    rows: Vec<usize>,
    tried: u32,
    got: Answer<T>,
    t: &'a Tries<'a, T>,
) -> Called<T> {
    let fault = match got {
        Ok((_, mut bad)) if rows.len() == 1 && !bad.is_empty() => bad.swap_remove(0).1,
        Ok((value, bad)) => {
            t.limit.success();
            let entry = (rows, Ok(value));
            (t.done)(&entry.0, &entry.1, &bad.iter().map(|b| b.0).collect::<Vec<_>>());
            let bad = bad.into_iter().map(|(i, f)| (entry.0[i], f)).collect();
            let shared = entry.0.len() > 1;
            return std::iter::once(entry).chain(again(bad, tried, shared, t).await).collect();
        }
        Err(fault) => fault,
    };
    if fault.timed_out() {
        t.limit.restart();
        if rows.len() > 1 && tried + 1 < t.policy.retries {
            let alone = rows.into_iter().map(|r| one(vec![r], tried + 1, t));
            return futures::future::join_all(alone).await.into_iter().flatten().collect();
        }
        return again(rows.into_iter().map(|r| (r, fault.clone())).collect(), tried, false, t).await;
    }
    let oom = matches!(fault, Fault::Oom(..));
    if rows.len() > 1 && (oom || !t.handoff) {
        if oom {
            t.limit.oom_at(rows.len());
        }
        let (a, b) = rows.split_at(rows.len() / 2);
        let halves = [one(a.to_vec(), tried, t), one(b.to_vec(), tried, t)];
        return futures::future::join_all(halves).await.into_iter().flatten().collect();
    }
    again(rows.into_iter().map(|r| (r, fault.clone())).collect(), tried, false, t).await
}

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
        let entries: Called<T> = failed
            .into_iter()
            .map(|(row, fault)| (vec![row], Err(Failure { fault, attempts: tried.max(1) })))
            .collect();
        entries.iter().for_each(|e| (t.done)(&e.0, &e.1, &[]));
        entries
    })
}

pub(crate) struct Running {
    state: std::sync::Mutex<(usize, bool, Range<usize>)>,
    moved: tokio::sync::Notify,
}

impl Running {
    pub(crate) fn new(n: usize) -> Running {
        Running { state: std::sync::Mutex::new((n, false, 0..0)), moved: tokio::sync::Notify::new() }
    }

    pub(crate) fn claim(&self, row: usize) -> bool {
        row < self.live()
    }

    pub(crate) fn live(&self) -> usize {
        self.state.lock().unwrap().0
    }

    pub(crate) fn gave(&self, from: usize) -> usize {
        let mut s = self.state.lock().unwrap();
        if from < s.0 && !s.1 {
            (s.2, s.0) = (from..s.0, from);
            self.moved.notify_one();
        }
        s.0
    }

    pub(crate) fn end(&self) -> usize {
        let mut s = self.state.lock().unwrap();
        (s.1 = true, self.moved.notify_one(), s.0).2
    }

    pub(crate) async fn handed(&self) -> Range<usize> {
        loop {
            let moved = self.moved.notified();
            let (_, ended, handed) = self.state.lock().unwrap().clone();
            if !handed.is_empty() || ended {
                return handed;
            }
            moved.await;
        }
    }
}

pub(crate) struct Ordered {
    permits: (Arc<Semaphore>, Arc<Semaphore>),
    n: u32,
    tail: Option<oneshot::Receiver<()>>,
    tasks: VecDeque<JoinHandle<Result<()>>>,
    open: Arc<std::sync::atomic::AtomicUsize>,
    wake: Option<Arc<tokio::sync::Notify>>,
}

const AHEAD: u32 = 8;
pub(crate) type Permit = (OwnedSemaphorePermit, OwnedSemaphorePermit);

impl Ordered {
    pub(crate) fn new(n: usize) -> Ordered {
        let n = n as u32;
        let permits = (Arc::new(Semaphore::new(n as usize)), Arc::new(Semaphore::new((AHEAD * n) as usize)));
        Ordered {
            permits,
            n,
            tail: None,
            tasks: VecDeque::new(),
            open: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            wake: None,
        }
    }

    pub(crate) fn wake_on(&mut self, wake: Arc<tokio::sync::Notify>) {
        self.wake = Some(wake);
    }

    pub(crate) fn idle(&self) -> impl Future<Output = ()> + Send + 'static {
        let (permits, n) = (self.permits.1.clone(), AHEAD * self.n);
        async move { drop(permits.acquire_many_owned(n).await.expect("the permits never close")) }
    }

    pub(crate) fn permit(&self) -> impl Future<Output = Permit> + Send + 'static {
        let (work, held) = self.permits.clone();
        async move {
            let held = held.acquire_owned().await.expect("the permits never close");
            (work.acquire_owned().await.expect("the permits never close"), held)
        }
    }

    pub(crate) fn spawn<T: Send + 'static>(
        &mut self,
        (permit, held): Permit,
        work: impl Future<Output = Result<T>> + Send + 'static,
        release: impl FnOnce(T) -> BoxFuture<'static, Result<()>> + Send + 'static,
    ) {
        let (done, next) = oneshot::channel();
        let before = self.tail.replace(next);
        self.open.fetch_add(1, std::sync::atomic::Ordering::Release);
        let (open, wake) = (self.open.clone(), self.wake.clone());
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
            if open.fetch_sub(1, std::sync::atomic::Ordering::AcqRel) == 1
                && let Some(w) = wake
            {
                w.notify_one();
            }
            released
        }));
    }

    pub(crate) fn is_idle(&self) -> bool {
        self.open.load(std::sync::atomic::Ordering::Acquire) == 0
    }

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

pub(crate) async fn failed_map(
    store: &fg_store::objstore::Store,
    lease: &crate::engine::Lease,
    streams: &[crate::chain::Stream],
) -> Result<std::sync::Arc<std::collections::BTreeMap<u32, std::collections::BTreeSet<u64>>>> {
    let mut map = std::collections::BTreeMap::new();
    for (i, s) in streams.iter().enumerate() {
        if s.columns.is_empty() || lease.inputs.iter().any(|l| l.table == s.id) {
            continue;
        }
        let cols: std::collections::BTreeSet<String> = s.columns.iter().cloned().collect();
        let bad = failed_cells(store, lease, s.id, Some(&cols)).await?;
        if !bad.is_empty() {
            map.insert(i as u32, bad);
        }
    }
    Ok(std::sync::Arc::new(map))
}

pub(crate) async fn failed_cells(
    store: &fg_store::objstore::Store,
    lease: &crate::engine::Lease,
    table: fg_model::ids::TableId,
    cols: Option<&std::collections::BTreeSet<String>>,
) -> Result<std::collections::BTreeSet<u64>> {
    use std::collections::{BTreeMap, BTreeSet};
    let recs: BTreeMap<&str, fg_model::ids::Key> = lease
        .state
        .recipes
        .iter()
        .filter(|r| r.table_id == table && cols.is_none_or(|c| c.contains(&r.column_name)))
        .map(|r| (r.column_name.as_str(), r.op_key))
        .collect();
    let covered: BTreeSet<(fg_model::ids::FileId, &str, fg_model::ids::Key)> = lease
        .state
        .coverage
        .iter()
        .filter(|c| c.table_id == table)
        .map(|c| (c.fragment, c.column_name.as_str(), c.op_key))
        .collect();
    let mut files: Vec<_> = lease
        .state
        .files
        .iter()
        .filter(|f| {
            f.table_id == table
                && f.retired.is_none()
                && f.column_name.as_deref().is_some_and(|c| {
                    recs.get(c) == f.op_key.as_ref()
                        && !f.op_key.is_some_and(|k| covered.contains(&(f.fragment, c, k)))
                })
        })
        .collect();
    files.sort_by_key(|f| (f.version, f.id));
    let mut per_col: BTreeMap<&str, BTreeSet<u64>> = BTreeMap::new();
    for f in files {
        let col = f.column_name.as_deref().unwrap();
        if let Ok(run) = crate::storage::read_cell_run(store, f).await {
            let set = per_col.entry(col).or_default();
            for &o in &run.offsets {
                set.remove(&u64::from(fg_model::ids::RowAddr::new(f.fragment, o)));
            }
            for &o in &run.failed {
                set.insert(u64::from(fg_model::ids::RowAddr::new(f.fragment, o)));
            }
        }
    }
    Ok(per_col.into_values().flatten().collect())
}

pub(crate) fn has_failed_cell(
    batch: &arrow_array::RecordBatch,
    bad: Option<&std::collections::BTreeSet<u64>>,
    cols: &[String],
) -> bool {
    use arrow_array::{Array, cast::AsArray};
    let hit = bad.is_some_and(|b| {
        !b.is_empty()
            && batch
                .column_by_name(crate::cell::ADDR)
                .and_then(|c| c.as_primitive_opt::<arrow_array::types::UInt64Type>())
                .is_some_and(|a| a.values().iter().any(|v| b.contains(v)))
    });
    hit || (!cols.is_empty()
        && batch.column_by_name("__fg_failed").and_then(|c| c.as_string_opt::<i32>()).is_some_and(|c| {
            (0..c.len())
                .any(|r| c.is_valid(r) && c.value(r).split(',').any(|col| cols.iter().any(|w| w == col)))
        }))
}
