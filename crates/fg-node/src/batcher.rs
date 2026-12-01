//! Calls of per-row work (core-model §5 "Attempts"): packing rows into calls, attempts, OOM
//! splits and the concurrency limit.
//!
//! - **Packing.** Rows go into calls of at most `max_items` rows and, with a cost column, at most
//!   `max_cost` total cost, cheapest first; a row costing more than `max_cost` goes alone.
//! - **Attempts.** A failed call of several rows (an OOM, or any failure of a `Batch` call) is
//!   halved and each half called again, so successful siblings keep their values and a bad row is
//!   isolated. A failed single row is called again up to `retries` attempts in all, after the
//!   backoff of `fg_model::config::Backoff`; an OOM of a single row is final: it cannot fit alone.
//!   A timeout is a failed attempt.
//! - **Order.** `Ordered` runs work concurrently and releases it in arrival order.
//! - **Concurrency.** Calls in flight are limited; an OOM halves the limit and each success grows
//!   it by one, up to the op's maximum.

use crate::procs::Slots;
use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, ArrayRef, RecordBatch, StringArray, TimestampMicrosecondArray, UInt32Array};
use arrow_schema::DataType;
use fg_logic::ir::BatchSpec;
use fg_model::config::Backoff;
use fg_model::wire::{Call, Msg};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use lance::deps::datafusion::arrow::compute::{cast, take};
use std::collections::VecDeque;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::JoinHandle;

/// Why an attempt failed.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Fault {
    /// The user code raised.
    User { type_name: String, message: String, traceback: String },
    /// Out of memory: `MemoryError`, CUDA OOM, the memory monitor or a foreign SIGKILL.
    Oom(String),
    /// The worker was lost or replied out of protocol.
    Lost(String),
}

impl Fault {
    fn of(e: Error) -> Fault {
        match e {
            Error::Oom(m) => Fault::Oom(m),
            e => Fault::Lost(e.to_string()),
        }
    }
}

/// A row's final failure, after its attempts.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Failure {
    pub(crate) fault: Fault,
    pub(crate) attempts: u32,
}

impl Failure {
    fn texts(&self) -> (&str, &str, &str) {
        match &self.fault {
            Fault::User { type_name, message, traceback } => (type_name, message, traceback),
            Fault::Oom(m) => ("MemoryError", m, ""),
            Fault::Lost(m) => ("FieldgraphError", m, ""),
        }
    }
}

/// Every message of one call up to its end, or why it failed.
pub(crate) async fn exchange(
    slots: &Slots<'_>,
    call: Call,
    timeout: Option<Duration>,
) -> Result<Vec<Msg>, Fault> {
    let at = timeout.map(|t| tokio::time::Instant::now() + t);
    let expired = || async move {
        match at {
            Some(at) => tokio::time::sleep_until(at).await,
            None => std::future::pending().await,
        }
    };
    let timed_out = || timed_out(timeout.expect("only a deadline expires"));
    let stream = tokio::select! {
        s = slots.call(call) => s.map_err(Fault::of)?,
        _ = expired() => return Err(timed_out()),
    };
    let mut replies = vec![];
    loop {
        let m = tokio::select! {
            m = stream.recv() => Some(m.map_err(Fault::of)?),
            _ = expired() => None,
        };
        match m {
            // A worker stuck in a sync call would hold up every later call: the slot replaces it.
            None => return (stream.abandon(), Err(timed_out())).1,
            Some(None) => return Ok(replies),
            Some(Some(Msg::Error { type_name, message, traceback })) => {
                return Err(raised(type_name, message, traceback));
            }
            Some(Some(m)) => replies.push(m),
        }
    }
}

/// What the user code raised; `MemoryError` and CUDA OOM are out of memory.
pub(crate) fn raised(type_name: String, message: String, traceback: String) -> Fault {
    match type_name == "MemoryError" || message.contains("CUDA out of memory") {
        true => Fault::Oom(format!("{type_name}: {message}")),
        false => Fault::User { type_name, message, traceback },
    }
}

/// A call that ran over its timeout: a failed attempt.
pub(crate) fn timed_out(t: Duration) -> Fault {
    let (type_name, traceback) = ("TimeoutError".into(), String::new());
    Fault::User { type_name, message: format!("the call ran over its timeout of {t:?}"), traceback }
}

/// The values of a 1→1 reply: the `value` column (or the first) of its batches, one per row.
/// A value field's metadata: the codec tag of what a worker replied.
pub(crate) type Meta = std::collections::HashMap<String, String>;

pub(crate) fn values(replies: Vec<Msg>, rows: usize) -> Result<(Meta, ArrayRef), Fault> {
    let (mut arrays, mut meta) = (vec![], Meta::new());
    for m in replies {
        match m {
            Msg::Batch(b) if b.num_columns() > 0 => {
                let at = b.schema().index_of("value").unwrap_or(0);
                meta.extend(b.schema().field(at).metadata().clone());
                arrays.push(b.column(at).clone())
            }
            Msg::Batch(_) | Msg::Stats(_) => {}
            m => return Err(Fault::Lost(format!("the worker replied {m:?} to a row call"))),
        }
    }
    let parts: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
    let all = match parts.is_empty() {
        true => return Err(Fault::Lost("the worker replied with no value".into())),
        false => {
            lance::deps::datafusion::arrow::compute::concat(&parts).map_err(|e| Fault::Lost(e.to_string()))?
        }
    };
    match all.len() == rows {
        true => Ok((meta, all)),
        false => Err(Fault::Lost(format!("{} values replied to a call of {rows} rows", all.len()))),
    }
}

/// How a stage's calls are packed and attempted.
#[derive(Clone, Debug)]
pub(crate) struct Policy {
    /// Attempts in all for a single row.
    pub(crate) retries: u32,
    pub(crate) timeout: Option<Duration>,
    pub(crate) backoff: Backoff,
}

/// The calls over `n` rows: packed by `max_items` and, with `costs`, by `max_cost`, cheapest
/// first. Without a `Batch` spec each row is its own call.
pub(crate) fn pack(n: usize, costs: Option<&[f64]>, spec: Option<&BatchSpec>) -> Vec<Vec<usize>> {
    let Some(spec) = spec else { return (0..n).map(|r| vec![r]).collect() };
    let mut order: Vec<usize> = (0..n).collect();
    let cost = |r: usize| costs.map_or(0.0, |c| c[r]);
    if costs.is_some() {
        order.sort_by(|a, b| cost(*a).total_cmp(&cost(*b)));
    }
    let (mut calls, mut open, mut total) = (vec![], vec![], 0.0);
    for r in order {
        let full = open.len() >= spec.max_items.max(1) as usize
            || spec.max_cost.is_some_and(|m| !open.is_empty() && total + cost(r) > m);
        if full {
            calls.push(std::mem::take(&mut open));
            total = 0.0;
        }
        open.push(r);
        total += cost(r);
    }
    calls.extend((!open.is_empty()).then_some(open));
    calls.iter_mut().for_each(|c| c.sort());
    calls
}

/// The cost of each row from its cost column; a null costs 1.
pub(crate) fn costs(column: &dyn Array) -> Result<Vec<f64>> {
    let c = cast(column, &DataType::Float64)?;
    Ok(c.as_primitive::<Float64Type>().iter().map(|v| v.unwrap_or(1.0)).collect())
}

/// The calls in flight of a stage: halved on OOM, grown by one per success, within `1..=max`.
pub(crate) struct Limit {
    max: usize,
    state: Mutex<(usize, usize)>,
    freed: Notify,
}

pub(crate) struct Permit<'a>(&'a Limit);

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().1 -= 1;
        self.0.freed.notify_waiters();
    }
}

impl Limit {
    pub(crate) fn new(max: usize) -> Limit {
        let max = max.max(1);
        Limit { max, state: Mutex::new((max, 0)), freed: Notify::new() }
    }

    /// Calls in flight at most.
    pub(crate) fn max(&self) -> usize {
        self.max
    }

    #[cfg(test)]
    pub(crate) fn now(&self) -> usize {
        self.state.lock().unwrap().0
    }

    pub(crate) async fn acquire(&self) -> Permit<'_> {
        loop {
            let freed = self.freed.notified();
            {
                let mut s = self.state.lock().unwrap();
                if s.1 < s.0 {
                    s.1 += 1;
                    return Permit(self);
                }
            }
            freed.await;
        }
    }

    pub(crate) fn oom(&self) {
        let mut s = self.state.lock().unwrap();
        s.0 = (s.0 / 2).max(1);
    }

    pub(crate) fn success(&self) {
        let mut s = self.state.lock().unwrap();
        s.0 = (s.0 + 1).min(self.max);
        drop(s);
        self.freed.notify_waiters();
    }
}

/// What a call over some rows gave.
pub(crate) type Called<T> = Vec<(Vec<usize>, Result<T, Failure>)>;

/// Runs `call` over each group of rows, under `limit`, splitting and retrying per `policy`.
pub(crate) async fn attempt<'a, T: Send + 'a>(
    groups: Vec<Vec<usize>>,
    policy: &'a Policy,
    limit: &'a Limit,
    call: &'a (dyn Fn(Vec<usize>) -> BoxFuture<'a, Result<T, Fault>> + Sync),
) -> Called<T> {
    let runs = groups.into_iter().map(|rows| one(rows, 0, policy, limit, call));
    futures::future::join_all(runs).await.into_iter().flatten().collect()
}

fn one<'a, T: Send + 'a>(
    rows: Vec<usize>,
    tried: u32,
    policy: &'a Policy,
    limit: &'a Limit,
    call: &'a (dyn Fn(Vec<usize>) -> BoxFuture<'a, Result<T, Fault>> + Sync),
) -> BoxFuture<'a, Called<T>> {
    Box::pin(async move {
        let permit = limit.acquire().await;
        let got = call(rows.clone()).await;
        drop(permit);
        let fault = match got {
            Ok(t) => {
                limit.success();
                return vec![(rows, Ok(t))];
            }
            Err(fault) => fault,
        };
        let oom = matches!(fault, Fault::Oom(_));
        if oom {
            limit.oom();
        }
        if rows.len() > 1 {
            let (a, b) = rows.split_at(rows.len() / 2);
            let halves =
                [one(a.to_vec(), tried, policy, limit, call), one(b.to_vec(), tried, policy, limit, call)];
            return futures::future::join_all(halves).await.into_iter().flatten().collect();
        }
        let tried = tried + 1;
        match (oom, tried < policy.retries) {
            (false, true) => {
                let wait = policy.backoff.wait(tried - 1, Duration::ZERO).unwrap_or_default();
                tokio::time::sleep(wait).await;
                one(rows, tried, policy, limit, call).await
            }
            _ => vec![(rows, Err(Failure { fault, attempts: tried }))],
        }
    })
}

/// One failure record per failed row: `_id`, `column`, `error_type`, `message`, `traceback`,
/// `op`, `call` (the call key), `attempts` and `time`.
pub(crate) fn records(
    batch: &RecordBatch,
    column: &str,
    op: &str,
    failed: &[(usize, String, &Failure)],
) -> Result<Option<RecordBatch>> {
    if failed.is_empty() {
        return Ok(None);
    }
    let ids = batch.column_by_name("_id").ok_or_else(|| Error::Invalid("rows without _id".into()))?;
    let ids = take(ids, &UInt32Array::from_iter_values(failed.iter().map(|f| f.0 as u32)), None)?;
    let text = |f: &dyn Fn(&(usize, String, &Failure)) -> String| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(failed.iter().map(f)))
    };
    let micros = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    let time =
        TimestampMicrosecondArray::from(vec![micros.as_micros() as i64; failed.len()]).with_timezone("UTC");
    Ok(Some(RecordBatch::try_from_iter([
        ("_id", ids),
        ("column", text(&|_| column.to_owned())),
        ("error_type", text(&|f| f.2.texts().0.to_owned())),
        ("message", text(&|f| f.2.texts().1.to_owned())),
        ("traceback", text(&|f| f.2.texts().2.to_owned())),
        ("op", text(&|_| op.to_owned())),
        ("call", text(&|f| f.1.clone())),
        ("attempts", Arc::new(UInt32Array::from_iter_values(failed.iter().map(|f| f.2.attempts)))),
        ("time", Arc::new(time)),
    ])?))
}

/// Work released in arrival order: tasks run concurrently, at most `n` at once, and each one's
/// release step runs after the one before it released.
pub(crate) struct Ordered {
    permits: Arc<Semaphore>,
    tail: Option<oneshot::Receiver<()>>,
    tasks: VecDeque<JoinHandle<Result<()>>>,
}

impl Ordered {
    pub(crate) fn new(n: usize) -> Ordered {
        Ordered { permits: Arc::new(Semaphore::new(n)), tail: None, tasks: VecDeque::new() }
    }

    /// Room for one more task.
    pub(crate) fn permit(&self) -> impl Future<Output = OwnedSemaphorePermit> + Send + 'static {
        let permits = self.permits.clone();
        async move { permits.acquire_owned().await.expect("the permits never close") }
    }

    /// Runs `work`, then `release` on its output once every earlier task released.
    pub(crate) fn spawn<T: Send + 'static>(
        &mut self,
        permit: OwnedSemaphorePermit,
        work: impl Future<Output = Result<T>> + Send + 'static,
        release: impl FnOnce(T) -> BoxFuture<'static, Result<()>> + Send + 'static,
    ) {
        let (done, next) = oneshot::channel();
        let before = self.tail.replace(next);
        self.tasks.push_back(tokio::spawn(async move {
            let out = work.await;
            if let Some(before) = before {
                drop(before.await);
            }
            let released = match out {
                Ok(t) => release(t).await,
                Err(e) => Err(e),
            };
            drop((done.send(()), permit));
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
#[path = "tests/batcher.rs"]
mod tests;
