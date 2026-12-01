//! Calls of per-row work (core-model §5 "Attempts"): packing rows into calls, attempts, OOM
//! splits and the concurrency limit.
//!
//! - **Packing.** A `Batch` op's rows go into calls of at most `max_items` rows and, with a cost
//!   column, at most `max_cost` total cost, cheapest first; a row costing more goes alone. A row
//!   op's rows go into calls of `Limit::rows` rows, which the worker runs one by one, each with
//!   its own seed (dynamic batching: it doubles while calls are quick and halves when slow).
//! - **Attempts.** A failed call of several rows (an OOM, or any failure of a `Batch` call) is
//!   halved and each half called again, so successful siblings keep their values and a bad row is
//!   isolated. A row a row op's call reports failed is called again alone; a failed single row is
//!   called again up to `retries` attempts in all, after the backoff of
//!   `fg_model::config::Backoff`; an OOM of a single row is final: it cannot fit alone. A timeout
//!   (per row of the call) is a failed attempt; in a call of several rows each row goes again
//!   alone, as halves would each wait out a timeout again.
//! - **Order.** `Ordered` runs work concurrently and releases it in arrival order.
//! - **Concurrency.** Calls in flight are limited; an OOM halves the limit and each success grows
//!   it by one, up to the op's maximum.

use crate::procs::Slots;
use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::DataType;
use fg_logic::ir::BatchSpec;
use fg_model::config::Backoff;
use fg_model::wire::{Call, Msg};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use lance::deps::datafusion::arrow::compute::cast;
use std::sync::Mutex;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;
use tokio::sync::Notify;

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
    pub(crate) fn timed_out(&self) -> bool {
        matches!(self, Fault::User { type_name, .. } if type_name == "TimeoutError")
    }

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
    pub(crate) fn texts(&self) -> (&str, &str, &str) {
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

pub(crate) fn values(replies: Vec<Msg>, rows: usize) -> Answer<(Meta, ArrayRef)> {
    let (mut arrays, mut meta, mut bad) = (vec![], Meta::new(), vec![]);
    for m in replies {
        match m {
            Msg::Batch(b) if b.num_columns() > 0 => {
                let at = b.schema().index_of("value").unwrap_or(0);
                meta.extend(b.schema().field(at).metadata().clone());
                let done: usize = arrays.iter().map(|a: &ArrayRef| a.len()).sum();
                bad.extend(row_errors(&b)?.into_iter().map(|(i, f)| (done + i, f)));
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
        true => Ok(((meta, all), bad)),
        false => Err(Fault::Lost(format!("{} values replied to a call of {rows} rows", all.len()))),
    }
}

/// The rows of a reply batch whose user code raised: its `__fg_error` column holds the `Error`
/// fields as JSON, null for a row that returned.
fn row_errors(b: &RecordBatch) -> Result<Vec<(usize, Fault)>, Fault> {
    let Some(errors) = b.column_by_name("__fg_error").and_then(|c| c.as_string_opt::<i32>()) else {
        return Ok(vec![]);
    };
    let parse = |(i, e): (usize, Option<&str>)| {
        let e: serde_json::Value = serde_json::from_str(e?).ok()?;
        let text = |k: &str| e[k].as_str().unwrap_or_default().to_owned();
        Some((i, raised(text("type_name"), text("message"), text("traceback"))))
    };
    Ok(errors.iter().enumerate().filter_map(parse).collect())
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
/// first. Without a `Batch` spec, calls of `per_call` rows.
pub(crate) fn pack(
    n: usize,
    per_call: usize,
    costs: Option<&[f64]>,
    spec: Option<&BatchSpec>,
) -> Vec<Vec<usize>> {
    let Some(spec) = spec else {
        return (0..n).collect::<Vec<_>>().chunks(per_call.max(1)).map(<[_]>::to_vec).collect();
    };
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
    /// A row op's rows per call (dynamic batching).
    rows: std::sync::atomic::AtomicUsize,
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
        Limit { max, state: Mutex::new((max, 0)), freed: Notify::new(), rows: 1.into() }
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
        self.rows.store((self.rows() / 2).max(1), Relaxed);
    }

    /// Rows per call start over at one.
    pub(crate) fn restart(&self) {
        self.rows.store(1, Relaxed);
    }

    /// A row op's rows per call now.
    pub(crate) fn rows(&self) -> usize {
        self.rows.load(Relaxed)
    }

    /// A call of `rows` rows took `took`: a quick call doubles the rows per call, up to as many
    /// as its time per row says would still be quick (calls in flight at a smaller size count
    /// too, so growth does not wait for a call of the current size); a slow one halves them.
    pub(crate) fn timed(&self, rows: usize, took: Duration) {
        let now = self.rows();
        let fit = (rows as f64 * QUICK.as_secs_f64() / took.as_secs_f64().max(1e-9)) as usize;
        let next = match took {
            t if t < QUICK => now.max((2 * now).min(fit)).min(MAX_ROWS),
            t if t > 8 * QUICK => (now / 2).max(1),
            _ => now,
        };
        self.rows.store(next, Relaxed);
    }

    pub(crate) fn success(&self) {
        let mut s = self.state.lock().unwrap();
        s.0 = (s.0 + 1).min(self.max);
        drop(s);
        self.freed.notify_waiters();
    }
}

/// A call this quick grows the rows per call; one 8 times as slow shrinks them.
const QUICK: Duration = Duration::from_millis(25);
const MAX_ROWS: usize = 1024;

/// What a call over some rows gave.
pub(crate) type Called<T> = Vec<(Vec<usize>, Result<T, Failure>)>;

/// Runs `call` over each group of rows, under `limit`, splitting and retrying per `policy`.
pub(crate) async fn attempt<'a, T: Send + 'a>(
    groups: Vec<Vec<usize>>,
    policy: &'a Policy,
    limit: &'a Limit,
    call: &'a Attempt<'a, T>,
) -> Called<T> {
    let runs = groups.into_iter().map(|rows| one(rows, 0, policy, limit, call));
    futures::future::join_all(runs).await.into_iter().flatten().collect()
}

fn one<'a, T: Send + 'a>(
    rows: Vec<usize>,
    tried: u32,
    policy: &'a Policy,
    limit: &'a Limit,
    call: &'a Attempt<'a, T>,
) -> BoxFuture<'a, Called<T>> {
    Box::pin(async move {
        let (permit, started) = (limit.acquire().await, std::time::Instant::now());
        let got = call(rows.clone()).await;
        drop(permit);
        let fault = match got {
            Ok((_, mut bad)) if rows.len() == 1 && !bad.is_empty() => bad.swap_remove(0).1,
            Ok((t, bad)) => {
                limit.success();
                limit.timed(rows.len(), started.elapsed());
                // Rows that raised go again alone; their entries come later, so they win.
                let alone = bad
                    .into_iter()
                    .map(|(i, f)| again(rows[i], tried, f, rows.len() > 1, policy, limit, call));
                let alone = futures::future::join_all(alone).await.into_iter().flatten();
                return std::iter::once((rows, Ok(t))).chain(alone).collect();
            }
            Err(fault) => fault,
        };
        if rows.len() > 1 && fault.timed_out() {
            limit.restart(); // halves would each wait out a timeout: rows go alone
            let alone = rows.into_iter().map(|r| one(vec![r], tried, policy, limit, call));
            return futures::future::join_all(alone).await.into_iter().flatten().collect();
        }
        if rows.len() > 1 {
            if matches!(fault, Fault::Oom(_)) {
                limit.oom();
            }
            let (a, b) = rows.split_at(rows.len() / 2);
            let halves =
                [one(a.to_vec(), tried, policy, limit, call), one(b.to_vec(), tried, policy, limit, call)];
            return futures::future::join_all(halves).await.into_iter().flatten().collect();
        }
        again(rows[0], tried, fault, false, policy, limit, call).await
    })
}

/// What a call over some rows gave: its value and the rows (by index in the call) whose code raised.
pub(crate) type Answer<T> = Result<(T, Vec<(usize, Fault)>), Fault>;

/// A call over some rows.
pub(crate) type Attempt<'a, T> = dyn Fn(Vec<usize>) -> BoxFuture<'a, Answer<T>> + Sync + 'a;

/// After `row` failed with `fault`: called again alone while attempts remain. An OOM in a call of
/// several rows (`shared`) may fit alone, so it costs no attempt; alone it is final.
fn again<'a, T: Send + 'a>(
    row: usize,
    tried: u32,
    fault: Fault,
    shared: bool,
    policy: &'a Policy,
    limit: &'a Limit,
    call: &'a Attempt<'a, T>,
) -> BoxFuture<'a, Called<T>> {
    Box::pin(async move {
        let oom = matches!(fault, Fault::Oom(_));
        if oom {
            limit.oom();
        }
        let tried = tried + u32::from(!(oom && shared));
        match (oom && !shared, tried < policy.retries) {
            (false, true) => {
                let wait = policy.backoff.wait(tried.saturating_sub(1), Duration::ZERO).unwrap_or_default();
                tokio::time::sleep(wait).await;
                one(vec![row], tried, policy, limit, call).await
            }
            _ => vec![(vec![row], Err(Failure { fault, attempts: tried.max(1) }))],
        }
    })
}

#[cfg(test)]
#[path = "tests/batcher.rs"]
mod tests;
