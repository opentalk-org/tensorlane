//! Per-row call packing, retries, OOM splits, and concurrency limits.

use crate::flight::Answer;
use crate::procs::Slots;
pub(crate) use crate::records::{Failure, Oom};
use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray, types::Float64Type};
use arrow_schema::DataType;
use fg_logic::ir::BatchSpec;
use fg_model::config::Backoff;
use fg_model::wire::{Call, Msg};
use fg_model::{Error, Result};
use lance::deps::datafusion::arrow::compute::cast;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;
use tokio::sync::Notify;

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Fault {
    User { type_name: String, message: String, traceback: String },
    Oom(Oom, String),
    Lost(String),
}

impl Fault {
    pub(crate) fn timed_out(&self) -> bool {
        matches!(self, Fault::User { type_name, .. } if type_name == "TimeoutError")
    }

    fn of(e: Error) -> Fault {
        match e {
            Error::Oom(m) => Fault::Oom(Oom::Killed, m),
            e => Fault::Lost(e.to_string()),
        }
    }
}

pub(crate) async fn exchange(
    slots: &Slots<'_>,
    call: Call,
    (timeout, turn, opened): (Option<Duration>, Option<crate::slots::Turn>, &mut std::time::Instant),
    seen: &mut (dyn FnMut(&Msg) + Send),
) -> Result<Vec<Msg>, Fault> {
    let timed_out = || timed_out(timeout.expect("only a deadline expires"));
    let stream = slots.call_in_turn(call, turn).await.map_err(Fault::of)?;
    *opened = std::time::Instant::now();
    let at = timeout.map(|t| tokio::time::Instant::now() + t);
    let expired = || async move {
        match at {
            Some(at) => tokio::time::sleep_until(at).await,
            None => std::future::pending().await,
        }
    };
    let mut replies = vec![];
    loop {
        let m = tokio::select! {
            m = stream.recv() => Some(m.map_err(Fault::of)?),
            _ = expired() => None,
        };
        match m {
            None => return (stream.abandon(), Err(timed_out())).1,
            Some(None) => return Ok(replies),
            Some(Some(Msg::Error { type_name, message, traceback })) => {
                return Err(raised(type_name, message, traceback));
            }
            Some(Some(m)) => (seen(&m), replies.push(m)).1,
        }
    }
}

pub(crate) fn raised(type_name: String, message: String, traceback: String) -> Fault {
    match type_name == "MemoryError" || message.contains("CUDA out of memory") {
        true => Fault::Oom(Oom::Raised, format!("{type_name}: {message}")),
        false => Fault::User { type_name, message, traceback },
    }
}

pub(crate) fn timed_out(t: Duration) -> Fault {
    let (type_name, traceback) = ("TimeoutError".into(), String::new());
    Fault::User { type_name, message: format!("the call ran over its timeout of {t:?}"), traceback }
}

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
            Msg::Batch(_) | Msg::Stats(_) | Msg::Gave(_) => {}
            m => return Err(Fault::Lost(format!("the worker replied {m:?} to a row call"))),
        }
    }
    let all = match (arrays.is_empty(), rows) {
        (true, 0) => return Ok(((meta, arrow_array::new_null_array(&DataType::Null, 0)), bad)),
        (true, _) => return Err(Fault::Lost("the worker replied with no value".into())),
        (false, _) => {
            let mut ty = DataType::Null;
            for a in &arrays {
                ty = fg_store::schema::widen("value", &ty, a.data_type())
                    .map_err(|e| Fault::Lost(e.to_string()))?;
            }
            let cast_arrays: Vec<ArrayRef> = arrays
                .into_iter()
                .map(|a| match a.data_type() {
                    t if *t == ty => Ok(a),
                    DataType::Null => Ok(arrow_array::new_null_array(&ty, a.len())),
                    _ => fg_store::schema::cast("value", &a, &ty).map_err(|e| Fault::Lost(e.to_string())),
                })
                .collect::<Result<_, _>>()?;
            let parts: Vec<&dyn Array> = cast_arrays.iter().map(|a| a.as_ref()).collect();
            lance::deps::datafusion::arrow::compute::concat(&parts).map_err(|e| Fault::Lost(e.to_string()))?
        }
    };
    match all.len() == rows {
        true => Ok(((meta, all), bad)),
        false => Err(Fault::Lost(format!("{} values replied to a call of {rows} rows", all.len()))),
    }
}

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

#[derive(Clone, Debug)]
pub(crate) struct Policy {
    pub(crate) retries: u32,
    pub(crate) timeout: Option<Duration>,
    pub(crate) backoff: Backoff,
}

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

pub(crate) fn costs(column: &dyn Array) -> Result<Vec<f64>> {
    let c = cast(column, &DataType::Float64)?;
    Ok(c.as_primitive::<Float64Type>().iter().map(|v| v.unwrap_or(1.0)).collect())
}

pub(crate) struct Limit {
    max: usize,
    state: Mutex<(usize, usize)>,
    freed: Notify,
    done: Notify,
    rows: AtomicUsize,
    growing: AtomicBool,
    cap: AtomicUsize,
}

pub(crate) struct Permit<'a>(&'a Limit);

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let idle = {
            let mut s = self.0.state.lock().unwrap();
            s.1 -= 1;
            s.1 < (self.0.max / QUEUED).max(1)
        };
        self.0.freed.notify_waiters();
        if idle {
            self.0.done.notify_waiters();
        }
    }
}

impl Limit {
    #[cfg(test)]
    pub(crate) fn new(max: usize) -> Limit {
        Self::with_rows(max, 1)
    }

    pub(crate) fn with_rows(max: usize, initial: usize) -> Limit {
        let max = max.max(1);
        let (state, freed, done) = (Mutex::new((max, 0)), Notify::new(), Notify::new());
        Limit {
            max,
            state,
            freed,
            done,
            rows: initial.max(1).into(),
            growing: false.into(),
            cap: usize::MAX.into(),
        }
    }

    pub(crate) async fn wait_done(&self) {
        let notified = self.done.notified();
        if self.state.lock().unwrap().1 >= (self.max / QUEUED).max(1) {
            notified.await;
        }
    }

    pub(crate) fn max(&self) -> usize {
        self.max
    }

    pub(crate) async fn acquire(&self) -> Permit<'_> {
        loop {
            let freed = self.freed.notified();
            {
                let mut s = self.state.lock().unwrap();
                if s.1 < s.0 {
                    return (s.1 += 1, Permit(self)).1;
                }
            }
            freed.await;
        }
    }

    pub(crate) fn oom(&self) {
        let mut s = self.state.lock().unwrap();
        s.0 = (s.0 / 2).max(1);
        self.rows.store((self.rows() / 2).max(1), Relaxed);
        self.growing.store(false, Relaxed);
    }

    pub(crate) fn oom_at(&self, rows: usize) {
        let next = (rows / 2).max(1);
        if next < self.cap.fetch_min(next, Relaxed) {
            self.oom();
        }
    }

    pub(crate) fn cap(&self) -> usize {
        self.cap.load(Relaxed)
    }

    pub(crate) fn capped(&self, batch: Option<&BatchSpec>) -> Option<BatchSpec> {
        let cap = self.cap().min(u32::MAX as usize) as u32;
        batch.map(|b| BatchSpec { max_items: b.max_items.min(cap), ..b.clone() })
    }

    pub(crate) fn per_call(&self, batch: Option<&BatchSpec>) -> usize {
        batch.map_or_else(|| self.cut(), |b| (b.max_items.max(1) as usize).min(self.cap()))
    }

    pub(crate) fn restart(&self) {
        self.rows.store(1, Relaxed);
        self.growing.store(false, Relaxed);
    }

    pub(crate) fn cut(&self) -> usize {
        let grow = |now: usize| self.growing.load(Relaxed).then_some((2 * now).min(MAX_ROWS));
        self.rows.try_update(Relaxed, Relaxed, grow).unwrap_or_else(|now| now)
    }

    pub(crate) fn rows(&self) -> usize {
        self.rows.load(Relaxed)
    }

    pub(crate) fn timed(&self, rows: usize, took: Duration) {
        let now = self.rows();
        let fit = (rows as f64 * QUICK.as_secs_f64() / took.as_secs_f64().max(1e-9)) as usize;
        let next = match took {
            t if t < QUICK => now.max((2 * now).min(fit)).min(MAX_ROWS),
            t if t > 8 * QUICK => (now / 2).max(1),
            _ => now,
        };
        self.rows.store(next, Relaxed);
        self.growing.store(took < QUICK, Relaxed);
    }

    pub(crate) fn success(&self) {
        let mut s = self.state.lock().unwrap();
        s.0 = (s.0 + 1).min(self.max);
        drop(s);
        self.freed.notify_waiters();
        self.done.notify_waiters();
    }
}

pub(crate) const QUEUED: usize = 2;
pub(crate) const QUICK: Duration = Duration::from_millis(25);
const MAX_ROWS: usize = 65536;
const CALL_BYTES: usize = 64 << 20;

pub(crate) fn fit(batch: &arrow_array::RecordBatch) -> usize {
    let bytes = batch.get_array_memory_size().max(1);
    (CALL_BYTES as u128 * batch.num_rows() as u128 / bytes as u128).max(1) as usize
}

pub(crate) fn lease_ve_maps(
    lease: &fg_model::wire::Lease,
    graph: &fg_logic::ir::GraphSpec,
) -> (
    std::collections::BTreeMap<fg_model::ids::FileId, (fg_model::ids::Key, u64)>,
    std::collections::BTreeMap<String, fg_model::ids::Key>,
) {
    let gs = lease
        .state
        .files
        .iter()
        .filter(|f| f.id == f.fragment)
        .map(|f| (f.id, (crate::storage::file_group_key(f), f.rows)))
        .collect();
    let es =
        lease.heads.iter().find(|h| h.1 == lease.table).map(|h| format!("{}.", h.0)).map_or_default(|pfx| {
            graph
                .edge_hashes
                .iter()
                .filter_map(|(k, &v)| Some((k.strip_prefix(&pfx)?.to_owned(), v)))
                .collect()
        });
    (gs, es)
}

#[cfg(test)]
pub(crate) async fn commit_fragment(
    store: &fg_store::objstore::Store,
    cat: &fg_store::commit::StoreCatalog,
    table: fg_model::ids::TableId,
    id: fg_model::ids::FileId,
    rows: &arrow_array::RecordBatch,
) -> fg_model::Result<(fg_model::record::File, u64)> {
    let f = crate::storage::write_fragment(store, table, id, rows).await?;
    let op = fg_model::edge::CommitOp::AppendSource {
        source_id: format!("t{}", table.0),
        seq: id.0,
        group: crate::storage::ref_group_key(table, &f),
    };
    let v = cat.commit(store, vec![op], 0).await?.seq;
    let span = f.span.as_ref().and_then(|s| serde_json::to_string(s).ok()).unwrap_or_default();
    let extra = serde_json::to_string(&f.extra).unwrap_or_default();
    let rec = fg_model::record::File {
        table_id: table,
        id,
        fragment: id,
        column_name: None,
        op_key: None,
        value_type: None,
        version: v,
        rows: f.rows,
        tail_start: f.tail.start,
        tail_end: f.tail.end,
        size: f.size,
        retired: None,
        extra,
        span,
    };
    Ok((rec, v))
}

#[cfg(test)]
#[path = "tests/batcher.rs"]
mod tests;
