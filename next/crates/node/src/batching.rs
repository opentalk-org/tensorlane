//! Dynamic batching for 1→1 ops with `batch=` (spec 7.3-7.4): one queue per op, call
//! arguments and input schema. The queue takes a window of pending rows from every caller,
//! sorts it by cost, and packs batches of at most `max_items` rows and `max_cost` cost,
//! waiting at most `max_wait` for a batch to fill. A batch that runs out of memory or fails
//! in every row is split in half and both halves are sent again, so a bad row fails alone
//! after about log2 n calls; a single row is final. Until the op has returned a value, failed
//! batches split at most log2(max_items) + 1 times in all. While every slot is taken, the
//! next batch is prepared (decoded, its blobs fetched) but not sent. Nothing queued is ever
//! withdrawn (spec 6.31). Batching only decides placement: it never touches keys or values.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::compute::interleave_record_batch;
use fg_core::{Error, Result};
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

/// A window holds this many batches' worth of rows before it is packed without waiting.
const WINDOW_BATCHES: usize = 4;

/// After running out of memory, the queue allows one more batch in flight per this many
/// batches that fit.
const GROW_AFTER: usize = 8;

/// How one queue packs and sends. `inflight` = worker processes × `concurrency` of the op.
#[derive(Clone)]
pub struct Policy {
    pub max_items: usize,
    pub max_cost: Option<f64>,
    pub max_wait: Duration,
    pub inflight: usize,
    /// Prepares the next packed batch while every slot is taken (spec 7.4).
    pub prepare: Option<Prepare>,
}

/// Prepares a packed batch before a slot frees (decode, `fetch_blobs`), without sending it.
pub type Prepare = Arc<dyn Fn(&RecordBatch) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// How a packed batch of `rows` rows went, from what its worker returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fit {
    /// Some rows or all have values.
    Ran,
    /// Every row failed: split the batch and retry, so that only a bad row fails.
    Failed,
    /// The batch ran out of memory: split it, retry, and send fewer batches at once.
    OutOfMemory,
}

/// What a worker returned for one packed batch.
pub trait Outcome: Send + Sync + 'static {
    fn fit(&self, rows: usize) -> Fit;
}

/// The share of one packed batch that belongs to one submission.
pub struct Part<O> {
    pub outcome: Arc<O>,
    /// (row in the packed batch, row in the submission).
    pub rows: Vec<(u32, u32)>,
}

pub type Dispatch<O> = Arc<dyn Fn(RecordBatch) -> BoxFuture<'static, Result<O>> + Send + Sync>;

/// The one message of the queue channel.
struct Submit<O> {
    input: RecordBatch,
    costs: Vec<f64>,
    reply: oneshot::Sender<Result<Vec<Part<O>>>>,
}

/// A handle to one batching queue. Dropping every handle ends the queue once its rows are done.
pub struct Batcher<O> {
    tx: mpsc::Sender<Submit<O>>,
    /// Why the queue task stopped, when it did (open-fixes 4f-I rule 3, spec 7.25).
    stopped: Arc<OnceLock<Error>>,
}

impl<O> Clone for Batcher<O> {
    fn clone(&self) -> Self {
        Batcher {
            tx: self.tx.clone(),
            stopped: self.stopped.clone(),
        }
    }
}

impl<O: Outcome> Batcher<O> {
    pub fn spawn(policy: Policy, dispatch: Dispatch<O>) -> Batcher<O> {
        let (tx, rx) = mpsc::channel(policy.inflight.max(1) * WINDOW_BATCHES);
        let stopped: Arc<OnceLock<Error>> = Arc::default();
        let task = tokio::spawn(Queue::new(policy, dispatch).run(rx));
        let s = stopped.clone();
        tokio::spawn(async move {
            if let Err(e) = task.await {
                let why = match e.try_into_panic() {
                    Ok(p) => p
                        .downcast_ref::<String>()
                        .cloned()
                        .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
                        .unwrap_or_else(|| "panic".into()),
                    Err(e) => e.to_string(),
                };
                let _ = s.set(Error::Worker(why));
            }
        });
        Batcher { tx, stopped }
    }

    /// Queue the rows of `input` (one cost per row) and wait for every row's batch.
    pub async fn submit(&self, input: RecordBatch, costs: Vec<f64>) -> Result<Vec<Part<O>>> {
        if input.num_rows() == 0 {
            return Ok(Vec::new());
        }
        if costs.len() != input.num_rows() {
            return Err(Error::Worker(format!(
                "{} costs for {} rows",
                costs.len(),
                input.num_rows()
            )));
        }
        let (reply, rx) = oneshot::channel();
        if self
            .tx
            .send(Submit {
                input,
                costs,
                reply,
            })
            .await
            .is_err()
        {
            return Err(self.stopped_error());
        }
        match rx.await {
            Ok(r) => r,
            Err(_) => Err(self.stopped_error()),
        }
    }

    fn stopped_error(&self) -> Error {
        let why = self
            .stopped
            .get()
            .map(|e| e.to_string())
            .unwrap_or_else(|| "it ended".into());
        Error::Worker(format!("batching queue stopped: {why}"))
    }
}

struct Waiting<O> {
    input: RecordBatch,
    reply: Option<oneshot::Sender<Result<Vec<Part<O>>>>>,
    remaining: usize,
    parts: Vec<Part<O>>,
}

/// (submission, row in it).
type Row = (u64, u32);

struct Queue<O> {
    policy: Policy,
    dispatch: Dispatch<O>,
    next_sub: u64,
    subs: HashMap<u64, Waiting<O>>,
    pending: Vec<(Row, f64)>,
    has_costs: bool,
    oldest: Option<Instant>,
    ready: VecDeque<Vec<Row>>,
    /// The next batch, built and handed to `policy.prepare` while every slot was taken.
    prepared: Option<(Vec<Row>, RecordBatch)>,
    /// Rows sent again after an out-of-memory split: the first attempt may have opened
    /// their GPU handles, so they go without them.
    resent: HashSet<Row>,
    /// Batches allowed in flight: `policy.inflight`, halved by each out-of-memory outcome
    /// and grown back by one per `GROW_AFTER` batches that fit.
    limit: usize,
    fitted: usize,
    /// Some batch of this queue returned values.
    ran: bool,
    /// Failed batches split before any batch returned values.
    blind: usize,
}

impl<O: Outcome> Queue<O> {
    fn new(policy: Policy, dispatch: Dispatch<O>) -> Queue<O> {
        Queue {
            dispatch,
            next_sub: 0,
            subs: HashMap::new(),
            pending: Vec::new(),
            has_costs: false,
            oldest: None,
            ready: VecDeque::new(),
            prepared: None,
            resent: HashSet::new(),
            limit: policy.inflight.max(1),
            fitted: 0,
            ran: false,
            blind: 0,
            policy,
        }
    }

    async fn run(mut self, mut rx: mpsc::Receiver<Submit<O>>) {
        let mut inflight = FuturesUnordered::new();
        let mut open = true;
        loop {
            let uniform = self.policy.max_cost.is_none() && !self.has_costs;
            let window = if uniform {
                self.policy.max_items
            } else {
                self.policy.max_items * WINDOW_BATCHES
            };
            let due = self
                .oldest
                .is_some_and(|t| t + self.policy.max_wait <= Instant::now());
            if !self.pending.is_empty() && (!open || due || self.pending.len() >= window) {
                self.pack();
            }
            while inflight.len() < self.limit {
                let next = match self.prepared.take() {
                    Some((chunk, input)) => Ok((chunk, input)),
                    None => match self.ready.pop_front() {
                        Some(chunk) => match self.input_of(&chunk) {
                            Ok(i) => Ok((chunk, i)),
                            Err(e) => Err((chunk, e)),
                        },
                        None => break,
                    },
                };
                match next {
                    Ok((chunk, input)) => {
                        let fut = (self.dispatch)(input);
                        inflight.push(async move { (chunk, fut.await) });
                    }
                    Err((chunk, e)) => self.fail(&chunk, e),
                }
            }
            // Every slot is taken: the next batch is made ready to go (spec 7.4).
            if inflight.len() >= self.limit
                && self.prepared.is_none()
                && let Some(prepare) = self.policy.prepare.clone()
                && let Some(chunk) = self.ready.pop_front()
            {
                match self.input_of(&chunk) {
                    Ok(input) => {
                        let fut = prepare(&input);
                        tokio::spawn(async move {
                            if let Err(e) = fut.await {
                                tracing::debug!("preparing a batch: {e}");
                            }
                        });
                        self.prepared = Some((chunk, input));
                    }
                    Err(e) => self.fail(&chunk, e),
                }
            }
            if !open
                && self.pending.is_empty()
                && self.ready.is_empty()
                && self.prepared.is_none()
                && inflight.is_empty()
            {
                return;
            }
            let deadline = (!self.pending.is_empty())
                .then_some(self.oldest)
                .flatten()
                .map(|t| t + self.policy.max_wait);
            tokio::select! {
                s = rx.recv(), if open => match s {
                    Some(s) => self.add(s.input, s.costs, s.reply),
                    None => open = false,
                },
                Some((chunk, outcome)) = inflight.next(), if !inflight.is_empty() => {
                    self.finish(chunk, outcome);
                }
                _ = sleep_until(deadline), if deadline.is_some() => {}
            }
        }
    }

    fn add(
        &mut self,
        input: RecordBatch,
        costs: Vec<f64>,
        reply: oneshot::Sender<Result<Vec<Part<O>>>>,
    ) {
        let id = self.next_sub;
        self.next_sub += 1;
        for (i, c) in costs.iter().enumerate() {
            if *c != 0.0 {
                self.has_costs = true;
            }
            self.pending.push(((id, i as u32), *c));
        }
        self.oldest.get_or_insert_with(Instant::now);
        self.subs.insert(
            id,
            Waiting {
                remaining: input.num_rows(),
                input,
                reply: Some(reply),
                parts: Vec::new(),
            },
        );
    }

    /// Sort the window by cost and cut it into batches.
    fn pack(&mut self) {
        let mut window = std::mem::take(&mut self.pending);
        let sort = self.policy.max_cost.is_some() || self.has_costs;
        self.has_costs = false;
        self.oldest = None;
        if sort {
            window.sort_by(|a, b| a.1.total_cmp(&b.1));
        }
        let mut cur: Vec<Row> = Vec::new();
        let mut total = 0.0;
        for (row, cost) in window {
            let over_cost = self.policy.max_cost.is_some_and(|m| total + cost > m);
            if !cur.is_empty() && (cur.len() >= self.policy.max_items || over_cost) {
                self.ready.push_back(std::mem::take(&mut cur));
                total = 0.0;
            }
            cur.push(row);
            total += cost;
        }
        if !cur.is_empty() {
            self.ready.push_back(cur);
        }
    }

    fn input_of(&self, chunk: &[Row]) -> Result<RecordBatch> {
        let input = if let Some(&(s0, r0)) = chunk.first()
            && chunk
                .iter()
                .enumerate()
                .all(|(i, &(s, r))| s == s0 && r as usize == r0 as usize + i)
        {
            self.subs[&s0].input.slice(r0 as usize, chunk.len())
        } else {
            let mut order: Vec<u64> = Vec::new();
            let mut at: HashMap<u64, usize> = HashMap::new();
            let indices: Vec<(usize, usize)> = chunk
                .iter()
                .map(|(s, r)| {
                    let k = *at.entry(*s).or_insert_with(|| {
                        order.push(*s);
                        order.len() - 1
                    });
                    (k, *r as usize)
                })
                .collect();
            let inputs: Vec<&RecordBatch> = order.iter().map(|s| &self.subs[s].input).collect();
            interleave_record_batch(&inputs, &indices).map_err(|e| Error::Worker(e.to_string()))?
        };
        if !self.resent.is_empty() && chunk.iter().any(|r| self.resent.contains(r)) {
            return Ok(fg_protocol::split_handles(&input).0);
        }
        Ok(input)
    }

    /// OOM halves the limit and splits; a failure splits up to log2(max_items) + 1 times
    /// before any value.
    fn finish(&mut self, chunk: Vec<Row>, outcome: Result<O>) {
        let outcome = match outcome {
            Ok(o) => o,
            Err(e) => return self.fail(&chunk, e),
        };
        let fit = outcome.fit(chunk.len());
        if fit == Fit::OutOfMemory {
            self.limit = (self.limit / 2).max(1);
            self.fitted = 0;
        } else {
            self.fitted += 1;
            if self.fitted >= GROW_AFTER && self.limit < self.policy.inflight.max(1) {
                self.limit += 1;
                self.fitted = 0;
            }
        }
        let split = match fit {
            Fit::Ran => {
                self.ran = true;
                false
            }
            Fit::OutOfMemory => true,
            Fit::Failed if self.ran => true,
            Fit::Failed => {
                self.blind += 1;
                self.blind <= self.policy.max_items.max(1).ilog2() as usize + 1
            }
        };
        if split && chunk.len() > 1 {
            self.resent.extend(chunk.iter().copied());
            let mut first = chunk;
            let second = first.split_off(first.len() / 2);
            self.ready.push_front(second);
            self.ready.push_front(first);
            return;
        }
        if !self.resent.is_empty() {
            for r in &chunk {
                self.resent.remove(r);
            }
        }
        let outcome = Arc::new(outcome);
        if let Some(&(s0, _)) = chunk.first()
            && chunk.iter().all(|&(s, _)| s == s0)
        {
            if let Some(w) = self.subs.get_mut(&s0) {
                let rows: Vec<(u32, u32)> = chunk
                    .iter()
                    .enumerate()
                    .map(|(i, &(_, r))| (i as u32, r))
                    .collect();
                w.remaining -= rows.len();
                w.parts.push(Part { outcome, rows });
                if w.remaining == 0 {
                    let w = self.subs.remove(&s0).expect("present above");
                    if let Some(reply) = w.reply {
                        let _ = reply.send(Ok(w.parts));
                    }
                }
            }
            return;
        }
        let mut by_sub: HashMap<u64, Vec<(u32, u32)>> = HashMap::new();
        for (i, (s, r)) in chunk.iter().enumerate() {
            by_sub.entry(*s).or_default().push((i as u32, *r));
        }
        for (s, rows) in by_sub {
            let Some(w) = self.subs.get_mut(&s) else {
                continue;
            };
            w.remaining -= rows.len();
            w.parts.push(Part {
                outcome: outcome.clone(),
                rows,
            });
            if w.remaining == 0 {
                let w = self.subs.remove(&s).expect("present above");
                if let Some(reply) = w.reply {
                    let _ = reply.send(Ok(w.parts));
                }
            }
        }
    }

    /// Fails every submission with a row in `chunk`, and drops their other rows.
    fn fail(&mut self, chunk: &[Row], e: Error) {
        let msg = disk_full_text(e).text();
        for (s, _) in chunk {
            if let Some(mut w) = self.subs.remove(s)
                && let Some(reply) = w.reply.take()
            {
                let _ = reply.send(Err(Error::Worker(msg.clone())));
            }
        }
        let failed: HashSet<u64> = chunk.iter().map(|(s, _)| *s).collect();
        self.pending.retain(|((s, _), _)| !failed.contains(s));
        if self.pending.is_empty() {
            self.oldest = None;
        }
        for c in self.ready.iter_mut() {
            c.retain(|(s, _)| !failed.contains(s));
        }
        self.ready.retain(|c| !c.is_empty());
        // A prepared batch with rows of a failed submission is built again from what is left.
        if let Some((rows, _)) = &self.prepared
            && rows.iter().any(|(s, _)| failed.contains(s))
        {
            let (mut rows, _) = self.prepared.take().expect("checked above");
            rows.retain(|(s, _)| !failed.contains(s));
            if !rows.is_empty() {
                self.ready.push_front(rows);
            }
        }
    }
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(d) => tokio::time::sleep_until(d).await,
        None => std::future::pending().await,
    }
}

/// An error whose text has ENOSPC becomes one naming the disk budget (UC078).
fn disk_full_text(e: Error) -> Error {
    let text = e.to_string();
    if !text.contains("No space left on device") {
        return e;
    }
    let budget = std::env::var("FG_DISK_CACHE").unwrap_or_else(|_| "64GiB (default)".into());
    Error::Worker(format!(
        "the node's disk is full (FG_DISK_CACHE = {budget}): {text}"
    ))
}

/// Dispatch-batch size of a per-row op on a rebalanceable stage set (spec 7.5, 6.31): 1 row
/// for a process's first batch, then ≤ 1 s of work at its measured rate, within
/// [1, `batch_rows`]. An `fg.Batch` model batch is never cut by it.
pub struct RateSizer {
    cap: usize,
}

impl RateSizer {
    pub fn new(batch_rows: usize) -> Self {
        RateSizer {
            cap: batch_rows.max(1),
        }
    }

    /// Rows for the next batch of a process whose rate is `rate` rows/s (None before its
    /// first reply).
    pub fn next_rows(&self, rate: Option<f64>) -> usize {
        match rate {
            Some(r) if r.is_finite() && r > 0.0 => (r.floor() as usize).clamp(1, self.cap),
            _ => 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use arrow::array::{AsArray, Int64Array};
    use arrow::datatypes::Int64Type;

    use super::*;

    struct Echo {
        values: Vec<i64>,
        oom: bool,
    }

    impl Outcome for Echo {
        fn fit(&self, _rows: usize) -> Fit {
            if self.oom { Fit::OutOfMemory } else { Fit::Ran }
        }
    }

    fn rows(values: &[i64]) -> RecordBatch {
        RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from(values.to_vec())) as arrow::array::ArrayRef,
        )])
        .unwrap()
    }

    /// A dispatch that records batch contents and fails batches larger than `oom_above`.
    type Seen = Arc<Mutex<Vec<Vec<i64>>>>;

    fn recorder(oom_above: usize) -> (Dispatch<Echo>, Seen) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let s = seen.clone();
        let d: Dispatch<Echo> = Arc::new(move |b: RecordBatch| {
            let values: Vec<i64> = b.column(0).as_primitive::<Int64Type>().values().to_vec();
            s.lock().unwrap().push(values.clone());
            let oom = values.len() > oom_above;
            Box::pin(async move { Ok(Echo { values, oom }) })
        });
        (d, seen)
    }

    fn policy(max_items: usize, max_cost: Option<f64>) -> Policy {
        Policy {
            max_items,
            max_cost,
            max_wait: Duration::from_millis(20),
            inflight: 2,
            prepare: None,
        }
    }

    fn values_of(input_len: usize, parts: &[Part<Echo>]) -> Vec<Option<i64>> {
        let mut out = vec![None; input_len];
        for p in parts {
            for (c, r) in &p.rows {
                out[*r as usize] = Some(p.outcome.values[*c as usize]);
            }
        }
        out
    }

    #[tokio::test]
    async fn packs_sorted_by_cost_within_max_cost() {
        let (d, seen) = recorder(usize::MAX);
        let b = Batcher::spawn(policy(10, Some(6.0)), d);
        let costs = [5.0, 1.0, 9.0, 2.0, 3.0];
        let input = rows(&[5, 1, 9, 2, 3]);
        let parts = b.submit(input, costs.to_vec()).await.unwrap();
        assert_eq!(
            values_of(5, &parts),
            vec![Some(5), Some(1), Some(9), Some(2), Some(3)]
        );
        let mut got = seen.lock().unwrap().clone();
        got.sort();
        assert_eq!(got, vec![vec![1, 2, 3], vec![5], vec![9]]);
    }

    #[tokio::test]
    async fn rows_of_several_callers_share_batches() {
        let (d, seen) = recorder(usize::MAX);
        let b = Batcher::spawn(policy(8, None), d);
        let (b1, b2, b3) = (b.clone(), b.clone(), b.clone());
        let (r1, r2, r3) = tokio::join!(
            b1.submit(rows(&[1, 2, 3]), vec![0.0; 3]),
            b2.submit(rows(&[4, 5]), vec![0.0; 2]),
            b3.submit(rows(&[6]), vec![0.0; 1]),
        );
        assert_eq!(values_of(3, &r1.unwrap()), vec![Some(1), Some(2), Some(3)]);
        assert_eq!(values_of(2, &r2.unwrap()), vec![Some(4), Some(5)]);
        assert_eq!(values_of(1, &r3.unwrap()), vec![Some(6)]);
        assert_eq!(
            seen.lock().unwrap().len(),
            1,
            "one batch for all three callers"
        );
    }

    #[tokio::test]
    async fn out_of_memory_splits_in_half_until_it_fits() {
        let (d, seen) = recorder(5);
        let b = Batcher::spawn(policy(32, None), d);
        let input: Vec<i64> = (0..32).collect();
        let parts = b.submit(rows(&input), vec![0.0; 32]).await.unwrap();
        assert_eq!(
            values_of(32, &parts),
            input.iter().map(|v| Some(*v)).collect::<Vec<_>>()
        );
        let mut sizes: Vec<usize> = seen.lock().unwrap().iter().map(|v| v.len()).collect();
        sizes.sort();
        let expected: Vec<usize> = [vec![4; 8], vec![8; 4], vec![16; 2], vec![32]].concat();
        assert_eq!(sizes, expected, "each half is retried until it fits");
    }

    #[tokio::test]
    async fn out_of_memory_halves_batches_in_flight_and_grows_back() {
        // Batches of one row; the first batch runs out of memory once.
        let now = Arc::new(Mutex::new((0usize, Vec::<usize>::new())));
        let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let (n, f) = (now.clone(), first.clone());
        let d: Dispatch<Echo> = Arc::new(move |b: RecordBatch| {
            let values: Vec<i64> = b.column(0).as_primitive::<Int64Type>().values().to_vec();
            let (n, oom) = (
                n.clone(),
                f.swap(false, std::sync::atomic::Ordering::SeqCst),
            );
            Box::pin(async move {
                {
                    let mut g = n.lock().unwrap();
                    g.0 += 1;
                    let c = g.0;
                    g.1.push(c);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
                n.lock().unwrap().0 -= 1;
                Ok(Echo { values, oom })
            })
        });
        let b = Batcher::spawn(
            Policy {
                max_items: 1,
                max_cost: None,
                max_wait: Duration::from_millis(1),
                inflight: 4,
                prepare: None,
            },
            d,
        );
        let input: Vec<i64> = (0..80).collect();
        let parts = b.submit(rows(&input), vec![0.0; 80]).await.unwrap();
        assert_eq!(values_of(80, &parts).iter().flatten().count(), 80);
        let seen = now.lock().unwrap().1.clone();
        assert_eq!(seen.iter().copied().max(), Some(4));
        let after_oom = &seen[4..12];
        assert!(after_oom.iter().all(|c| *c <= 2), "halved: {seen:?}");
        assert_eq!(seen[40..].iter().max(), Some(&4), "grown back: {seen:?}");
    }

    #[tokio::test]
    async fn a_partial_batch_waits_at_most_max_wait() {
        let (d, _) = recorder(usize::MAX);
        let b = Batcher::spawn(policy(32, None), d);
        let start = Instant::now();
        b.submit(rows(&[1, 2, 3]), vec![0.0; 3]).await.unwrap();
        let waited = start.elapsed();
        assert!(waited >= Duration::from_millis(20), "{waited:?}");
        assert!(waited < Duration::from_millis(500), "{waited:?}");
    }

    #[tokio::test]
    async fn an_op_failing_on_every_row_stops_splitting() {
        struct Bad;
        impl Outcome for Bad {
            fn fit(&self, _rows: usize) -> Fit {
                Fit::Failed
            }
        }
        let calls = Arc::new(Mutex::new(0usize));
        let c = calls.clone();
        let d: Dispatch<Bad> = Arc::new(move |_b: RecordBatch| {
            *c.lock().unwrap() += 1;
            Box::pin(async move { Ok(Bad) })
        });
        let b = Batcher::spawn(policy(64, None), d);
        let rows_in: Vec<i64> = (0..64).collect();
        let parts = b.submit(rows(&rows_in), vec![0.0; 64]).await.unwrap();
        assert_eq!(parts.iter().map(|p| p.rows.len()).sum::<usize>(), 64);
        // log2(64) + 1 = 7 splits at most: 1 + 2 * 7 calls.
        assert!(*calls.lock().unwrap() <= 15, "{}", calls.lock().unwrap());
    }

    #[tokio::test]
    async fn a_failed_batch_is_split_until_the_bad_row_fails_alone() {
        struct Rows(Vec<i64>);
        impl Outcome for Rows {
            fn fit(&self, _rows: usize) -> Fit {
                if self.0.contains(&2) {
                    Fit::Failed
                } else {
                    Fit::Ran
                }
            }
        }
        let seen: Seen = Arc::new(Mutex::new(Vec::new()));
        let s = seen.clone();
        let d: Dispatch<Rows> = Arc::new(move |b: RecordBatch| {
            let values: Vec<i64> = b.column(0).as_primitive::<Int64Type>().values().to_vec();
            s.lock().unwrap().push(values.clone());
            Box::pin(async move { Ok(Rows(values)) })
        });
        let b = Batcher::spawn(policy(8, None), d);
        let parts = b
            .submit(rows(&[0, 1, 2, 3, 4, 5, 6, 7]), vec![0.0; 8])
            .await
            .unwrap();
        let failed: Vec<&Vec<i64>> = parts
            .iter()
            .map(|p| &p.outcome.0)
            .filter(|v| v.contains(&2))
            .collect();
        assert_eq!(failed, vec![&vec![2]]);
        assert_eq!(parts.iter().map(|p| p.rows.len()).sum::<usize>(), 8);
        let calls = seen.lock().unwrap().len();
        assert_eq!(calls, 7, "8 → 4+4 → 2+2 → 1+1: {:?}", seen.lock().unwrap());
    }

    #[tokio::test]
    async fn dispatch_errors_reach_the_callers() {
        let d: Dispatch<Echo> =
            Arc::new(|_| Box::pin(async { Err(Error::Worker("worker died".into())) }));
        let b = Batcher::spawn(policy(4, None), d);
        let err = b.submit(rows(&[1, 2]), vec![0.0; 2]).await.err().unwrap();
        assert!(err.to_string().contains("worker died"));
    }

    #[tokio::test]
    async fn a_stopped_batching_queue_says_why() {
        let d: Dispatch<Echo> =
            Arc::new(|_| -> BoxFuture<'static, Result<Echo>> { panic!("model exploded") });
        let b = Batcher::spawn(policy(1, None), d);
        let first = b.submit(rows(&[1]), vec![0.0]).await.err().unwrap();
        assert!(
            first.to_string().contains("batching queue stopped"),
            "{first}"
        );
        // The panic text is set by the watcher task; a later submit names it.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let later = b.submit(rows(&[2]), vec![0.0]).await.err().unwrap();
        assert!(later.to_string().contains("model exploded"), "{later}");
    }

    #[tokio::test]
    async fn the_next_batch_is_prepared_while_every_slot_is_taken() {
        let prepared = Arc::new(Mutex::new(Vec::<Vec<i64>>::new()));
        let p = prepared.clone();
        let prepare: Prepare = Arc::new(move |b: &RecordBatch| {
            p.lock()
                .unwrap()
                .push(b.column(0).as_primitive::<Int64Type>().values().to_vec());
            Box::pin(async { Ok(()) })
        });
        let d: Dispatch<Echo> = Arc::new(|b: RecordBatch| {
            let values: Vec<i64> = b.column(0).as_primitive::<Int64Type>().values().to_vec();
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(10)).await;
                Ok(Echo { values, oom: false })
            })
        });
        let pol = Policy {
            max_items: 1,
            max_cost: None,
            max_wait: Duration::from_millis(1),
            inflight: 1,
            prepare: Some(prepare),
        };
        let b = Batcher::spawn(pol, d);
        let parts = b.submit(rows(&[1, 2, 3]), vec![0.0; 3]).await.unwrap();
        assert_eq!(values_of(3, &parts), vec![Some(1), Some(2), Some(3)]);
        assert!(
            !prepared.lock().unwrap().is_empty(),
            "a batch was prepared ahead"
        );
    }

    #[test]
    fn disk_full_names_the_disk_budget() {
        let e = disk_full_text(Error::Io(std::io::Error::other(
            "No space left on device (os error 28)",
        )));
        assert!(
            e.to_string()
                .contains("the node's disk is full (FG_DISK_CACHE = "),
            "{e}"
        );
        let other = disk_full_text(Error::Worker("boom".into()));
        assert_eq!(other.to_string(), "worker: boom");
    }

    #[test]
    fn rate_sizer_starts_at_one_row_and_caps_at_batch_rows() {
        let s = RateSizer::new(1024);
        assert_eq!(s.next_rows(None), 1);
        assert_eq!(s.next_rows(Some(0.2)), 1);
        assert_eq!(s.next_rows(Some(250.7)), 250);
        assert_eq!(s.next_rows(Some(1e9)), 1024);
    }
}
