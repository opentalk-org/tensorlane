//! A 1→N op's calls: many parents per worker call, their chunks, and the fragments small
//! parents share.

use crate::batcher::{self, Failure, Fault, Oom, Policy};
use crate::engine::Sink;
use crate::expand::{Out, Spec};
use crate::flight::Running;
use crate::procs::Slots;
use crate::records::{CallArgs, CallRecord};
use crate::stamp::{self, Chunker, Head, mismatch, records};
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use fg_model::formats::Row;
use fg_model::ids::{FileId, Key, Pos};
use fg_model::wire::{CallStats, Msg, ParentRecord, ParentStatus};
use fg_model::{Error, Result};

use lance::deps::datafusion::arrow::compute::{cast, concat_batches};
use std::sync::Arc;
use tokio::sync::mpsc;

/// A 1→N op's calls: its spec, workers and retry policy.
pub(crate) struct Parents {
    pub(crate) spec: Spec,
    pub(crate) slots: Slots<'static>,
    pub(crate) policy: Policy,
    /// The calls made since the driver last took them (`fg.calls`), and the stage's constants.
    log: std::sync::Mutex<Vec<CallRecord>>,
    args: CallArgs,
}

impl Parents {
    pub(crate) fn new(spec: Spec, slots: Slots<'static>, policy: Policy) -> Parents {
        let args = CallArgs::of(&spec.params);
        Parents { spec, slots, policy, log: Default::default(), args }
    }

    /// The `fg.calls` records of the calls made since the last time, if any.
    pub(crate) fn calls(&self) -> Result<Option<RecordBatch>> {
        let log = std::mem::take(&mut *self.log.lock().unwrap());
        crate::records::calls(&self.spec.op, &self.args, &log)
    }

    /// Records a call over `n` parents of key `key` that yielded `out` rows, from `at`.
    fn record(&self, key: Key, (n, out): (usize, usize), at: i64, ok: bool, stats: Option<CallStats>) {
        let mut log = self.log.lock().unwrap();
        let attempt = 1 + log.iter().filter(|c| c.key == key).count() as u32;
        log.push(CallRecord { key, attempt, rows: (n, out), at: (at, crate::records::micros()), ok, stats });
    }
}

/// A parent's queue to the driver, which each output wakes (`Driver::wake_on`), and so does its
/// end: the driver ends a parent once its queue closes.
#[derive(Clone)]
pub(crate) struct Tx(Option<mpsc::Sender<Out>>, Arc<tokio::sync::Notify>);

impl Tx {
    pub(crate) fn new(tx: mpsc::Sender<Out>, wake: Arc<tokio::sync::Notify>) -> Tx {
        Tx(Some(tx), wake)
    }

    async fn send(&self, out: Out) {
        if self.0.as_ref().expect("held until dropped").send(out).await.is_ok() {
            self.1.notify_one();
        }
    }
}

impl Drop for Tx {
    fn drop(&mut self) {
        drop(self.0.take());
        self.1.notify_one();
    }
}

/// A parent being called: its row, head and queue, and what it sent and holds back so far.
pub(crate) struct Parent {
    pub(crate) row: RecordBatch,
    pub(crate) head: Head,
    pub(crate) tx: Tx,
    sent: Vec<Key>,
    chunker: Chunker,
    i: u64,
}

impl Parent {
    pub(crate) fn new(row: RecordBatch, head: Head, tx: Tx) -> Parent {
        Parent { row, head, tx, sent: vec![], chunker: Chunker::default(), i: 0 }
    }

    /// Hands over the children in `body`, in chunks.
    async fn push(&mut self, spec: &Spec, body: RecordBatch) -> Result<()> {
        for chunk in self.chunker.push(records(body)?)? {
            self.chunk(spec, chunk).await?;
        }
        Ok(())
    }

    /// One chunk: what an earlier attempt sent alike is skipped; from a mismatch the sent tail is
    /// voided first.
    async fn chunk(&mut self, spec: &Spec, chunk: RecordBatch) -> Result<()> {
        let Head { id, pos, call, .. } = &self.head;
        let keyed = chunk.column_by_name(&spec.id_field).cloned();
        let mut columns = stamp::children((id, pos, call), self.i, chunk.num_rows(), keyed.as_deref())?;
        let ids = fg_store::tables::id_keys(columns[0].1.as_ref())?;
        let first = self.i as usize;
        let skip = match mismatch(&self.sent, &ids, first) {
            Some(m) => {
                self.tx.send(Out::Void(m as u64)).await;
                self.sent.truncate(m);
                m - first
            }
            _ => self.sent.len().saturating_sub(first).min(ids.len()),
        };
        self.i += chunk.num_rows() as u64;
        if skip == ids.len() {
            return Ok(());
        }
        let chunk = chunk.slice(skip, chunk.num_rows() - skip);
        columns.iter_mut().for_each(|c| c.1 = c.1.slice(skip, chunk.num_rows()));
        // The stamps hold no nulls; a yielded field keeps its nullability (a `Null` one counts none).
        let mut columns: Vec<(String, arrow_array::ArrayRef, bool)> =
            columns.into_iter().map(|(n, c)| (n, c, false)).collect();
        let schema = chunk.schema();
        let fields = schema.fields().iter().map(|f| (f.name().clone(), f.is_nullable()));
        columns.extend(fields.zip(chunk.columns().to_vec()).map(|((n, null), c)| (n, c, null)));
        self.sent.extend(&ids[skip..]);
        let rows = RecordBatch::try_from_iter_with_nullable(columns)?;
        self.tx.send(Out::Chunk { first: (first + skip) as u64, rows }).await;
        Ok(())
    }

    /// The call ended: the last chunk, a void of what a longer earlier attempt sent, `done(n)`.
    async fn end(&mut self, spec: &Spec) -> Result<()> {
        if let Some(chunk) = self.chunker.take()? {
            self.chunk(spec, chunk).await?;
        }
        if (self.i as usize) < self.sent.len() {
            self.tx.send(Out::Void(self.i)).await;
            self.sent.truncate(self.i as usize);
        }
        self.tx.send(Out::Done(self.i)).await;
        Ok(())
    }

    /// Before another attempt: what it held back is dropped; what it sent stays to match against.
    fn again(&mut self) {
        (self.chunker, self.i) = (Chunker::default(), 0);
    }
}

/// Calls a group of parents in one worker call, as many as `limit` says (it grows while calls are
/// quick and shrinks when slow). The worker runs them one by one, each seeded from its call key,
/// and tags each yield with its parent; a parent ends when the next one starts. A parent running
/// past `SLOW` hands the parents after it, not started yet, to calls of their own, so a slow or
/// endless parent holds back no other. If the call fails, the parents it had not ended go again
/// alone, as halves would each wait out a failure again; a call of several parents costs no
/// parent an attempt.
pub(crate) async fn group(parents: &Parents, mut group: Vec<Parent>, limit: &batcher::Limit) -> Result<()> {
    let started = std::time::Instant::now();
    if group.len() == 1 {
        parent(parents, group.pop().expect("one parent")).await?;
        limit.timed(1, started.elapsed());
        return Ok(());
    }
    let run = Running::new(group.len());
    let mut fresh: Vec<_> = group.iter().map(|p| (p.row.clone(), p.head.clone(), p.tx.clone())).collect();
    let rest = async {
        let handed = fresh.drain(run.handed().await).map(|(row, head, tx)| Parent::new(row, head, tx));
        let alone = handed.collect::<Vec<_>>().into_iter().map(|p| parent(parents, p));
        futures::future::try_join_all(alone).await.map(drop)
    };
    let called = async {
        let got = call(parents, &mut group, Some(&run)).await;
        (run.end(), got).1 // also when the call fails to start
    };
    let (got, rest) = tokio::join!(called, rest);
    rest?;
    let (at, fault) = match got? {
        None => {
            limit.timed(group.len(), started.elapsed());
            return Ok(());
        }
        Some(failed) => failed,
    };
    match &fault {
        Fault::Oom(..) => limit.oom(),
        f if f.timed_out() => limit.restart(),
        _ => {}
    }
    let alone = group.into_iter().skip(at).map(|mut p| (p.again(), parent(parents, p)).1);
    futures::future::try_join_all(alone).await.map(drop)
}

/// Calls one parent and hands its chunks to the driver, retrying per the policy.
async fn parent(parents: &Parents, p: Parent) -> Result<()> {
    let (spec, mut one) = (&parents.spec, vec![p]);
    let mut tried = 0;
    loop {
        tried += 1;
        let Some((_, fault)) = call(parents, &mut one, None).await? else { return Ok(()) };
        let p = &mut one[0];
        if matches!(fault, Fault::Oom(..)) || tried >= parents.policy.retries {
            let failure = Failure { fault, attempts: tried };
            let call = p.head.call.to_string();
            let records =
                crate::records::records(&p.row, &spec.op.name, &spec.op.name, &[(0, call, &failure)])?;
            p.tx.send(Out::Failed(records.expect("one failed row"))).await;
            return Ok(());
        }
        p.again();
        tokio::time::sleep(parents.policy.backoff.wait(tried - 1, Default::default()).unwrap_or_default())
            .await;
    }
}

/// One worker call over `group`: `None` once every parent still its own ended, else the first
/// it had not ended and why it failed. What it yields for parents `run` handed off is dropped.
async fn call(
    parents: &Parents,
    group: &mut Vec<Parent>,
    run: Option<&Running>,
) -> Result<Option<(usize, Fault)>> {
    let spec = &parents.spec;
    let rows = match &group[..] {
        [one] => one.row.clone(),
        _ => concat_batches(&group[0].row.schema(), group.iter().map(|p| &p.row))?,
    };
    let mut args = stamp::args(&spec.params, &rows, &(0..group.len()).collect::<Vec<_>>())?;
    if group.len() > 1 {
        args = crate::stamp::seeded(args, group.iter().map(|p| p.head.call))?;
    }
    let (key, at, mut stats, mut out) = (group[0].head.call, crate::records::micros(), None, 0);
    let got = call_of(parents, group, run, (&mut stats, &mut out), args).await;
    parents.record(key, (group.len(), out), at, matches!(got, Ok(None)), stats);
    got
}

/// `call`'s exchange over `group`, counting its `Stats` and the rows it yielded.
async fn call_of(
    parents: &Parents,
    group: &mut Vec<Parent>,
    run: Option<&Running>,
    (stats, out): (&mut Option<CallStats>, &mut usize),
    args: RecordBatch,
) -> Result<Option<(usize, Fault)>> {
    let spec = &parents.spec;
    let stream = match parents.slots.call(stamp::call(&spec.op, group[0].head.call, args)).await {
        Ok(s) => s,
        Err(Error::Oom(m)) => return Ok(Some((0, Fault::Oom(Oom::Killed, m)))),
        Err(e) => return Ok(Some((0, Fault::Lost(e.to_string())))),
    };
    run.inspect(|r| r.started());
    let (mut at, mut listed) = (0, 0); // the parent running; values of a function's call so far
    let ours = |row: usize| run.is_none_or(|r| r.claim(row));
    let ended = |group: &mut Vec<Parent>| group.truncate(run.map_or(group.len(), Running::end));
    let fault = loop {
        let got = match parents.policy.timeout {
            None => Ok(stream.recv().await),
            Some(t) => tokio::time::timeout(t, stream.recv()).await,
        };
        match got {
            Err(_) => break batcher::timed_out(parents.policy.timeout.unwrap_or_default()),
            Ok(Err(Error::Oom(m))) => break Fault::Oom(Oom::Killed, m),
            Ok(Err(e)) => break Fault::Lost(e.to_string()),
            Ok(Ok(None)) => {
                ended(group);
                for p in &mut group[at..] {
                    p.end(spec).await?;
                }
                return Ok(None);
            }
            Ok(Ok(Some(Msg::Error { type_name, message, traceback }))) => {
                break batcher::raised(type_name, message, traceback);
            }
            Ok(Ok(Some(Msg::Yield(y)))) => {
                *out += y.body.num_rows();
                for (row, body) in by_parent(y.row as usize, y.body)? {
                    if row >= group.len() || !ours(row) {
                        continue;
                    }
                    for p in &mut group[at..row] {
                        p.end(spec).await?;
                    }
                    at = at.max(row);
                    group[row].push(spec, body).await?;
                }
            }
            // A function's lists: one value per parent, in order.
            Ok(Ok(Some(Msg::Batch(b)))) if group.len() == 1 => group[0].push(spec, b).await?,
            Ok(Ok(Some(Msg::Batch(b)))) => {
                let mine = (0..b.num_rows()).take_while(|j| ours(listed + j)).count();
                for (j, p) in group.iter_mut().skip(listed).take(mine).enumerate() {
                    p.push(spec, b.slice(j, 1)).await?;
                }
                listed += b.num_rows();
            }
            Ok(Ok(Some(Msg::Stats(s)))) => *stats = Some(s),
            Ok(Ok(Some(_))) => continue,
        }
    };
    ended(group);
    Ok(Some((at, fault)))
}

/// A `Yield` body's rows per parent: all `row`'s, or as its `__fg_row` column says (the yields of
/// consecutive parents of a call, sent together).
fn by_parent(row: usize, body: RecordBatch) -> Result<Vec<(usize, RecordBatch)>> {
    let Some(i) = body.schema().index_of(ROW).ok() else { return Ok(vec![(row, body)]) };
    let rows = cast(body.column(i), &arrow_schema::DataType::UInt32)?;
    let (rows, mut body) = (rows.as_primitive::<arrow_array::types::UInt32Type>().clone(), body);
    body.remove_column(i);
    let mut out: Vec<(usize, RecordBatch)> = vec![];
    let mut start = 0;
    for j in 1..=rows.len() {
        if j == rows.len() || rows.value(j) != rows.value(start) {
            out.push((rows.value(start) as usize, body.slice(start, j - start)));
            start = j;
        }
    }
    Ok(out)
}

/// The column tagging each yield with its parent when a `Yield` holds several parents' yields.
const ROW: &str = "__fg_row";

/// A chunk's place in the output: first child, fragment, offset in it, rows.
pub(crate) type Placed = (u64, FileId, u32, u32);

/// Chunks of consecutive parents that wait to share one fragment of at most `CHUNK_ROWS` rows or
/// `CHUNK_BYTES` bytes, so small parents do not cost a file each. A parent's `partial(c)` is
/// recorded once its chunk is written, and its `done(n)` waits for its last chunk here.
#[derive(Default)]
pub(crate) struct Fill {
    rows: Vec<RecordBatch>,
    size: (usize, usize),
    owners: Vec<(Pos, Key, Row, u64, u32)>,
    done: Vec<ParentRecord>,
}

impl Fill {
    /// Whether `rows` can join the chunks waiting: same columns, within the fragment's bounds.
    pub(crate) fn fits(&self, rows: &RecordBatch) -> bool {
        let (n, bytes) = (self.size.0 + rows.num_rows(), self.size.1 + rows.get_array_memory_size());
        let within = n <= stamp::CHUNK_ROWS && bytes <= stamp::CHUNK_BYTES;
        self.rows.first().is_none_or(|r| r.schema() == rows.schema() && within)
    }

    /// Adds `parent`'s chunk from child `first`; true once the waiting chunks fill a fragment.
    pub(crate) fn push(&mut self, parent: (Pos, Key, Row), first: u64, rows: RecordBatch) -> bool {
        self.owners.push((parent.0, parent.1, parent.2, first, rows.num_rows() as u32));
        self.size = (self.size.0 + rows.num_rows(), self.size.1 + rows.get_array_memory_size());
        self.rows.push(rows);
        self.size.0 >= stamp::CHUNK_ROWS || self.size.1 >= stamp::CHUNK_BYTES
    }

    /// A parent's `done(n)`: recorded now, or after its chunks waiting here are written.
    pub(crate) fn done(&mut self, r: ParentRecord, sink: &mut Sink) {
        match self.owners.iter().any(|o| o.1 == r.call_key) {
            true => self.done.push(r),
            false => sink.parent(r),
        }
    }

    /// Writes the waiting chunks as one fragment, in `_pos` order, and sends its rows downstream,
    /// then records each parent's `partial(c)` and the waiting `done(n)`s. Returns where each
    /// parent's chunk went.
    pub(crate) async fn flush(&mut self, sink: &mut Sink) -> Result<Vec<(Pos, Placed)>> {
        let Some(first) = self.rows.first() else { return Ok(vec![]) };
        let mut order: Vec<usize> = (0..self.owners.len()).collect();
        order.sort_by(|a, b| {
            (&self.owners[*a].0, self.owners[*a].3).cmp(&(&self.owners[*b].0, self.owners[*b].3))
        });
        let rows = concat_batches(&first.schema(), order.iter().map(|i| &self.rows[*i]))?;
        self.owners = order.into_iter().map(|i| self.owners[i].clone()).collect();
        let file = sink.rows(&rows).await?;
        sink.downstream(Msg::Rows { batch: crate::sink::addressed(file, &rows)?, file }).await;
        let (mut placed, mut off) = (vec![], 0);
        for (pos, call_key, parent, first, n) in std::mem::take(&mut self.owners) {
            sink.parent(ParentRecord { call_key, parent, status: ParentStatus::Partial(first + n as u64) });
            placed.push((pos, (first, file, off, n)));
            off += n;
        }
        std::mem::take(&mut self.done).into_iter().for_each(|r| sink.parent(r));
        (self.rows, self.size) = (vec![], (0, 0));
        Ok(placed)
    }
}
