//! 1→N parent calls, chunked yields, and shared fragment filling.

use crate::batcher::{self, Failure, Fault, Oom, Policy};
use crate::engine::Sink;
use crate::flight::Running;
use crate::procs::Slots;
use crate::records::{CallArgs, CallRecord};
use crate::stamp::{self, Head, mismatch, records, split};
use arrow_array::{RecordBatch, cast::AsArray};
use arrow_schema::Field;
use fg_logic::ir::{OpSpec, Param};
use fg_model::formats::Row;
use fg_model::ids::{FileId, Key, Pos, TableId};
use fg_model::wire::{CallStats, Msg, ParentRecord, ParentStatus};
use fg_model::{Error, Result};
use lance::deps::datafusion::arrow::compute::{cast, concat_batches, take_record_batch};
use std::sync::Arc;
use tokio::sync::mpsc;

pub(crate) struct Spec {
    pub(crate) name: String,
    pub(crate) op: OpSpec,
    pub(crate) params: Vec<(String, Param)>,
    pub(crate) constants: Vec<u8>,
    pub(crate) id_field: String,
    pub(crate) over: TableId,
    pub(crate) rank: Option<i64>,
    pub(crate) streams: Vec<Key>,
}

pub(crate) enum Out {
    Chunk { first: u64, rows: RecordBatch },
    Void(u64),
    Done(u64),
    Failed(RecordBatch),
}

pub(crate) struct Parents {
    pub(crate) spec: Spec,
    pub(crate) slots: Slots<'static>,
    pub(crate) policy: Policy,
    log: std::sync::Mutex<Vec<CallRecord>>,
    args: CallArgs,
}

impl Parents {
    pub(crate) fn new(spec: Spec, slots: Slots<'static>, policy: Policy) -> Parents {
        let args = CallArgs::of(&spec.params);
        Parents { spec, slots, policy, log: Default::default(), args }
    }

    pub(crate) fn calls(&self) -> Result<Option<RecordBatch>> {
        let log = std::mem::take(&mut *self.log.lock().unwrap());
        crate::records::calls(&self.spec.op, &self.args, &log)
    }

    fn record(&self, key: Key, (n, out): (usize, usize), at: i64, ok: bool, stats: Option<CallStats>) {
        let mut log = self.log.lock().unwrap();
        let attempt = 1 + log.iter().filter(|c| c.key == key).count() as u32;
        let at = (at, crate::records::micros());
        log.push(CallRecord { key, attempt, rows: (n, out), at, ok, stats, cached: 0 });
    }
}

#[derive(Clone)]
pub(crate) struct Tx {
    pos: Pos,
    tx: mpsc::Sender<(Pos, Out)>,
    wake: Arc<tokio::sync::Notify>,
}

impl Tx {
    pub(crate) fn new(pos: Pos, tx: mpsc::Sender<(Pos, Out)>, wake: Arc<tokio::sync::Notify>) -> Tx {
        Tx { pos, tx, wake }
    }

    async fn send(&self, out: Out) {
        if self.tx.send((self.pos.clone(), out)).await.is_ok() {
            self.wake.notify_one();
        }
    }
}

impl Drop for Tx {
    fn drop(&mut self) {
        self.wake.notify_one();
    }
}

pub(crate) struct Parent {
    pub(crate) row: RecordBatch,
    pub(crate) head: Head,
    pub(crate) tx: Tx,
    sent: Vec<Key>,
    i: u64,
}

impl Parent {
    pub(crate) fn new(row: RecordBatch, head: Head, tx: Tx) -> Parent {
        Parent { row, head, tx, sent: vec![], i: 0 }
    }

    async fn push(&mut self, spec: &Spec, body: RecordBatch) -> Result<()> {
        for chunk in split(records(body)?) {
            self.chunk(spec, chunk).await?;
        }
        Ok(())
    }

    async fn chunk(&mut self, spec: &Spec, chunk: RecordBatch) -> Result<()> {
        let Head { id, pos, call, .. } = &self.head;
        let keyed = chunk.column_by_name(&spec.id_field).cloned();
        let mut columns = stamp::children((id, pos, call), self.i, chunk.num_rows(), keyed.as_deref())?;
        let ids = crate::storage::id_keys(columns[0].1.as_ref())?;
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
        let stamps = columns.iter().map(|(n, c)| Arc::new(Field::new(n, c.data_type().clone(), false)));
        let fields: Vec<_> = stamps.chain(chunk.schema().fields().iter().cloned()).collect();
        let arrays = columns.into_iter().map(|c| c.1).chain(chunk.columns().to_vec()).collect();
        self.sent.extend(&ids[skip..]);
        let rows = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), arrays)?;
        self.tx.send(Out::Chunk { first: (first + skip) as u64, rows }).await;
        Ok(())
    }

    async fn end(&mut self) -> Result<()> {
        if (self.i as usize) < self.sent.len() {
            self.tx.send(Out::Void(self.i)).await;
            self.sent.truncate(self.i as usize);
        }
        self.tx.send(Out::Done(self.i)).await;
        Ok(())
    }

    fn again(&mut self) {
        self.i = 0;
    }
}

/// Calls a group of parents together; hands off behind slow parents and retries failed tails individually.
pub(crate) async fn group(parents: &Parents, mut group: Vec<Parent>, limit: &batcher::Limit) -> Result<()> {
    let mut failed_tasks = Vec::new();
    while !group.is_empty() {
        let started = std::time::Instant::now();
        if group.len() == 1 {
            parent(parents, group.pop().expect("one parent")).await?;
            limit.timed(1, started.elapsed());
            break;
        }
        let run = Running::new(group.len());
        let mut fresh: Vec<_> = group.iter().map(|p| (p.row.clone(), p.head.clone(), p.tx.clone())).collect();
        let rest = async {
            let handed: Vec<_> =
                fresh.drain(run.handed().await).map(|(r, h, tx)| Parent::new(r, h, tx)).collect();
            futures::future::try_join_all(handed.into_iter().map(|p| parent(parents, p))).await.map(drop)
        };
        let called = async {
            let got = call(parents, &mut group, Some(&run)).await;
            (run.end(), got).1
        };
        let (got, rest) = tokio::join!(called, rest);
        rest?;
        let Some((at, fault)) = got? else {
            limit.timed(group.len(), started.elapsed());
            break;
        };
        match &fault {
            Fault::Oom(..) => limit.oom(),
            f if f.timed_out() => limit.restart(),
            _ => {}
        }
        let mut tail: Vec<Parent> = group.into_iter().skip(at).collect();
        let mut bad = tail.remove(0);
        bad.again();
        failed_tasks.push(parent(parents, bad));
        tail.iter_mut().for_each(Parent::again);
        group = tail;
    }
    futures::future::try_join_all(failed_tasks).await.map(drop)
}

async fn parent(parents: &Parents, p: Parent) -> Result<()> {
    let (spec, mut one, mut tried) = (&parents.spec, vec![p], 0);
    loop {
        tried += 1;
        let Some((_, fault)) = call(parents, &mut one, None).await? else { return Ok(()) };
        let p = &mut one[0];
        if matches!(fault, Fault::Oom(..)) || tried >= parents.policy.retries {
            let f = Failure { fault, attempts: tried };
            let recs = crate::records::records(
                &p.row,
                &spec.op.name,
                &spec.op.name,
                &[(0, p.head.call.to_string(), &f)],
            )?;
            if !p.sent.is_empty() {
                p.tx.send(Out::Void(0)).await;
                p.sent.clear();
            }
            p.tx.send(Out::Failed(recs.expect("one failed row"))).await;
            return Ok(());
        }
        p.again();
        tokio::time::sleep(parents.policy.backoff.wait(tried - 1, Default::default()).unwrap_or_default())
            .await;
    }
}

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
        args = stamp::seeded(args, group.iter().map(|p| p.head.call))?;
    }
    let (key, at, mut stats, mut out) = (group[0].head.call, crate::records::micros(), None, 0);
    let got = call_of(parents, group, run, (&mut stats, &mut out), args).await;
    parents.record(key, (group.len(), out), at, matches!(got, Ok(None)), stats);
    got
}

async fn call_of(
    parents: &Parents,
    group: &mut Vec<Parent>,
    run: Option<&Running>,
    (stats, out): (&mut Option<CallStats>, &mut usize),
    args: RecordBatch,
) -> Result<Option<(usize, Fault)>> {
    let spec = &parents.spec;
    let call = stamp::call(&spec.op, group[0].head.call, args, &spec.params);
    let stream = match parents.slots.call(call).await {
        Ok(s) => s,
        Err(Error::Oom(m)) => return Ok(Some((0, Fault::Oom(Oom::Killed, m)))),
        Err(e) => return Ok(Some((0, Fault::Lost(e.to_string())))),
    };
    let (mut at, mut listed) = (0, 0);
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
                let from = at.min(group.len());
                for p in &mut group[from..] {
                    p.end().await?;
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
                    for p in &mut group[at.min(row)..row] {
                        p.end().await?;
                    }
                    at = at.max(row);
                    group[row].push(spec, body).await?;
                }
            }
            Ok(Ok(Some(Msg::Batch(b)))) if group.len() == 1 => group[0].push(spec, b).await?,
            Ok(Ok(Some(Msg::Batch(b)))) => {
                let mine = (0..b.num_rows()).take_while(|j| ours(listed + j)).count();
                for (j, p) in group.iter_mut().skip(listed).take(mine).enumerate() {
                    p.push(spec, b.slice(j, 1)).await?;
                }
                listed += b.num_rows();
            }
            Ok(Ok(Some(Msg::Stats(s)))) => *stats = Some(s),
            Ok(Ok(Some(Msg::Gave(k)))) => drop(run.map(|r| r.gave((k as usize).max(at + 1)))),
            Ok(Ok(Some(_))) => continue,
        }
    };
    ended(group);
    Ok(Some((at, fault)))
}

fn by_parent(row: usize, mut body: RecordBatch) -> Result<Vec<(usize, RecordBatch)>> {
    let Ok(i) = body.schema().index_of(ROW) else { return Ok(vec![(row, body)]) };
    let rows = cast(body.column(i), &arrow_schema::DataType::UInt32)?;
    let rows = rows.as_primitive::<arrow_array::types::UInt32Type>();
    body.remove_column(i);
    let (mut out, mut start) = (vec![], 0);
    for j in 1..=rows.len() {
        if j == rows.len() || rows.value(j) != rows.value(start) {
            out.push((rows.value(start) as usize, body.slice(start, j - start)));
            start = j;
        }
    }
    Ok(out)
}

const ROW: &str = "__fg_row";
pub(crate) type Placed = (u64, FileId, u32, u32);

/// Buffers consecutive parent chunks into one fragment up to `CHUNK_ROWS`/`CHUNK_BYTES`.
#[derive(Default)]
pub(crate) struct Fill {
    rows: Vec<RecordBatch>,
    size: (usize, usize),
    owners: Vec<(Pos, Key, Row, u64, u32)>,
    held: std::collections::HashSet<Key>,
    done: Vec<ParentRecord>,
}

impl Fill {
    pub(crate) fn fits(&self, rows: &RecordBatch) -> bool {
        let (n, bytes) = (self.size.0 + rows.num_rows(), self.size.1 + stamp::bytes(rows));
        let within = n <= stamp::CHUNK_ROWS && bytes <= stamp::CHUNK_BYTES;
        self.rows.first().is_none_or(|r| r.schema() == rows.schema() && within)
    }

    pub(crate) fn push(&mut self, parent: (Pos, Key, Row), first: u64, rows: RecordBatch) -> Result<bool> {
        self.held.insert(parent.1);
        self.owners.push((parent.0, parent.1, parent.2, first, rows.num_rows() as u32));
        self.size = (self.size.0 + rows.num_rows(), self.size.1 + stamp::bytes(&rows));
        crate::records::hold(&mut self.rows, rows);
        Ok(self.size.0 >= stamp::CHUNK_ROWS || self.size.1 >= stamp::CHUNK_BYTES)
    }

    pub(crate) fn done(&mut self, r: ParentRecord, sink: &mut Sink) {
        match self.held.contains(&r.call_key) {
            true => self.done.push(r),
            false => sink.parent(r),
        }
    }

    pub(crate) async fn flush(&mut self, sink: &mut Sink) -> Result<Vec<(Pos, Placed)>> {
        let Some(first) = self.rows.first() else { return Ok(vec![]) };
        let mut rows = match self.rows.len() {
            1 => self.rows.remove(0),
            _ => concat_batches(&first.schema(), &self.rows)?,
        };
        if !self.owners.windows(2).all(|w| (&w[0].0, w[0].3) <= (&w[1].0, w[1].3)) {
            let (mut offs, mut off) = (Vec::with_capacity(self.owners.len()), 0u32);
            self.owners.iter().for_each(|o| (offs.push(off), off += o.4).1);
            let mut order: Vec<usize> = (0..self.owners.len()).collect();
            let k = |i: usize| (&self.owners[i].0, self.owners[i].3);
            order.sort_unstable_by(|&a, &b| k(a).cmp(&k(b)));
            let idx: Vec<u32> = order.iter().flat_map(|&i| offs[i]..offs[i] + self.owners[i].4).collect();
            rows = take_record_batch(&rows, &arrow_array::UInt32Array::from(idx))?;
            self.owners = order.into_iter().map(|i| self.owners[i].clone()).collect();
        }
        let (file, base) = (sink.rows(&rows).await?, 0);
        sink.downstream(Msg::Rows { batch: crate::sink::addressed((file, base), &rows)?, file }).await;
        let done = std::mem::take(&mut self.done);
        let finished: std::collections::HashSet<Key> = done.iter().map(|r| r.call_key).collect();
        let (mut placed, mut off) = (vec![], base);
        for (pos, call_key, parent, first, n) in std::mem::take(&mut self.owners) {
            if !finished.contains(&call_key) {
                let status = ParentStatus::Partial(first + n as u64);
                sink.parent(ParentRecord { call_key, parent, status });
            }
            placed.push((pos, (first, file, off, n)));
            off += n;
        }
        done.into_iter().for_each(|r| sink.parent(r));
        self.held.clear();
        (self.rows, self.size) = (vec![], (0, 0));
        Ok(placed)
    }
}
