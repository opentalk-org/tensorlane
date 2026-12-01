//! 1→N expansion (core-model §5: Cell driver, PerRow / Children / Entries / Worker).
//!
//! Each parent row is one call, seeded from its call key. Its yields are cut into chunks of at most
//! `CHUNK_ROWS` rows or `CHUNK_BYTES` bytes; each chunk is written as a fragment of the output
//! table as soon as it closes, sent downstream, and recorded as `partial(c)` of its parent, so a
//! large parent streams in bounded memory. Up to `PARENTS` parents run at once, each with its own
//! queue of `AHEAD` chunks; chunks are taken in parent order, so the output stays in `_pos` order
//! (an ordered reader's cursor never passes a parent still running). The last chunk records
//! `done(n)`. An input `Void` of a parent voids its children and passes downstream (its ranges
//! hold the children's positions too): a running parent stops, a parent that ended in the lease
//! voids the chunks it sent, and children committed before the lease are found by a scan. A child is `_id` (its `key=` field, else the parent `_id`, `/`, its index),
//! `_pos = P ++ [i]`, `_parent` and `__fg_h = H(parent call key, i)` (`stamp::children`).
//!
//! A failed parent is called again up to `retries` attempts. The retry reconciles with what was
//! sent: children that match by `_id` are skipped; from the first mismatch the sent tail is voided
//! and rewritten (voided here and downstream as `P++[m..)`), and a retry that yields fewer voids
//! the rest. A parent that still fails keeps
//! its committed chunks, stays `partial`, and is a failure record.

use crate::batcher::{self, Failure, Fault, Policy};
use crate::cell::ADDR;
use crate::drivers::under;
use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::procs::Slots;
use crate::stamp::{self, Chunker, Head, mismatch, records};
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, ArrayRef, RecordBatch, UInt64Array};
use fg_logic::ir::{OpSpec, Param};
use fg_model::formats::Row;
use fg_model::ids::{FileId, Key, Pos, PosRange, RowAddr, TableId};
use fg_model::wire::{Mark, Msg, ParentRecord, ParentStatus, Round};
use fg_model::{Error, Result};
use futures::StreamExt;
use futures::future::BoxFuture;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::{AbortHandle, JoinSet};

/// Parents in flight per lease.
const PARENTS: usize = 8;
/// Chunks a parent may run ahead of the parents before it.
const AHEAD: usize = 2;

/// A 1→N op: its call, its `key=` field, the table whose rows drive it, and the rank of the
/// writer whose table it writes (children then sit at `[rank] ++ P ++ [i]`).
pub(crate) struct Spec {
    pub(crate) op: OpSpec,
    pub(crate) params: Vec<(String, Param)>,
    pub(crate) constants: Vec<u8>,
    pub(crate) id_field: String,
    pub(crate) over: TableId,
    pub(crate) rank: Option<i64>,
}

/// What a parent's task hands the driver.
enum Out {
    Chunk {
        first: u64,
        rows: RecordBatch,
    },
    /// Children at and after this index that were sent are gone.
    Void(u64),
    /// All the children, this many.
    Done(u64),
    Failed(RecordBatch),
}

struct Parents {
    spec: Spec,
    slots: Slots<'static>,
    policy: Policy,
}

/// A parent whose outputs are not all taken: its queue and the chunks it sent.
struct Open {
    pos: Pos,
    call: Key,
    at: Row,
    rx: mpsc::Receiver<Out>,
    task: AbortHandle,
    chunks: Chunks,
}

/// The chunks a parent sent: first child, fragment, rows.
type Chunks = Vec<(u64, FileId, u32)>;
/// The 1→N driver.
pub(crate) struct Expand {
    parents: Arc<Parents>,
    permits: Arc<Semaphore>,
    tasks: JoinSet<Result<()>>,
    /// Parents in input order.
    open: VecDeque<Open>,
    /// Parents that ended in this lease, with the chunks they sent.
    ended: Vec<(Pos, Chunks)>,
    /// The output table and its Lance version at the lease start: children committed before.
    output: Option<(TableId, u64)>,
}

/// The next output of the first open parent; `None` once it ended.
async fn front(open: &mut VecDeque<Open>) -> Option<Out> {
    match open.front_mut() {
        Some(o) => o.rx.recv().await,
        None => std::future::pending().await,
    }
}

impl Expand {
    pub(crate) fn new(spec: Spec, slots: Slots<'static>, output: Option<(TableId, u64)>) -> Expand {
        let policy = Policy {
            retries: spec.op.exec.retries.max(1),
            timeout: spec.op.exec.timeout_ms.map(std::time::Duration::from_millis),
            backoff: Default::default(),
        };
        let parents = Arc::new(Parents { spec, slots, policy });
        let (permits, tasks, open) = (Arc::new(Semaphore::new(PARENTS)), JoinSet::new(), VecDeque::new());
        Expand { parents, permits, tasks, open, ended: vec![], output }
    }

    /// Takes an output of the first open parent; `None` closes it.
    async fn take(&mut self, out: Option<Out>, sink: &mut Sink) -> Result<()> {
        let (Some(out), Some(o)) = (out, self.open.front_mut()) else {
            self.ended.extend(self.open.pop_front().map(|o| (o.pos, o.chunks)));
            return Ok(());
        };
        match out {
            Out::Chunk { first, rows } => {
                let file = sink.rows(&rows).await?;
                let n = rows.num_rows() as u32;
                let addr = UInt64Array::from_iter_values((0..n).map(|o| u64::from(RowAddr::new(file, o))));
                o.chunks.push((first, file, n));
                let status = ParentStatus::Partial(first + n as u64);
                sink.parent(ParentRecord { call_key: o.call, parent: o.at, status });
                let names = rows.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
                let columns = names.into_iter().zip(rows.columns().to_vec());
                let columns = std::iter::once((ADDR.to_owned(), Arc::new(addr) as ArrayRef)).chain(columns);
                sink.downstream(Msg::Rows { batch: RecordBatch::try_from_iter(columns)?, file }).await;
            }
            Out::Void(from) => {
                for (first, file, n) in &mut o.chunks {
                    let gone: Vec<u32> = (0..*n).filter(|o| *first + *o as u64 >= from).collect();
                    *n -= gone.len() as u32;
                    if !gone.is_empty() {
                        sink.void(*file, gone);
                    }
                }
                sink.downstream(Msg::Void(vec![PosRange::tail(o.pos.clone(), from as i64)])).await;
            }
            Out::Done(n) => {
                sink.parent(ParentRecord { call_key: o.call, parent: o.at, status: ParentStatus::Done(n) })
            }
            Out::Failed(records) => sink.error(records),
        }
        Ok(())
    }

    /// Voids the children of the parents within `ranges`: a running parent stops; what this lease
    /// sent is voided, and what earlier ones committed is found by a scan from each range's start.
    async fn void(&mut self, ranges: &[PosRange], sink: &mut Sink) -> Result<()> {
        let within = |p: &Pos| ranges.iter().any(|r| r.contains(p));
        let mut chunks = vec![];
        for o in std::mem::take(&mut self.open) {
            match within(&o.pos) {
                true => (o.task.abort(), chunks.extend(o.chunks)).1,
                false => self.open.push_back(o),
            }
        }
        let (gone, kept) = std::mem::take(&mut self.ended).into_iter().partition(|e| within(&e.0));
        self.ended = kept;
        chunks.extend(gone.into_iter().flat_map(|e: (Pos, Vec<_>)| e.1));
        chunks.iter().filter(|c| c.2 > 0).for_each(|c| sink.void(c.1, (0..c.2).collect()));
        let Some((t, v)) = self.output else { return Ok(()) };
        for range in ranges {
            let mut rows =
                fg_store::tables::scan_after(&sink.store, t, v, Some(&range.lo), &[ADDR, "_pos"]).await?;
            let mut gone: BTreeMap<FileId, Vec<u32>> = BTreeMap::new();
            'scan: while let Some(batch) = rows.next().await {
                let (batch, bad) = (batch?, || Error::Invalid("a scan without _rowaddr or _pos".into()));
                let (addrs, pos) = (batch.column_by_name(ADDR), batch.column_by_name("_pos"));
                let (addrs, pos) = addrs.zip(pos).ok_or_else(bad)?;
                let addrs = addrs.as_primitive::<UInt64Type>().values();
                for (a, p) in addrs.iter().zip(Pos::from_arrow(pos.as_list::<i32>())?) {
                    if !range.contains(&p) {
                        break 'scan;
                    }
                    gone.entry(FileId(a >> 32)).or_default().push(*a as u32);
                }
            }
            gone.into_iter().for_each(|(f, offsets)| sink.void(f, offsets));
        }
        Ok(())
    }

    /// Takes what the parents handed over, in parent order; with `all`, until every parent ended.
    async fn drain(&mut self, sink: &mut Sink, all: bool) -> Result<()> {
        loop {
            while let Some(done) = self.tasks.try_join_next() {
                match done {
                    Err(e) if e.is_cancelled() => {}
                    done => done.map_err(|e| Error::Failed(format!("a parent task failed: {e}")))??,
                }
            }
            let Some(o) = self.open.front_mut() else { return Ok(()) };
            let out = match o.rx.try_recv() {
                Ok(out) => Some(out),
                Err(mpsc::error::TryRecvError::Disconnected) => None,
                Err(mpsc::error::TryRecvError::Empty) if !all => return Ok(()),
                Err(mpsc::error::TryRecvError::Empty) => o.rx.recv().await,
            };
            self.take(out, sink).await?;
        }
    }
}

/// What woke a driver waiting for a parent slot.
enum Wake {
    Slot(tokio::sync::OwnedSemaphorePermit),
    Out(Option<Out>),
    Due,
}

impl Driver for Expand {
    fn inputs(&self) -> Vec<InputSpec> {
        let mut leaves = vec![];
        stamp::leaves(&self.parents.spec.params, &mut leaves);
        let mut columns: Vec<String> = [ADDR, "_id", "_pos"].map(String::from).to_vec();
        columns.extend(leaves.into_iter().map(|l| l.0.to_owned()));
        vec![InputSpec { table: self.parents.spec.over, ordered: true, columns }]
    }

    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let (batch, file) = match ev.msg {
                Msg::Rows { batch, file } => (batch, file),
                Msg::Void(ranges) => {
                    let k = self.parents.spec.rank; // a writer's input ranges sit under its rank
                    let ranges: Vec<PosRange> =
                        ranges.into_iter().map(|r| k.map_or(r.clone(), |k| under(k, r))).collect();
                    self.drain(sink, false).await?;
                    self.void(&ranges, sink).await?;
                    sink.downstream(Msg::Void(ranges)).await;
                    return Ok(());
                }
                _ => return self.drain(sink, false).await,
            };
            sink.read(&[file]);
            for r in 0..batch.num_rows() {
                let permit = loop {
                    let wake = tokio::select! {
                        p = self.permits.clone().acquire_owned() => Wake::Slot(p.expect("the permits never close")),
                        out = front(&mut self.open) => Wake::Out(out),
                        _ = sink.due() => Wake::Due,
                    };
                    match wake {
                        Wake::Slot(p) => break p,
                        Wake::Out(out) => self.take(out, sink).await?,
                        Wake::Due => {
                            self.drain(sink, false).await?;
                            sink.publish(Round::Interval).await?;
                        }
                    }
                };
                let row = batch.slice(r, 1);
                let head = Head::of(&self.parents.spec, &row)?;
                let (tx, rx) = mpsc::channel(AHEAD);
                let (pos, call, at, parents) = (head.pos.clone(), head.call, head.at, self.parents.clone());
                let task = self.tasks.spawn(async move {
                    let done = parent(&parents, row, head, &tx).await;
                    drop(permit);
                    done
                });
                self.open.push_back(Open { pos, call, at, rx, task, chunks: vec![] });
            }
            self.drain(sink, false).await
        })
    }

    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.drain(sink, false))
    }

    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.drain(sink, true).await?;
            sink.downstream(Msg::Mark(Mark::End)).await;
            Ok(())
        })
    }
}

/// Calls one parent and hands its chunks to the driver, retrying per the policy.
async fn parent(parents: &Parents, row: RecordBatch, head: Head, tx: &mpsc::Sender<Out>) -> Result<()> {
    let spec = &parents.spec;
    let (id, pos, call) = (head.id, head.pos, head.call);
    let mut sent: Vec<Key> = vec![];
    let mut tried = 0;
    loop {
        tried += 1;
        let fault = match attempt(parents, &row, (&id, &pos, &call), &mut sent, tx).await? {
            None => return Ok(()),
            Some(fault) => fault,
        };
        let last = matches!(fault, Fault::Oom(_)) || tried >= parents.policy.retries;
        if last {
            let failure = Failure { fault, attempts: tried };
            let records =
                batcher::records(&row, &spec.op.name, &spec.op.name, &[(0, call.to_string(), &failure)])?;
            drop(tx.send(Out::Failed(records.expect("one failed row"))).await);
            return Ok(());
        }
        tokio::time::sleep(parents.policy.backoff.wait(tried - 1, Default::default()).unwrap_or_default())
            .await;
    }
}

/// One call of a parent: `None` once it is done, else why it failed.
async fn attempt(
    parents: &Parents,
    row: &RecordBatch,
    (id, pos, call): (&str, &Pos, &Key),
    sent: &mut Vec<Key>,
    tx: &mpsc::Sender<Out>,
) -> Result<Option<Fault>> {
    let spec = &parents.spec;
    let args = stamp::args(&spec.params, row, &[0])?;
    let c = stamp::call(&spec.op, *call, args);
    let stream = match parents.slots.call(c).await {
        Ok(s) => s,
        Err(e) => {
            return Ok(Some(match e {
                Error::Oom(m) => Fault::Oom(m),
                e => Fault::Lost(e.to_string()),
            }));
        }
    };
    let (mut chunker, mut i) = (Chunker::default(), 0u64);
    let flush = async |chunk: RecordBatch, i: &mut u64, sent: &mut Vec<Key>| -> Result<()> {
        let keyed = chunk.column_by_name(&spec.id_field).cloned();
        let mut columns = stamp::children((id, pos, call), *i, chunk.num_rows(), keyed.as_deref())?;
        let ids = fg_store::tables::id_keys(columns[0].1.as_ref())?;
        let first = *i as usize;
        let skip = match mismatch(sent, &ids, first) {
            Some(m) => {
                drop(tx.send(Out::Void(m as u64)).await);
                sent.truncate(m);
                m - first
            }
            _ => sent.len().saturating_sub(first).min(ids.len()),
        };
        *i += chunk.num_rows() as u64;
        if skip == ids.len() {
            return Ok(());
        }
        let chunk = chunk.slice(skip, chunk.num_rows() - skip);
        columns.iter_mut().for_each(|c| c.1 = c.1.slice(skip, chunk.num_rows()));
        columns
            .extend(chunk.schema().fields().iter().map(|f| f.name().clone()).zip(chunk.columns().to_vec()));
        sent.extend(&ids[skip..]);
        let rows = RecordBatch::try_from_iter(columns)?;
        drop(tx.send(Out::Chunk { first: (first + skip) as u64, rows }).await);
        Ok(())
    };
    let fault = loop {
        let got = match parents.policy.timeout {
            None => Ok(stream.recv().await),
            Some(t) => tokio::time::timeout(t, stream.recv()).await,
        };
        let body = match got {
            Err(_) => break batcher::timed_out(parents.policy.timeout.unwrap_or_default()),
            Ok(Err(Error::Oom(m))) => break Fault::Oom(m),
            Ok(Err(e)) => break Fault::Lost(e.to_string()),
            Ok(Ok(None)) => {
                if let Some(chunk) = chunker.take()? {
                    flush(chunk, &mut i, sent).await?;
                }
                if (i as usize) < sent.len() {
                    drop(tx.send(Out::Void(i)).await);
                    sent.truncate(i as usize);
                }
                drop(tx.send(Out::Done(i)).await);
                return Ok(None);
            }
            Ok(Ok(Some(Msg::Error { type_name, message, traceback }))) => {
                break batcher::raised(type_name, message, traceback);
            }
            Ok(Ok(Some(Msg::Yield(y)))) => y.body,
            Ok(Ok(Some(Msg::Batch(b)))) => b,
            Ok(Ok(Some(_))) => continue,
        };
        for chunk in chunker.push(records(body)?)? {
            flush(chunk, &mut i, sent).await?;
        }
    };
    Ok(Some(fault))
}

#[cfg(test)]
#[path = "tests/expand.rs"]
mod tests;
