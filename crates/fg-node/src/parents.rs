//! A 1→N op's calls: many parents per worker call, their chunks, and the fragments small
//! parents share.

use crate::batcher::{self, Failure, Fault, Policy};
use crate::cell::ADDR;
use crate::engine::Sink;
use crate::expand::{Out, Spec};
use crate::procs::Slots;
use crate::stamp::{self, Chunker, Head, mismatch, records};
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use fg_model::formats::Row;
use fg_model::ids::{FileId, Key, Pos, PosRange, TableId};
use fg_model::lease::Lease;
use fg_model::part::Expanded;
use fg_model::wire::{Msg, ParentRecord, ParentStatus};
use fg_model::{Error, Result};
use futures::StreamExt;
use futures::stream::BoxStream;
use lance::deps::datafusion::arrow::compute::concat_batches;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use tokio::sync::mpsc;

/// A 1→N op's calls: its spec, workers and retry policy.
pub(crate) struct Parents {
    pub(crate) spec: Spec,
    pub(crate) slots: Slots<'static>,
    pub(crate) policy: Policy,
}

/// A parent's queue to the driver, which each output wakes (`Driver::wake_on`).
pub(crate) struct Tx(pub(crate) mpsc::Sender<Out>, pub(crate) Arc<tokio::sync::Notify>);

impl Tx {
    async fn send(&self, out: Out) {
        if self.0.send(out).await.is_ok() {
            self.1.notify_one();
        }
    }
}

/// Calls one parent and hands its chunks to the driver, retrying per the policy.
pub(crate) async fn parent(parents: &Parents, row: RecordBatch, head: Head, tx: &Tx) -> Result<()> {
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
            let records = crate::records::records(
                &row,
                &spec.op.name,
                &spec.op.name,
                &[(0, call.to_string(), &failure)],
            )?;
            tx.send(Out::Failed(records.expect("one failed row"))).await;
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
    tx: &Tx,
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
                tx.send(Out::Void(m as u64)).await;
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
        tx.send(Out::Chunk { first: (first + skip) as u64, rows }).await;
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
                    tx.send(Out::Void(i)).await;
                    sent.truncate(i as usize);
                }
                tx.send(Out::Done(i)).await;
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
