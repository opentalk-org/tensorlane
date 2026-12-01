//! What a Range call reads again, past what it holds in memory (`rewind` replays that): each
//! later pass (`iter()`) over an input is its rows at the lease version from the store, sent by a
//! task while the driver reads replies. It opens only after the input ended; pass 0 then counts
//! as read, and later passes are not hashed again. A restart inside pass n resumes it after the
//! rows read at the last link. Rows sent past `HOLD` are hashed from the store once read.

use super::{HOLD, Range};
use crate::chain::Event;
use crate::range::Reply;
use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};
use fg_model::ids::Pos;
use fg_model::wire::{Input, Mark, Msg};
use fg_model::{Error, Result};
use futures::stream::{BoxStream, StreamExt};
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

impl Range {
    /// Whether it takes the next event: a single-stream call holds one event until its worker opens
    /// the pass, and the rest wait in the feed with their edge credit (O-D5).
    pub(crate) fn takes(&self) -> bool {
        self.spec.streams.len() > 1 || self.run.as_ref().is_none_or(|r| r.waiting.is_empty())
    }

    /// The rows of `batch` after the last position fed from `input`: rows of closed links, or
    /// after a replay from the store rows it already sent, are dropped; others fail loudly, as
    /// an ordered input comes in `_pos` order.
    pub(super) fn unseen(&mut self, input: u32, batch: &RecordBatch) -> Result<RecordBatch> {
        let pos = crate::chain::positions(batch)?;
        let below = |at: Option<&Pos>| at.map_or(0, |s| pos.iter().take_while(|p| *p <= s).count());
        let skip = below(self.seen.get(&input));
        if skip > below(self.chain.after().get(&input)) && !self.replayed.contains(&input) {
            let table = &self.spec.streams[input as usize].table;
            let (at, seen) = (&pos[0], &self.seen[&input]);
            return Err(Error::Invalid(format!(
                "rows of {table} reached the chain out of _pos order: {at:?} after {seen:?}"
            )));
        }
        if let Some(last) = pos.last().filter(|_| skip < pos.len()) {
            self.seen.insert(input, last.clone());
        }
        Ok(batch.slice(skip, batch.num_rows() - skip))
    }

    /// The worker opened a pass over input `i`: pass 0 reads the feed; a later one, or the pass a
    /// restart resumes, is read again from the store, and the pass before it counts as read.
    pub(super) async fn pass(&mut self, i: u32) -> Result<()> {
        let run = self.run.as_mut().expect("a running call");
        let (n, skip) = match (run.passes.get(&i), self.mark.get(&i)) {
            (Some(&n), _) if self.ended.contains(&i) => (n + 1, 0),
            (Some(_), _) => {
                return Err(Error::Invalid(format!("a second pass over input {i} before it ended")));
            }
            (None, Some(&(n, read))) if n > 0 => (n, read),
            (None, _) => (0, 0),
        };
        if run.passes.insert(i, n).is_none() && n == 0 {
            return Ok(());
        }
        let mut read = run.read.clone();
        read.iter_mut().skip(i as usize).take(1).for_each(|r| *r = u64::MAX);
        self.hash(&read).await?;
        let (s, run) = (&self.spec.streams[i as usize], self.run.as_mut().expect("a running call"));
        let at = (s.clone(), n, skip);
        run.tasks.push(forward(self.host.rescan(s.id), run.call.clone(), run.weak.clone(), at));
        Ok(())
    }

    /// Hashes the sent rows the worker consumed (`chain::Chain::consume`); without a report (the
    /// call's end) the last one holds.
    pub(super) async fn consume(&mut self, read: Option<Vec<u64>>) -> Result<()> {
        let Some(run) = &mut self.run else { return Ok(()) };
        run.read = read.unwrap_or(std::mem::take(&mut run.read));
        let read = run.read.clone();
        self.hash(&read).await
    }

    /// Keeps a sent event until the worker reports it read: only what its hash needs (`_pos`,
    /// `__fg_h`), up to `hold` bytes. Past that an input's rows are dropped and hashed from the
    /// store once read (`Over`), so a call that reports late (a reduce) holds bounded memory.
    pub(super) fn keep(&mut self, ev: &Event) -> Result<()> {
        let Some(run) = &mut self.run else { return Ok(()) };
        let ev = match ev {
            Event::Rows { input, batch, file } => {
                let schema = batch.schema();
                let cols = [schema.index_of("_pos"), schema.index_of("__fg_h")];
                let cols = cols.map(|c| c.map_err(|e| Error::Invalid(format!("a chain input needs {e}"))));
                let batch = batch.project(&cols.into_iter().collect::<Result<Vec<_>>>()?)?;
                // A decoded batch's columns slice one buffer: copied (`take`, as `concat` of one batch
                // only slices), so a kept event holds its hashes, not the whole rows.
                let rows = arrow_array::UInt32Array::from_iter_values(0..batch.num_rows() as u32);
                let batch = take_record_batch(&batch, &rows)?;
                Event::Rows { input: *input, batch, file: *file }
            }
            ev => ev.clone(),
        };
        let (Event::Rows { input, .. } | Event::End { input }) = ev;
        match (run.over.get_mut(&input), &ev) {
            (Some(o), Event::End { .. }) => o.ended = true,
            (Some(o), Event::Rows { batch, .. }) => o.dropped += batch.num_rows() as u64,
            (None, Event::Rows { batch, .. }) if run.bytes + size(&ev) > self.hold => {
                let from = crate::chain::positions(batch)?.into_iter().next().unwrap_or_default();
                let dropped = batch.num_rows() as u64;
                run.over.insert(input, Over { from, dropped, ended: false, rows: None, head: None });
            }
            (None, _) => {
                run.bytes += size(&ev);
                run.sent.push_back(ev);
            }
        }
        Ok(())
    }

    /// Hashes the consumed rows (`read` per input): those kept, then those dropped past the hold,
    /// read again from the store after the last kept one.
    async fn hash(&mut self, read: &[u64]) -> Result<()> {
        let Some(run) = &mut self.run else { return Ok(()) };
        run.sent = self.chain.consume(std::mem::take(&mut run.sent), &mut run.taken, read)?;
        run.bytes = run.sent.iter().map(size).sum();
        let over: Vec<u32> = run.over.keys().copied().collect();
        for i in over {
            let kept =
                |e: &Event| matches!(e, Event::Rows { input, .. } | Event::End { input } if *input == i);
            if run.sent.iter().any(kept) {
                continue;
            }
            let (o, taken) =
                (run.over.get_mut(&i).expect("an input past the hold"), run.taken.entry(i).or_default());
            let mut want =
                read.get(i as usize).map_or(o.dropped, |&r| r.saturating_sub(*taken).min(o.dropped));
            let s = &self.spec.streams[i as usize];
            let rows = o.rows.get_or_insert_with(|| self.host.rescan(s.id));
            while want > 0 {
                let batch = match o.head.take() {
                    Some(b) => b,
                    None => match rows.next().await.transpose()? {
                        Some(Msg::Rows { batch, .. }) => {
                            let pos = crate::chain::positions(&batch)?;
                            let skip = pos.iter().take_while(|p| **p < o.from).count();
                            batch.slice(skip, batch.num_rows() - skip)
                        }
                        Some(_) => continue,
                        None => {
                            let (table, mib) = (&s.table, HOLD >> 20);
                            return Err(Error::Failed(format!("{table} lost live rows read past {mib} MiB")));
                        }
                    },
                };
                let n = (want as usize).min(batch.num_rows());
                self.chain.read(i, &batch.slice(0, n))?;
                o.head = (n < batch.num_rows()).then(|| batch.slice(n, batch.num_rows() - n));
                (want, *taken, o.dropped) = (want - n as u64, *taken + n as u64, o.dropped - n as u64);
            }
            let seen = read.get(i as usize).is_none_or(|&r| r > *taken); // the worker read the end
            if o.dropped == 0 && (!o.ended || seen) {
                if o.ended {
                    self.chain.end(i);
                }
                run.over.remove(&i);
            }
        }
        Ok(())
    }

    /// The events sent but not read, from `held` (whole rows, where `sent` keeps only hashes);
    /// `None` when they are not all in memory.
    pub(super) fn unread(&self) -> Option<VecDeque<Event>> {
        let Some(run) = self.run.as_ref().filter(|r| !r.sent.is_empty() || !r.over.is_empty()) else {
            return Some(VecDeque::new());
        };
        let (held, _) = self.held.as_ref().filter(|_| run.over.is_empty())?;
        let mut skip: BTreeMap<u32, usize> = BTreeMap::new();
        for (ev, by) in held.iter().map(|e| (e, 1)).chain(run.sent.iter().map(|e| (e, -1))) {
            if let Event::Rows { input, batch, .. } = ev {
                let n = skip.entry(*input).or_default();
                *n = (*n as isize + by * batch.num_rows() as isize) as usize;
            }
        }
        let ended = |i: u32| run.sent.iter().any(|e| matches!(e, Event::End { input } if *input == i));
        let mut out = VecDeque::new();
        for ev in held {
            match ev {
                Event::Rows { input, batch, file } => {
                    let n = skip.get_mut(input).expect("counted");
                    let k = (*n).min(batch.num_rows());
                    *n -= k;
                    if k < batch.num_rows() {
                        out.push_back(Event::Rows {
                            input: *input,
                            batch: batch.slice(k, batch.num_rows() - k),
                            file: *file,
                        });
                    }
                }
                Event::End { input } if ended(*input) => out.push_back(ev.clone()),
                Event::End { .. } => {}
            }
        }
        Some(out)
    }
}

/// An input's rows dropped from `sent` past the hold, from position `from` on: hashed from the
/// store (`rows`, with `head` left of its last batch) once the worker reports them read.
pub(super) struct Over {
    from: Pos,
    dropped: u64,
    ended: bool,
    rows: Option<BoxStream<'static, Result<Msg>>>,
    head: Option<RecordBatch>,
}

pub(super) fn size(ev: &Event) -> usize {
    if let Event::Rows { batch, .. } = ev { batch.get_array_memory_size() } else { 0 }
}

/// The streams a per-row or 1→N call takes (`Call.streams`), each pass of which is its rows at the
/// lease version, sent by `forward` as a chain's later passes are; the node holds none of them.
pub(crate) struct Feeds {
    pub(crate) streams: Vec<crate::bucket::Stream>,
    pub(crate) store: fg_store::objstore::Store,
    pub(crate) lease: Arc<crate::engine::Lease>,
}

type Read = Result<Option<Msg>>;

/// One call's feeds: the passes the worker opened per parameter, its pass tasks, their read errors.
pub(crate) struct Fed {
    feeds: Arc<Feeds>,
    passes: std::sync::Mutex<(BTreeMap<String, u32>, Vec<AbortHandle>)>,
    errors: (mpsc::Sender<Read>, tokio::sync::Mutex<mpsc::Receiver<Read>>),
}

impl Fed {
    pub(crate) fn new(feeds: Arc<Feeds>) -> Fed {
        let (tx, rx) = mpsc::channel(1);
        Fed { feeds, passes: Default::default(), errors: (tx, rx.into()) }
    }

    /// The worker opened its next pass over `param` (`Pass`): a task sends it on `call`.
    pub(crate) fn pass(&self, param: &str, call: Arc<dyn Reply>) -> Result<()> {
        let s = self.feeds.streams.iter().find(|s| s.param == param);
        let s = s.ok_or_else(|| Error::Invalid(format!("no stream parameter {param}")))?.clone();
        let spec = crate::engine::InputSpec { table: s.id, ordered: true, columns: s.columns.clone() };
        let rows = crate::feed::Rescan::new(self.feeds.store.clone(), self.feeds.lease.clone(), &spec, false);
        let mut passes = self.passes.lock().unwrap();
        let n = *passes.0.entry(s.param.clone()).and_modify(|n| *n += 1).or_default();
        passes.1.push(forward(rows.pass(), call, self.errors.0.downgrade(), (s, n, 0)));
        Ok(())
    }

    /// The first read error of a pass task; pending while there is none.
    pub(crate) async fn failed(&self) -> Error {
        match self.errors.1.lock().await.recv().await {
            Some(Err(e)) => e,
            _ => std::future::pending().await,
        }
    }
}

impl Drop for Fed {
    fn drop(&mut self) {
        self.passes.get_mut().unwrap().1.iter().for_each(AbortHandle::abort);
    }
}

/// A call's link stream, as the sending side of its pass tasks.
impl Reply for fg_link::Stream {
    fn send(&self, m: Msg) -> futures::future::BoxFuture<'_, Result<()>> {
        Box::pin(fg_link::Stream::send(self, m))
    }
    fn recv(&self) -> futures::future::BoxFuture<'_, Result<Option<Msg>>> {
        Box::pin(fg_link::Stream::recv(self))
    }
}

/// Sends pass `pass` of `param` on `call` from `rows` (`Host::rescan`), after its first `skip`
/// rows; a read error goes to the call's replies. A task, so the driver keeps reading replies
/// while the worker reads the pass.
fn forward(
    mut rows: BoxStream<'static, Result<Msg>>,
    call: Arc<dyn Reply>,
    replies: mpsc::WeakSender<Result<Option<Msg>>>,
    (stream, pass, skip): (crate::bucket::Stream, u32, u64),
) -> AbortHandle {
    let task = async move {
        let mut skip = skip as usize;
        while let Some(msg) = rows.next().await {
            let (end, body) = match msg {
                Ok(Msg::Rows { batch, .. }) => {
                    let n = skip.min(batch.num_rows());
                    skip -= n;
                    (false, stream.worker_rows(batch.slice(n, batch.num_rows() - n)))
                }
                Ok(Msg::Mark(Mark::End)) => (true, Ok(RecordBatch::new_empty(Arc::new(Schema::empty())))),
                Ok(_) => continue,
                Err(e) => (false, Err(e)),
            };
            let body = match body {
                Ok(body) => body,
                Err(e) => {
                    if let Some(tx) = replies.upgrade() {
                        drop(tx.send(Err(e)).await);
                    }
                    return;
                }
            };
            let input = Input { param: stream.param.clone(), pass, end, body };
            if (end || input.body.num_rows() > 0) && call.send(Msg::Input(input)).await.is_err() {
                return;
            }
        }
    };
    tokio::spawn(task).abort_handle()
}

impl crate::bucket::Stream {
    /// What the worker reads of input rows (contract/streaming.md): a column stream's values as
    /// `value`, a table stream's records without the internal `_pos`, `__fg_*` and `_rowaddr`.
    pub(crate) fn worker_rows(&self, body: RecordBatch) -> Result<RecordBatch> {
        let schema = body.schema();
        let keep =
            |f: &&Arc<Field>| !(f.name() == "_pos" || f.name() == "_rowaddr" || f.name().starts_with("__fg"));
        Ok(match &self.columns[..] {
            _ if body.num_columns() == 0 => body,
            [c] => RecordBatch::try_from_iter([("value", body.column(schema.index_of(c)?).clone())])?,
            _ => {
                let at = schema.fields().iter().filter(keep).map(|f| schema.index_of(f.name()));
                body.project(&at.collect::<std::result::Result<Vec<_>, _>>()?)?
            }
        })
    }
}
