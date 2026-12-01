//! What a Range call reads again. A restart replays the rows of the open link: held in memory up
//! to `HOLD` bytes, past that read again from the store (`Host::rescan`) after the last link's
//! positions, where rows that reached the lease past its version are missing, so losing any
//! fails loudly. Each later pass (`iter()`) over an input is its rows at the lease version from
//! the store, sent by a task while the driver reads replies. It opens only after the input
//! ended; pass 0 then counts as read, and later passes are not hashed again. A restart inside
//! pass n resumes it after the rows read at the last link.

use super::{HOLD, Range};
use crate::chain::{Event, Sink};
use crate::range::Reply;
use arrow_array::{BooleanArray, RecordBatch, UInt32Array};
use arrow_schema::Schema;
use fg_model::ids::{Pos, PosRange};
use fg_model::wire::{Input, Mark, Msg};
use fg_model::{Error, Result};
use futures::stream::{BoxStream, StreamExt};
use lance::deps::datafusion::arrow::compute::{concat_batches, filter_record_batch, take_record_batch};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

impl Range {
    /// The rows of `batch` after the last position fed from `input`: rows of closed links, or
    /// after a replay from the store rows it already sent, are dropped; others fail loudly, as
    /// an ordered input comes in `_pos` order.
    pub(super) fn unseen(&mut self, input: u32, batch: &RecordBatch) -> Result<RecordBatch> {
        let pos = crate::chain::positions(batch)?;
        let below = |at: Option<&Pos>| at.map_or(0, |s| pos.iter().take_while(|p| *p <= s).count());
        let skip = below(self.seen.get(&input));
        if skip > below(self.chain.after().get(&input)) && !self.replayed.contains(&input) {
            let table = &self.spec.streams[input as usize].table;
            return Err(Error::Invalid(format!("rows of {table} reached the chain out of _pos order")));
        }
        if let Some(last) = pos.last().filter(|_| skip < pos.len()) {
            self.seen.insert(input, last.clone());
        }
        Ok(batch.slice(skip, batch.num_rows() - skip))
    }

    /// Reads `ev` into a stored link under a cutoff check, up to the link's spans, and decides
    /// once they are read (or the input moves past them); after a hit, the rest goes on.
    pub(super) async fn check(&mut self, ev: Event, sink: &mut dyn Sink) -> Result<()> {
        let Some(super::Cutoff::Hashing(c)) = self.cutoff.clone() else { panic!("checking a cutoff") };
        let rest = match &ev {
            Event::Rows { input, batch, file } => {
                let span = c.reads.iter().find(|r| r.producer == *input && !r.end);
                let pos = crate::chain::positions(batch)?;
                let n =
                    span.and_then(|r| r.hi.as_ref()).map_or(pos.len(), |hi| pos.partition_point(|p| p <= hi));
                self.chain.read(*input, &batch.slice(0, n))?;
                let rest =
                    |n| Event::Rows { input: *input, batch: batch.slice(n, pos.len() - n), file: *file };
                (n < pos.len()).then(|| rest(n))
            }
            Event::End { input } => {
                self.chain.end(*input);
                None
            }
        };
        let end = matches!(ev, Event::End { .. });
        if rest.is_none() && !end && !self.chain.covers(&c) {
            return Ok(());
        }
        let restarts = self.restarts;
        self.decide(sink).await?;
        let Some(rest) = rest.filter(|_| self.restarts == restarts) else { return Ok(()) };
        if let Some((held, bytes)) = &mut self.held {
            *bytes += size(&rest);
            held.push_back(rest.clone());
        }
        Box::pin(self.next(rest, sink)).await
    }

    /// Drops the open link and starts the call again from the last state, replaying its rows.
    pub(crate) async fn restart(&mut self, sink: &mut dyn Sink) -> Result<()> {
        self.restarts += 1;
        let open = self.chain.reopen();
        self.void(open, sink);
        (self.run, self.cutoff) = (None, None);
        let held = self.held.replace((VecDeque::new(), 0));
        let fed = std::mem::replace(&mut self.seen, self.chain.after().clone());
        self.start().await?;
        let Some((held, _)) = held else { return self.replay(fed, sink).await };
        let mut ends = self.ended.clone();
        ends.retain(|i| self.mark.get(i).is_none_or(|m| m.0 == 0));
        for ev in held {
            if let Event::End { input } = ev {
                ends.remove(&input);
            }
            Box::pin(self.feed(ev, sink)).await?;
        }
        // Inputs that ended in a closed link end again for the new call; a pass ≥ 1 reopens from
        // the store with its own end.
        for input in ends {
            Box::pin(self.feed(Event::End { input }, sink)).await?;
        }
        Ok(())
    }

    /// Feeds each input's rows after the last link again from the store. Rows fed past the lease
    /// version (`fed`) are not there: losing any fails the lease.
    async fn replay(&mut self, fed: BTreeMap<u32, Pos>, sink: &mut dyn Sink) -> Result<()> {
        for (i, s) in self.spec.streams.clone().into_iter().enumerate() {
            let i = i as u32;
            self.replayed.insert(i);
            let mut rows = match self.mark.get(&i) {
                Some((pass, _)) if *pass > 0 => continue,
                _ => self.host.rescan(s.id),
            };
            while let Some(msg) = rows.next().await {
                let ev = match msg? {
                    Msg::Rows { batch, file } => Event::Rows { input: i, batch, file },
                    Msg::Mark(Mark::End) if self.ended.contains(&i) => Event::End { input: i },
                    _ => continue,
                };
                Box::pin(self.feed(ev, sink)).await?;
            }
            if fed.get(&i) > self.seen.get(&i) {
                return Err(Error::Failed(format!(
                    "a restart past {} MiB lost live rows of {}",
                    HOLD >> 20,
                    s.table
                )));
            }
        }
        Ok(())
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

    /// An edit voided rows of `input` (`gone`): those the open link read leave its held rows,
    /// and the call restarts from the last link once the edit's rows are in (`rewind`). Rows a
    /// closed link read, or past the hold, cannot be rewound to: the lease fails, naming them.
    pub(crate) fn edited(&mut self, input: u32, gone: &[PosRange]) -> Result<()> {
        let table = &self.spec.streams[input as usize].table;
        let seen = self.seen.get(&input);
        let hit: Vec<&PosRange> = gone.iter().filter(|r| seen.is_some_and(|s| r.lo <= *s)).collect();
        let closed = self.chain.after().get(&input).filter(|a| hit.iter().any(|r| r.lo <= **a));
        let (Some((held, _)), None) = (self.held.as_mut().filter(|_| !hit.is_empty()), closed) else {
            return match (hit.is_empty(), closed) {
                (true, _) => Ok(()),
                (false, Some(at)) => Err(Error::Failed(format!(
                    "an edit of {table} hit rows read by a closed link (up to {at:?}): rewinding past it comes later"
                ))),
                (false, None) => Err(Error::Failed(format!(
                    "an edit of {table} hit rows past the {} MiB hold",
                    HOLD >> 20
                ))),
            };
        };
        for ev in held.iter_mut() {
            if let Event::Rows { input: i, batch, .. } = ev
                && *i == input
            {
                let keep =
                    crate::chain::positions(batch)?.into_iter().map(|p| !hit.iter().any(|r| r.contains(&p)));
                *batch = filter_record_batch(batch, &BooleanArray::from(keep.collect::<Vec<_>>()))?;
            }
        }
        self.edits.insert(input);
        Ok(())
    }

    /// Restarts the call from the last link after an edit, each edited input's held rows (the
    /// edit's own rows among them, in their own column order) in `_pos` order.
    pub(crate) async fn rewind(&mut self, sink: &mut dyn Sink) -> Result<()> {
        let Some((held, _)) = self.held.as_mut().filter(|_| !self.edits.is_empty()) else { return Ok(()) };
        for input in std::mem::take(&mut self.edits) {
            let of = |e: &Event| matches!(e, Event::Rows { input: i, .. } if *i == input);
            let (rows, rest): (VecDeque<Event>, VecDeque<Event>) = held.drain(..).partition(of);
            *held = rest;
            let pair = |e| if let Event::Rows { batch, file, .. } = e { Some((batch, file)) } else { None };
            let (batches, files): (Vec<RecordBatch>, Vec<_>) = rows.into_iter().filter_map(pair).unzip();
            let Some(schema) = batches.first().map(|b| b.schema()) else { continue };
            let like = |b: &RecordBatch| -> Result<RecordBatch> {
                let cols = schema.fields().iter().map(|f| b.schema().index_of(f.name()));
                Ok(b.project(&cols.collect::<std::result::Result<Vec<_>, _>>()?)?)
            };
            let all = concat_batches(&schema, &batches.iter().map(like).collect::<Result<Vec<_>>>()?)?;
            let pos = crate::chain::positions(&all)?;
            let mut order: Vec<u32> = (0..all.num_rows() as u32).collect();
            order.sort_by(|a, b| pos[*a as usize].cmp(&pos[*b as usize]));
            let batch = take_record_batch(&all, &UInt32Array::from(order))?;
            sink.put(crate::chain::Out::Read(files.clone()));
            held.push_front(Event::Rows { input, batch, file: files[0] });
        }
        self.restart(sink).await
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
