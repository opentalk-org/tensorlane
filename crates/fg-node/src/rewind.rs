//! Where a Range call goes on from (core-model §5). A stored link that starts from the open
//! link's state is an early cutoff (`Cutoff`). A crash, OOM, error or cutoff miss restarts the
//! call after the last closed link, replaying the open link's rows (held in memory up to `HOLD`
//! bytes, past that read again from the store after the last link's positions, where rows that
//! reached the lease past its version are missing, so losing any fails loudly). An edit of rows
//! the open link read rewinds it the same way.

use super::{HOLD, Range, pass::size};
use crate::chain::{Closed, Event, Out, Sink};
use arrow_array::{BooleanArray, RecordBatch, UInt32Array};
use fg_model::record::ChainStatus;
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result, ids::Pos, ids::PosRange};
use fg_model::{formats::Loc, part::LinkRecord};
use futures::stream::StreamExt;
use lance::deps::datafusion::arrow::compute::{concat_batches, filter_record_batch, take_record_batch};
use std::collections::{BTreeMap, VecDeque};

/// A stored link that starts from the open link's state hits if it read the same rows. `Hashing`
/// stops the call and hashes the input up to its spans (at the start, after a hit): a hit keeps it,
/// a miss restarts from the last state. `Running` lets the call run and compares at its next
/// checkpoint, so recomputed links run in one call; a hit keeps the stored link, not the new one.
#[derive(Clone)]
pub(super) enum Cutoff {
    Hashing(LinkRecord),
    Running(LinkRecord),
}

/// Holds `ev` for a replay. Rows of the input and file of the last held event join it while it
/// has under 64 rows, so a stream of one-row events costs its bytes, not arrays per event.
pub(super) fn replayable((held, bytes): &mut (VecDeque<Event>, usize), ev: &Event) {
    *bytes += size(ev);
    if let (Some(Event::Rows { input: i, batch: last, file: f }), Event::Rows { input, batch, file }) =
        (held.back_mut(), ev)
        && (*i, *f) == (*input, *file)
        && last.num_rows() < 64
        && last.schema() == batch.schema()
        && let Ok(one) = concat_batches(&last.schema(), [&*last, batch])
    {
        *last = one;
        return;
    }
    held.push_back(ev.clone());
}

impl Range {
    /// Ends a cutoff check: a hit moves the chain on, a miss restarts from the last state.
    pub(super) async fn decide(&mut self, sink: &mut dyn Sink) -> Result<()> {
        let Some(Cutoff::Hashing(c)) = self.cutoff.take() else { panic!("checking a cutoff") };
        let Ok((next, _)) = self.chain.check(&c) else { return self.restart(sink).await };
        self.past.push(c.clone());
        (self.cutoff, self.held) = (next.map(Cutoff::Hashing), Some((VecDeque::new(), 0)));
        if c.state.is_none() {
            self.done(ChainStatus::Returned, sink)?;
        }
        while self.cutoff.is_some() && self.spec.streams.is_empty() {
            Box::pin(self.decide(sink)).await?;
        }
        Ok(())
    }

    pub(super) async fn closed(&mut self, closed: Closed, sink: &mut dyn Sink) -> Result<()> {
        self.past.push(closed.link.clone());
        sink.put(Out::Link(closed.link));
        sink.put(Out::Chain(self.chain.record(ChainStatus::Open))); // a relet resumes after the link
        self.void(closed.voids, sink);
        let running = self.run.is_some() && !self.spec.streams.is_empty();
        self.hold(closed.cutoff.map(if running { Cutoff::Running } else { Cutoff::Hashing }), sink).await
    }

    /// After a closed link, rows sent but not consumed belong to the next link: held for a replay
    /// (past the hold read again from the store, with no cutoff check), or hashed under `Hashing`.
    pub(super) async fn hold(&mut self, cutoff: Option<Cutoff>, sink: &mut dyn Sink) -> Result<()> {
        let Some(unread) = self.unread() else {
            (self.cutoff, self.held) = (None, None);
            return Ok(());
        };
        (self.cutoff, self.held) = (cutoff, Some((unread.clone(), unread.iter().map(size).sum())));
        if let Some(Cutoff::Hashing(_)) = self.cutoff {
            self.run = None;
            for ev in unread {
                Box::pin(self.next(ev, sink)).await?;
            }
            while self.cutoff.is_some() && self.spec.streams.is_empty() {
                Box::pin(self.decide(sink)).await?;
            }
        }
        Ok(())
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
        if let Some(held) = &mut self.held {
            replayable(held, &rest);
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

    /// A live input's event besides its rows: an edit (`edited`), or its writers' merged frontier.
    pub(crate) fn edge(&mut self, input: u32, msg: Msg) -> Result<()> {
        match msg {
            Msg::Void(gone) => return self.edited(input, &gone),
            Msg::Mark(Mark::Advanced(p)) => drop(self.frontier.insert(input, p)),
            _ => {}
        }
        Ok(())
    }

    /// Whether every edited input ended, or its writers' frontier passed its edited ranges.
    fn passed(&self, gone: &BTreeMap<u32, Vec<PosRange>>) -> bool {
        let past =
            |i: &u32, r: &PosRange| r.hi.as_ref().zip(self.frontier.get(i)).is_some_and(|(hi, f)| f >= hi);
        gone.iter().all(|(i, ranges)| self.ended.contains(i) || ranges.iter().all(|r| past(i, r)))
    }

    /// An edit voided rows of `input` (`gone`): those the open link read leave its held rows,
    /// and the call restarts once the edit's rows are in (`rewind`): from the last link, or from
    /// the first closed link that read an edited row (`reopen`). Past the hold the lease fails.
    pub(crate) fn edited(&mut self, input: u32, gone: &[PosRange]) -> Result<()> {
        let table = &self.spec.streams[input as usize].table;
        let seen = self.seen.get(&input);
        let hit: Vec<&PosRange> = gone.iter().filter(|r| seen.is_some_and(|s| r.lo <= *s)).collect();
        let closed = self.chain.after().get(&input).is_some_and(|a| hit.iter().any(|r| r.lo <= *a));
        if let Some(lo) = hit.iter().map(|r| &r.lo).min().filter(|_| closed) {
            let reads = |l: &&LinkRecord| {
                l.reads.iter().any(|r| r.producer == input && r.hi.as_ref().is_some_and(|hi| hi >= lo))
            };
            let k = self.past.iter().find(reads).map_or(0, |l| l.k);
            let back = self.back.get_or_insert_with(|| (k, BTreeMap::new()));
            back.0 = back.0.min(k);
        }
        if let Some((_, gone)) = self.back.as_mut() {
            gone.entry(input).or_default().extend(hit.iter().map(|r| (*r).clone()));
        }
        let Some((held, _)) = self.held.as_mut().filter(|_| !hit.is_empty()) else {
            return match hit.is_empty() {
                true => Ok(()),
                false => Err(Error::Failed(format!(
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
        // The reopen reads the edit's rows: it waits until every writer passed the edited rows.
        let ready = self.back.as_ref().map(|b| self.passed(&b.1));
        if let Some((k, gone)) = self.back.take_if(|_| ready == Some(true)) {
            self.edits.clear();
            return self.reopen(k, gone, sink).await;
        } else if ready.is_some() {
            return Ok(());
        }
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

    /// Reopens the chain at link `k` after an edit of rows it or a later closed link read: the
    /// rows read since link `k - 1` come again in `_pos` order, the held ones (the edit's own
    /// among them) over the store's, but the edited ones (`gone`); stored links from `k` on hit
    /// when they read the same rows, so only the changed links run again.
    async fn reopen(
        &mut self,
        k: u64,
        gone: BTreeMap<u32, Vec<PosRange>>,
        sink: &mut dyn Sink,
    ) -> Result<()> {
        let held = self.held.take().map(|h| h.0).unwrap_or_default();
        let mut after: BTreeMap<u32, Pos> = BTreeMap::new();
        for r in self.past.iter().filter(|l| l.k < k).flat_map(|l| &l.reads) {
            if let Some(hi) = r.hi.clone().filter(|hi| after.get(&r.producer).is_none_or(|a| a < hi)) {
                after.insert(r.producer, hi);
            }
        }
        let fed = std::mem::replace(&mut self.seen, after.clone());
        let (ends, mut rows): (Vec<Event>, Vec<Event>) =
            held.into_iter().partition(|e| matches!(e, Event::End { .. }));
        for (i, s) in self.spec.streams.iter().enumerate() {
            let (i, edited) = (i as u32, gone.get(&(i as u32)).map_or(&[][..], Vec::as_slice));
            let (lo, hi) = (after.get(&i), fed.get(&i));
            let mut scan = self.host.rescan(s.id);
            while let Some(msg) = scan.next().await {
                let Msg::Rows { batch, file } = msg? else { continue };
                let keep = crate::chain::positions(&batch)?.into_iter().map(|p| {
                    lo.is_none_or(|a| p > *a)
                        && hi.is_some_and(|f| p <= *f)
                        && !edited.iter().any(|r| r.contains(&p))
                });
                let batch = filter_record_batch(&batch, &BooleanArray::from(keep.collect::<Vec<_>>()))?;
                if batch.num_rows() > 0 {
                    rows.push(Event::Rows { input: i, batch, file });
                }
            }
        }
        let open = self.chain.rewound(k, &self.past, after);
        self.void(open, sink);
        self.past.retain(|l| l.k < k);
        (self.restarts, self.run, self.mark) = (self.restarts + 1, None, BTreeMap::new());
        let check = !self.spec.refresh && self.chain.bucket.is_none();
        let cutoff = self.chain.candidate().filter(|_| check).map(Cutoff::Hashing);
        (self.cutoff, self.held) = (cutoff, Some((VecDeque::new(), 0)));
        self.replayed.extend(0..self.spec.streams.len() as u32);
        for input in 0..self.spec.streams.len() as u32 {
            let of = |e: &Event| matches!(e, Event::Rows { input: i, .. } if *i == input);
            let (mine, rest): (Vec<Event>, Vec<Event>) = rows.into_iter().partition(of);
            rows = rest;
            let pair = |e| if let Event::Rows { batch, file, .. } = e { Some((batch, file)) } else { None };
            let (batches, files): (Vec<RecordBatch>, Vec<_>) = mine.into_iter().filter_map(pair).unzip();
            let Some(first) = batches.first().map(|b| b.schema()) else { continue };
            let common = |f: &&std::sync::Arc<arrow_schema::Field>| {
                batches.iter().all(|b| b.schema().index_of(f.name()).is_ok())
            };
            let names: Vec<String> = first.fields().iter().filter(common).map(|f| f.name().clone()).collect();
            let like = |b: &RecordBatch| -> Result<RecordBatch> {
                let cols = names.iter().map(|n| b.schema().index_of(n));
                Ok(b.project(&cols.collect::<std::result::Result<Vec<_>, _>>()?)?)
            };
            let parts = batches.iter().map(like).collect::<Result<Vec<_>>>()?;
            let all = concat_batches(&parts[0].schema(), &parts)?;
            let pos = crate::chain::positions(&all)?;
            let mut order: Vec<u32> = (0..all.num_rows() as u32).collect();
            order.sort_by(|a, b| pos[*a as usize].cmp(&pos[*b as usize])); // stable: held rows first
            order.dedup_by(|a, b| pos[*a as usize] == pos[*b as usize]);
            let batch = take_record_batch(&all, &UInt32Array::from(order))?;
            sink.put(Out::Read(files.clone()));
            Box::pin(self.feed(Event::Rows { input, batch, file: files[0] }, sink)).await?;
            let edited = gone.get(&input).map_or(&[][..], Vec::as_slice);
            let lost = fed.get(&input).filter(|f| !edited.iter().any(|r| r.contains(f)));
            if lost > self.seen.get(&input) {
                let table = &self.spec.streams[input as usize].table;
                return Err(Error::Failed(format!(
                    "rewinding {table} lost live rows read past the lease version"
                )));
            }
        }
        let mut ended: std::collections::BTreeSet<u32> = self.ended.clone();
        for ev in ends {
            if let Event::End { input } = ev {
                ended.insert(input);
            }
        }
        for input in ended {
            Box::pin(self.feed(Event::End { input }, sink)).await?;
        }
        Ok(())
    }

    pub(super) fn done(&mut self, status: ChainStatus, sink: &mut dyn Sink) -> Result<()> {
        let stale = self.chain.finish();
        self.void(stale, sink);
        self.status = status;
        self.chain.ended(&self.spec.op, self.attempts, status)?.into_iter().for_each(|o| sink.put(o));
        Ok(())
    }

    pub(super) fn void(&self, rows: Vec<Loc>, sink: &mut dyn Sink) {
        for l in rows {
            sink.put(Out::Void(l.file, (l.row..l.row + l.n).collect()));
        }
    }
}
