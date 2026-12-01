//! Where a Range call goes on from (core-model §5). A stored link that starts from the open
//! link's state is an early cutoff (`Cutoff`). A crash, OOM, error or cutoff miss restarts the
//! call after the last closed link, replaying the open link's rows (held in memory up to `HOLD`
//! bytes, past that read again from the store after the last link's positions, where rows that
//! reached the lease past its version are missing, so losing any fails loudly). An edit of rows
//! the open link read rewinds it the same way.

use super::{HOLD, Range, pass::size};
use crate::chain::{Closed, Event, Out, Sink};
use arrow_array::{BooleanArray, RecordBatch, UInt32Array};
use fg_model::part::LinkRecord;
use fg_model::record::ChainStatus;
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result, ids::Pos, ids::PosRange};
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

impl Range {
    /// Ends a cutoff check: a hit moves the chain on, a miss restarts from the last state.
    pub(super) async fn decide(&mut self, sink: &mut dyn Sink) -> Result<()> {
        let Some(Cutoff::Hashing(c)) = self.cutoff.take() else { panic!("checking a cutoff") };
        let Ok((next, _)) = self.chain.check(&c) else { return self.restart(sink).await };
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
        sink.put(Out::Link(closed.link));
        self.void(closed.voids, sink);
        let running = false && self.run.is_some() && !self.spec.streams.is_empty();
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
}
