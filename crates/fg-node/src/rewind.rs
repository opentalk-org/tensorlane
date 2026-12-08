//! `Range` early cutoff, replay, and rewind after edits (core-model §5).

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

#[derive(Clone)]
pub(super) enum Cutoff {
    Hashing(LinkRecord),
    Running(LinkRecord),
}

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

fn align_sorted(batches: &[RecordBatch], common_only: bool, dedup: bool) -> Result<RecordBatch> {
    let first = batches[0].schema();
    let fields: Vec<std::sync::Arc<arrow_schema::Field>> = first
        .fields()
        .iter()
        .filter(|f| !common_only || batches.iter().all(|b| b.schema().index_of(f.name()).is_ok()))
        .map(|f| -> Result<_> {
            let (mut ty, mut nul, mut meta) = (f.data_type().clone(), f.is_nullable(), f.metadata().clone());
            for b in &batches[1..] {
                let bf = b.schema().field_with_name(f.name())?.clone();
                ty = fg_store::schema::widen(f.name(), &ty, bf.data_type())?;
                nul |= bf.is_nullable();
                if meta.is_empty() && !bf.metadata().is_empty() {
                    meta = bf.metadata().clone();
                }
            }
            Ok(std::sync::Arc::new(
                f.as_ref().clone().with_data_type(ty).with_nullable(nul).with_metadata(meta),
            ))
        })
        .collect::<Result<_>>()?;
    let schema =
        std::sync::Arc::new(arrow_schema::Schema::new_with_metadata(fields, first.metadata().clone()));
    let like = |b: &RecordBatch| -> Result<RecordBatch> {
        let cols: Vec<arrow_array::ArrayRef> = schema
            .fields()
            .iter()
            .map(|f| {
                fg_store::schema::cast(
                    f.name(),
                    b.column(b.schema().index_of(f.name())?).as_ref(),
                    f.data_type(),
                )
            })
            .collect::<Result<_>>()?;
        Ok(RecordBatch::try_new(schema.clone(), cols)?)
    };
    let parts = batches.iter().map(like).collect::<Result<Vec<_>>>()?;
    let all = concat_batches(&schema, &parts)?;
    let pos = crate::chain::positions(&all)?;
    let mut order: Vec<u32> = (0..all.num_rows() as u32).collect();
    order.sort_by(|a, b| pos[*a as usize].cmp(&pos[*b as usize]));
    if dedup {
        order.dedup_by(|a, b| pos[*a as usize] == pos[*b as usize]);
    }
    Ok(take_record_batch(&all, &UInt32Array::from(order))?)
}

impl Range {
    pub(super) async fn decide(&mut self, sink: &mut dyn Sink) -> Result<()> {
        let Some(Cutoff::Hashing(c)) = self.cutoff.take() else { panic!("checking a cutoff") };
        let Ok((next, _)) = self.chain.check(&c) else { return self.restart(sink).await };
        self.past.push(c.clone());
        (self.cutoff, self.held) = (next.map(Cutoff::Hashing), Some((VecDeque::new(), 0)));
        if c.state.is_none() {
            self.done(ChainStatus::Returned, sink)?;
        }
        while matches!(&self.cutoff, Some(Cutoff::Hashing(c)) if self.chain.covers(c)) {
            Box::pin(self.decide(sink)).await?;
        }
        Ok(())
    }

    pub(super) async fn closed(&mut self, closed: Closed, sink: &mut dyn Sink) -> Result<()> {
        self.past.push(closed.link.clone());
        sink.put(Out::Link(closed.link));
        sink.put(Out::Chain(self.chain.record(ChainStatus::Open)));
        self.void(closed.voids, sink);
        let running = self.run.is_some() && !self.spec.streams.is_empty();
        self.hold(closed.cutoff.map(if running { Cutoff::Running } else { Cutoff::Hashing }), sink).await
    }

    pub(super) async fn hold(&mut self, cutoff: Option<Cutoff>, sink: &mut dyn Sink) -> Result<()> {
        let Some(unread) = self.unread() else {
            return ((self.cutoff, self.held) = (None, None), Ok(())).1;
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

    pub(super) async fn check(&mut self, ev: Event, sink: &mut dyn Sink) -> Result<()> {
        let Some(super::Cutoff::Hashing(c)) = self.cutoff.clone() else { panic!("checking a cutoff") };
        let rest = match &ev {
            Event::Rows { input, batch, file } => {
                let span = c.reads.iter().find(|r| r.producer == *input && !r.end);
                let pos = crate::chain::positions(batch)?;
                let n =
                    span.and_then(|r| r.hi.as_ref()).map_or(pos.len(), |hi| pos.partition_point(|p| p <= hi));
                self.chain.read(*input, &batch.slice(0, n))?;
                (n < pos.len()).then(|| Event::Rows {
                    input: *input,
                    batch: batch.slice(n, pos.len() - n),
                    file: *file,
                })
            }
            Event::End { input } => (self.chain.end(*input), None).1,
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

    pub(crate) async fn restart(&mut self, sink: &mut dyn Sink) -> Result<()> {
        self.restarts += 1;
        let open = self.chain.reopen();
        self.void(open, sink);
        let stale = self.chain.discard();
        self.void(stale, sink);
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
        for input in ends {
            Box::pin(self.feed(Event::End { input }, sink)).await?;
        }
        Ok(())
    }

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
                    Msg::Rows { mut batch, file } => {
                        if let (Some(b), Some(by)) = (self.chain.bucket, self.by.as_deref()) {
                            batch = crate::lazy_bucket::filter_bucket(&batch, by, b)?;
                            if batch.num_rows() == 0 {
                                continue;
                            }
                        }
                        Event::Rows { input: i, batch, file }
                    }
                    Msg::Mark(Mark::End) if self.ended.contains(&i) => Event::End { input: i },
                    _ => continue,
                };
                Box::pin(self.feed(ev, sink)).await?;
            }
            if fed.get(&i) > self.seen.get(&i) {
                let (mb, tbl) = (HOLD >> 20, &s.table);
                return Err(Error::Failed(format!("a restart past {mb} MiB lost live rows of {tbl}")));
            }
        }
        Ok(())
    }

    pub(crate) fn edge(&mut self, input: u32, msg: Msg) -> Result<()> {
        match msg {
            Msg::Void(gone) => return self.edited(input, &gone),
            Msg::Mark(Mark::Advanced(p)) => drop(self.frontier.insert(input, p)),
            _ => {}
        }
        Ok(())
    }

    fn passed(&self, gone: &BTreeMap<u32, Vec<PosRange>>) -> bool {
        let past =
            |i: &u32, r: &PosRange| r.hi.as_ref().zip(self.frontier.get(i)).is_some_and(|(hi, f)| f >= hi);
        gone.iter().all(|(i, ranges)| self.ended.contains(i) || ranges.iter().all(|r| past(i, r)))
    }

    pub(crate) fn edited(&mut self, input: u32, gone: &[PosRange]) -> Result<()> {
        let table = &self.spec.streams[input as usize].table;
        let seen = self.seen.get(&input);
        let hit: Vec<&PosRange> = gone
            .iter()
            .filter(|rg| {
                seen.is_some_and(|s| rg.lo <= *s)
                    && (self.chain.bucket.is_none()
                        || self.past.iter().flat_map(|l| &l.reads).any(|r| {
                            r.producer == input
                                && r.hi.as_ref().is_some_and(|hi| hi >= &rg.lo)
                                && r.lo.as_ref().is_none_or(|lo| rg.hi.as_ref().is_none_or(|h| lo < h))
                        })
                        || self
                            .chain
                            .after()
                            .get(&input)
                            .is_none_or(|a| rg.hi.as_ref().is_none_or(|h| h > a)))
            })
            .collect();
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
        (self.edits.insert(input), Ok(())).1
    }

    pub(crate) async fn rewind(&mut self, sink: &mut dyn Sink) -> Result<()> {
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
            if batches.is_empty() {
                continue;
            }
            let batch = align_sorted(&batches, false, false)?;
            sink.put(Out::Read(files.clone()));
            held.push_front(Event::Rows { input, batch, file: files[0] });
        }
        self.restart(sink).await
    }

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
                let ids = match (self.chain.bucket, self.by.as_deref()) {
                    (Some(_), Some(by)) => Some(crate::lazy_bucket::bucket_ids(&batch, by)?),
                    _ => None,
                };
                let keep = crate::chain::positions(&batch)?.into_iter().enumerate().map(|(j, p)| {
                    ids.as_ref().is_none_or(|bs| Some(bs[j]) == self.chain.bucket)
                        && lo.is_none_or(|a| p > *a)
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
        if self.chain.bucket.is_some() {
            let stale = self.chain.finish();
            self.void(stale, sink);
        }
        self.past.retain(|l| l.k < k);
        (self.status, self.restarts, self.run, self.mark) =
            (ChainStatus::Open, self.restarts + 1, None, BTreeMap::new());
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
            if batches.is_empty() {
                continue;
            }
            let batch = align_sorted(&batches, true, true)?;
            sink.put(Out::Read(files.clone()));
            Box::pin(self.feed(Event::Rows { input, batch, file: files[0] }, sink)).await?;
            let edited = gone.get(&input).map_or(&[][..], Vec::as_slice);
            let lost = fed.get(&input).filter(|f| !edited.iter().any(|r| r.contains(f)));
            if lost > self.seen.get(&input) && self.ended.contains(&input) {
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
        rows.into_iter().for_each(|l| sink.put(Out::Void(l.file, (l.row..l.row + l.n).collect())));
    }
}
