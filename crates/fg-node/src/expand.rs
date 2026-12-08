//! 1→N expansion driver (core-model §5).

use crate::batcher::{self, Policy};
use crate::cell::Column;
use crate::cutoff::check_task as check;
use crate::drivers::under;
use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::parents::{Fill, Parent, Parents, Placed};
pub(crate) use crate::parents::{Out, Spec};
use crate::procs::Slots;
use crate::reuse::Reuse;
use fg_model::Result;
use fg_model::formats::Row;
use fg_model::ids::{FileId, Key, Pos, PosRange, TableId};
use fg_model::wire::{Mark, Msg, ParentRecord, ParentStatus, Round};
use futures::future::BoxFuture;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::{AbortHandle, JoinSet};

const AHEAD: usize = 2;

struct Open {
    call: Key,
    at: Row,
    task: AbortHandle,
    chunks: Chunks,
    held: Option<crate::cutoff::Held>,
}

type Chunks = Vec<Placed>;
type OutPipe = (mpsc::Sender<(Pos, Out)>, mpsc::Receiver<(Pos, Out)>);

#[derive(Default)]
struct State {
    tasks: JoinSet<Result<()>>,
    open: BTreeMap<Pos, Open>,
    priors: BTreeMap<Pos, crate::cutoff::Prior>,
    staged: BTreeMap<Pos, Vec<Out>>,
    ended: BTreeMap<Pos, Chunks>,
    fill: Fill,
    since: Option<std::time::Instant>,
    wake: Arc<tokio::sync::Notify>,
    pending: Vec<Parent>,
    vet: (Vec<PosRange>, bool),
    unstored: Vec<Column<'static>>,
}

pub(crate) struct Expand {
    parents: Arc<Parents>,
    permits: Arc<Semaphore>,
    out: OutPipe,
    output: Option<(TableId, u64)>,
    reuse: Reuse,
    limit: Arc<batcher::Limit>,
    live: bool,
    ordered: bool,
    s: State,
}

impl Expand {
    pub(crate) fn new(
        spec: Spec,
        (slots, in_flight): (Slots<'static>, usize),
        output: Option<(TableId, u64)>,
        reuse: Reuse,
    ) -> Expand {
        let (retries, timeout) =
            (spec.op.exec.retries.max(1), spec.op.exec.timeout_ms.map(std::time::Duration::from_millis));
        let parents =
            Arc::new(Parents::new(spec, slots, Policy { retries, timeout, backoff: Default::default() }));
        let (permits, limit) =
            (Arc::new(Semaphore::new(in_flight.max(1))), Arc::new(batcher::Limit::with_rows(1, 64)));
        let out = mpsc::channel((in_flight.max(1) * AHEAD).max(64));
        let (live, ordered, s) = (true, false, State::default());
        Expand { parents, permits, out, output, reuse, limit, live, ordered, s }
    }

    pub(crate) fn config(mut self, live: bool, ordered: bool, unstored: Vec<Column<'static>>) -> Expand {
        ((self.live, self.ordered, self.s.unstored) = (live, ordered, unstored), self).1
    }

    async fn take(&mut self, (pos, out): (Pos, Out), sink: &mut Sink) -> Result<()> {
        if !self.s.open.contains_key(&pos) {
            return Ok(());
        }
        if self.ordered && self.s.open.keys().next() != Some(&pos) {
            self.s.staged.entry(pos).or_default().push(out);
            return Ok(());
        }
        self.apply((pos, out), sink).await?;
        if self.ordered { self.release(sink).await } else { Ok(()) }
    }

    async fn release(&mut self, sink: &mut Sink) -> Result<()> {
        while let Some(next) = self.s.open.keys().next().cloned() {
            let Some(outs) = self.s.staged.remove(&next) else { break };
            for out in outs {
                self.apply((next.clone(), out), sink).await?;
                if !self.s.open.contains_key(&next) {
                    break;
                }
            }
        }
        Ok(())
    }

    fn record(&mut self, placed: Vec<(Pos, Placed)>) {
        for (pos, chunk) in placed {
            let at = self.s.open.get_mut(&pos).map(|o| &mut o.chunks).or_else(|| self.s.ended.get_mut(&pos));
            at.into_iter().for_each(|c| c.push(chunk));
        }
    }

    async fn bail(&mut self, h: crate::cutoff::Held, p: (Pos, Key, Row), sink: &mut Sink) -> Result<()> {
        let placed =
            crate::cutoff::bail_held(h, p, (&mut self.s.fill, &mut self.s.since), &mut self.reuse.gone, sink)
                .await?;
        self.record(placed);
        Ok(())
    }

    async fn apply(&mut self, (pos, out): (Pos, Out), sink: &mut Sink) -> Result<()> {
        let Some(o) = self.s.open.get_mut(&pos) else { return Ok(()) };
        match out {
            Out::Chunk { first, rows } => {
                let parent = (pos, o.call, o.at);
                if let Some(h) = &mut o.held {
                    if h.push(first, rows) {
                        let held = o.held.take().expect("held");
                        self.bail(held, parent, sink).await?;
                    }
                    return Ok(());
                }
                let placed = crate::cutoff::push_chunk(
                    (&mut self.s.fill, &mut self.s.since),
                    parent,
                    first,
                    rows,
                    sink,
                )
                .await?;
                self.record(placed);
            }
            Out::Void(from) => {
                if let Some(h) = &mut o.held {
                    h.void_from(from);
                    return Ok(());
                }
                self.flush(sink).await?;
                let Some(o) = self.s.open.get_mut(&pos) else { return Ok(()) };
                crate::cutoff::void_chunks(&mut o.chunks, from, sink);
                sink.downstream(Msg::Void(vec![PosRange::tail(pos, from as i64)])).await;
            }
            Out::Done(n) => {
                let (call, at, held) = (o.call, o.at, o.held.take());
                if let Some(h) = held
                    && !h.matches(n)?
                {
                    self.bail(h, (pos.clone(), call, at), sink).await?;
                }
                let o = self.s.open.remove(&pos).expect("open parent");
                let r = ParentRecord { call_key: o.call, parent: o.at, status: ParentStatus::Done(n) };
                self.s.fill.done(r, sink);
                self.live.then(|| self.s.ended.insert(pos, o.chunks));
            }
            Out::Failed(records) => {
                let o = self.s.open.remove(&pos).expect("open parent");
                if let Some(h) = o.held
                    && crate::cutoff::void_addrs(&h.prior.addrs, &mut self.reuse.gone, sink)
                {
                    sink.downstream(Msg::Void(vec![PosRange::children(pos.clone())])).await;
                }
                self.live.then(|| self.s.ended.insert(pos, o.chunks));
                (self.reuse.failed = true, sink.error(records)).1
            }
        }
        Ok(())
    }

    async fn settle(&mut self, sink: &mut Sink) -> Result<()> {
        let doubts = (std::mem::take(&mut self.s.vet.0), self.s.vet.1 = false).0;
        self.void(doubts, sink).await
    }

    async fn voided(&mut self, ranges: Vec<PosRange>, sink: &mut Sink) -> Result<()> {
        let one = |r: &PosRange| r.hi == r.lo.successor() && self.s.open.contains_key(&r.lo);
        let (doubt, now): (Vec<_>, Vec<_>) = ranges.into_iter().partition(one);
        self.s.vet.0.extend(doubt);
        self.void(now, sink).await
    }

    async fn void(&mut self, ranges: Vec<PosRange>, sink: &mut Sink) -> Result<()> {
        if ranges.is_empty() {
            return Ok(());
        }
        self.flush(sink).await?;
        let within = |p: &Pos| ranges.iter().any(|r| r.contains(p));
        self.s.staged.retain(|p, _| !within(p));
        self.s.priors.retain(|p, _| !within(p));
        let (gone_open, open): (BTreeMap<_, _>, _) =
            std::mem::take(&mut self.s.open).into_iter().partition(|e| within(&e.0));
        let (gone_end, ended): (BTreeMap<_, _>, _) =
            std::mem::take(&mut self.s.ended).into_iter().partition(|e| within(&e.0));
        (self.s.open, self.s.ended) = (open, ended);
        for o in gone_open.values().filter(|o| !self.s.open.values().any(|k| k.task.id() == o.task.id())) {
            o.task.abort();
        }
        for c in gone_open
            .into_values()
            .flat_map(|o| o.chunks)
            .chain(gone_end.into_values().flatten())
            .filter(|c| c.3 > 0)
        {
            sink.void(c.1, (c.2..c.2 + c.3).collect());
        }
        crate::drivers::void_stored(sink, self.output, &ranges, |a| self.reuse.gone.insert(a)).await?;
        sink.downstream(Msg::Void(ranges)).await;
        if self.ordered { self.release(sink).await } else { Ok(()) }
    }

    async fn launch(&mut self, sink: &mut Sink) -> Result<()> {
        if self.s.pending.is_empty() {
            return Ok(());
        }
        while let Some(done) = self.s.tasks.try_join_next() {
            check(done)?;
        }
        self.parents.calls()?.into_iter().for_each(|c| sink.call(c));
        let permit = loop {
            let allow = !self.ordered || self.s.staged.len() < 2048;
            tokio::select! {
                p = self.permits.clone().acquire_owned(), if allow => break p.expect("permits open"),
                Some(out) = self.out.1.recv() => self.take(out, sink).await?,
                _ = sink.due() => {
                    self.drain(sink, false).await?;
                    self.flush(sink).await?;
                    sink.publish(Round::Interval).await?;
                }
            }
        };
        let group = std::mem::take(&mut self.s.pending);
        let heads: Vec<_> = group.iter().map(|p| (p.head.pos.clone(), p.head.call, p.head.at)).collect();
        let (parents, limit) = (self.parents.clone(), self.limit.clone());
        let task = self.s.tasks.spawn(async move {
            let done = crate::parents::group(&parents, group, &limit).await;
            (drop(permit), done).1
        });
        for (pos, call, at) in heads {
            let held = self.s.priors.remove(&pos).map(crate::cutoff::Held::new);
            self.s.open.insert(pos, Open { call, at, task: task.clone(), chunks: vec![], held });
        }
        Ok(())
    }

    async fn flush(&mut self, sink: &mut Sink) -> Result<()> {
        self.s.since = None;
        let placed = self.s.fill.flush(sink).await?;
        self.record(placed);
        Ok(())
    }

    async fn drain(&mut self, sink: &mut Sink, all: bool) -> Result<()> {
        let mut left = (self.s.open.len() + 1) * AHEAD;
        loop {
            while let Some(done) = self.s.tasks.try_join_next() {
                check(done)?;
            }
            self.parents.calls()?.into_iter().for_each(|c| sink.call(c));
            match self.out.1.try_recv().ok() {
                Some(out) if !all && left == 1 => {
                    self.s.wake.notify_one();
                    return self.take(out, sink).await;
                }
                Some(out) => (left = left.saturating_sub(1), self.take(out, sink).await?).1,
                None if all && (!self.s.open.is_empty() || !self.s.tasks.is_empty()) => tokio::select! {
                    Some(out) = self.out.1.recv(), if !self.s.open.is_empty() => self.take(out, sink).await?,
                    Some(done) = self.s.tasks.join_next(), if !self.s.tasks.is_empty() => check(done)?,
                    _ = sink.due() => (self.flush(sink).await?, sink.publish(Round::Interval).await?).1,
                },
                None => return Ok(()),
            }
        }
    }
}

impl Driver for Expand {
    fn inputs(&self) -> Vec<InputSpec> {
        crate::cutoff::expand_inputs(&self.parents.spec, &self.s.unstored)
    }

    fn skips(&self, table: TableId) -> BTreeSet<FileId> {
        if table == self.parents.spec.over { self.reuse.skips() } else { Default::default() }
    }

    fn skip_cursor(&self, table: TableId) -> Option<crate::cutoff::CoveredCursor> {
        (table == self.parents.spec.over).then(|| self.reuse.cursor().clone())
    }

    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let (batch, file) = match ev.msg {
                Msg::Rows { batch, file } => (batch, file),
                Msg::Void(ranges) => {
                    let k = self.parents.spec.rank;
                    let ranges = ranges.into_iter().map(|r| k.map_or(r.clone(), |k| under(k, r))).collect();
                    self.drain(sink, false).await?;
                    self.settle(sink).await?;
                    return self.voided(ranges, sink).await;
                }
                _ => return self.drain(sink, false).await,
            };
            let deleted = self.reuse.deleted();
            self.void(deleted, sink).await?;
            sink.read(&[file]);
            let (batch, had_fail) =
                crate::writer::apply_unstored(&self.s.unstored, batch, file, sink).await?;
            self.reuse.failed |= had_fail;
            let selected = self.reuse.select(&self.parents.spec, file, &batch, &self.s.vet.0)?;
            let deleted = self.reuse.deleted();
            self.void(deleted, sink).await?;
            let mut run = Vec::with_capacity(selected.len());
            for (r, head) in selected {
                if let Some(i) = self.s.vet.0.iter().position(|rg| rg.contains(&head.pos)) {
                    let doubt = self.s.vet.0.remove(i);
                    if self.s.open.get(&head.pos).is_some_and(|o| o.call == head.call) {
                        continue;
                    }
                    self.void(vec![doubt], sink).await?;
                }
                if !self.reuse.skip(file, &head.id) {
                    run.push((r, head));
                }
            }
            let keys: Vec<(Pos, Key)> = run.iter().map(|(_, h)| (h.pos.clone(), h.call)).collect();
            let actions = self.reuse.check_parents(sink, self.output, &keys).await?;
            let orphans = self.reuse.deleted();
            if !orphans.is_empty() {
                sink.downstream(Msg::Void(orphans)).await;
            }
            let cap =
                self.limit.rows().min(if run.len() >= 1024 { (run.len() / 4).max(256) } else { usize::MAX });
            for ((r, head), act) in run.into_iter().zip(actions) {
                let crate::reuse::Action::Run(prior) = act else { continue };
                prior.map(|p| self.s.priors.insert(head.pos.clone(), p));
                let tx = crate::parents::Tx::new(head.pos.clone(), self.out.0.clone(), self.s.wake.clone());
                self.s.pending.push(Parent::new(batch.slice(r, 1), head, tx));
                if self.s.pending.len() >= cap {
                    self.launch(sink).await?;
                }
            }
            self.launch(sink).await?;
            self.drain(sink, false).await
        })
    }

    fn wake<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.drain(sink, false))
    }

    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.drain(sink, false).await?;
            if !self.s.vet.0.is_empty() && std::mem::replace(&mut self.s.vet.1, true) {
                self.settle(sink).await?;
            }
            if self.s.since.is_some() { self.flush(sink).await } else { Ok(()) }
        })
    }

    fn idle(&self) -> bool {
        self.s.open.is_empty()
    }

    fn wake_on(&mut self, wake: Arc<tokio::sync::Notify>) -> bool {
        (self.s.wake = wake, true).1
    }

    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.settle(sink).await?;
            self.reuse.drain_orphans(sink, self.output).await?;
            let deleted = self.reuse.deleted();
            self.void(deleted, sink).await?;
            self.drain(sink, true).await?;
            self.flush(sink).await?;
            self.reuse.expanded(&self.parents.spec).into_iter().for_each(|e| sink.expanded(e));
            self.parents.slots.give_back().await;
            sink.downstream(Msg::Mark(Mark::End)).await;
            Ok(())
        })
    }
}

#[cfg(test)]
#[path = "tests/expand.rs"]
mod tests;
