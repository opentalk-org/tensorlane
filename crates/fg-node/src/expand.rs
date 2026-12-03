//! 1→N expansion driver (core-model §5).

pub(crate) use crate::parents::{Out, Spec};
use crate::{
    batcher::{self, Policy},
    cell::ADDR,
    drivers::under,
    engine::{Driver, Event, InputSpec, Sink},
    parents::{Fill, Parent, Parents, Placed},
    procs::Slots,
    reuse::Reuse,
    stamp,
};
use fg_model::{
    Error, Result,
    formats::Row,
    ids::{FileId, Key, Pos, PosRange, TableId},
    wire::{Mark, Msg, ParentRecord, ParentStatus, Round},
};
use {
    futures::future::BoxFuture,
    std::{
        collections::{BTreeMap, BTreeSet},
        sync::Arc,
    },
    tokio::{
        sync::{Semaphore, mpsc},
        task::{AbortHandle, JoinSet},
    },
};

const AHEAD: usize = 2;

struct Open {
    call: Key,
    at: Row,
    task: AbortHandle,
    chunks: Chunks,
}

type Chunks = Vec<Placed>;
type OutPipe = (mpsc::Sender<(Pos, Out)>, mpsc::Receiver<(Pos, Out)>);

pub(crate) struct Expand {
    parents: Arc<Parents>,
    permits: Arc<Semaphore>,
    tasks: JoinSet<Result<()>>,
    open: BTreeMap<Pos, Open>,
    out: OutPipe,
    staged: BTreeMap<Pos, Vec<Out>>,
    ended: BTreeMap<Pos, Chunks>,
    output: Option<(TableId, u64)>,
    reuse: Reuse,
    fill: Fill,
    since: Option<std::time::Instant>,
    wake: Arc<tokio::sync::Notify>,
    pending: Vec<Parent>,
    limit: Arc<batcher::Limit>,
    vet: (Vec<PosRange>, bool),
    live: bool,
    ordered: bool,
    unstored: Vec<crate::cell::Column<'static>>,
}

fn check(done: std::result::Result<Result<()>, tokio::task::JoinError>) -> Result<()> {
    done.unwrap_or_else(|e| {
        if e.is_cancelled() { Ok(()) } else { Err(Error::Failed(format!("a parent task failed: {e}"))) }
    })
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
        let (permits, limit) = (Arc::new(Semaphore::new(in_flight.max(1))), Arc::new(batcher::Limit::new(1)));
        let (tasks, open, staged, ended, fill, pending, wake) = Default::default();
        let out = mpsc::channel((in_flight.max(1) * AHEAD).max(64));
        let (since, vet, live, ordered, unstored) = (None, (vec![], false), true, false, vec![]);
        Expand {
            parents,
            permits,
            tasks,
            open,
            out,
            staged,
            ended,
            output,
            reuse,
            fill,
            since,
            wake,
            pending,
            limit,
            vet,
            live,
            ordered,
            unstored,
        }
    }

    pub(crate) fn config(
        mut self,
        live: bool,
        ordered: bool,
        unstored: Vec<crate::cell::Column<'static>>,
    ) -> Expand {
        (self.live, self.ordered, self.unstored) = (live, ordered, unstored);
        self
    }

    async fn take(&mut self, (pos, out): (Pos, Out), sink: &mut Sink) -> Result<()> {
        if !self.open.contains_key(&pos) {
            return Ok(());
        }
        if self.ordered && self.open.keys().next() != Some(&pos) {
            self.staged.entry(pos).or_default().push(out);
            return Ok(());
        }
        self.apply((pos, out), sink).await?;
        if self.ordered {
            self.release(sink).await?;
        }
        Ok(())
    }

    async fn release(&mut self, sink: &mut Sink) -> Result<()> {
        while let Some(next) = self.open.keys().next().cloned() {
            let Some(outs) = self.staged.remove(&next) else { break };
            for out in outs {
                self.apply((next.clone(), out), sink).await?;
                if !self.open.contains_key(&next) {
                    break;
                }
            }
        }
        Ok(())
    }

    async fn apply(&mut self, (pos, out): (Pos, Out), sink: &mut Sink) -> Result<()> {
        let Some(o) = self.open.get_mut(&pos) else { return Ok(()) };
        match out {
            Out::Chunk { first, rows } => {
                let parent = (pos, o.call, o.at);
                if !self.fill.fits(&rows) {
                    self.flush(sink).await?;
                }
                self.since = self.since.or_else(|| Some(std::time::Instant::now()));
                if self.fill.push(parent, first, rows)? {
                    self.flush(sink).await?;
                }
            }
            Out::Void(from) => {
                self.flush(sink).await?;
                let Some(o) = self.open.get_mut(&pos) else { return Ok(()) };
                for (first, file, off, n) in &mut o.chunks {
                    let gone: Vec<u32> =
                        (0..*n).filter(|o| *first + *o as u64 >= from).map(|o| *off + o).collect();
                    *n -= gone.len() as u32;
                    if !gone.is_empty() {
                        sink.void(*file, gone);
                    }
                }
                sink.downstream(Msg::Void(vec![PosRange::tail(pos, from as i64)])).await;
            }
            Out::Done(n) => {
                let o = self.open.remove(&pos).expect("open parent");
                let r = ParentRecord { call_key: o.call, parent: o.at, status: ParentStatus::Done(n) };
                self.fill.done(r, sink);
                if self.live {
                    self.ended.insert(pos, o.chunks);
                }
            }
            Out::Failed(records) => {
                let o = self.open.remove(&pos).expect("open parent");
                if self.live {
                    self.ended.insert(pos, o.chunks);
                }
                (self.reuse.failed = true, sink.error(records)).1
            }
        }
        Ok(())
    }

    async fn voided(&mut self, ranges: Vec<PosRange>, sink: &mut Sink) -> Result<()> {
        let one = |r: &PosRange| r.hi == r.lo.successor() && self.open.contains_key(&r.lo);
        let (doubt, now): (Vec<_>, Vec<_>) = ranges.into_iter().partition(one);
        self.vet.0.extend(doubt);
        self.void(now, sink).await
    }

    async fn settle(&mut self, sink: &mut Sink) -> Result<()> {
        let doubts = (std::mem::take(&mut self.vet.0), self.vet.1 = false).0;
        self.void(doubts, sink).await
    }

    async fn void(&mut self, ranges: Vec<PosRange>, sink: &mut Sink) -> Result<()> {
        if ranges.is_empty() {
            return Ok(());
        }
        self.flush(sink).await?;
        let within = |p: &Pos| ranges.iter().any(|r| r.contains(p));
        self.staged.retain(|p, _| !within(p));
        let (gone_open, kept_open): (BTreeMap<_, _>, _) =
            std::mem::take(&mut self.open).into_iter().partition(|e| within(&e.0));
        self.open = kept_open;
        let running = |t: &AbortHandle| self.open.values().any(|o| o.task.id() == t.id());
        let mut chunks: Vec<_> = gone_open
            .into_values()
            .flat_map(|o| {
                if !running(&o.task) {
                    o.task.abort();
                }
                o.chunks
            })
            .collect();
        let (gone, kept): (BTreeMap<_, _>, _) =
            std::mem::take(&mut self.ended).into_iter().partition(|e| within(&e.0));
        self.ended = kept;
        chunks.extend(gone.into_values().flatten());
        chunks.iter().filter(|c| c.3 > 0).for_each(|c| sink.void(c.1, (c.2..c.2 + c.3).collect()));
        crate::drivers::void_stored(sink, self.output, &ranges, |a| self.reuse.gone.insert(a)).await?;
        sink.downstream(Msg::Void(ranges)).await;
        if self.ordered {
            self.release(sink).await?;
        }
        Ok(())
    }

    async fn launch(&mut self, sink: &mut Sink) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        while let Some(done) = self.tasks.try_join_next() {
            check(done)?;
        }
        self.parents.calls()?.into_iter().for_each(|c| sink.call(c));
        let permit = loop {
            let allow = !self.ordered || self.staged.len() < 2048;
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
        let group = std::mem::take(&mut self.pending);
        let heads: Vec<_> = group.iter().map(|p| (p.head.pos.clone(), p.head.call, p.head.at)).collect();
        let (parents, limit) = (self.parents.clone(), self.limit.clone());
        let task = self.tasks.spawn(async move {
            let done = crate::parents::group(&parents, group, &limit).await;
            (drop(permit), done).1
        });
        for (pos, call, at) in heads {
            self.open.insert(pos, Open { call, at, task: task.clone(), chunks: vec![] });
        }
        Ok(())
    }

    async fn flush(&mut self, sink: &mut Sink) -> Result<()> {
        self.since = None;
        for (pos, chunk) in self.fill.flush(sink).await? {
            if let Some(c) =
                self.open.get_mut(&pos).map(|o| &mut o.chunks).or_else(|| self.ended.get_mut(&pos))
            {
                c.push(chunk);
            }
        }
        Ok(())
    }

    async fn drain(&mut self, sink: &mut Sink, all: bool) -> Result<()> {
        let mut left = (self.open.len() + 1) * AHEAD;
        loop {
            while let Some(done) = self.tasks.try_join_next() {
                check(done)?;
            }
            self.parents.calls()?.into_iter().for_each(|c| sink.call(c));
            match self.out.1.try_recv().ok() {
                Some(out) if !all && left == 1 => {
                    self.wake.notify_one();
                    return self.take(out, sink).await;
                }
                Some(out) => (left = left.saturating_sub(1), self.take(out, sink).await?).1,
                None if all && (!self.open.is_empty() || !self.tasks.is_empty()) => tokio::select! {
                    Some(out) = self.out.1.recv(), if !self.open.is_empty() => self.take(out, sink).await?,
                    Some(done) = self.tasks.join_next(), if !self.tasks.is_empty() => check(done)?,
                    _ = sink.due() => (self.flush(sink).await?, sink.publish(Round::Interval).await?).1,
                },
                None => return Ok(()),
            }
        }
    }
}

impl Driver for Expand {
    fn inputs(&self) -> Vec<InputSpec> {
        let mut leaves = vec![];
        stamp::leaves(&self.parents.spec.params, &mut leaves);
        let computed: BTreeSet<&str> = self.unstored.iter().map(|c| c.stage.column.as_str()).collect();
        self.unstored.iter().for_each(|c| stamp::leaves(&c.stage.params, &mut leaves));
        let cols = [ADDR, "_id", "_pos"]
            .into_iter()
            .chain(leaves.into_iter().map(|l| l.0).filter(|n| !computed.contains(n)));
        vec![InputSpec {
            table: self.parents.spec.over,
            ordered: true,
            columns: cols.map(String::from).collect(),
        }]
    }

    fn skips(&self, table: TableId) -> BTreeSet<FileId> {
        if table == self.parents.spec.over { self.reuse.skips() } else { Default::default() }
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
            let (batch, had_fail) = crate::writer::apply_unstored(&self.unstored, batch, file, sink).await?;
            self.reuse.failed |= had_fail;
            let selected = self.reuse.select(&self.parents.spec, file, &batch, &self.vet.0)?;
            let deleted = self.reuse.deleted();
            self.void(deleted, sink).await?;
            if selected.len() >= 1024 {
                self.parents.slots.warm(4);
            }
            let mut run = Vec::with_capacity(selected.len());
            for (r, head) in selected {
                if let Some(i) = self.vet.0.iter().position(|rg| rg.contains(&head.pos)) {
                    let doubt = self.vet.0.remove(i);
                    if self.open.get(&head.pos).is_some_and(|o| o.call == head.call) {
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
            for ((r, head), act) in run.into_iter().zip(actions) {
                let crate::reuse::Action::Run(stale) = act else { continue };
                if stale {
                    sink.downstream(Msg::Void(vec![PosRange::children(head.pos.clone())])).await;
                }
                let tx = crate::parents::Tx::new(head.pos.clone(), self.out.0.clone(), self.wake.clone());
                self.pending.push(Parent::new(batch.slice(r, 1), head, tx));
                if self.pending.len() >= self.limit.rows() {
                    self.launch(sink).await?;
                }
            }
            self.launch(sink).await?;
            self.drain(sink, false).await
        })
    }

    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.drain(sink, false).await?;
            if !self.vet.0.is_empty() && std::mem::replace(&mut self.vet.1, true) {
                self.settle(sink).await?;
            }
            let due = self.since.is_some_and(|t| t.elapsed() >= sink.tick.period());
            if due { self.flush(sink).await } else { Ok(()) }
        })
    }

    fn idle(&self) -> bool {
        self.open.is_empty()
    }

    fn wake_on(&mut self, wake: Arc<tokio::sync::Notify>) -> bool {
        (self.wake = wake, true).1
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
