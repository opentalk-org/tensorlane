//! Range driver (core-model §5): stateful source or stream call run as a chain of links.

pub(crate) use crate::bucket::{Host, Reply, resumed};
pub(crate) use crate::chain::{Event, Out, Sink, Spec, ipc, state};
use crate::{chain::Chain, chain::Start, records::error_row};
use fg_model::ids::{Pos, PosRange};
use fg_model::part::{LinkRecord, ValueAt, ValueRecord};
use fg_model::record::{ChainKind, ChainStatus};
use fg_model::wire::{Call, Input, Msg};
use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use tokio::sync::{Notify, mpsc};
use {arrow_array::RecordBatch, arrow_schema::Schema, pass::size, rewind::Cutoff};

const HOLD: usize = 64 << 20;

struct Run {
    call: Arc<dyn Reply>,
    replies: mpsc::Receiver<Result<Option<Msg>>>,
    passes: BTreeMap<u32, u32>,
    sent: VecDeque<Event>,
    bytes: usize,
    over: BTreeMap<u32, pass::Over>,
    taken: BTreeMap<u32, u64>,
    read: Vec<u64>,
    weak: mpsc::WeakSender<Result<Option<Msg>>>,
    tasks: Vec<tokio::task::AbortHandle>,
    waiting: BTreeMap<u32, VecDeque<Event>>,
}

impl Drop for Run {
    fn drop(&mut self) {
        self.tasks.iter().for_each(|t| t.abort());
    }
}

pub(crate) struct Range {
    pub(crate) spec: Spec,
    pub(crate) host: Arc<dyn Host>,
    pub(crate) chain: Chain,
    run: Option<Run>,
    held: Option<(VecDeque<Event>, usize)>,
    cutoff: Option<Cutoff>,
    attempts: u32,
    ooms: u32,
    pub(crate) restarts: u32,
    pub(crate) status: ChainStatus,
    pub(crate) hold: usize,
    seen: BTreeMap<u32, Pos>,
    replayed: BTreeSet<u32>,
    ended: BTreeSet<u32>,
    edits: BTreeSet<u32>,
    mark: BTreeMap<u32, (u32, u64)>,
    past: Vec<LinkRecord>,
    back: Option<(u64, BTreeMap<u32, Vec<PosRange>>)>,
    frontier: BTreeMap<u32, Pos>,
    pub(crate) wake: Option<Arc<Notify>>,
    pub(crate) defer_yields: bool,
    deferred: VecDeque<Msg>,
    failed_cells: Arc<BTreeMap<u32, BTreeSet<u64>>>,
    pub(crate) by: Option<String>,
}

impl Range {
    pub(crate) fn seen_pos(&self) -> Option<&Pos> {
        self.seen.values().max()
    }

    pub fn new(spec: Spec, host: Arc<dyn Host>, start: Start) -> Range {
        let hit = start.links.iter().any(|l| l.k + 1 == start.from && l.state.is_none());
        let past = start.links.iter().filter(|l| l.k < start.from).cloned().collect();
        let chain = Chain::open(spec.op.op_key, spec.kind, spec.read_version, start);
        let check = !spec.refresh && !spec.streams.is_empty();
        let cutoff = chain.candidate().filter(|_| check).map(Cutoff::Hashing);
        let status = if hit { ChainStatus::Returned } else { ChainStatus::Open };
        let (seen, held) = (chain.after().clone(), Some((VecDeque::new(), 0)));
        let (replayed, ended, edits, mark, frontier) = Default::default();
        let (run, attempts, ooms, restarts, hold, back, wake, defer_yields, deferred, failed_cells) =
            (None, 0, 0, 0, HOLD, None, None, false, VecDeque::new(), Default::default());
        Range {
            spec,
            host,
            seen,
            chain,
            run,
            held,
            cutoff,
            attempts,
            ooms,
            restarts,
            status,
            hold,
            replayed,
            ended,
            edits,
            mark,
            past,
            back,
            frontier,
            wake,
            defer_yields,
            deferred,
            failed_cells,
            by: None,
        }
    }

    pub(crate) fn with_failed(mut self, f: Arc<BTreeMap<u32, BTreeSet<u64>>>) -> Range {
        (self.failed_cells = f, self).1
    }

    pub async fn feed(&mut self, ev: Event, sink: &mut dyn Sink) -> Result<()> {
        if self.status != ChainStatus::Open {
            return Ok(());
        }
        let ev = match ev {
            Event::Rows { input, batch, file } if self.edits.contains(&input) => {
                let held = self.held.as_mut().expect("an edit holds the open link's rows");
                held.1 += batch.get_array_memory_size();
                held.0.push_back(Event::Rows { input, batch, file });
                return Ok(());
            }
            Event::Rows { input, batch, file } => {
                let s = &self.spec.streams[input as usize];
                if crate::flight::has_failed_cell(&batch, self.failed_cells.get(&input), &s.columns) {
                    self.attempts = self.spec.retries.max(3);
                    let msg = format!("UpstreamFailed\ninput {} has failed cells\n", s.table);
                    return self.failed(Error::Failed(msg), sink).await;
                }
                let batch = self.unseen(input, &batch)?;
                if batch.num_rows() == 0 {
                    return Ok(());
                }
                sink.put(Out::Read(vec![file]));
                Event::Rows { input, batch, file }
            }
            Event::End { input } => {
                self.ended.insert(input);
                Event::End { input }
            }
        };
        if let Some(held) = &mut self.held {
            rewind::replayable(held, &ev);
            if held.1 > self.hold {
                self.held = None;
            }
        }
        self.next(ev, sink).await
    }

    pub(super) async fn next(&mut self, ev: Event, sink: &mut dyn Sink) -> Result<()> {
        match (&self.cutoff, self.status) {
            (Some(Cutoff::Hashing(_)), _) => self.check(ev, sink).await,
            (_, ChainStatus::Open) => self.send(ev, sink).await,
            _ => Ok(()),
        }
    }

    pub(crate) fn void_superseded(&mut self, sink: &mut dyn Sink) {
        let stale = (self.chain.bucket.is_some() || self.cutoff.is_none()).then(|| self.chain.discard());
        stale.into_iter().for_each(|s| self.void(s, sink));
    }

    async fn send(&mut self, ev: Event, sink: &mut dyn Sink) -> Result<()> {
        let (Event::Rows { input, .. } | Event::End { input }) = ev;
        if self.run.is_none() {
            self.void_superseded(sink);
            self.start().await?;
        }
        self.replies(sink, None).await?;
        let Some(run) = self.run.as_mut() else { return Ok(()) };
        let queued: usize = run.waiting.values().flatten().map(size).sum::<usize>() + size(&ev);
        if !run.passes.contains_key(&input) && queued <= self.hold {
            run.waiting.entry(input).or_default().push_back(ev);
            return Ok(());
        }
        if !self.replies(sink, Some(input)).await? {
            return Ok(());
        }
        let Some(run) = self.run.as_ref() else { return Ok(()) };
        let (call, pass, param) =
            (run.call.clone(), run.passes[&input], self.spec.streams[input as usize].param.clone());
        self.keep(&ev)?;
        let (end, body) = match ev {
            Event::Rows { batch, .. } => (false, self.spec.streams[input as usize].worker_rows(batch)?),
            Event::End { .. } => (true, RecordBatch::new_empty(Arc::new(Schema::empty()))),
        };
        match call.send(Msg::Input(Input { param, pass, end, body })).await {
            Ok(()) => self.replies(sink, None).await.map(drop),
            Err(e) => self.failed(e, sink).await,
        }
    }

    async fn start(&mut self) -> Result<()> {
        let args = resumed(&self.spec.args, &*self.host, self.chain.state.as_deref()).await?;
        let (op, streams) = (&self.spec.op, self.spec.streams.iter().map(|s| s.param.clone()).collect());
        let (call_key, seed, lang, entry) =
            (self.chain.call_key, self.chain.seed(), op.lang.clone(), op.entry.clone());
        let call = Call {
            op_key: op.op_key,
            call_key,
            seed,
            lang,
            entry,
            args,
            instance: (!op.init.is_empty()).then(|| crate::stamp::instance_key(op)),
            method: None,
            streams,
            tmpdir: String::new(),
            batch: false,
            bundle: None,
        };
        let call: Arc<dyn Reply> = self.host.call(call).await?.into();
        self.chain.started = Some(crate::records::micros());
        let (tx, replies) = mpsc::channel(1);
        let (weak, task) =
            (tx.downgrade(), pass::reader(call.clone(), tx, self.wake.clone(), op.exec.timeout_ms));
        let (sent, taken, read, tasks) = (VecDeque::new(), BTreeMap::new(), vec![], vec![task]);
        let (passes, bytes, over, waiting) = (BTreeMap::new(), 0, BTreeMap::new(), BTreeMap::new());
        self.run = Some(Run { call, replies, passes, sent, bytes, over, taken, read, weak, tasks, waiting });
        Ok(())
    }

    pub(crate) async fn replies(&mut self, sink: &mut dyn Sink, input: Option<u32>) -> Result<bool> {
        loop {
            while !self.defer_yields
                && let Some(m) = self.deferred.pop_front()
            {
                self.reply(Ok(Some(m)), sink).await?;
            }
            if self.status != ChainStatus::Open {
                self.run = None;
            }
            let Some(run) = &mut self.run else { return Ok(false) };
            if input.is_some_and(|i| run.passes.contains_key(&i)) {
                return Ok(true);
            }
            let msg = match input {
                Some(_) => run.replies.recv().await,
                None => match run.replies.try_recv() {
                    Ok(msg) => Some(msg),
                    Err(mpsc::error::TryRecvError::Empty) => return Ok(false),
                    Err(mpsc::error::TryRecvError::Disconnected) => None,
                },
            };
            if self.defer_yields {
                if let Some(Ok(Some(m @ (Msg::Yield(_) | Msg::Return(_))))) = msg {
                    self.deferred.push_back(m);
                    continue;
                }
                if matches!(msg, None | Some(Ok(None)))
                    && self.deferred.iter().any(|m| matches!(m, Msg::Return(_)))
                {
                    return Ok(false);
                }
            }
            self.reply(msg.unwrap_or(Ok(None)), sink).await?;
        }
    }

    async fn reply(&mut self, msg: Result<Option<Msg>>, sink: &mut dyn Sink) -> Result<()> {
        match msg {
            Ok(Some(Msg::Pass(p))) => {
                let i = self.spec.streams.iter().position(|s| s.param == p.param);
                let i = i.ok_or_else(|| Error::Invalid(format!("no stream parameter {}", p.param)))? as u32;
                self.pass(i).await?;
                for ev in self.run.as_mut().and_then(|r| r.waiting.remove(&i)).unwrap_or_default() {
                    Box::pin(self.send(ev, sink)).await?;
                }
            }
            Ok(Some(Msg::Yield(y))) => {
                self.consume(Some(y.read)).await?;
                let pass = self.run.as_ref().and_then(|r| r.passes.get(&0).copied()).unwrap_or(0);
                let cursor = self.spec.streams.first().map(|s| (s.table.as_str(), pass));
                for body in crate::stamp::split(crate::stamp::typed(y.body)?) {
                    let loc = sink.rows(self.chain.place(body, cursor, &self.spec.key)?).await?;
                    self.chain.wrote(loc);
                }
            }
            Ok(Some(Msg::Checkpoint(c))) => {
                if let Some(run) = &self.run {
                    let read = |i: u32| c.read.get(i as usize).copied().unwrap_or(0);
                    self.mark = run.passes.iter().map(|(&i, &n)| (i, (n, read(i)))).collect();
                }
                self.consume(Some(c.read)).await?;
                (self.ooms, self.attempts) = (0, 0);
                if let Some(Cutoff::Running(stored)) = self.cutoff.take()
                    && let Ok((next, fresh)) = self.chain.check(&stored)
                {
                    self.void(fresh, sink);
                    self.past.push(stored.clone());
                    if stored.state.is_none() {
                        return self.done(ChainStatus::Returned, sink);
                    }
                    return self.hold(next.map(Cutoff::Hashing), sink).await;
                }
                let closed = self.chain.close(Some(sink.blob(state(&c.body)?).await?));
                self.closed(closed, sink).await?;
            }
            Ok(Some(Msg::Return(r))) => self.returned(Some((r.body, r.read)), sink).await?,
            Ok(None) => self.returned(None, sink).await?,
            Ok(Some(Msg::Error { type_name, message, .. })) if type_name == "MemoryError" => {
                return self.failed(Error::Oom(message), sink).await;
            }
            Ok(Some(Msg::Error { type_name: t, message: m, traceback: tb })) => {
                return self.failed(Error::Failed(format!("{t}\n{m}\n{tb}")), sink).await;
            }
            Ok(Some(_)) => {}
            Err(e) => return self.failed(e, sink).await,
        }
        Ok(())
    }

    async fn returned(&mut self, value: Option<(RecordBatch, Vec<u64>)>, sink: &mut dyn Sink) -> Result<()> {
        if self.status != ChainStatus::Open {
            return Ok(());
        }
        let (body, read) = value.unzip();
        self.consume(read).await?;
        if let (Some(body), Some(name)) = (body, self.spec.value.clone()) {
            let bytes = ipc(&sink.landed(body).await?)?;
            let value = match bytes.len() <= ValueAt::INLINE {
                true => ValueAt::Inline(fg_model::lease::Base64(bytes)),
                false => ValueAt::Blob(sink.blob(bytes).await?.0),
            };
            let (op_key, call_key) = (self.spec.op.op_key, self.chain.call_key);
            sink.put(Out::Value(ValueRecord { name, op_key, call_key, value }));
        }
        let closed = self.chain.close(None);
        self.closed(closed, sink).await?;
        self.done(ChainStatus::Returned, sink)
    }

    async fn failed(&mut self, e: Error, sink: &mut dyn Sink) -> Result<()> {
        self.run = None;
        let lost = !matches!(e, Error::Failed(_));
        if self.spec.kind == ChainKind::Group || self.spec.kind == ChainKind::Loop && lost {
            if self.spec.kind == ChainKind::Loop {
                let open = self.chain.reopen();
                self.void(open, sink);
                sink.commit().await?;
            }
            return Err(Error::Transient(format!("a member of the group failed: {e}")));
        }
        (self.attempts, self.ooms) = (self.attempts + 1, self.ooms + matches!(e, Error::Oom(_)) as u32);
        let user = matches!(e, Error::Failed(_));
        if self.ooms < 2 && (!user && self.attempts < 3 || self.attempts <= self.spec.retries) {
            return Box::pin(self.restart(sink)).await;
        }
        sink.put(Out::Error(error_row(&self.chain.call_key.to_string(), &self.spec.op.name, &e)?));
        let open = self.chain.reopen();
        self.void(open, sink);
        self.done(ChainStatus::Failed, sink)
    }

    pub async fn round(&mut self, sink: &mut dyn Sink) -> Result<()> {
        self.rewind(sink).await?;
        let hashing = matches!(self.cutoff, Some(Cutoff::Hashing(_)));
        if self.run.is_none() && !hashing && self.status == ChainStatus::Open {
            self.void_superseded(sink);
            self.start().await?;
        }
        self.replies(sink, None).await.map(drop)
    }

    pub async fn finish(&mut self, sink: &mut dyn Sink) -> Result<()> {
        self.close(sink).await?;
        while self.running() {
            self.replies(sink, Some(u32::MAX)).await?;
        }
        Ok(())
    }

    pub(crate) async fn close(&mut self, sink: &mut dyn Sink) -> Result<()> {
        for i in 0..self.spec.streams.len() as u32 {
            if !self.ended.contains(&i) {
                self.feed(Event::End { input: i }, sink).await?;
            }
        }
        self.round(sink).await
    }

    pub(crate) fn running(&self) -> bool {
        self.run.is_some() || !self.deferred.is_empty()
    }
}

#[path = "pass.rs"]
pub(crate) mod pass;
#[cfg(test)]
#[path = "tests/pass.rs"]
mod pass_tests;
#[path = "rewind.rs"]
mod rewind;
#[cfg(test)]
#[path = "tests/range.rs"]
pub(crate) mod tests;
