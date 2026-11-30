//! The Range driver (core-model §5): one stateful call that owns its positions, a source or an
//! N→1/N→M stream over whole inputs, run as a chain of links (`chain`).
//!
//! The call starts at the decision's link with the state before it. Rows go to the worker as
//! `Input` once it opens a pass. Each `Checkpoint` closes a link, the call's end closes the last
//! one. After a closed link whose state digest matches the stored next link, the call stops:
//! inputs are only hashed until that link's spans are read, and it hits (the chain moves on,
//! keeping its rows) or misses (the call restarts from the last state and the held rows of the
//! open link are sent again). A crash, OOM or error restarts after the last closed link the same
//! way; OOM twice in one link, or more errors than `retries`, fails the call. A failed call keeps
//! its closed links; its open tail is voided.
#![allow(dead_code)] // Wired by N-cell's `engine::build` (request R3).

pub(crate) use crate::bucket::{Host, Reply, event, inputs, resumed};
use crate::chain::{Chain, Closed, Start};
pub(crate) use crate::chain::{Event, Out, Sink, Spec, ipc, state};
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::Schema;
use fg_model::formats::Loc;
use fg_model::ids::Key;
use fg_model::part::{LinkRecord, ValueRecord};
use fg_model::record::ChainStatus;
use fg_model::wire::{Call, Input, Msg};
use fg_model::{Error, Result};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use tokio::sync::mpsc;

/// Bytes of held input rows past which a restart can no longer replay the open link.
const HOLD: usize = 64 << 20;

struct Run {
    call: Arc<dyn Reply>,
    replies: mpsc::Receiver<Result<Option<Msg>>>,
    /// Inputs whose pass the worker opened, with its number.
    passes: BTreeMap<u32, u32>,
    /// Events sent but not yet consumed by the worker, and rows consumed per input.
    sent: VecDeque<Event>,
    taken: BTreeMap<u32, u64>,
    /// The worker's last `read` report (R6): what it consumed when it returns.
    read: Vec<u64>,
}

/// The Range driver of one call.
pub(crate) struct Range {
    pub(crate) spec: Spec,
    host: Arc<dyn Host>,
    pub(crate) chain: Chain,
    run: Option<Run>,
    /// Input events of the open link, for a replay; `None` once they passed `HOLD`.
    held: Option<(VecDeque<Event>, usize)>,
    /// The stored link being checked for an early cutoff.
    cutoff: Option<LinkRecord>,
    attempts: u32,
    ooms: u32,
    /// Restarts so far, and the keys of the links closed in this lease.
    pub(crate) restarts: u32,
    keys: Vec<(u64, Key)>,
    pub(crate) status: ChainStatus,
}

impl Range {
    pub fn new(spec: Spec, host: Arc<dyn Host>, start: Start) -> Range {
        let chain = Chain::open(spec.op.op_key, spec.kind, spec.read_version, start);
        let (held, status, keys) = (Some((VecDeque::new(), 0)), ChainStatus::Open, vec![]);
        let (run, cutoff, attempts, ooms, restarts) = (None, None, 0, 0, 0);
        Range { spec, host, chain, run, held, cutoff, attempts, ooms, restarts, keys, status }
    }

    /// Handles one input event: hashed and sent to the worker, or only hashed while a stored
    /// link is checked for a cutoff.
    pub async fn feed(&mut self, ev: Event, sink: &mut dyn Sink) -> Result<()> {
        if self.status != ChainStatus::Open {
            return Ok(());
        }
        let ev = match ev {
            Event::Rows { input, batch, file } => {
                let batch = self.chain.unread(input, &batch)?;
                if batch.num_rows() == 0 {
                    return Ok(());
                }
                sink.put(Out::Read(vec![file]));
                Event::Rows { input, batch, file }
            }
            end => end,
        };
        if let Some((held, bytes)) = &mut self.held {
            *bytes += size(&ev);
            held.push_back(ev.clone());
            if *bytes > HOLD {
                self.held = None;
            }
        }
        self.next(ev, sink).await
    }

    async fn next(&mut self, ev: Event, sink: &mut dyn Sink) -> Result<()> {
        match (&self.cutoff, self.status) {
            (Some(_), _) => self.check(ev, sink).await,
            (None, ChainStatus::Open) => self.send(ev, sink).await,
            _ => Ok(()),
        }
    }

    /// Reads `ev` into the open link and sends it once the worker opened its pass.
    async fn send(&mut self, ev: Event, sink: &mut dyn Sink) -> Result<()> {
        let (Event::Rows { input, .. } | Event::End { input }) = ev;
        if self.run.is_none() {
            self.start().await?;
        }
        if !self.replies(sink, Some(input)).await? {
            return Ok(());
        }
        let Some(run) = &self.run else { return Ok(()) };
        let (call, pass, param) =
            (run.call.clone(), run.passes[&input], self.spec.streams[input as usize].param.clone());
        if let Some(run) = &mut self.run {
            run.sent.push_back(ev.clone());
        }
        let (end, body) = match ev {
            Event::Rows { batch, .. } => (false, batch),
            Event::End { .. } => (true, RecordBatch::new_empty(Arc::new(Schema::empty()))),
        };
        match call.send(Msg::Input(Input { param, pass, end, body })).await {
            Ok(()) => self.replies(sink, None).await.map(drop),
            Err(e) => self.failed(e, sink).await,
        }
    }

    /// Reads `ev` into a stored link under a cutoff check; decides once its spans are read.
    async fn check(&mut self, ev: Event, sink: &mut dyn Sink) -> Result<()> {
        let c = self.cutoff.clone().expect("checking a cutoff");
        match &ev {
            Event::Rows { input, batch, .. } => {
                let past = |r: &fg_model::part::ReadSpan| r.producer == *input && r.hi.is_some() && !r.end;
                let first = crate::chain::positions(batch)?.into_iter().next();
                if c.reads.iter().filter(|r| past(r)).any(|r| first.as_ref() > r.hi.as_ref()) {
                    self.decide(sink).await?;
                    return Box::pin(self.next(ev, sink)).await;
                }
                self.chain.read(*input, batch)?;
            }
            Event::End { input } => self.chain.end(*input),
        }
        match self.chain.covers(&c) || matches!(ev, Event::End { .. }) {
            true => self.decide(sink).await,
            false => Ok(()),
        }
    }

    /// Ends a cutoff check: a hit moves the chain on, a miss restarts from the last state.
    async fn decide(&mut self, sink: &mut dyn Sink) -> Result<()> {
        let c = self.cutoff.take().expect("checking a cutoff");
        let Ok(next) = self.chain.check(&c) else { return self.restart(sink).await };
        (self.cutoff, self.held) = (next, Some((VecDeque::new(), 0)));
        if c.state.is_none() {
            self.done(ChainStatus::Returned, sink);
        }
        while self.cutoff.is_some() && self.spec.streams.is_empty() {
            Box::pin(self.decide(sink)).await?;
        }
        Ok(())
    }

    /// Drops the open link and starts the call again from the last state, replaying its rows.
    pub(crate) async fn restart(&mut self, sink: &mut dyn Sink) -> Result<()> {
        self.restarts += 1;
        let open = self.chain.reopen();
        self.void(open, sink);
        (self.run, self.cutoff) = (None, None);
        let Some((held, _)) = self.held.replace((VecDeque::new(), 0)) else {
            return Err(Error::Failed("a restart past 64 MiB of a link needs feed rescans (R7)".into()));
        };
        if self.spec.streams.is_empty() {
            self.start().await?;
        }
        for ev in held {
            Box::pin(self.feed(ev, sink)).await?;
        }
        Ok(())
    }

    /// Opens the call at the open link, with `__fg_resume` from the last state.
    async fn start(&mut self) -> Result<()> {
        let args = resumed(&self.spec.args, &*self.host, self.chain.state.as_deref()).await?;
        let (op, streams) = (&self.spec.op, self.spec.streams.iter().map(|s| s.param.clone()).collect());
        let (call_key, seed, lang, entry) =
            (self.chain.call_key, self.chain.seed(), op.lang.clone(), op.entry.clone());
        let (instance, method, tmpdir) = (None, None, String::new());
        let call =
            Call { op_key: op.op_key, call_key, seed, lang, entry, args, instance, method, streams, tmpdir };
        let call: Arc<dyn Reply> = self.host.call(call).await?.into();
        let (tx, replies) = mpsc::channel(64);
        let reader = call.clone();
        tokio::spawn(async move {
            loop {
                let msg = reader.recv().await;
                let end = !matches!(msg, Ok(Some(ref m)) if !matches!(m, Msg::Error { .. }));
                if tx.send(msg).await.is_err() || end {
                    break;
                }
            }
        });
        let (sent, taken, read) = (VecDeque::new(), BTreeMap::new(), vec![]);
        self.run = Some(Run { call, replies, passes: BTreeMap::new(), sent, taken, read });
        Ok(())
    }

    /// Handles worker replies: those ready, or until the worker opens a pass over `input`.
    /// Returns whether that pass is open.
    pub(crate) async fn replies(&mut self, sink: &mut dyn Sink, input: Option<u32>) -> Result<bool> {
        loop {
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
            self.reply(msg.unwrap_or(Ok(None)), sink).await?;
        }
    }

    async fn reply(&mut self, msg: Result<Option<Msg>>, sink: &mut dyn Sink) -> Result<()> {
        match msg {
            Ok(Some(Msg::Pass(p))) => {
                let i = self.spec.streams.iter().position(|s| s.param == p.param);
                let i = i.ok_or_else(|| Error::Invalid(format!("no stream parameter {}", p.param)))? as u32;
                let run = self.run.as_mut().expect("a running call");
                if run.passes.insert(i, 0).is_some() {
                    return Err(Error::Invalid("a second pass needs feed rescans (R7)".into()));
                }
            }
            Ok(Some(Msg::Yield(y))) => {
                self.consume(Some(y.read))?;
                let pass = self.run.as_ref().and_then(|r| r.passes.get(&0).copied()).unwrap_or(0);
                let cursor = self.spec.streams.first().map(|s| (s.table.as_str(), pass));
                let batch = self.chain.place(y.body, cursor)?;
                let loc = sink.rows(batch).await?;
                self.chain.wrote(loc);
            }
            Ok(Some(Msg::Checkpoint(c))) => {
                self.consume(Some(c.read))?;
                let hash = sink.blob(state(&c.body)?).await?;
                let closed = self.chain.close(Some(hash));
                (self.ooms, self.attempts) = (0, 0);
                self.closed(closed, sink).await?;
            }
            Ok(Some(Msg::Return(r))) => self.returned(Some((r.body, r.read)), sink).await?,
            Ok(None) => self.returned(None, sink).await?,
            Ok(Some(Msg::Error { type_name, message, .. })) if type_name == "MemoryError" => {
                return self.failed(Error::Oom(message), sink).await;
            }
            Ok(Some(Msg::Error { type_name, message, traceback })) => {
                return self
                    .failed(Error::Failed(format!("{type_name}\n{message}\n{traceback}")), sink)
                    .await;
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
        self.consume(read)?;
        if let (Some(body), Some(name)) = (body, self.spec.value.clone()) {
            let blob = sink.blob(ipc(&body)?).await?;
            let (op_key, call_key) = (self.spec.op.op_key, self.chain.call_key);
            sink.put(Out::Value(ValueRecord { name, op_key, call_key, blob }));
        }
        let closed = self.chain.close(None);
        self.closed(closed, sink).await?;
        self.done(ChainStatus::Returned, sink);
        Ok(())
    }

    /// A broken call or an error: restart after the last link, or fail the call.
    async fn failed(&mut self, e: Error, sink: &mut dyn Sink) -> Result<()> {
        self.run = None;
        (self.attempts, self.ooms) = (self.attempts + 1, self.ooms + matches!(e, Error::Oom(_)) as u32);
        let user = matches!(e, Error::Failed(_));
        if self.ooms < 2 && (!user && self.attempts < 3 || self.attempts <= self.spec.retries) {
            return Box::pin(self.restart(sink)).await;
        }
        let text = e.to_string();
        let mut text = text.splitn(3, '\n').map(str::to_owned).collect::<Vec<_>>();
        text.resize(3, String::new());
        let col = |s: &str| Arc::new(StringArray::from(vec![s])) as ArrayRef;
        let id = self.chain.call_key.to_string();
        let names = ["_id", "column", "error_type", "message", "traceback"];
        let values = [&id, &self.spec.op.name, &text[0], &text[1], &text[2]];
        sink.put(Out::Error(RecordBatch::try_from_iter(names.into_iter().zip(values.map(|v| col(v))))?));
        let open = self.chain.reopen();
        self.void(open, sink);
        self.done(ChainStatus::Failed, sink);
        Ok(())
    }

    async fn closed(&mut self, closed: Closed, sink: &mut dyn Sink) -> Result<()> {
        self.keys.push((closed.link.k, closed.link.key));
        sink.put(Out::Link(closed.link));
        self.void(closed.voids, sink);
        // Rows sent but not consumed belong to the next link: held for a replay.
        let unread = self.run.as_ref().map(|r| r.sent.clone()).unwrap_or_default();
        let bytes = unread.iter().map(size).sum();
        (self.cutoff, self.held) = (closed.cutoff, Some((unread.clone(), bytes)));
        if self.cutoff.is_some() {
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

    /// Hashes the sent rows the worker consumed (`chain::Chain::consume`); without a report (the
    /// call's end) the last one holds.
    fn consume(&mut self, read: Option<Vec<u64>>) -> Result<()> {
        let Some(run) = &mut self.run else { return Ok(()) };
        run.read = read.unwrap_or(std::mem::take(&mut run.read));
        run.sent = self.chain.consume(std::mem::take(&mut run.sent), &mut run.taken, &run.read)?;
        Ok(())
    }

    /// The key of link `k`, if it closed in this lease.
    pub(crate) fn closed_key(&self, k: u64) -> Option<Key> {
        self.keys.iter().find(|l| l.0 == k).map(|l| l.1)
    }

    fn done(&mut self, status: ChainStatus, sink: &mut dyn Sink) {
        let stale = self.chain.finish();
        self.void(stale, sink);
        self.status = status;
        sink.put(Out::Chain(self.chain.record(status)));
    }

    fn void(&self, rows: Vec<Loc>, sink: &mut dyn Sink) {
        for l in rows {
            sink.put(Out::Void(l.file, (l.row..l.row + l.n).collect()));
        }
    }

    /// A source starts at the first round; then ready replies are handled.
    pub async fn round(&mut self, sink: &mut dyn Sink) -> Result<()> {
        if self.spec.streams.is_empty()
            && self.run.is_none()
            && self.cutoff.is_none()
            && self.status == ChainStatus::Open
        {
            self.start().await?;
        }
        self.replies(sink, None).await.map(drop)
    }

    /// Every input ended: waits for the call's end.
    pub async fn finish(&mut self, sink: &mut dyn Sink) -> Result<()> {
        self.round(sink).await?;
        while self.run.is_some() {
            self.replies(sink, Some(u32::MAX)).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/range.rs"]
mod tests;

fn size(ev: &Event) -> usize {
    if let Event::Rows { batch, .. } = ev { batch.get_array_memory_size() } else { 0 }
}
