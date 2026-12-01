//! The Range driver (core-model §5): one stateful call that owns its positions, a source or an
//! N→1/N→M stream over whole inputs, run as a chain of links (`chain`).
//!
//! The call starts at the decision's link with the state before it. Rows go to the worker as
//! `Input` once it opens a pass. Each `Checkpoint` closes a link, the call's end the last one. A
//! stored link that starts from the open link's state is an early cutoff (`Cutoff`, not with
//! `refresh=`). A crash, OOM or error restarts after the last closed link; OOM twice in one link,
//! or more errors than `retries`, fails the call, which keeps its closed links and voids its open
//! tail. A restart past `HOLD` bytes of held rows reads the rows after the last link again from
//! the store (`Host::rescan`), and so does each later pass (`iter()`): pass n ≥ 1 is the input's
//! rows at the lease version, sent by a task, not hashed again, and opens after the input ended.

pub(crate) use crate::bucket::{Host, Reply, resumed};
pub(crate) use crate::chain::{Event, Out, Sink, Spec, ipc, state};
use crate::{chain::Chain, chain::Closed, chain::Start, records::error_row};
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use fg_model::part::{LinkRecord, ValueAt, ValueRecord};
use fg_model::record::{ChainKind, ChainStatus};
use fg_model::{Error, Result, formats::Loc, ids::Pos, wire::Call, wire::Input, wire::Msg};
use pass::size;
use std::{collections::BTreeMap, collections::BTreeSet, collections::VecDeque, sync::Arc};
use tokio::sync::{Notify, mpsc};

/// Bytes of held input rows past which a restart can no longer replay the open link.
const HOLD: usize = 64 << 20;

struct Run {
    call: Arc<dyn Reply>,
    replies: mpsc::Receiver<Result<Option<Msg>>>,
    /// Inputs whose pass the worker opened, with its number.
    passes: BTreeMap<u32, u32>,
    /// Events sent but not yet consumed (`keep`), and rows consumed per input.
    sent: VecDeque<Event>,
    bytes: usize,
    over: BTreeMap<u32, pass::Over>,
    taken: BTreeMap<u32, u64>,
    /// The worker's last `read` report (R6): what it consumed when it returns.
    read: Vec<u64>,
    /// Where rescan tasks report a read error, and the tasks.
    weak: mpsc::WeakSender<Result<Option<Msg>>>,
    tasks: Vec<tokio::task::AbortHandle>,
}

impl Drop for Run {
    fn drop(&mut self) {
        self.tasks.iter().for_each(|t| t.abort());
    }
}

/// A stored link that starts from the open link's state hits if it read the same rows. `Hashing`
/// stops the call and hashes the input up to its spans (at the start, after a hit): a hit keeps it,
/// a miss restarts from the last state. `Running` lets the call run and compares at its next
/// checkpoint, so recomputed links run in one call; a hit keeps the stored link, not the new one.
#[derive(Clone)]
enum Cutoff {
    Hashing(LinkRecord),
    Running(LinkRecord),
}

/// The Range driver of one call.
pub(crate) struct Range {
    pub(crate) spec: Spec,
    host: Arc<dyn Host>,
    pub(crate) chain: Chain,
    run: Option<Run>,
    /// Input events of the open link, for a replay; `None` once they passed `HOLD`.
    held: Option<(VecDeque<Event>, usize)>,
    cutoff: Option<Cutoff>,
    attempts: u32,
    ooms: u32,
    /// Restarts so far.
    pub(crate) restarts: u32,
    pub(crate) status: ChainStatus,
    /// Bytes held for a replay (`HOLD`).
    pub(crate) hold: usize,
    /// Per input: the last position fed, whether it ended, and the pass and rows read at the last link.
    seen: BTreeMap<u32, Pos>,
    replayed: BTreeSet<u32>,
    ended: BTreeSet<u32>,
    /// Inputs an edit hit, to `rewind` at the next round.
    edits: BTreeSet<u32>,
    mark: BTreeMap<u32, (u32, u64)>,
    /// Woken on each worker reply, so the engine handles it before the next round.
    pub(crate) wake: Option<Arc<Notify>>,
}

impl Range {
    pub fn new(spec: Spec, host: Arc<dyn Host>, start: Start) -> Range {
        // A chain started after its stored returning link (no checkpoint) is a hit: it returned.
        let hit = start.links.iter().any(|l| l.k + 1 == start.from && l.state.is_none());
        let chain = Chain::open(spec.op.op_key, spec.kind, spec.read_version, start);
        // A stream call from a stored link checks it before calling, unless refreshed.
        let check = !spec.refresh && !spec.streams.is_empty() && spec.kind != ChainKind::Bucket;
        let cutoff = chain.candidate().filter(|_| check).map(Cutoff::Hashing);
        Range {
            spec,
            host,
            seen: chain.after().clone(),
            chain,
            run: None,
            held: Some((VecDeque::new(), 0)),
            cutoff,
            attempts: 0,
            ooms: 0,
            restarts: 0,
            status: if hit { ChainStatus::Returned } else { ChainStatus::Open },
            hold: HOLD,
            replayed: BTreeSet::new(),
            ended: BTreeSet::new(),
            edits: BTreeSet::new(),
            mark: BTreeMap::new(),
            wake: None,
        }
    }

    /// Handles one input event: hashed and sent to the worker, or only hashed while a stored
    /// link is checked for a cutoff.
    pub async fn feed(&mut self, ev: Event, sink: &mut dyn Sink) -> Result<()> {
        if self.status != ChainStatus::Open {
            return Ok(());
        }
        let ev = match ev {
            Event::Rows { input, batch, file } if self.edits.contains(&input) => {
                let held = self.held.as_mut().expect("an edit holds the open link's rows");
                held.1 += batch.get_array_memory_size(); // the edit's rows, sorted in at the rewind
                held.0.push_back(Event::Rows { input, batch, file });
                return Ok(());
            }
            Event::Rows { input, batch, file } => {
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
        if let Some((held, bytes)) = &mut self.held {
            *bytes += size(&ev);
            held.push_back(ev.clone());
            if *bytes > self.hold {
                self.held = None;
            }
        }
        self.next(ev, sink).await
    }

    pub(super) async fn next(&mut self, ev: Event, sink: &mut dyn Sink) -> Result<()> {
        match (&self.cutoff, self.status) {
            (Some(Cutoff::Hashing(_)), _) => self.check(ev, sink).await,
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

    /// Opens the call at the open link, with `__fg_resume` from the last state.
    async fn start(&mut self) -> Result<()> {
        let args = resumed(&self.spec.args, &*self.host, self.chain.state.as_deref()).await?;
        let (op, streams) = (&self.spec.op, self.spec.streams.iter().map(|s| s.param.clone()).collect());
        let (call_key, seed, lang, entry) =
            (self.chain.call_key, self.chain.seed(), op.lang.clone(), op.entry.clone());
        let (instance, method, tmpdir) = (None, None, String::new());
        let (op_key, batch) = (op.op_key, false);
        let call =
            Call { op_key, call_key, seed, lang, entry, args, instance, method, streams, tmpdir, batch };
        let call: Arc<dyn Reply> = self.host.call(call).await?.into();
        self.chain.started = Some(crate::records::micros());
        let (tx, replies) = mpsc::channel(64);
        let (reader, weak, wake) = (call.clone(), tx.downgrade(), self.wake.clone());
        tokio::spawn(async move {
            loop {
                let msg = reader.recv().await;
                let end = !matches!(msg, Ok(Some(ref m)) if !matches!(m, Msg::Error { .. }));
                if tx.send(msg).await.is_err() || end {
                    break;
                }
                wake.iter().for_each(|w| w.notify_one());
            }
        });
        let (sent, taken, read, tasks) = (VecDeque::new(), BTreeMap::new(), vec![], vec![]);
        let (passes, bytes, over) = (BTreeMap::new(), 0, BTreeMap::new());
        self.run = Some(Run { call, replies, passes, sent, bytes, over, taken, read, weak, tasks });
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
                self.pass(i).await?;
            }
            Ok(Some(Msg::Yield(y))) => {
                self.consume(Some(y.read)).await?;
                let pass = self.run.as_ref().and_then(|r| r.passes.get(&0).copied()).unwrap_or(0);
                let cursor = self.spec.streams.first().map(|s| (s.table.as_str(), pass));
                let batch = self.chain.place(y.body, cursor)?;
                let loc = sink.rows(batch).await?;
                self.chain.wrote(loc);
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
                    // The recomputed link is the stored one: it stays, and later ones are hashed.
                    self.void(fresh, sink);
                    if stored.state.is_none() {
                        return self.done(ChainStatus::Returned, sink);
                    }
                    return self.hold(next.map(Cutoff::Hashing), sink).await;
                }
                let hash = sink.blob(state(&c.body)?).await?;
                let closed = self.chain.close(Some(hash));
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
        self.consume(read).await?;
        if let (Some(body), Some(name)) = (body, self.spec.value.clone()) {
            let bytes = ipc(&body)?;
            let value = match bytes.len() <= ValueAt::INLINE {
                true => ValueAt::Inline(fg_model::lease::Base64(bytes)),
                false => ValueAt::Blob(sink.blob(bytes).await?),
            };
            let (op_key, call_key) = (self.spec.op.op_key, self.chain.call_key);
            sink.put(Out::Value(ValueRecord { name, op_key, call_key, value }));
        }
        let closed = self.chain.close(None);
        self.closed(closed, sink).await?;
        self.done(ChainStatus::Returned, sink)?;
        Ok(())
    }

    /// A broken call or an error: restart after the last link, or fail the call.
    async fn failed(&mut self, e: Error, sink: &mut dyn Sink) -> Result<()> {
        self.run = None;
        if self.spec.kind == ChainKind::Group {
            // A rank's group restarts whole in new processes (collectives keep per-process state):
            // the lease ends, and the coordinator relets the group up to the op's retries.
            return Err(Error::Transient(format!("a rank of the group failed: {e}")));
        }
        (self.attempts, self.ooms) = (self.attempts + 1, self.ooms + matches!(e, Error::Oom(_)) as u32);
        let user = matches!(e, Error::Failed(_));
        if self.ooms < 2 && (!user && self.attempts < 3 || self.attempts <= self.spec.retries) {
            return Box::pin(self.restart(sink)).await;
        }
        sink.put(Out::Error(error_row(&self.chain.call_key.to_string(), &self.spec.op.name, &e)?));
        let open = self.chain.reopen();
        self.void(open, sink);
        self.done(ChainStatus::Failed, sink)?;
        Ok(())
    }

    async fn closed(&mut self, closed: Closed, sink: &mut dyn Sink) -> Result<()> {
        sink.put(Out::Link(closed.link));
        self.void(closed.voids, sink);
        let running = self.run.is_some() && !self.spec.streams.is_empty();
        self.hold(closed.cutoff.map(if running { Cutoff::Running } else { Cutoff::Hashing }), sink).await
    }

    /// After a closed link, rows sent but not consumed belong to the next link: held for a replay
    /// (past the hold read again from the store, with no cutoff check), or hashed under `Hashing`.
    async fn hold(&mut self, cutoff: Option<Cutoff>, sink: &mut dyn Sink) -> Result<()> {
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

    fn done(&mut self, status: ChainStatus, sink: &mut dyn Sink) -> Result<()> {
        let stale = self.chain.finish();
        self.void(stale, sink);
        self.status = status;
        self.chain.ended(&self.spec.op, self.attempts, status)?.into_iter().for_each(|o| sink.put(o));
        Ok(())
    }

    fn void(&self, rows: Vec<Loc>, sink: &mut dyn Sink) {
        for l in rows {
            sink.put(Out::Void(l.file, (l.row..l.row + l.n).collect()));
        }
    }

    /// The call starts by the first round, before any input (a loop member yields first); then
    /// ready replies are handled.
    pub async fn round(&mut self, sink: &mut dyn Sink) -> Result<()> {
        self.rewind(sink).await?;
        let hashing = matches!(self.cutoff, Some(Cutoff::Hashing(_)));
        if self.run.is_none() && !hashing && self.status == ChainStatus::Open {
            self.start().await?;
        }
        self.replies(sink, None).await.map(drop)
    }

    /// Every input ended: ends those not ended yet and waits for the call's end.
    pub async fn finish(&mut self, sink: &mut dyn Sink) -> Result<()> {
        for i in 0..self.spec.streams.len() as u32 {
            if !self.ended.contains(&i) {
                self.feed(Event::End { input: i }, sink).await?;
            }
        }
        self.round(sink).await?;
        while self.run.is_some() {
            self.replies(sink, Some(u32::MAX)).await?;
        }
        Ok(())
    }
}

#[path = "pass.rs"]
mod pass;
#[cfg(test)]
#[path = "tests/pass.rs"]
mod pass_tests;
#[cfg(test)]
#[path = "tests/range.rs"]
pub(crate) mod tests;
