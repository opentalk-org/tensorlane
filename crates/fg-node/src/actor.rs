//! Actor sessions (core-model §5 "Actors", contract/actors.md): a class instance serving method
//! calls in order. Its log is a table at `[block, seq]` (method, args, reply or error), and each
//! checkpoint reply closes a link of the session's chain, used only to restart.
//!
//! Limits: 64 unanswered calls and 64 MiB of retained arguments (one oversized call proceeds
//! alone). An idle stop is allowed only right after a checkpoint reply, or with no calls since
//! the last checkpoint; an explicit stop with calls after it names them. When the process dies,
//! every call in flight fails at once; the actor restarts from the last checkpoint
//! (`Class(**init, resume=…)`, or fresh without `resume=`) under a new generation, `seq`
//! continues, and no later call carries the crash. A rank of a `count=N` actor instead fails its
//! lease as soon as it dies, even when idle (`ranks::Once`), so its group is relet.

use crate::range::{Host, Out, Reply, Sink};
use crate::{chain::Chain, chain::Start, records::hold};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, Int64Array, RecordBatch, StringArray, StructArray};
use fg_logic::ir::OpSpec;
use fg_logic::keys::row_stamp;
use fg_model::formats::Loc;
use fg_model::ids::Pos;
use fg_model::record::{ChainKind, ChainStatus};
use fg_model::wire::{ActorCall, Init, Msg, Return};
use fg_model::{Error, Result};
use futures::FutureExt;
use lance::deps::datafusion::arrow::util::display::array_value_to_string;
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::oneshot;

/// Unanswered calls per actor.
pub(crate) const CALLS: usize = 64;
/// Retained argument bytes per actor.
#[cfg_attr(not(test), expect(dead_code, reason = "admission waits on the route queue (N-host R12)"))]
pub(crate) const BYTES: usize = 64 << 20;

type Answer = oneshot::Sender<Result<RecordBatch>>;
/// A call's reply or raised error, the state it checkpointed and its attempts.
type Tried = (Result<RecordBatch>, Option<RecordBatch>, u32);
/// A call taken into the session: its arguments, its answer, and where the route wants it.
type Taken = (RecordBatch, oneshot::Receiver<Result<RecordBatch>>, oneshot::Sender<Msg>);
/// The actor route's queue: each call and where its reply goes.
pub(crate) type Asks = tokio::sync::mpsc::Receiver<(ActorCall, oneshot::Sender<Msg>)>;

/// The call log and limits of one actor, across its restarts.
pub(crate) struct Session {
    resume: bool,
    seq: u64,
    /// Unanswered asks in order: first seq, calls (rows), method, argument bytes, where the answer goes.
    pending: VecDeque<(u64, usize, String, usize, Answer)>,
    bytes: usize,
    /// The last checkpoint, and the calls answered since it.
    state: Option<String>,
    since: Vec<(u64, String)>,
    generation: u64,
    /// The pending calls (from the oldest) already sent on the current stream.
    sent: usize,
}

/// How a crashed actor starts again.
#[derive(Debug, PartialEq)]
pub(crate) struct Restart {
    pub generation: u64,
    /// The checkpoint passed as `resume=`; `None` restarts fresh.
    pub resume: Option<String>,
}

impl Session {
    /// `resume`: the class has a `resume=` parameter.
    pub fn new(resume: bool) -> Session {
        let (pending, since) = (VecDeque::new(), vec![]);
        Session { resume, seq: 0, pending, bytes: 0, state: None, since, generation: 0, sent: 0 }
    }

    /// The next call's log seq.
    #[cfg_attr(not(test), expect(dead_code, reason = "read by tests only"))]
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Whether a call with `bytes` of arguments may be sent now.
    #[cfg_attr(not(test), expect(dead_code, reason = "admission waits on the route queue (N-host R12)"))]
    pub fn admit(&self, bytes: usize) -> bool {
        self.pending.len() < CALLS && (self.pending.is_empty() || self.bytes + bytes <= BYTES)
    }

    /// Records a sent call; its answer arrives on the receiver.
    pub fn send(&mut self, method: &str, bytes: usize) -> oneshot::Receiver<Result<RecordBatch>> {
        self.send_rows(method, bytes, 1)
    }

    /// Records `rows` calls of `method` sent as one ask (seqs `seq..seq + rows`), answered together.
    pub fn send_rows(
        &mut self,
        method: &str,
        bytes: usize,
        rows: usize,
    ) -> oneshot::Receiver<Result<RecordBatch>> {
        let (tx, rx) = oneshot::channel();
        self.pending.push_back((self.seq, rows, method.to_owned(), bytes, tx));
        (self.seq, self.bytes) = (self.seq + rows as u64, self.bytes + bytes);
        rx
    }

    /// Answers the oldest call.
    pub fn answered(&mut self, reply: Result<RecordBatch>) {
        let Some((seq, rows, method, bytes, tx)) = self.pending.pop_front() else { return };
        (self.bytes, self.sent) = (self.bytes - bytes, self.sent.saturating_sub(1));
        self.since.extend((seq..seq + rows as u64).map(|s| (s, method.clone())));
        drop(tx.send(reply));
    }

    /// The last answered call's reply was a checkpoint.
    pub fn checkpointed(&mut self, state: String) {
        (self.state, self.since) = (Some(state), vec![]);
    }

    /// The job was cancelled: every call in flight fails now; answered calls stay logged.
    pub fn cancel(&mut self) {
        self.fail("the job was cancelled");
    }

    pub(crate) fn fail(&mut self, why: &str) {
        for (seq, _, method, _, tx) in self.pending.drain(..) {
            drop(tx.send(Err(Error::Failed(format!("{why} during call {seq} ({method})")))));
        }
        (self.bytes, self.sent) = (0, 0);
    }

    /// An idle stop is allowed: nothing pending and nothing answered since the last checkpoint.
    #[cfg_attr(not(test), expect(dead_code, reason = "idle stops wait on the lease idle timer (N-host R12)"))]
    pub fn idle_stop(&self) -> bool {
        self.pending.is_empty() && self.since.is_empty()
    }

    /// An explicit stop: with `resume=`, calls answered after the last checkpoint are named.
    #[cfg_attr(not(test), expect(dead_code, reason = "Actor.stop waits on its route (N-host R12)"))]
    pub fn stop(&self) -> std::result::Result<(), Vec<(u64, String)>> {
        match self.resume && !self.since.is_empty() {
            true => Err(self.since.clone()),
            false => Ok(()),
        }
    }

    /// The process died: every call in flight fails now, and the actor restarts.
    pub fn crashed(&mut self) -> Restart {
        self.fail("the actor's process died");
        (self.since, self.generation) = (vec![], self.generation + 1);
        Restart { generation: self.generation, resume: self.state.clone().filter(|_| self.resume) }
    }
}

/// One running actor: its session, its chain of checkpoints and its worker calls.
pub(crate) struct Actor {
    pub session: Session,
    op: OpSpec,
    /// The init arguments, one row, sent as `Init` (with `__fg_resume`) at each generation's start.
    pub init: RecordBatch,
    host: Arc<dyn Host>,
    chain: Chain,
    pub(crate) stream: Option<Arc<dyn Reply>>,
    /// Log rows not yet written: a round's rows go as one fragment.
    logs: Vec<RecordBatch>,
}

impl Actor {
    /// `start.call_key` is the init key; the session resumes from its last stored link.
    pub fn new(op: OpSpec, init: RecordBatch, resume: bool, host: Arc<dyn Host>, start: Start) -> Actor {
        let (chain, mut session) = (Chain::open(op.op_key, ChainKind::Actor, 0, start), Session::new(resume));
        session.state = chain.state.clone();
        Actor { session, op, init, host, chain, stream: None, logs: vec![] }
    }

    /// Sends the pending calls not sent yet (`args`, the pending calls' in order), so the worker
    /// runs them back to back, then logs the oldest at `[block, seq]` and answers it. The worker
    /// runs a call up to `retries` attempts while it raises, each ending at `Stats`; a reply ends
    /// at the `Stats` after its `Return` and `Checkpoint` if any, whose link closes after the log
    /// row. Returns whether it checkpointed. A dead process fails every pending call, and the next
    /// call opens a new generation from the last checkpoint.
    pub async fn next(&mut self, args: Vec<RecordBatch>, sink: &mut dyn Sink) -> Result<bool> {
        let Some((seq, n, method)) = self.session.pending.front().map(|p| (p.0, p.1, p.2.clone())) else {
            return Ok(false);
        };
        let (started, first) = (crate::records::micros(), args[0].clone());
        let mut logs = (std::mem::take(&mut self.logs), None);
        let tried = flushing(self.attempt(args), sink, &mut logs).await?;
        self.logs = logs.0;
        logs.1.into_iter().for_each(|loc| self.chain.wrote(loc));
        let Ok((reply, state, attempt)) = tried else { return Ok((self.crashed(), false).1) };
        let reply = match reply {
            Ok(reply) => Ok(sink.landed(reply).await?),
            Err(e) => Err(e),
        };
        let error = reply.as_ref().err().map(|e| e.to_string());
        let (key, at, ok) = (self.chain.call_key, (started, crate::records::micros()), error.is_none());
        let call = crate::records::CallRecord {
            key,
            attempt,
            rows: (n as _, n as _),
            at,
            ok,
            stats: None,
            cached: 0,
        };
        let calls = crate::records::calls(&self.op, &crate::records::CallArgs::of(&[]), &[call])?;
        calls.into_iter().for_each(|c| sink.put(Out::Calls(c)));
        self.log(seq, &method, &first, reply.as_ref().ok(), error)?;
        self.session.answered(reply);
        if let Some(state) = &state {
            self.checkpoint(state, sink).await?;
        }
        Ok(state.is_some())
    }

    /// The oldest pending call's reply or raised error, the state it checkpointed and its
    /// attempts, after sending the calls not sent yet; `Err` when the stream broke.
    async fn attempt(&mut self, args: Vec<RecordBatch>) -> Result<Tried> {
        if self.stream.is_none() {
            self.stream = Some(self.open().await?.into());
        }
        let stream = self.stream.clone().expect("an open actor stream");
        let unsent = self.session.pending.iter().zip(args).skip(self.session.sent);
        let calls: Vec<_> =
            unsent.map(|(p, body)| ActorCall { seq: p.0, method: p.2.clone(), body }).collect();
        for call in calls {
            stream.send(Msg::ActorCall(call)).await?;
            self.session.sent += 1;
        }
        let (mut reply, mut state, mut attempts) = (None, None, 1);
        loop {
            match stream.recv().await? {
                Some(Msg::Return(r)) => reply = Some(r.body),
                Some(Msg::Stats(_)) => match reply.take() {
                    Some(reply) => return Ok((Ok(reply), state, attempts)),
                    None => (attempts, state) = (attempts + 1, None), // it raised and runs again
                },
                Some(Msg::Error { type_name, message, traceback }) => {
                    let e = Error::Failed(format!("{type_name}\n{message}\n{traceback}"));
                    return Ok((Err(e), None, attempts));
                }
                Some(Msg::Checkpoint(c)) => state = Some(c.body),
                Some(_) => {}
                None => return Err(Error::Transient("the actor stream ended".into())),
            }
        }
    }

    /// The last answered call checkpointed: a link of the session's chain, holding its log row.
    async fn checkpoint(&mut self, body: &RecordBatch, sink: &mut dyn Sink) -> Result<()> {
        self.write_logs(sink).await?;
        let state = sink.blob(crate::range::state(body)?).await?;
        self.session.checkpointed(state.0.clone());
        let closed = self.chain.close(Some(state));
        sink.put(Out::Link(closed.link));
        sink.put(Out::Chain(self.chain.record(ChainStatus::Open))); // a later session starts from it
        Ok(())
    }

    /// Opens the actor stream of a new generation: `Init` with `__fg_resume` from the last
    /// checkpoint, seeded as the worker reseeded after it.
    pub(crate) async fn open(&self) -> Result<Box<dyn Reply>> {
        let body = crate::range::resumed(&self.init, &*self.host, self.chain.state.as_deref()).await?;
        let (instance, entry, seed) = (self.chain.call_key, self.op.entry.clone(), self.chain.seed());
        self.host.actor(Init { instance, entry, seed, body, bundle: None }).await
    }

    /// Holds one log row at `[block, seq]`, `_id` `<call key>/<block>.<seq>` like a chain yield's: method,
    /// and args (`{name: value, …}`) and the reply's value as text, as `fg.calls.args` shows constants.
    fn log(
        &mut self,
        seq: u64,
        method: &str,
        args: &RecordBatch,
        reply: Option<&RecordBatch>,
        error: Option<String>,
    ) -> Result<()> {
        let (n, block, key) = (args.num_rows().max(1), self.chain.block, &self.chain.call_key);
        let seqs: Vec<u64> = (seq..seq + n as u64).collect();
        let text = |v: Vec<Option<String>>| Arc::new(StringArray::from(v)) as ArrayRef;
        let shown = |a: Option<ArrayRef>| -> Result<Vec<Option<String>>> {
            let Some(a) = a.filter(|a| !a.is_empty()) else { return Ok(vec![None; n]) };
            (0..n).map(|i| Ok(Some(array_value_to_string(&a, i)?))).collect()
        };
        let pos: Vec<Pos> = seqs.iter().map(|&q| Pos(vec![block, q as i64])).collect();
        let stamps = seqs.iter().map(|&q| row_stamp(block, q).0);
        let cols = [
            ("_id", text(seqs.iter().map(|q| Some(format!("{key}/{block}.{q}"))).collect())),
            ("seq", Arc::new(Int64Array::from_iter_values(seqs.iter().map(|&q| q as i64))) as ArrayRef),
            ("method", text(vec![Some(method.to_owned()); n])),
            ("args", text(shown(Some(Arc::new(StructArray::from(args.clone())) as ArrayRef))?)),
            ("reply", text(shown(reply.and_then(|r| r.columns().first().cloned()))?)),
            (
                "error",
                text(match reply.and_then(|r| r.column_by_name("error")) {
                    Some(e) => e
                        .as_string_opt::<i32>()
                        .map_or(vec![error; n], |e| e.iter().map(|e| e.map(str::to_owned)).collect()),
                    None => vec![error; n],
                }),
            ),
            ("_pos", Arc::new(Pos::to_arrow(&pos))),
            ("__fg_h", Arc::new(FixedSizeBinaryArray::try_from_iter(stamps)?)),
        ];
        // Nullable throughout, so the round's rows concatenate whichever of them hold nulls.
        hold(&mut self.logs, RecordBatch::try_from_iter_with_nullable(cols.map(|(n, a)| (n, a, true)))?);
        Ok(())
    }

    /// Writes the log rows held as one batch.
    async fn write_logs(&mut self, sink: &mut dyn Sink) -> Result<()> {
        write(&mut self.logs, sink).await?.into_iter().for_each(|loc| self.chain.wrote(loc));
        Ok(())
    }

    /// Serves the actor route's calls (N-host `host.actors.open`) in order until its queue closes
    /// (its stream ended, or the lease ended or was fenced), then cancels. Every call that arrived
    /// is in flight: a crash fails them all at once. A raised call answers with its type, message
    /// and traceback; a crash or cancel with `FieldgraphError`. A call that checkpointed commits
    /// its part (log row and link) before it is answered.
    pub async fn serve(&mut self, mut asks: Asks, sink: &mut dyn Sink) -> Result<()> {
        let mut queue = VecDeque::new();
        loop {
            if queue.is_empty() {
                let broken = crate::ranks::broken(self.stream.clone());
                tokio::select! {
                    ask = asks.recv() => match ask {
                        Some(ask) => queue.push_back(self.take(ask)),
                        None => break,
                    },
                    () = broken => {
                        self.crashed(); // died while idle: a rank's ends its lease (`ranks::Once`)
                        self.stream = Some(self.open().await?.into());
                        continue;
                    }
                    () = sink.due() => {
                        self.write_logs(sink).await?;
                        sink.flush().await?; // log rows commit within an interval
                        continue;
                    }
                }
            } else if sink.due().now_or_never().is_some() {
                self.write_logs(sink).await?;
                sink.flush().await?;
            }
            while let Ok(ask) = asks.try_recv() {
                queue.push_back(self.take(ask));
            }
            let (generation, args) = (self.session.generation, queue.iter().map(|q| q.0.clone()).collect());
            if self.next(args, sink).await? {
                sink.commit().await?;
            }
            if self.session.generation != generation {
                while let Ok(ask) = asks.try_recv() {
                    queue.push_back(self.take(ask));
                }
                self.session.fail("the actor's process died");
            }
            while let Some(Ok(reply)) = queue.front_mut().map(|q| q.1.try_recv()) {
                let (_, _, tx) = queue.pop_front().expect("a front");
                drop(tx.send(answer(reply)));
            }
        }
        self.write_logs(sink).await?;
        self.cancel();
        for (_, mut reply, tx) in queue {
            drop(tx.send(answer(reply.try_recv().unwrap_or_else(|_| Err(Error::Failed("dropped".into()))))));
        }
        Ok(())
    }

    /// Records a routed call as sent: its arguments, its answer and where the answer goes.
    fn take(&mut self, (call, tx): (ActorCall, oneshot::Sender<Msg>)) -> Taken {
        let (bytes, rows) = (call.body.get_array_memory_size(), call.body.num_rows().max(1));
        let reply = self.session.send_rows(&call.method, bytes, rows);
        (call.body, reply, tx)
    }

    /// The process died: calls in flight fail, and the next generation starts from the last checkpoint.
    fn crashed(&mut self) {
        (self.stream, self.chain.state) = (None, self.session.crashed().resume);
    }

    /// The job was cancelled: calls in flight fail, the process goes, the log stays.
    pub fn cancel(&mut self) {
        self.stream = None;
        self.session.cancel();
    }
}

/// `call` to its end; meanwhile the sink publishes its rows at each commit interval, so the log
/// rows of answered calls (`logs.0`, written first, at `logs.1`) commit while a long call runs.
async fn flushing<T>(
    call: impl Future<Output = T>,
    sink: &mut dyn Sink,
    logs: &mut (Vec<RecordBatch>, Option<Loc>),
) -> Result<T> {
    tokio::pin!(call);
    loop {
        tokio::select! {
            out = &mut call => return Ok(out),
            () = sink.due() => {
                if let Some(loc) = write(&mut logs.0, sink).await? {
                    logs.1 = Some(loc);
                }
                sink.flush().await?
            }
        }
    }
}

/// Writes `logs` as one batch, leaving them empty; where it landed.
async fn write(logs: &mut Vec<RecordBatch>, sink: &mut dyn Sink) -> Result<Option<Loc>> {
    let Some(first) = logs.first() else { return Ok(None) };
    let batch = lance::deps::datafusion::arrow::compute::concat_batches(&first.schema(), logs.iter())?;
    logs.clear();
    Ok(Some(sink.rows(batch).await?))
}

/// A call's reply as the route sends it: `Return`, or `Error` with type, message and traceback.
fn answer(reply: Result<RecordBatch>) -> Msg {
    match reply {
        Ok(body) => Msg::Return(Return { row: 0, read: vec![], body }),
        Err(e) => {
            let text = e.to_string();
            let parts: Vec<String> = text.splitn(3, '\n').map(str::to_owned).collect();
            let [type_name, message, traceback] = <[String; 3]>::try_from(parts)
                .unwrap_or_else(|_| ["FieldgraphError".into(), text.clone(), String::new()]);
            Msg::Error { type_name, message, traceback }
        }
    }
}

#[cfg(test)]
#[path = "tests/actor.rs"]
mod tests;
