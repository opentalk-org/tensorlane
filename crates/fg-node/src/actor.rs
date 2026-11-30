//! Actor sessions (core-model §5 "Actors", contract/actors.md): a class instance serving method
//! calls in order. Its log is a table at `[block, seq]` (method, args, reply or error), and each
//! checkpoint reply closes a link of the session's chain, used only to restart.
//!
//! Limits: 64 unanswered calls and 64 MiB of retained arguments (one oversized call proceeds
//! alone). An idle stop is allowed only right after a checkpoint reply, or with no calls since
//! the last checkpoint; an explicit stop with calls after it names them. When the process dies,
//! every call in flight fails at once; the actor restarts by itself from the last checkpoint
//! (`Class(**init, resume=…)`, or fresh without `resume=`) under a new generation, `seq`
//! continues, and no later call carries the crash.
#![allow(dead_code)] // Wired by N-host's `actor/` route (request R3).

use crate::chain::{Chain, Start};
use crate::range::{Host, Out, Reply, Sink};
use arrow_array::{ArrayRef, BinaryArray, Int64Array, RecordBatch, StringArray};
use fg_logic::ir::OpSpec;
use fg_model::ids::{Key, Pos};
use fg_model::record::ChainKind;
use fg_model::wire::{ActorCall, Init, Msg};
use fg_model::{Error, Result};
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::oneshot;

/// Unanswered calls per actor.
pub(crate) const CALLS: usize = 64;
/// Retained argument bytes per actor.
pub(crate) const BYTES: usize = 64 << 20;

type Answer = oneshot::Sender<Result<RecordBatch>>;

/// The call log and limits of one actor, across its restarts.
pub(crate) struct Session {
    resume: bool,
    seq: u64,
    /// Unanswered calls in order: seq, method, argument bytes, where the answer goes.
    pending: VecDeque<(u64, String, usize, Answer)>,
    bytes: usize,
    /// The last checkpoint, and the calls answered since it.
    state: Option<String>,
    since: Vec<(u64, String)>,
    generation: u64,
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
        Session { resume, seq: 0, pending, bytes: 0, state: None, since, generation: 0 }
    }

    /// The next call's log seq.
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Whether a call with `bytes` of arguments may be sent now.
    pub fn admit(&self, bytes: usize) -> bool {
        self.pending.len() < CALLS && (self.pending.is_empty() || self.bytes + bytes <= BYTES)
    }

    /// Records a sent call; its answer arrives on the receiver.
    pub fn send(&mut self, method: &str, bytes: usize) -> oneshot::Receiver<Result<RecordBatch>> {
        let (tx, rx) = oneshot::channel();
        self.pending.push_back((self.seq, method.to_owned(), bytes, tx));
        (self.seq, self.bytes) = (self.seq + 1, self.bytes + bytes);
        rx
    }

    /// Answers the oldest call.
    pub fn answered(&mut self, reply: Result<RecordBatch>) {
        let Some((seq, method, bytes, tx)) = self.pending.pop_front() else { return };
        self.bytes -= bytes;
        self.since.push((seq, method));
        drop(tx.send(reply));
    }

    /// The last answered call's reply was a checkpoint.
    pub fn checkpointed(&mut self, state: String) {
        (self.state, self.since) = (Some(state), vec![]);
    }

    /// An idle stop is allowed: nothing pending and nothing answered since the last checkpoint.
    pub fn idle_stop(&self) -> bool {
        self.pending.is_empty() && self.since.is_empty()
    }

    /// An explicit stop: with `resume=`, calls answered after the last checkpoint are named.
    pub fn stop(&self) -> std::result::Result<(), Vec<(u64, String)>> {
        match self.resume && !self.since.is_empty() {
            true => Err(self.since.clone()),
            false => Ok(()),
        }
    }

    /// The process died: every call in flight fails now, and the actor restarts.
    pub fn crashed(&mut self) -> Restart {
        for (seq, method, _, tx) in self.pending.drain(..) {
            drop(
                tx.send(Err(Error::Failed(format!("the actor's process died during call {seq} ({method})")))),
            );
        }
        (self.bytes, self.since, self.generation) = (0, vec![], self.generation + 1);
        Restart { generation: self.generation, resume: self.state.clone().filter(|_| self.resume) }
    }
}

/// One running actor: its session, its chain of checkpoints and its worker calls.
pub(crate) struct Actor {
    pub session: Session,
    op: OpSpec,
    /// The init arguments, one row: N-host's slot sends them as `Init` (with `__fg_resume` from
    /// `chain.state`) before the first call of each generation (request R9).
    pub init: RecordBatch,
    host: Arc<dyn Host>,
    chain: Chain,
    stream: Option<Arc<dyn Reply>>,
}

impl Actor {
    /// `start.call_key` is the init key; the session resumes from its last stored link.
    pub fn new(op: OpSpec, init: RecordBatch, resume: bool, host: Arc<dyn Host>, start: Start) -> Actor {
        let chain = Chain::open(op.op_key, ChainKind::Actor, 0, start);
        let mut session = Session::new(resume);
        session.state = chain.state.clone();
        Actor { session, op, init, host, chain, stream: None }
    }

    /// Runs the oldest pending call on the actor stream: logs it at `[block, seq]` and answers
    /// it. A `Checkpoint` after a reply belongs to that reply's call (worker R5: no terminator per
    /// call, so it is taken when it arrives). A dead process fails every pending call, and the
    /// next call opens a new generation from the last checkpoint.
    pub async fn next(&mut self, args: RecordBatch, sink: &mut dyn Sink) -> Result<()> {
        let Some((seq, method)) = self.session.pending.front().map(|p| (p.0, p.1.clone())) else {
            return Ok(());
        };
        let (mut reply, body) = (None, args.clone());
        let ran: Result<()> = async {
            if self.stream.is_none() {
                self.stream = Some(self.open().await?.into());
            }
            let stream = self.stream.clone().expect("an open actor stream");
            stream.send(Msg::ActorCall(ActorCall { seq, method: method.clone(), body })).await?;
            while reply.is_none() {
                match stream.recv().await? {
                    Some(Msg::Return(r)) => reply = Some(Ok(r.body)),
                    Some(Msg::Error { type_name, message, .. }) => {
                        reply = Some(Err(Error::Failed(format!("{type_name}: {message}"))))
                    }
                    Some(Msg::Checkpoint(c)) => self.checkpoint(&c.body, sink).await?,
                    Some(_) => {}
                    None => return Err(Error::Transient("the actor stream ended".into())),
                }
            }
            Ok(())
        }
        .await;
        let Some(reply) = reply.filter(|_| ran.is_ok()) else {
            self.stream = None;
            let restart = self.session.crashed();
            self.chain.state = restart.resume;
            return Ok(());
        };
        let error = reply.as_ref().err().map(|e| e.to_string());
        self.log(seq, &method, &args, reply.as_ref().ok(), error, sink).await?;
        self.session.answered(reply);
        Ok(())
    }

    /// The last answered call checkpointed: a link of the session's chain.
    async fn checkpoint(&mut self, body: &RecordBatch, sink: &mut dyn Sink) -> Result<()> {
        let hash = sink.blob(crate::range::state(body)?).await?;
        self.session.checkpointed(hash.clone());
        let closed = self.chain.close(Some(hash));
        sink.put(Out::Link(closed.link));
        Ok(())
    }

    /// Opens the actor stream of a new generation: `Init` with `__fg_resume` from the last
    /// checkpoint, seeded as the worker reseeded after it.
    async fn open(&self) -> Result<Box<dyn Reply>> {
        let body = crate::range::resumed(&self.init, &*self.host, self.chain.state.as_deref()).await?;
        let (instance, entry, seed) = (self.chain.call_key, self.op.entry.clone(), self.chain.seed());
        self.host.actor(Init { instance, entry, seed, body }).await
    }

    /// One log row at `[block, seq]`: method, and args and reply as Arrow IPC bytes.
    async fn log(
        &mut self,
        seq: u64,
        method: &str,
        args: &RecordBatch,
        reply: Option<&RecordBatch>,
        error: Option<String>,
        sink: &mut dyn Sink,
    ) -> Result<()> {
        let pos = Pos(vec![self.chain.block, seq as i64]);
        let text = |s: Option<String>| Arc::new(StringArray::from(vec![s])) as ArrayRef;
        let ipc = |b: Option<&RecordBatch>| b.map(crate::range::ipc).transpose();
        let bytes = |b: Option<Vec<u8>>| Arc::new(BinaryArray::from_opt_vec(vec![b.as_deref()])) as ArrayRef;
        let cols = [
            ("seq", Arc::new(Int64Array::from(vec![seq as i64])) as ArrayRef),
            ("method", text(Some(method.to_owned()))),
            ("args", bytes(ipc(Some(args))?)),
            ("reply", bytes(ipc(reply)?)),
            ("error", text(error)),
            ("_pos", Arc::new(Pos::to_arrow(&[pos]))),
        ];
        let loc = sink.rows(RecordBatch::try_from_iter(cols)?).await?;
        self.chain.wrote(loc);
        Ok(())
    }

    pub fn instance(&self) -> Key {
        self.chain.call_key
    }
}

#[cfg(test)]
#[path = "tests/actor.rs"]
mod tests;
