//! Actor sessions (core-model §5 "Actors", contract/actors.md).

use crate::chain::{Chain, Start};
use crate::range::{Host, Out, Reply, Sink};
use crate::ranks::{answer, raised};
use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, Int64Array, RecordBatch, StringArray, StructArray};
use fg_logic::{ir::OpSpec, keys::row_stamp};
use fg_model::formats::Loc;
use fg_model::ids::Pos;
use fg_model::record::{ChainKind, ChainStatus};
use fg_model::wire::{ActorCall, Init, Msg};
use fg_model::{Error, Result};
use futures::FutureExt;
use lance::deps::datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::oneshot;

pub(crate) const CALLS: usize = 64;
#[cfg_attr(not(test), expect(dead_code, reason = "admission waits on the route queue (N-host R12)"))]
pub(crate) const BYTES: usize = 64 << 20;

type Answer = oneshot::Sender<Result<RecordBatch>>;
type Answered = oneshot::Receiver<Result<RecordBatch>>;
type Tried = (Result<RecordBatch>, Option<RecordBatch>, u32);
type Taken = (RecordBatch, Answered, oneshot::Sender<Msg>);
pub(crate) type Asks = tokio::sync::mpsc::Receiver<(ActorCall, oneshot::Sender<Msg>)>;

pub(crate) struct Session {
    resume: bool,
    seq: u64,
    pending: VecDeque<(u64, usize, String, usize, Answer)>,
    bytes: usize,
    state: Option<String>,
    since: Vec<(u64, String)>,
    generation: u64,
    sent: usize,
}

#[derive(Debug, PartialEq)]
pub(crate) struct Restart {
    pub generation: u64,
    pub resume: Option<String>,
}

impl Session {
    pub fn new(resume: bool) -> Session {
        let (pending, since) = (VecDeque::new(), vec![]);
        Session { resume, seq: 0, pending, bytes: 0, state: None, since, generation: 0, sent: 0 }
    }

    #[cfg_attr(not(test), expect(dead_code, reason = "read by tests only"))]
    pub fn seq(&self) -> u64 {
        self.seq
    }

    #[cfg_attr(not(test), expect(dead_code, reason = "admission waits on the route queue (N-host R12)"))]
    pub fn admit(&self, bytes: usize) -> bool {
        self.pending.len() < CALLS && (self.pending.is_empty() || self.bytes + bytes <= BYTES)
    }

    pub fn send(&mut self, method: &str, bytes: usize, rows: usize) -> Answered {
        let (tx, rx) = oneshot::channel();
        self.pending.push_back((self.seq, rows, method.to_owned(), bytes, tx));
        (self.seq, self.bytes) = (self.seq + rows as u64, self.bytes + bytes);
        rx
    }

    pub fn answered(&mut self, reply: Result<RecordBatch>) {
        let Some((seq, rows, method, bytes, tx)) = self.pending.pop_front() else { return };
        (self.bytes, self.sent) = (self.bytes - bytes, self.sent.saturating_sub(1));
        if self.resume {
            self.since.extend((seq..seq + rows as u64).map(|s| (s, method.clone())));
        }
        drop(tx.send(reply));
    }

    pub fn checkpointed(&mut self, state: String) {
        (self.state, self.since) = (Some(state), vec![]);
    }

    pub fn cancel(&mut self) {
        self.fail("the job was cancelled");
    }

    pub(crate) fn fail(&mut self, why: &str) {
        for (seq, _, method, _, tx) in self.pending.drain(..) {
            drop(tx.send(Err(Error::Failed(format!("{why} during call {seq} ({method})")))));
        }
        (self.bytes, self.sent) = (0, 0);
    }

    #[cfg_attr(not(test), expect(dead_code, reason = "idle stops wait on the lease idle timer (N-host R12)"))]
    pub fn idle_stop(&self) -> bool {
        self.pending.is_empty() && self.since.is_empty()
    }

    #[cfg_attr(not(test), expect(dead_code, reason = "Actor.stop waits on its route (N-host R12)"))]
    pub fn stop(&self) -> std::result::Result<(), Vec<(u64, String)>> {
        (self.resume && !self.since.is_empty()).then(|| self.since.clone()).map_or(Ok(()), Err)
    }

    pub fn crashed(&mut self) -> Restart {
        self.fail("the actor's process died");
        (self.since, self.generation) = (vec![], self.generation + 1);
        Restart { generation: self.generation, resume: self.state.clone().filter(|_| self.resume) }
    }
}
type PendingLog = (u64, String, RecordBatch, Option<RecordBatch>, Option<String>);
pub(crate) struct Actor {
    pub session: Session,
    op: OpSpec,
    pub init: RecordBatch,
    host: Arc<dyn Host>,
    chain: Chain,
    pub(crate) stream: Option<Arc<dyn Reply>>,
    logs: Vec<PendingLog>,
}

impl Actor {
    pub fn new(op: OpSpec, init: RecordBatch, resume: bool, host: Arc<dyn Host>, start: Start) -> Actor {
        let (chain, mut session) = (Chain::open(op.op_key, ChainKind::Actor, 0, start), Session::new(resume));
        session.state = chain.state.clone();
        Actor { session, op, init, host, chain, stream: None, logs: vec![] }
    }

    pub async fn next(&mut self, args: Vec<RecordBatch>, sink: &mut dyn Sink) -> Result<bool> {
        let Some((seq, n, method)) = self.session.pending.front().map(|p| (p.0, p.1, p.2.clone())) else {
            return Ok(false);
        };
        let (started, first) = (crate::records::micros(), args[0].clone());
        let mut logs = (std::mem::take(&mut self.logs), None, self.chain.block, self.chain.call_key);
        let tried = flushing(self.attempt(args), sink, &mut logs).await?;
        self.logs = logs.0;
        logs.1.into_iter().for_each(|loc| self.chain.wrote(loc));
        let Ok((reply, state, attempt)) = tried else { return Ok((self.crashed(), false).1) };
        let reply = match reply {
            Ok(reply) => Ok(sink.landed(reply).await?),
            Err(e) => Err(e),
        };
        let (key, at, ok) = (self.chain.call_key, (started, crate::records::micros()), reply.is_ok());
        let call = crate::records::CallRecord { key, attempt, rows: (n, n), at, ok, stats: None, cached: 0 };
        let calls = crate::records::calls(&self.op, &crate::records::CallArgs::of(&[]), &[call])?;
        calls.into_iter().for_each(|c| sink.put(Out::Calls(c)));
        let (ok_r, err_r) = (reply.as_ref().ok().cloned(), reply.as_ref().err().map(ToString::to_string));
        self.logs.push((seq, method, first, ok_r, err_r));
        self.session.answered(reply);
        if let Some(state) = &state {
            self.checkpoint(state, sink).await?;
        }
        Ok(state.is_some())
    }

    async fn attempt(&mut self, args: Vec<RecordBatch>) -> Result<Tried> {
        let timeout = self.op.exec.timeout_ms.map(std::time::Duration::from_millis);
        let mut attempts = 1;
        loop {
            if self.stream.is_none() {
                self.stream = Some(self.open().await?.into());
            }
            let stream = self.stream.clone().expect("an open actor stream");
            let unsent = self.session.pending.iter().zip(&args).skip(self.session.sent);
            let calls: Vec<_> =
                unsent.map(|(p, b)| ActorCall { seq: p.0, method: p.2.clone(), body: b.clone() }).collect();
            for call in calls {
                stream.send(Msg::ActorCall(call)).await?;
                self.session.sent += 1;
            }
            let (mut reply, mut state) = (None, None);
            let mut deadline = timeout.map(|t| tokio::time::Instant::now() + t);
            loop {
                let got = match (timeout, deadline) {
                    (Some(t), Some(until)) => match tokio::time::timeout_at(until, stream.recv()).await {
                        Ok(msg) => msg?,
                        Err(_) => {
                            stream.abandon();
                            (self.stream, self.session.sent) = (None, 0);
                            if attempts < self.op.exec.retries.max(1) {
                                attempts += 1;
                                break;
                            }
                            let msg = format!("TimeoutError\nthe call ran over its timeout of {t:?}\n");
                            return Ok((Err(Error::Failed(msg)), None, attempts));
                        }
                    },
                    _ => stream.recv().await?,
                };
                match got {
                    Some(Msg::Return(r)) => reply = Some(r.body),
                    Some(Msg::Stats(_)) => match reply.take() {
                        Some(reply) => return Ok((Ok(reply), state, attempts)),
                        None => {
                            (attempts, state) = (attempts + 1, None);
                            deadline = timeout.map(|t| tokio::time::Instant::now() + t);
                        }
                    },
                    Some(Msg::Error { type_name, message, traceback }) => {
                        return Ok((
                            Err(Error::Failed(format!("{type_name}\n{message}\n{traceback}"))),
                            None,
                            attempts,
                        ));
                    }
                    Some(Msg::Checkpoint(c)) => state = Some(c.body),
                    Some(_) => {}
                    None => return Err(Error::Transient("the actor stream ended".into())),
                }
            }
        }
    }

    async fn checkpoint(&mut self, body: &RecordBatch, sink: &mut dyn Sink) -> Result<()> {
        self.write_logs(sink).await?;
        let state = sink.blob(crate::range::state(body)?).await?;
        self.session.checkpointed(state.0.clone());
        let closed = self.chain.close(Some(state));
        sink.put(Out::Link(closed.link));
        sink.put(Out::Chain(self.chain.record(ChainStatus::Open)));
        Ok(())
    }

    pub(crate) async fn open(&self) -> Result<Box<dyn Reply>> {
        let body = crate::range::resumed(&self.init, &*self.host, self.chain.state.as_deref()).await?;
        let (instance, entry, seed) = (self.chain.call_key, self.op.entry.clone(), self.chain.seed());
        self.host.actor(Init { instance, entry, seed, body, bundle: None }).await
    }

    async fn write_logs(&mut self, sink: &mut dyn Sink) -> Result<()> {
        let (block, key) = (self.chain.block, self.chain.call_key);
        write(&mut self.logs, (block, key), sink).await?.into_iter().for_each(|loc| self.chain.wrote(loc));
        Ok(())
    }

    pub async fn serve(&mut self, mut asks: Asks, sink: &mut dyn Sink) -> Result<()> {
        let mut queue = VecDeque::new();
        loop {
            let mut raw = vec![];
            if queue.is_empty() {
                let broken = crate::ranks::broken(self.stream.clone());
                tokio::select! {
                    ask = asks.recv() => match ask {
                        Some(ask) => raw.push(ask),
                        None => break,
                    },
                    () = broken => {
                        self.crashed();
                        self.stream = Some(self.open().await?.into());
                        continue;
                    }
                    () = sink.due() => {
                        self.write_logs(sink).await?;
                        sink.flush().await?;
                        continue;
                    }
                }
            } else if self.logs.len() >= 32 || sink.due().now_or_never().is_some() {
                self.write_logs(sink).await?;
                sink.flush().await?;
            }
            while let Ok(ask) = asks.try_recv() {
                raw.push(ask);
            }
            self.enqueue(raw, &mut queue)?;
            let (generation, args) = (self.session.generation, queue.iter().map(|q| q.0.clone()).collect());
            if self.next(args, sink).await? {
                sink.commit().await?;
            }
            if self.session.generation != generation {
                let mut more = vec![];
                while let Ok(ask) = asks.try_recv() {
                    more.push(ask);
                }
                self.enqueue(more, &mut queue)?;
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

    fn enqueue(
        &mut self,
        raw: Vec<(ActorCall, oneshot::Sender<Msg>)>,
        queue: &mut VecDeque<Taken>,
    ) -> Result<()> {
        if self.session.resume || raw.len() <= 1 {
            raw.into_iter().for_each(|a| queue.push_back(self.take(a)));
            return Ok(());
        }
        let mut it = raw.into_iter().peekable();
        while let Some((first, tx0)) = it.next() {
            let (method, schema) = (first.method.clone(), first.body.schema());
            let (mut bodies, mut txs) = (vec![first.body], vec![(0usize, tx0)]);
            txs[0].0 = bodies[0].num_rows();
            while bodies.len() < 256
                && it.peek().is_some_and(|(c, _)| c.method == method && c.body.schema() == schema)
            {
                let (c, tx) = it.next().unwrap();
                txs.push((c.body.num_rows(), tx));
                bodies.push(c.body);
            }
            if txs.len() == 1 {
                let call = ActorCall { seq: first.seq, method, body: bodies.pop().unwrap() };
                queue.push_back(self.take((call, txs.pop().unwrap().1)));
                continue;
            }
            let body = lance::deps::datafusion::arrow::compute::concat_batches(&schema, &bodies)?;
            let (fan_tx, fan_rx) = oneshot::channel();
            tokio::spawn(crate::ranks::fanout_actor(fan_rx, txs));
            queue.push_back(self.take((ActorCall { seq: first.seq, method, body }, fan_tx)));
        }
        Ok(())
    }

    fn take(&mut self, (call, tx): (ActorCall, oneshot::Sender<Msg>)) -> Taken {
        let (bytes, rows) = (call.body.get_array_memory_size(), call.body.num_rows().max(1));
        (call.body, self.session.send(&call.method, bytes, rows), tx)
    }

    fn crashed(&mut self) {
        (self.stream, self.chain.state) = (None, self.session.crashed().resume);
    }

    pub fn cancel(&mut self) {
        self.stream = None;
        self.session.cancel();
    }
}

async fn flushing<T>(
    call: impl Future<Output = T>,
    sink: &mut dyn Sink,
    logs: &mut (Vec<PendingLog>, Option<Loc>, i64, fg_model::ids::Key),
) -> Result<T> {
    tokio::pin!(call);
    loop {
        tokio::select! {
            out = &mut call => return Ok(out),
            () = sink.due() => {
                if let Some(loc) = write(&mut logs.0, (logs.2, logs.3), sink).await? {
                    logs.1 = Some(loc);
                }
                sink.flush().await?
            }
        }
    }
}

fn format_log(
    (block, key): (i64, fg_model::ids::Key),
    (seq, method, args, reply, error): PendingLog,
) -> Result<RecordBatch> {
    let n = args.num_rows().max(1);
    let seqs: Vec<u64> = (seq..seq + n as u64).collect();
    let text = |v: Vec<Option<String>>| Arc::new(StringArray::from(v)) as ArrayRef;
    let shown = |a: Option<ArrayRef>| -> Result<Vec<Option<String>>> {
        let Some(a) = a.filter(|a| !a.is_empty()) else { return Ok(vec![None; n]) };
        let f = ArrayFormatter::try_new(&a, &FormatOptions::default())?;
        Ok((0..n).map(|i| Some(f.value(i).to_string())).collect())
    };
    let pos: Vec<Pos> = seqs.iter().map(|&q| Pos(vec![block, q as i64])).collect();
    let stamps = seqs.iter().map(|&q| row_stamp(block, q).0);
    let cols = [
        ("_id", text(seqs.iter().map(|q| Some(format!("{key}/{block}.{q}"))).collect())),
        ("seq", Arc::new(Int64Array::from_iter_values(seqs.iter().map(|&q| q as i64))) as ArrayRef),
        ("method", text(vec![Some(method); n])),
        ("args", text(shown(Some(Arc::new(StructArray::from(args)) as ArrayRef))?)),
        ("reply", text(shown(reply.as_ref().and_then(|r| r.columns().first().cloned()))?)),
        ("error", text(raised(reply.as_ref()).unwrap_or(vec![error; n]))),
        ("_pos", Arc::new(Pos::to_arrow(&pos))),
        ("__fg_h", Arc::new(FixedSizeBinaryArray::try_from_iter(stamps)?)),
    ];
    Ok(RecordBatch::try_from_iter_with_nullable(cols.map(|(n, a)| (n, a, true)))?)
}

async fn write(
    logs: &mut Vec<PendingLog>,
    at: (i64, fg_model::ids::Key),
    sink: &mut dyn Sink,
) -> Result<Option<Loc>> {
    if logs.is_empty() {
        return Ok(None);
    }
    let batches: Vec<RecordBatch> = logs.drain(..).map(|e| format_log(at, e)).collect::<Result<_>>()?;
    let batch = lance::deps::datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches)?;
    Ok(Some(sink.rows(batch).await?))
}

#[cfg(test)]
#[path = "tests/actor.rs"]
mod tests;
