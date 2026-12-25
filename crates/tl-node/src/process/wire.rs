//! A control record and sealed input, followed by provisional output and one
//! terminal. Do not admit a trailing frame as a later invocation's result.
mod frame;
mod peer;
mod replay;
use super::{
    ipc, output,
    stage::{Process, Stage, pair},
};
use crate::assigned::activity;
use peer::Peer;
pub(super) use peer::{Session, eof};
pub(super) use replay::Replay;
use serde::Serialize;
use std::sync::Arc;
use tl_core::{Map, Result, runtime};
use tl_exec::{CheckedOutput, Output};
use tl_graph::{NodeId, OpKind, OpNode, PortId, Schema, TuneHints};
use tl_net::Sealed;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::Semaphore,
    time::{Duration, Instant, timeout},
};

pub(super) const CONTROL: usize = 16 << 20;

#[derive(Serialize)]
struct Request<'a> {
    id: &'a NodeId,
    kind: std::borrow::Cow<'a, OpKind>,
    outputs: &'a Map<PortId, Schema>,
    hints: &'a TuneHints,
    #[serde(skip_serializing_if = "<[tl_graph::ActorId]>::is_empty")]
    actors: &'a [tl_graph::ActorId],
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    resume: bool,
}

pub(super) struct Control {
    confidential: bool,
    bytes: Vec<u8>,
}

fn request<'a>(op: &'a OpNode, confidential: &mut bool) -> Result<Request<'a>> {
    use std::borrow::Cow;
    let injected = super::secret::inject(op)?;
    *confidential |= injected.is_some();
    Ok(Request {
        id: &op.id,
        kind: injected.map_or(Cow::Borrowed(&op.kind), Cow::Owned),
        outputs: &op.outputs,
        hints: &op.hints,
        actors: &op.actors,
        resume: op.actor_parent().is_some() || (!op.actors.is_empty() && op.hints.contains_key("retries")),
    })
}

// Charge each resident interpreter to this lease. All processes
// share one control buffer, frame budget and retained journal budget.
const JOURNALS: usize = 64 << 20;

pub(super) fn control(op: &OpNode, limit: usize) -> Result<(Control, usize)> {
    let mut confidential = false;
    let mut buffer = ipc::Limited { out: Vec::new(), remaining: limit.min(CONTROL) };
    let req = request(op, &mut confidential)?;
    serde_json::to_writer(&mut buffer, &req).map_err(runtime)?;
    let bytes = buffer.out;
    let limit = limit
        .checked_sub(bytes.len())
        .filter(|&n| n > 0)
        .ok_or_else(|| runtime("no capacity for worker frames"))?;
    Ok((Control { confidential, bytes }, limit))
}

pub(super) async fn read(socket: &mut (impl AsyncRead + Unpin), limit: usize) -> Result<Vec<u8>> {
    let len = socket.read_u32().await.map_err(runtime)? as usize;
    if len == 0 || len > limit {
        return Err(runtime("invalid worker control size"));
    }
    let mut bytes = vec![0; len];
    socket.read_exact(&mut bytes).await.map_err(runtime)?;
    Ok(bytes)
}

pub(super) struct Turn<'a, 'job> {
    pub compute_ns: &'a mut Option<u64>,
    pub retryable: bool,
    /// The last attempt ended at its deadline rather than with a reply.
    /// Set at the deadline. True if the call can start over: it had returned
    /// nothing, or the next attempt can repeat and verify what it returned.
    pub timed_out: Option<bool>,
    /// Attempts the same rows already used in an earlier call.
    pub spent: u32,
    pub replay: Replay,
    pub blobs: Option<&'a mut tl_pack::WorkerBlobs<'job>>,
    pub writable: bool,
    pub control: &'a Control,
    pub op: &'a OpNode,
    pub input: Sealed,
    pub previous: Option<Vec<u8>>,
    pub cursors: tl_exec::Cursors,
    pub credit: &'a Arc<Semaphore>,
    pub limit: usize,
}

impl Turn<'_, '_> {
    async fn attempt(
        &mut self,
        stage: &Stage,
        active: &mut Option<Session>,
        sink: &mut CheckedOutput<'_, impl Output>,
        timeout: Option<Duration>,
    ) -> Result<()> {
        let Some(session) = active else {
            let mut peer = Peer::open(stage, &self.control.bytes, false, None).await?;
            if let Err(error) =
                self.exchange(&mut peer.socket, sink, None, (stage, &peer.child), timeout).await
            {
                peer.child.failed().await?;
                return Err(error);
            }
            return peer.child.finish().await;
        };
        let prior = self
            .previous
            .take()
            .or_else(|| (!self.op.actors.is_empty() && self.op.hints.contains_key("retries")).then(Vec::new));
        let Session { peer: kept, journals, retained } = session;
        // The state an actor had before this call, if it is known here.
        let restart = kept.is_none().then(|| prior.clone()).flatten();
        let peer = match &mut *kept {
            Some(kept) => kept,
            empty => empty.insert(Peer::open(stage, &self.control.bytes, true, prior).await?),
        };
        let (mut socket, endpoint) = pair()?;
        tl_net::send_socket(&peer.socket, &endpoint).await.map_err(runtime)?;
        drop(endpoint);
        let journal =
            self.op.actors.first().map(|actor| (journals.entry(actor.clone()).or_default(), retained));
        let result = self.exchange(&mut socket, sink, journal, (stage, &peer.child), timeout).await;
        if result.is_err() && self.op.actors.is_empty() {
            peer.child.failed().await?;
        }
        if result.is_err() && !self.op.actors.is_empty() {
            self.expired(kept, journals, restart).await?;
        }
        result
    }

    async fn exchange(
        &mut self,
        socket: &mut UnixStream,
        sink: &mut CheckedOutput<'_, impl Output>,
        mut journal: Option<(&mut super::actor::Journal, &mut usize)>,
        roots: (&Stage, &Process),
        mut budget: Option<Duration>,
    ) -> Result<()> {
        let mount = roots.1.mount.as_ref();
        if let Some(mount) = mount {
            mount.reset()?;
        }
        activity::transfer(self.input.send(socket)).await.map_err(runtime)?;
        let streaming =
            self.cursors.slots().len() > 0 || self.blobs.is_some() || !self.replay.slots.is_empty();
        if !streaming {
            socket.shutdown().await.map_err(runtime)?;
        }
        self.timed_out = None;
        let actor = journal.is_some();
        let tagged = !actor && sink.completion_order() && sink.missing().is_some();
        let mut pristine = true;
        loop {
            // Exclude backpressure and input waits from the worker deadline.
            let reply = super::mount::receive(socket, mount, self.blobs.as_deref_mut());
            let received = if let Some(left) = &mut budget {
                let started = Instant::now();
                let tag = timeout(*left, reply).await.map_err(|_| {
                    // A deadline is an ordinary failed attempt. Before any
                    // result its rows are recorded like any raised error.
                    // Later, the next attempt must repeat what was emitted.
                    // A stalled call has not told which inputs it consumed,
                    // but the next one starts from the first again.
                    if !pristine && self.replay.complete() {
                        self.replay.record(sink);
                    }
                    self.retryable = !actor && (pristine || self.replay.enabled);
                    // Once an actor's new state is in the journal the call is done.
                    let pending = actor == journal.is_some();
                    self.timed_out = Some(pristine || self.replay.enabled && pending);
                    let message = "worker call timed out, external effects may require reconciliation";
                    // A tagged concurrent map knows each returned row, and an
                    // actor call is restored or failed as a whole by `attempt`.
                    if pristine || tagged || actor {
                        tl_core::Error::Call(message.into())
                    } else {
                        runtime(message)
                    }
                })??;
                *left = left.saturating_sub(started.elapsed());
                tag
            } else {
                reply.await?
            };
            let first = std::mem::take(&mut pristine);
            if self.replay.reported && !matches!(received.0, b'A' | b'D' | b'E') {
                return Err(runtime("expected a terminal after consumed positions"));
            }
            match received {
                (b'F', Some(file)) if !actor || journal.is_some() => self.frame(file, sink).await?,
                (tag @ (b'R' | b'M' | b'W' | b'P' | b'T'), None)
                    if matches!(tag, b'R' | b'M') || self.writable =>
                {
                    // Stored content never changes, and a repeated upload of
                    // the same content is the same blob.
                    pristine = first;
                    let blobs = self.blobs.as_mut().ok_or_else(|| runtime("missing blob assignment"))?;
                    activity::blob(super::blob::serve(blobs, socket, tag, self.limit, roots)).await?;
                }
                (b'I', None) if streaming => self.page(socket).await?,
                (b'K', None) => self.replay.report(&read(socket, CONTROL.min(self.limit)).await?)?,
                (b'J', None) => {
                    let (log, retained) =
                        journal.take().ok_or_else(|| runtime("unexpected actor journal"))?;
                    let bytes = read(socket, self.limit.min(CONTROL).min(JOURNALS - *retained)).await?;
                    *retained -= log.len();
                    log.append(bytes, sink.scopes())?;
                    *retained += log.len();
                }
                (tag @ (b'E' | b'U'), None) => {
                    let message = read(socket, self.limit.min(32768)).await?;
                    let text = if self.control.confidential {
                        "worker call with secret failed"
                    } else {
                        std::str::from_utf8(&message).map_err(runtime)?
                    };
                    if self.replay.complete() {
                        self.replay.record(sink);
                    }
                    self.retryable = !actor && (first || self.replay.enabled);
                    return Err(if !actor && first && tag == b'U' {
                        tl_core::Error::Call(text.into())
                    } else {
                        runtime(text)
                    });
                }
                (b'A', None)
                    if journal.is_some() && self.op.hints.contains_key("retries") && sink.single_call() =>
                {
                    let before = read(socket, CONTROL.min(self.limit)).await?;
                    let message = read(socket, self.limit.min(32768)).await?;
                    if self.replay.complete() {
                        self.replay.record(sink);
                    }
                    // Rows this call has emitted are compared with the next
                    // attempt's, like those of a function.
                    self.previous = Some(before);
                    self.retryable = first || self.replay.enabled;
                    return Err(runtime(if self.control.confidential {
                        "worker call with secret failed"
                    } else {
                        std::str::from_utf8(&message).map_err(runtime)?
                    }));
                }
                (b'H', None) if !self.control.confidential => {
                    let bytes = read(socket, self.limit.min(65536)).await?;
                    output::failure(&bytes, sink)?;
                    if streaming {
                        socket.shutdown().await.map_err(runtime)?;
                    }
                    return eof(socket).await;
                }
                (b'D', None) => {
                    if self.replay.reported && self.replay.shorter() {
                        return Err(runtime("invalid consumed iterator position"));
                    }
                    if !self.replay.complete() {
                        return Err(runtime("incomplete worker replay"));
                    }
                    if journal.is_some() {
                        return Err(runtime("missing actor journal"));
                    }

                    let bytes = read(socket, self.limit.min(CONTROL)).await?;
                    *self.compute_ns = output::finish(&bytes, sink.scopes(), sink.rows())?;
                    if streaming {
                        socket.shutdown().await.map_err(runtime)?;
                    }
                    return eof(socket).await;
                }
                _ => return Err(runtime("unexpected worker response")),
            }
        }
    }
}
