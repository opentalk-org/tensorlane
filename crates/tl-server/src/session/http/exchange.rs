//! One operation over HTTP: its upload, and its answer as it is made.
use super::{
    feed::{Feed, Feeds},
    parked::Holder,
    request::Body,
    rows::{self, Decoder},
};
use crate::session::{
    Budget,
    sql::{self, Item},
};
use arrow_ipc::writer::StreamWriter;
use futures::{Stream, StreamExt};
use hyper::body::Bytes;
use serde::Serialize;
use tl_api::{About, Fault, PlanSummary, Reply};
use tl_coord::QueryResult;
use tl_core::{Error, Result, invalid, runtime};
use tl_net::Payload;
use tokio::{
    sync::{Mutex, mpsc, watch},
    task::JoinHandle,
};

/// One chunk being written while the next is made.
pub(super) const CHUNKS: usize = 1;

/// The longest answer kept for a repeat.
const KEPT: usize = 64 << 10;

pub(crate) struct Exchange {
    turn: Mutex<Turn>,
    /// Later requests that resume a paused handler (`parked`).
    turns: Mutex<mpsc::Receiver<Turn>>,
    arrow: bool,
    /// Where an actor call receives its input, and from whom.
    feeds: (Feeds, Holder),
    /// Rows a node encoded, decoded only when the caller wants JSON.
    relayed: Mutex<Decoder>,
    /// The answer of a keyed change, held back until it is recorded.
    kept: Mutex<Option<Kept>>,
}

#[derive(Default)]
pub(crate) struct Kept {
    pub lines: String,
    /// The token this created. Its line holds the secret.
    pub token: Option<String>,
}

/// One request and its answer. Only a paused edit has more than one.
pub(super) struct Turn {
    pub rest: Bytes,
    pub body: Body,
    pub out: mpsc::Sender<Chunk>,
}

pub(super) enum Chunk {
    Bytes(Bytes),
    /// The answer ends here and the handler waits under this name.
    Parked(String),
}

#[derive(Serialize)]
enum Line<'a, T> {
    Plan(&'a PlanSummary),
    Grants(&'a T),
    Continue(&'a str),
    Failed(&'a Fault),
    /// `tl_api::Event`, for one operation that failed.
    Event {
        of: u32,
        reply: &'a Line<'a, T>,
    },
}

impl Exchange {
    pub(super) fn new(turn: Turn, arrow: bool, feeds: (Feeds, Holder)) -> (Self, mpsc::Sender<Turn>) {
        let (more, turns) = mpsc::channel(1);
        let turn = Mutex::new(turn);
        (
            Exchange {
                turn,
                turns: Mutex::new(turns),
                arrow,
                feeds,
                relayed: Default::default(),
                kept: Default::default(),
            },
            more,
        )
    }

    /// The next bytes of the upload, None at its end. An upload that was
    /// cut off is an error, never a short one.
    pub(crate) async fn upload(&self) -> Result<Option<Bytes>> {
        self.turn.lock().await.upload().await
    }

    /// One JSON value the caller sends while the handler runs. Waits for the
    /// caller's next request once this one is read.
    pub(crate) async fn step<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        self.step_until(std::future::pending()).await?.ok_or_else(gone)
    }

    /// As `step`, or None if `leave` resolves before the next request comes.
    /// The caller then starts again, since its request finds nobody waiting.
    pub(crate) async fn step_until<T: serde::de::DeserializeOwned>(
        &self,
        leave: impl Future<Output = ()>,
    ) -> Result<Option<T>> {
        let mut leave = std::pin::pin!(leave);
        let mut turn = self.turn.lock().await;
        loop {
            if let Some(step) = turn.line().await? {
                return Ok(Some(step));
            }
            let id = crate::identity::token()?;
            turn.out.send(Chunk::Parked(id)).await.map_err(|_| gone())?;
            let mut turns = self.turns.lock().await;
            let next = tokio::select! {
                biased;
                next = turns.recv() => Some(next.ok_or_else(gone)?),
                () = &mut leave => {
                    // Answer a request that came just now, and take no other.
                    turns.close();
                    turns.recv().await
                }
            };
            let Some(next) = next else { return Ok(None) };
            *turn = next;
        }
    }

    pub(crate) async fn grants(&self, parts: &impl Serialize) -> Result<()> {
        self.chunk(line(&Line::Grants(parts))?).await
    }

    pub(crate) async fn send(&self, reply: &Reply) -> Result<()> {
        // An Arrow answer is only rows; what comes before them has no place.
        if self.arrow {
            return Ok(());
        }
        let line = line(reply)?;
        let mut slot = self.kept.lock().await;
        if let Some(kept) = &mut *slot {
            kept.lines.push_str(std::str::from_utf8(&line).map_err(runtime)?);
            if let Reply::Token { token, .. } = reply {
                kept.token = Some(token.id.clone());
            }
            if kept.lines.len() <= KEPT {
                return Ok(());
            }
        }
        // Only a cleanup answers this much, and doing it again is harmless.
        let line = slot.take().map_or(line, |kept| kept.lines.into());
        drop(slot);
        self.chunk(line).await
    }

    /// Hold back every reply from here on.
    pub(crate) async fn keep(&self) {
        *self.kept.lock().await = Some(Kept::default());
    }

    /// None when the answer was too long to keep.
    pub(crate) async fn kept(&self) -> Option<Kept> {
        self.kept.lock().await.take()
    }

    pub(crate) async fn again(&self, lines: String) -> Result<()> {
        self.chunk(lines.into()).await
    }

    /// One of several watched operations failed. The others go on.
    pub(crate) async fn ended(&self, of: u32, fault: &Fault) -> Result<()> {
        self.chunk(line(&Line::Event { of, reply: &Line::<()>::Failed(fault) })?).await
    }

    /// A line only one kind of operation answers with.
    pub(crate) async fn event(&self, event: &impl Serialize) -> Result<()> {
        self.chunk(line(event)?).await
    }

    pub(crate) fn feed(&self) -> Result<(Feed, mpsc::Receiver<crate::session::actor::Fed>)> {
        self.feeds.0.open(self.feeds.1.clone())
    }

    pub(crate) async fn plan(&self, summary: &PlanSummary) -> Result<()> {
        self.chunk(line(&Line::<()>::Plan(summary))?).await
    }

    async fn chunk(&self, chunk: Bytes) -> Result<()> {
        let out = self.turn.lock().await.out.clone();
        out.send(Chunk::Bytes(chunk)).await.map_err(|_| gone())
    }

    pub(crate) async fn rows(&self, result: QueryResult, budget: Budget) -> Result<()> {
        let (out, arrow) = (self.turn.lock().await.out.clone(), self.arrow);
        let encode = move || {
            let send = |chunk: Vec<u8>| out.blocking_send(Chunk::Bytes(chunk.into())).map_err(|_| gone());
            if !arrow {
                return sql::drive(
                    result,
                    budget,
                    || out.closed(),
                    |item| match item {
                        Item::Schema(schema) => send(rows::columns(schema)?),
                        Item::Batch(batch) => {
                            rows::parts(&batch).try_for_each(|part| send(rows::rows(&part)?))
                        }
                        Item::End => Ok(()),
                    },
                );
            }
            let mut writer = None;
            sql::drive(
                result,
                budget,
                || out.closed(),
                |item| {
                    match item {
                        Item::Schema(schema) => {
                            writer = Some(StreamWriter::try_new(Vec::new(), schema).map_err(runtime)?);
                        }
                        Item::Batch(batch) => started(&mut writer)?.write(&batch).map_err(runtime)?,
                        Item::End => started(&mut writer)?.finish().map_err(runtime)?,
                    }
                    send(std::mem::take(started(&mut writer)?.get_mut()))
                },
            )
        };
        tokio::task::spawn_blocking(encode).await.map_err(|_| runtime("response encoding task failed"))?
    }

    pub(crate) async fn relay(&self, frame: Payload) -> Result<()> {
        let Payload::Bytes(data) = frame else { return Err(invalid("unexpected shared frame")) };
        let rows = data.slice(1..);
        if self.arrow {
            return self.chunk(rows).await;
        }
        let lines = self.relayed.lock().await.lines(rows)?;
        if lines.is_empty() { Ok(()) } else { self.chunk(lines.into()).await }
    }
}

impl Turn {
    /// The next line that is not blank.
    async fn line<T: serde::de::DeserializeOwned>(&mut self) -> Result<Option<T>> {
        const LINE: usize = 16 << 20;
        let mut line = Vec::new();
        loop {
            let ended = match self.upload().await? {
                Some(mut bytes) => {
                    let end = bytes.iter().position(|&b| b == b'\n');
                    if let Some(end) = end {
                        self.rest = bytes.split_off(end + 1);
                    }
                    line.extend_from_slice(&bytes);
                    if line.len() > LINE {
                        return Err(invalid("a step may hold at most 16 MiB of JSON"));
                    }
                    if end.is_none() {
                        continue;
                    }
                    false
                }
                None => true,
            };
            if !line.iter().all(u8::is_ascii_whitespace) {
                return serde_json::from_slice(&line)
                    .map(Some)
                    .map_err(|e| invalid(format!("invalid step: {e}")));
            }
            if ended {
                return Ok(None);
            }
            line.clear();
        }
    }

    async fn upload(&mut self) -> Result<Option<Bytes>> {
        if !self.rest.is_empty() {
            return Ok(Some(std::mem::take(&mut self.rest)));
        }
        self.body.next().await.transpose().map_err(|e| runtime(format!("interrupted upload: {e}")))
    }
}

fn started(writer: &mut Option<StreamWriter<Vec<u8>>>) -> Result<&mut StreamWriter<Vec<u8>>> {
    writer.as_mut().ok_or_else(|| runtime("rows came before their schema"))
}

fn gone() -> Error {
    runtime("the caller closed the request")
}

pub(super) fn failed(fault: &Fault) -> Result<Bytes> {
    line(&Line::<()>::Failed(fault))
}

pub(super) fn line(value: &impl Serialize) -> Result<Bytes> {
    let mut line = serde_json::to_vec(value).map_err(runtime)?;
    line.push(b'\n');
    Ok(line.into())
}

/// The running handler. A caller that goes away drops this, which stops the
/// handler, as closing a `tl` session does.
/// A change with an idempotency key goes on, so that its repeat has an answer.
pub(super) struct Running {
    handler: Option<JoinHandle<Result<()>>>,
    keyed: bool,
}

impl Running {
    pub(super) fn new(handler: JoinHandle<Result<()>>, keyed: bool) -> Self {
        Running { handler: Some(handler), keyed }
    }

    pub(super) fn finished(&self) -> bool {
        self.handler.as_ref().is_none_or(|handler| handler.is_finished())
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Some(handler) = self.handler.as_ref().filter(|_| !self.keyed) {
            handler.abort();
        }
    }
}

/// How an answer ends.
#[derive(Clone, Copy)]
pub(super) struct Ending {
    /// Rows as Arrow end with their own marker, JSON lines with `"Done"`.
    pub arrow: bool,
    /// The status is already sent, so even a first failure is a line.
    pub committed: bool,
    /// Follows changes, so it ends when the owner stops.
    pub endless: bool,
}

/// One request's answer in progress.
pub(super) struct Answer<P> {
    pub chunks: mpsc::Receiver<Chunk>,
    pub running: Running,
    pub ending: Ending,
    pub about: About,
    pub stop: watch::Receiver<()>,
    /// Keeps the handler for the caller's next request under this name.
    pub park: P,
}

impl<P: FnMut(String, Running) -> Result<()> + Send> Answer<P> {
    /// The answer's chunks, then `"Done"`, the failure or how to continue as
    /// its last line. An answer without one of these was cut off.
    pub(super) fn stream(self) -> impl Stream<Item = Result<Bytes>> + Send {
        futures::stream::unfold(Some(self), |state| async move {
            let mut state = state?;
            let (chunk, last) = match state.next().await {
                Ok(next) => next,
                Err(error) => (Err(error), true),
            };
            state.ending.committed = true;
            Some((chunk, (!last).then_some(state)))
        })
    }

    async fn next(&mut self) -> Result<(Result<Bytes>, bool)> {
        let chunk = tokio::select! {
            biased;
            chunk = self.chunks.recv() => chunk,
            // Cut without a last line: the caller resumes at the successor.
            _ = self.stop.changed(), if self.ending.endless => return Err(runtime("the owner is stopping")),
        };
        match chunk {
            Some(Chunk::Bytes(bytes)) => return Ok((Ok(bytes), false)),
            Some(Chunk::Parked(id)) => {
                let last = line(&Line::<()>::Continue(&id))?;
                (self.park)(id, Running { handler: self.running.handler.take(), keyed: self.running.keyed })?;
                return Ok((Ok(last), true));
            }
            None => {}
        }
        // Every chunk was sent, so only the result is left to say.
        let stopped = || runtime("the operation stopped unexpectedly");
        let last = match self.running.handler.as_mut().ok_or_else(stopped)?.await.map_err(|_| stopped())? {
            Ok(()) if self.ending.arrow => Ok(Bytes::new()),
            Ok(()) => Ok(Bytes::from_static(b"\"Done\"\n")),
            Err(error) if self.ending.committed && !self.ending.arrow => {
                failed(&Fault::new(&error, std::mem::take(&mut self.about)))
            }
            Err(error) => Err(error),
        };
        Ok((last, true))
    }
}
