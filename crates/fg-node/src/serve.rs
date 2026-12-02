//! The data endpoint (contracts §2.2): peers dial it for `edge/`, `blob/`, `actor/` and `rpc/`.
//! An `edge/<writer>/<table>/<follower>` stream starts with `Push` and carries the writer's
//! `Rows`, `Void` and `Mark`s into the follower gen's live input (O-D5). A `blob/<n>` stream
//! answers a `BlobGet` that names its pack location (`at`, O-D3) with `BlobInfo` and the range's
//! bytes as `Batch [data: binary]` pieces, then `Mark::End`. An `actor/<name>/<seq>/<ticket>`
//! stream carries a client's `ActorCall`s to the actor this node hosts, when the ticket is the one
//! its lease names (`Region.session`), and its replies back. Any other stream gets one `Failed`.

use crate::Node;
use crate::host::Host;
use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, BinaryArray, RecordBatch};
use fg_link::{Link, Listener, Stream};
use fg_model::formats::blob_span;
use fg_model::ids::{GenId, TableId};
use fg_model::wire::{ActorCall, BlobGet, BlobInfo, Ended, Mark, Msg, Outcome};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use lance::deps::datafusion::arrow::buffer::{Buffer, OffsetBuffer};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

/// Bytes per `Batch` of a blob range.
const PIECE: u64 = 4 << 20;
/// How long a client's actor call waits for its lease to host the actor.
const HOSTING: std::time::Duration = std::time::Duration::from_secs(30);

/// Accepts peer links until the listener fails.
pub(crate) async fn serve(node: Arc<Node>, host: Arc<Host>, peers: Listener) -> Result<()> {
    loop {
        let link = peers.accept().await?;
        tokio::spawn(peer(node.clone(), host.clone(), link));
    }
}

async fn peer(node: Arc<Node>, host: Arc<Host>, link: Link) {
    while let Some(stream) = link.accept().await {
        let (node, host) = (node.clone(), host.clone());
        tokio::spawn(async move {
            let answer = match stream.name().split('/').next() {
                Some("edge") => edge(&host, &stream).await,
                Some("blob") => blob(&node, &stream).await,
                Some("actor") => actor(&host.actors, &stream).await,
                _ => Err(Error::NotFound(format!("stream {}: this node does not serve it", stream.name()))),
            };
            match answer {
                Ok(()) => stream.close().await,
                Err(e) => drop(stream.send(Msg::Failed(e.failure())).await),
            }
        });
    }
}

/// The writer gen, table and follower gen of an `edge/<writer>/<table>/<follower>` stream.
fn gens(name: &str) -> Result<(GenId, TableId, GenId)> {
    let parts: Vec<&str> = name.split('/').collect();
    let id = |g: &str| g.parse().map_err(|_| bad(name));
    match parts[..] {
        ["edge", writer, table, follower] => {
            Ok((GenId(id(writer)?), TableId(id(table)?), GenId(id(follower)?)))
        }
        _ => Err(bad(name)),
    }
}

fn bad(name: &str) -> Error {
    Error::Invalid(format!("stream {name}: expected edge/<writer gen>/<table>/<follower gen>"))
}

/// Forwards one writer's pushes into the follower gen's input, each tagged with the writer:
/// `Advanced([])` first (the edge is open here), then its events; a close ends it, a break fails it.
async fn edge(host: &Host, stream: &Stream) -> Result<()> {
    let (writer, table, generation) = gens(stream.name())?;
    let Some(Msg::Push(_)) = stream.recv().await? else {
        return Err(Error::Invalid(format!("stream {}: the first message is not Push", stream.name())));
    };
    // Its gen may start after its writer's (a rank's after its dealer's): it waits, up to `HOSTING`.
    let (mut started, deadline) = (host.started.subscribe(), tokio::time::Instant::now() + HOSTING);
    let input = loop {
        if let Some(input) = host.gens.lock().unwrap().get(&generation).cloned().flatten() {
            break input;
        }
        if tokio::time::timeout_at(deadline, started.changed()).await.is_err() {
            return Err(Error::NotFound(format!("generation {} reads no live input here", generation.0)));
        }
    };
    let opened = Msg::Mark(Mark::Advanced(fg_model::ids::Pos(vec![])));
    if input.send((writer, Some(table), opened, None)).await.is_err() {
        return Ok(()); // the gen ended or was fenced; the writer's rows are moot
    }
    let events = async || -> Result<()> {
        while let Some((msg, owed)) = stream.recv_owed().await? {
            if !matches!(msg, Msg::Rows { .. } | Msg::Void(_) | Msg::Mark(_)) {
                return Err(Error::Invalid(format!("stream {}: not an edge event", stream.name())));
            }
            if input.send((writer, Some(table), msg, Some(owed))).await.is_err() {
                break;
            }
        }
        Ok(())
    };
    let done = events().await;
    // A broken edge is no end: its rows are lost here (`inbox::Writers::take` fails the lease).
    let outcome = done.as_ref().map_err(|e| Outcome::Failed(e.failure())).err();
    let end = outcome.map_or(Msg::Mark(Mark::End), |outcome| {
        Msg::Ended(Ended { generation: writer, last: vec![], outcome })
    });
    drop(input.send((writer, Some(table), end, None)).await);
    done
}

/// A lease's live input: each event with its writer gen and the table it writes.
pub(crate) type LiveTx = tokio::sync::mpsc::Sender<crate::feed::inbox::Tagged>;

/// The coordinator's word on writer `w` of the live input: granted after the lease (`Push`) or
/// released (`Ended`); the live merge waits for the one and ends an unopened edge on the other.
pub(crate) async fn tell(live: &Option<LiveTx>, (w, table): (GenId, Option<TableId>), m: Msg) {
    if let Some(live) = live {
        drop(live.send((w, table, m, None)).await);
    }
}

/// Serves `BlobGet`s until the peer closes the stream.
async fn blob(node: &Node, stream: &Stream) -> Result<()> {
    while let Some(msg) = stream.recv().await? {
        let Msg::BlobGet(get) = msg else {
            return Err(Error::Invalid("blob streams take BlobGet".into()));
        };
        send_blob(&node.store, stream, get).await?;
    }
    Ok(())
}

/// Blobs a call's worker put (`BlobPut`), by content hash, until the cell run naming them is
/// published (`Publisher::put_blobs`).
pub(crate) type Puts = Arc<Mutex<std::collections::HashMap<String, Vec<u8>>>>;

/// The next message of a call's worker after the blob requests it sends first: a `BlobGet` is
/// answered from the store (`Failed` when the blob cannot be read, which the worker raises), and
/// a `BlobPut`'s pieces are kept in `puts` under their BLAKE3 hash.
pub(crate) async fn past_blobs(stream: &Stream, blobs: Option<&(Store, Puts)>) -> Result<Option<Msg>> {
    loop {
        match (stream.recv().await?, blobs) {
            (Some(Msg::BlobGet(get)), Some((store, _))) => {
                if let Err(e) = send_blob(store, stream, get).await {
                    stream.send(Msg::Failed(e.failure())).await?;
                }
            }
            (Some(Msg::BlobPut(put)), Some((_, puts))) => {
                let mut bytes = Vec::with_capacity(put.len as usize);
                while (bytes.len() as u64) < put.len {
                    let Some(Msg::Batch(b)) = stream.recv().await? else {
                        return Err(Error::Invalid("a BlobPut's bytes come as Batch [data] pieces".into()));
                    };
                    let data = b.column(0).as_binary_opt::<i32>();
                    let data = data.ok_or_else(|| Error::Invalid("a blob piece is not binary".into()))?;
                    data.iter().flatten().for_each(|d| bytes.extend_from_slice(d));
                }
                let hash = fg_store::blobs::hash(&bytes);
                if put.hash.as_ref().is_some_and(|h| *h != hash) {
                    return Err(Error::Invalid(format!("a BlobPut of {hash} named another hash")));
                }
                puts.lock().unwrap().insert(hash, bytes);
            }
            (m, _) => return Ok(m),
        }
    }
}

/// Answers one `BlobGet` on `stream`: `BlobInfo`, then the range in `Batch [data]` pieces, then
/// `Mark::End`. Peers and a call's worker ask alike.
pub(crate) async fn send_blob(store: &Store, stream: &Stream, get: BlobGet) -> Result<()> {
    let BlobGet { hash, at, range } = get;
    let at = at.ok_or_else(|| Error::NotFound(format!("blob {hash}: the request names no pack location")))?;
    let span = blob_span(&at);
    let range = range.start.min(span.len)..range.end.min(span.len);
    stream.send(Msg::BlobInfo(BlobInfo { hash, at, len: span.len })).await?;
    let mut from = range.start;
    while from < range.end {
        let to = (from + PIECE).min(range.end);
        let bytes = fg_store::blobs::read(store, span, from..to).await?;
        let lengths = OffsetBuffer::from_lengths([bytes.len()]);
        let data: ArrayRef = Arc::new(BinaryArray::new(lengths, Buffer::from(bytes), None));
        stream.send(Msg::Batch(RecordBatch::try_from_iter([("data", data)])?)).await?;
        from = to;
    }
    stream.send(Msg::Mark(Mark::End)).await
}

/// One client call of a hosted actor and where its reply goes.
pub(crate) type ActorAsk = (ActorCall, oneshot::Sender<Msg>);

/// The actors this node hosts, by name. The actor lease's driver opens one and answers its calls
/// inside the lease, which writes the call log; the lease's end or Fence closes it, and the
/// driver sees its queue close (`Actor::cancel`).
#[derive(Default)]
pub(crate) struct Actors(Mutex<BTreeMap<String, Hosted>>, tokio::sync::Notify);

/// A hosted actor: its lease gen, its ticket and its call queue.
type Hosted = (GenId, String, mpsc::Sender<ActorAsk>);

impl Actors {
    /// Opens `name` for its lease `generation`, replacing an older one of that name.
    pub(crate) fn open(&self, name: &str, generation: GenId, ticket: &str) -> mpsc::Receiver<ActorAsk> {
        let (asks, queue) = mpsc::channel(crate::actor::CALLS);
        self.0.lock().unwrap().insert(name.to_owned(), (generation, ticket.to_owned(), asks));
        self.1.notify_waiters();
        queue
    }

    /// Actor `name` once its lease hosts it: its lease starts its process first, so a client that
    /// got the route at grant waits here, up to `HOSTING`.
    async fn hosted(&self, name: &str) -> Option<Hosted> {
        let deadline = tokio::time::Instant::now() + HOSTING;
        loop {
            let opened = self.1.notified();
            if let Some(hosted) = self.0.lock().unwrap().get(name) {
                return Some(hosted.clone());
            }
            tokio::time::timeout_at(deadline, opened).await.ok()?;
        }
    }

    /// Closes the actors of a gen that ended or was fenced.
    pub(crate) fn close(&self, generation: GenId) {
        self.0.lock().unwrap().retain(|_, a| a.0 != generation);
    }
}

/// Forwards one client's `ActorCall`s, in order, to the hosted actor and its replies back. The
/// driving handle's stream is the session: when it ends, the actor answers what it holds and stops.
async fn actor(actors: &Actors, stream: &Stream) -> Result<()> {
    let (name, ticket) = match stream.name().split('/').collect::<Vec<_>>()[..] {
        ["actor", name, _seq, ticket] => (name.to_owned(), ticket.to_owned()),
        _ => {
            return Err(Error::Invalid(format!(
                "stream {}: expected actor/<name>/<seq>/<ticket>",
                stream.name()
            )));
        }
    };
    let served = calls(actors, stream, &name, &ticket).await;
    actors.0.lock().unwrap().retain(|n, a| !(n == &name && a.1 == ticket));
    served
}

/// Answers the calls of one actor stream in order, until its client ends it. Calls go on to the
/// actor as they arrive, so every call in flight is the actor's to answer, or to fail at a crash.
async fn calls(actors: &Actors, stream: &Stream, name: &str, ticket: &str) -> Result<()> {
    let gone = || Error::NotFound(format!("actor {name}: not hosted on this node"));
    let (order, mut answers) = mpsc::channel::<oneshot::Receiver<Msg>>(crate::actor::CALLS);
    let forward = async move {
        while let Some(msg) = stream.recv().await? {
            let Msg::ActorCall(call) = msg else {
                return Err(Error::Invalid("actor streams take ActorCall".into()));
            };
            let asks = match actors.hosted(name).await.ok_or_else(gone)? {
                (_, t, asks) if t == ticket => asks,
                _ => return Err(Error::Invalid(format!("actor {name}: wrong ticket"))),
            };
            let (reply, answer) = oneshot::channel();
            asks.send((call, reply)).await.map_err(|_| gone())?;
            order.send(answer).await.map_err(|_| gone())?;
        }
        Ok(())
    };
    // A call the actor dropped unanswered: its lease ended under it (a cancel or a lost lease).
    let ended = || Msg::Error {
        type_name: "FieldgraphError".into(),
        message: format!("actor {name}: the job was cancelled or its lease was lost during the call"),
        traceback: String::new(),
    };
    let reply = async {
        while let Some(answer) = answers.recv().await {
            stream.send(answer.await.unwrap_or_else(|_| ended())).await?;
        }
        Ok::<_, Error>(())
    };
    let (forwarded, replied) = tokio::join!(forward, reply);
    forwarded.and(replied)
}

impl Node {
    /// `fg worker start NAME`: one idle `lang` worker named `name` from now on, shown in
    /// `fg.workers` before any job and spared by the idle reaper, until `fg worker stop`.
    pub async fn keep_worker(&self, lang: &str, name: &str) -> Result<()> {
        self.procs.keep(name);
        let hidden = self.host.guard.hidden();
        let launch = crate::env::Launch { name: Some(name.into()), hidden, ..Default::default() };
        self.procs.give(self.procs.take_in(lang, &launch).await?);
        Ok(())
    }

    /// Whether it was drained (`fg cluster rm`, or `fg worker stop` of its hand-started worker).
    pub fn stopped(&self) -> bool {
        *self.host.stop.borrow()
    }
}

#[cfg(test)]
#[path = "tests/serve.rs"]
mod tests;
