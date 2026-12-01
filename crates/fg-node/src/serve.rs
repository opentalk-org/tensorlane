//! The data endpoint (contracts §2.2): peers dial it for `edge/`, `blob/`, `actor/` and `rpc/`.
//! An `edge/<writer>/<table>/<follower>` stream starts with `Push` and carries the writer's
//! `Rows`, `Void` and `Mark`s into the follower gen's live input (O-D5). A `blob/<n>` stream
//! answers a `BlobGet` that names its pack location (`at`, O-D3) with `BlobInfo` and the range's
//! bytes as `Batch [data: binary]` pieces, then `Mark::End`. An `actor/<name>/<seq>/<ticket>`
//! stream carries a client's `ActorCall`s to the actor this node hosts, when the ticket is the one
//! its lease names (`Region.session`), and its replies back. Any other stream gets one `Failed`.

use crate::Node;
use crate::host::Host;
use arrow_array::{ArrayRef, BinaryArray, RecordBatch};
use fg_link::{Link, Listener, Stream};
use fg_model::formats::blob_span;
use fg_model::ids::GenId;
use fg_model::wire::{ActorCall, BlobGet, BlobInfo, Mark, Msg};
use fg_model::{Error, Result};
use lance::deps::datafusion::arrow::buffer::{Buffer, OffsetBuffer};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

/// Bytes per `Batch` of a blob range.
const PIECE: u64 = 1 << 20;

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

/// The follower gen of an `edge/<writer>/<table>/<follower>` stream.
fn follower(name: &str) -> Result<GenId> {
    let parts: Vec<&str> = name.split('/').collect();
    match parts[..] {
        ["edge", _, _, follower] => follower.parse().map(GenId).map_err(|_| bad(name)),
        _ => Err(bad(name)),
    }
}

fn bad(name: &str) -> Error {
    Error::Invalid(format!("stream {name}: expected edge/<writer gen>/<table>/<follower gen>"))
}

/// Forwards one writer's pushes into the follower gen's input until the writer closes.
async fn edge(host: &Host, stream: &Stream) -> Result<()> {
    let generation = follower(stream.name())?;
    let Some(Msg::Push(_)) = stream.recv().await? else {
        return Err(Error::Invalid(format!("stream {}: the first message is not Push", stream.name())));
    };
    let input = host.gens.lock().unwrap().get(&generation).cloned().flatten();
    let input = input
        .ok_or_else(|| Error::NotFound(format!("generation {} reads no live input here", generation.0)))?;
    while let Some(msg) = stream.recv().await? {
        let edge_event = matches!(msg, Msg::Rows { .. } | Msg::Void(_) | Msg::Mark(_));
        if !edge_event {
            return Err(Error::Invalid(format!("stream {}: not an edge event", stream.name())));
        }
        if input.send(msg).await.is_err() {
            return Ok(()); // the gen ended or was fenced; the writer's later rows are moot
        }
    }
    Ok(())
}

/// Serves `BlobGet`s until the peer closes the stream.
async fn blob(node: &Node, stream: &Stream) -> Result<()> {
    while let Some(msg) = stream.recv().await? {
        let Msg::BlobGet(BlobGet { hash, at, range }) = msg else {
            return Err(Error::Invalid("blob streams take BlobGet".into()));
        };
        let at =
            at.ok_or_else(|| Error::NotFound(format!("blob {hash}: the request names no pack location")))?;
        let span = blob_span(&at);
        let range = range.start.min(span.len)..range.end.min(span.len);
        stream.send(Msg::BlobInfo(BlobInfo { hash, at, len: span.len })).await?;
        let mut from = range.start;
        while from < range.end {
            let to = (from + PIECE).min(range.end);
            let bytes = fg_store::blobs::read(&node.store, span, from..to).await?;
            let lengths = OffsetBuffer::from_lengths([bytes.len()]);
            let data: ArrayRef = Arc::new(BinaryArray::new(lengths, Buffer::from(bytes), None));
            stream.send(Msg::Batch(RecordBatch::try_from_iter([("data", data)])?)).await?;
            from = to;
        }
        stream.send(Msg::Mark(Mark::End)).await?;
    }
    Ok(())
}

/// One client call of a hosted actor and where its reply goes.
pub(crate) type ActorAsk = (ActorCall, oneshot::Sender<Msg>);

/// The actors this node hosts, by name. The actor lease's driver opens one and answers its calls
/// inside the lease, which writes the call log; the lease's end or Fence closes it, and the
/// driver sees its queue close (`Actor::cancel`).
#[derive(Default)]
pub(crate) struct Actors(Mutex<BTreeMap<String, Hosted>>);

/// A hosted actor: its lease gen, its ticket and its call queue.
type Hosted = (GenId, String, mpsc::Sender<ActorAsk>);

impl Actors {
    /// Opens `name` for its lease `generation`, replacing an older one of that name.
    pub(crate) fn open(&self, name: &str, generation: GenId, ticket: &str) -> mpsc::Receiver<ActorAsk> {
        let (asks, queue) = mpsc::channel(crate::actor::CALLS);
        self.0.lock().unwrap().insert(name.to_owned(), (generation, ticket.to_owned(), asks));
        queue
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
            let hosted = actors.0.lock().unwrap().get(name).map(|a| (a.1 == ticket, a.2.clone()));
            let asks = match hosted.ok_or_else(gone)? {
                (true, asks) => asks,
                (false, _) => return Err(Error::Invalid(format!("actor {name}: wrong ticket"))),
            };
            let (reply, answer) = oneshot::channel();
            asks.send((call, reply)).await.map_err(|_| gone())?;
            order.send(answer).await.map_err(|_| gone())?;
        }
        Ok(())
    };
    let reply = async {
        while let Some(answer) = answers.recv().await {
            stream.send(answer.await.map_err(|_| gone())?).await?;
        }
        Ok::<_, Error>(())
    };
    let (forwarded, replied) = tokio::join!(forward, reply);
    forwarded.and(replied)
}

#[cfg(test)]
#[path = "tests/serve.rs"]
mod tests;
