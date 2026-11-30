//! The data endpoint (contracts §2.2): peers dial it for `edge/`, `blob/`, `actor/` and `rpc/`.
//! An `edge/<writer>/<table>/<follower>` stream starts with `Push` and carries the writer's
//! `Rows`, `Void` and `Mark`s into the follower gen's live input (O-D5). A `blob/<n>` stream
//! answers a `BlobGet` that names its pack location (`at`, O-D3) with `BlobInfo` and the range's
//! bytes as `Batch [data: binary]` pieces, then `Mark::End`. Any other stream gets one `Failed`.

use crate::Node;
use crate::host::Host;
use arrow_array::{ArrayRef, BinaryArray, RecordBatch};
use fg_link::{Link, Listener, Stream};
use fg_model::formats::blob_span;
use fg_model::ids::GenId;
use fg_model::wire::{BlobGet, BlobInfo, Mark, Msg};
use fg_model::{Error, Result};
use lance::deps::datafusion::arrow::buffer::{Buffer, OffsetBuffer};
use std::sync::Arc;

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
