//! A client's and a node runtime's data connection (design §6): blobs travel as one-row
//! batches of bytes, `BLOB_CHUNK` at a time, over a peer the coordinator names.

use std::sync::Arc;

use crate::{Frame, Message};
use arrow_array::{BinaryArray, RecordBatch};
use fg_core::{BLOB_CHUNK, Error, Result};
use serde_json::{Value, json};

use crate::transport::tls::Identity;
use crate::transport::{Address, Peer};

/// One-row batch holding bytes (blob payloads on the wire).
pub fn bytes_batch(bytes: &[u8]) -> RecordBatch {
    RecordBatch::try_from_iter([(
        "bytes",
        Arc::new(BinaryArray::from_vec(vec![bytes])) as arrow_array::ArrayRef,
    )])
    .expect("one binary column")
}

/// The bytes a `Fetch` asks for from the blob file at `path`: `len` bytes from `offset` (to
/// the end without `len`), clipped to the file and to `BLOB_CHUNK`; a larger blob is fetched
/// piece by piece (`fetch_chunks`).
pub async fn read_range(path: &std::path::Path, offset: u64, len: Option<u64>) -> Result<Vec<u8>> {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    let mut f = tokio::fs::File::open(path).await?;
    let size = f.metadata().await?.len();
    let start = offset.min(size);
    let n = len
        .unwrap_or(u64::MAX)
        .min(BLOB_CHUNK as u64)
        .min(size - start);
    f.seek(std::io::SeekFrom::Start(start)).await?;
    let mut out = vec![0; n as usize];
    f.read_exact(&mut out).await?;
    Ok(out)
}

/// Blob `hash` from `peer`, one `Fetch` of `BLOB_CHUNK` bytes after another: a shorter
/// reply is the last.
pub fn fetch_chunks(
    peer: Arc<Peer>,
    hash: String,
) -> impl futures::Stream<Item = Result<Vec<u8>>> + Send {
    futures::stream::try_unfold(Some(0u64), move |at| {
        let (peer, hash) = (peer.clone(), hash.clone());
        async move {
            let Some(at) = at else {
                return Ok(None);
            };
            let reply = peer
                .request(Frame::new(Message::Fetch {
                    seq: peer.seq(),
                    hash,
                    offset: at,
                    len: Some(BLOB_CHUNK as u64),
                }))
                .await?;
            let bytes = batch_bytes(reply.body.as_ref())?;
            let next = (bytes.len() == BLOB_CHUNK).then(|| at + bytes.len() as u64);
            Ok(Some((bytes, next)))
        }
    })
}

/// Send a blob to `peer` as `put_blob` requests of `BLOB_CHUNK` bytes each (`upload`,
/// `last`); returns its hash.
pub async fn upload(peer: &Peer, mut from: impl tokio::io::AsyncRead + Unpin) -> Result<String> {
    use tokio::io::AsyncReadExt;
    let upload = fg_core::new_call_id();
    let mut part = vec![0; BLOB_CHUNK];
    loop {
        let mut n = 0;
        while n < part.len() {
            match from.read(&mut part[n..]).await? {
                0 => break,
                k => n += k,
            }
        }
        let last = n < part.len();
        let args = json!({"upload": upload, "last": last});
        let f = peer
            .call_frame("put_blob", args, Some(bytes_batch(&part[..n])))
            .await?;
        if last {
            let Message::Reply { value, .. } = f.message else {
                return Err(Error::Protocol(format!(
                    "put_blob: got {}",
                    f.message.name()
                )));
            };
            return serde_json::from_value(value).map_err(Error::protocol);
        }
    }
}

/// The bytes of a `bytes_batch`.
pub fn batch_bytes(body: Option<&RecordBatch>) -> Result<Vec<u8>> {
    let b = body.ok_or_else(|| Error::Protocol("missing bytes body".into()))?;
    let col = b
        .column_by_name("bytes")
        .and_then(|c| c.as_any().downcast_ref::<BinaryArray>())
        .ok_or_else(|| Error::Protocol("body has no bytes column".into()))?;
    Ok(col.value(0).to_vec())
}

/// How long a client tries a node runtime's data port when the relay fails too.
const DIRECT: std::time::Duration = std::time::Duration::from_secs(3);
/// How long a client's direct dial of a node runtime goes alone before the relay joins it.
const RELAY_AFTER: std::time::Duration = std::time::Duration::from_secs(1);

/// A client's data connection: the node runtime the coordinator at `coord` (dialed at
/// `coord_addr`) picks for `project` (`data_node`).
pub async fn data_peer(
    coord: &Peer,
    coord_addr: &Address,
    ca_pem: &str,
    project: &str,
) -> Result<Arc<Peer>> {
    node_peer(coord, coord_addr, ca_pem, project, "data_node", json!({})).await
}

/// A client's connection to the node runtime the coordinator names when asked `method`
/// (`data_node`, `actor_open`), with the cluster CA and the one-time ticket it hands out.
/// Queries, uploads, blob downloads and actor calls go over it. It dials the node directly,
/// then also through the coordinator's relay, and keeps the first connection that answers;
/// the relay passes the connection's bytes on without reading them.
pub async fn node_peer(
    coord: &Peer,
    coord_addr: &Address,
    ca_pem: &str,
    project: &str,
    method: &str,
    args: Value,
) -> Result<Arc<Peer>> {
    let tls = crate::transport::tls::client_config(ca_pem, None)?;
    let hello = |role: &str, grant: &Value| Message::Hello {
        process: std::process::id().to_string(),
        role: role.into(),
        project: project.to_string(),
        worker: None,
        ops: vec![],
        language: "rust".into(),
        resources: Default::default(),
        transports: vec![],
        host: crate::transport::tls::hostname().unwrap_or_default(),
        labels: vec![],
        listen: None,
        token: grant["ticket"].as_str().map(str::to_string),
        code: Default::default(),
    };
    let node = |grant: &Value| {
        grant["addr"]
            .as_str()
            .ok_or_else(|| Error::Protocol(format!("{method} without an address")))
            .and_then(Address::parse)
    };
    let grant = coord.call(method, args.clone()).await?;
    let addr = node(&grant)?;
    // The relay starts once the direct dial failed or had `RELAY_AFTER` to answer: a client
    // that reaches the node never relays. Ending the direct dial drops `tried`.
    let (tried, direct_ended) = tokio::sync::oneshot::channel::<()>();
    let direct = async {
        let _tried = tried;
        tokio::time::timeout(
            DIRECT,
            crate::transport::dial(&addr, hello("client", &grant), Some(tls.clone())),
        )
        .await
        .map_err(|_| Error::Protocol(format!("no answer from {addr} in {DIRECT:?}")))?
    };
    // The relay needs its own ticket: the direct dial may have spent the first one.
    let relay = async {
        let _ = tokio::time::timeout(RELAY_AFTER, direct_ended).await;
        let grant = coord.call(method, args).await?;
        let addr = node(&grant)?;
        crate::transport::dial_through(
            coord_addr,
            hello("relay", &grant),
            &addr,
            hello("client", &grant),
            tls.clone(),
        )
        .await
    };
    use futures::future::Either;
    let (conn, h) = match futures::future::select(Box::pin(direct), Box::pin(relay)).await {
        Either::Left((Ok(c), _)) | Either::Right((Ok(c), _)) => c,
        Either::Left((Err(e @ Error::PermissionDenied(_)), _)) => return Err(e),
        Either::Left((Err(_), relay)) => relay.await?,
        Either::Right((Err(_), direct)) => direct.await?,
    };
    Ok(Peer::start(conn, h).0)
}

/// The identity a node got when it joined.
pub fn identity_from(v: &Value) -> Result<Identity> {
    Ok(Identity {
        cert_pem: text(v, "cert")?,
        key_pem: text(v, "key")?,
    })
}

fn text(v: &Value, name: &str) -> Result<String> {
    v[name]
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| Error::Protocol(format!("argument {name:?} is not a string")))
}

#[cfg(test)]
mod tests {
    use super::read_range;
    use fg_core::BLOB_CHUNK;

    #[tokio::test]
    async fn a_fetch_range_is_clipped_to_the_blob_and_to_a_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b");
        let b: Vec<u8> = (0..BLOB_CHUNK + 300).map(|i| (i % 256) as u8).collect();
        std::fs::write(&path, &b).unwrap();
        let read = |o, l| read_range(&path, o, l);
        assert_eq!(read(100, Some(100)).await.unwrap(), &b[100..200]);
        assert_eq!(read(0, None).await.unwrap(), &b[..BLOB_CHUNK]);
        let tail = BLOB_CHUNK as u64 + 200;
        assert_eq!(read(tail, Some(500)).await.unwrap(), &b[tail as usize..]);
        assert!(read(b.len() as u64 + 1, None).await.unwrap().is_empty());
    }
}
