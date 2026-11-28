//! A client's data connection (design §6): the node runtime the coordinator names, reached
//! directly or through the coordinator's relay; blob downloads `BLOB_CHUNK` at a time; and
//! the `Upload` link of file values and large edits (spec 3 links table).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Array, BinaryArray, LargeBinaryArray};
use fg_core::{BLOB_CHUNK, Error, Key, Result};
use futures::FutureExt;
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::transport::tls::Identity;
use crate::transport::{Address, Lane, Peer};
use crate::{Body, Env, Frame, Message, PipeSend, Retry, to_raw};

/// How long a client tries a node runtime's data port when the relay fails too.
const DIRECT: Duration = Duration::from_secs(3);
/// How long a client's direct dial of a node runtime goes alone before the relay joins it.
const RELAY_AFTER: Duration = Duration::from_secs(1);
/// Maximum time for the relay branch to open a connection.
const RELAY_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum concurrent extra path/bulk dials in flight per session (avoids SYN-flooding at
/// connect time while still ramping rapidly up to full `k_open` for 10 Gbit/s @ 150 ms).
const DIAL_CONCURRENCY: usize = 32;
/// Stop opening additional optional connections after this many consecutive failures.
const MAX_CONSECUTIVE_DIAL_FAILURES: usize = 3;

/// A client's data connection: the node runtime the coordinator at `coord` (dialed at
/// `coord_addr`) picks for `project` (`data_node`).
pub async fn data_peer(
    coord: &Peer,
    coord_addr: &Address,
    ca_pem: &str,
    project: &str,
) -> Result<Arc<Peer>> {
    node_peer(
        coord,
        coord_addr,
        ca_pem,
        project,
        "data_node",
        &serde_json::json!({}),
    )
    .await
}

/// A client's connection to the node runtime the coordinator names when asked `method`
/// (`data_node`, `actor_open`), with the cluster CA and the one-time ticket it hands out.
/// It dials the node directly, then also through the coordinator's relay after RELAY_AFTER,
/// and keeps the first connection that answers; the relay passes the bytes on unread. The
/// node's answering Hello names the session; then the other PATH_CONNS − 1 path and the
/// k_open bulk connections are dialled at once the way the first went (direct, or relay with
/// the same ticket), each with `Hello{session, bulk}`, and added as they open (spec 3.9,
/// 3.12); no further ticket. E: the dial error of both.
pub async fn node_peer<A: serde::Serialize>(
    coord: &Peer,
    coord_addr: &Address,
    ca_pem: &str,
    project: &str,
    method: &str,
    args: &A,
) -> Result<Arc<Peer>> {
    let tls = crate::transport::tls::client_config(ca_pem, None)?;
    let hello = |role: &str, grant: &Value| {
        crate::transport::client_hello(
            role,
            project,
            grant["ticket"].as_str().map(str::to_string),
            "rust",
        )
    };
    let node = |grant: &Value| {
        grant["addr"]
            .as_str()
            .ok_or_else(|| Error::Protocol(format!("{method} without an address")))
            .and_then(Address::parse)
    };
    let grant: Value = coord.call(method, args).await?;
    let addr = node(&grant)?;
    // The relay starts once the direct dial failed or had `RELAY_AFTER` to answer: a client
    // that reaches the node never relays. Ending the direct dial drops `tried`.
    let (tried, direct_ended) = tokio::sync::oneshot::channel::<()>();
    // Each way yields the connection, the node's Hello and how it went: None = direct,
    // Some(relay grant) = through the relay.
    let direct = async {
        let _tried = tried;
        let (c, h) = tokio::time::timeout(
            DIRECT,
            crate::transport::dial(&addr, hello("client", &grant), Some(tls.clone())),
        )
        .await
        .map_err(|_| Error::transient(None, format!("no answer from {addr} in {DIRECT:?}")))??;
        Ok::<_, Error>((c, h, None))
    };
    // The relay needs its own ticket: the direct dial may have spent the first one.
    let relay = async {
        let _ = tokio::time::timeout(RELAY_AFTER, direct_ended).await;
        tokio::time::timeout(RELAY_TIMEOUT, async {
            let grant: Value = coord.call(method, args).await?;
            let addr = node(&grant)?;
            let (c, h) = crate::transport::dial_through(
                coord_addr,
                hello("relay", &grant),
                &addr,
                hello("client", &grant),
                tls.clone(),
            )
            .await?;
            Ok::<_, Error>((c, h, Some(grant)))
        })
        .await
        .map_err(|_| {
            Error::transient(
                None,
                format!("no answer via relay {coord_addr} in {RELAY_TIMEOUT:?}"),
            )
        })?
    };
    use futures::future::Either;
    let (conn, h, via) = match futures::future::select(Box::pin(direct), Box::pin(relay)).await {
        Either::Left((Ok(c), _)) | Either::Right((Ok(c), _)) => c,
        Either::Left((Err(e @ Error::PermissionDenied(_)), _)) => return Err(e),
        Either::Left((Err(_), relay)) => relay.await?,
        Either::Right((Err(_), direct)) => direct.await?,
    };
    let session = match &h {
        Message::Hello { session, .. } => session.clone(),
        _ => None,
    };
    let rtt = conn.rtt.unwrap_or_default();
    let peer = Peer::start(vec![conn], h).0;
    // A node that names no session (test mode) keeps the one connection.
    let Some(session) = session else {
        return Ok(peer);
    };
    // The client's k_open: it streams to this one node (spec 3.11).
    let budget = crate::PipeBudget::new(fg_core::link_speed());
    let name = addr.to_string();
    budget.streaming(&name, true, rtt);
    let k_open = budget.k_open(&name).min(16);
    let grant = via.clone().unwrap_or(grant);
    let addr = node(&grant)?;
    let dials: Vec<(bool, Message, Message)> = std::iter::repeat_n(false, crate::PATH_CONNS - 1)
        .chain(std::iter::repeat_n(true, k_open))
        .map(|bulk| {
            (
                bulk,
                hello("relay", &grant),
                join_hello(hello("client", &grant), &session, bulk),
            )
        })
        .collect();
    let (coord_addr, relayed, weak) = (coord_addr.clone(), via.is_some(), Arc::downgrade(&peer));
    // Ramp extra path and bulk sockets in bounded concurrent waves up to `k_open` so we
    // never SYN-flood at connect time yet still saturate high-BDP (10 Gbit/s @ 150 ms) links.
    // Failing an optional extra socket never aborts a healthy primary peer.
    tokio::spawn(async move {
        use futures::StreamExt;
        let mut opening = futures::stream::iter(dials)
            .map(|(bulk, relay_hello, hello)| {
                let (addr, coord_addr, tls, weak) = (
                    addr.clone(),
                    coord_addr.clone(),
                    tls.clone(),
                    weak.clone(),
                );
                async move {
                    if weak.upgrade().is_none_or(|p| p.is_closed()) {
                        return None;
                    }
                    let r = if relayed {
                        crate::transport::dial_through(&coord_addr, relay_hello, &addr, hello, tls)
                            .await
                    } else {
                        crate::transport::dial(&addr, hello, Some(tls)).await
                    };
                    Some((bulk, r))
                }
            })
            .buffer_unordered(DIAL_CONCURRENCY);
        let mut consecutive_failures = 0usize;
        while let Some(item) = opening.next().await {
            let Some((bulk, r)) = item else {
                return;
            };
            let Some(peer) = weak.upgrade().filter(|p| !p.is_closed()) else {
                return;
            };
            match r {
                Ok((conn, _)) => {
                    consecutive_failures = 0;
                    if bulk {
                        peer.add_bulk(conn);
                    } else {
                        peer.add_path(conn);
                    }
                }
                Err(e) => {
                    consecutive_failures += 1;
                    tracing::warn!("a further connection of session {session} failed: {e}");
                    if consecutive_failures >= MAX_CONSECUTIVE_DIAL_FAILURES {
                        return;
                    }
                }
            }
        }
    });
    Ok(peer)
}

/// `hello` as a further connection of `session` (spec 3.9).
fn join_hello(mut hello: Message, session: &str, bulk: bool) -> Message {
    if let Message::Hello {
        session: s,
        bulk: b,
        ..
    } = &mut hello
    {
        *s = Some(session.to_string());
        *b = bulk;
    }
    hello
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

/// One upload chunk (≤ BLOB_CHUNK; many small files joined). The bytes travel as the one
/// row of the request's control body, not in its JSON.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UploadChunk {
    pub upload: u64,
    pub offset: u64,
    #[serde(skip)]
    pub bytes: bytes::Bytes,
    pub end: bool,
    /// On the first chunk only: the files of the upload in byte order (spec 5.59).
    #[serde(default)]
    pub files: Vec<UploadFile>,
}

/// hash None = a directory value, hashed by the data node over what it receives (spec 5.59).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UploadFile {
    pub hash: Option<Key>,
    pub len: u64,
}

/// PipeSend impl of the Upload link (client → data node or coordinator).
pub struct Upload {
    peer: Arc<Peer>,
    pipe: u64,
    /// Set if any chunk (including the final one) fails, waking earlier chunks waiting on acks.
    failed: tokio::sync::watch::Sender<Option<String>>,
}

impl Upload {
    /// A new stream with a random pipe id.
    pub fn new(peer: Arc<Peer>) -> Upload {
        Upload {
            peer,
            pipe: crate::pipe::random_u64(),
            failed: tokio::sync::watch::channel(None).0,
        }
    }

    fn note_failure(&self, e: &Error) {
        self.failed.send_if_modified(|slot| {
            if slot.is_none() {
                *slot = Some(e.to_string());
                true
            } else {
                false
            }
        });
    }
}

impl PipeSend for Upload {
    type Req = UploadChunk;
    type Resp = ();

    fn bytes(&self, req: &UploadChunk) -> u64 {
        req.bytes.len() as u64
    }

    /// `Request{method: "upload", env}` on the bulk lane; resolves on the stream's Ack. The
    /// last chunk waits for the request's reply, which comes once the upload's rows
    /// committed (spec 3.3, 3.33).
    fn send<'a>(&'a self, key: u64, req: &'a UploadChunk) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut acked = self.peer.acked(self.pipe);
            let mut failed_rx = self.failed.subscribe();
            if let Some(msg) = failed_rx.borrow().as_ref() {
                return Err(Error::transient(None, msg.clone()));
            }
            let from = *acked.borrow() + 1;
            let env = Env {
                pipe: self.pipe,
                key,
                from,
            };
            let mut body = Body::builder();
            body.push(req.bytes.clone());
            let seq = self.peer.seq();
            let message = Message::Request {
                seq,
                method: "upload".into(),
                args: to_raw(req)?,
                env: Some(env),
            };
            let frame = Frame::with_body(message, body.finish().into_batch());
            if req.end {
                let res = async {
                    let mut drops = self.peer.socket_drops();
                    let mut replies = self.peer.request_on(frame, Lane::Bulk).await?;
                    tokio::select! {
                        biased;
                        r = replies.next() => {
                            r?;
                            Ok::<(), Error>(())
                        }
                        res = failed_rx.wait_for(|f| f.is_some()) => {
                            let msg = res
                                .ok()
                                .and_then(|r| r.clone())
                                .unwrap_or_else(|| "upload failed".into());
                            Err(Error::transient(None, msg))
                        }
                        _ = self.peer.wait_closed() => {
                            Err(Error::transient(None, "peer closed during upload"))
                        }
                        _ = drops.changed() => {
                            Err(Error::transient(None, "peer socket dropped during upload"))
                        }
                    }
                }
                .await;
                if let Err(ref e) = res {
                    self.note_failure(e);
                }
                return res;
            }
            let (mut seq_rx, _guard) = self.peer.watch_seq(seq);
            let body_batch = frame.body;
            let message = frame.message;
            loop {
                let mut drops = self.peer.socket_drops();
                let f = Frame {
                    message: message.clone(),
                    body: body_batch.clone(),
                };
                if let Err(e) = self.peer.send(f, Lane::Bulk, Some(env)).await {
                    if e.is_transient() && !self.peer.is_closed() {
                        tokio::select! {
                            biased;
                            r = acked.wait_for(|k| *k >= key) => {
                                r.map_err(|_| Error::transient(None, "peer closed during upload"))?;
                                return Ok(());
                            }
                            _ = tokio::time::sleep(Duration::from_millis(50)) => continue,
                        }
                    }
                    self.note_failure(&e);
                    return Err(e);
                }
                tokio::select! {
                    biased;
                    r = acked.wait_for(|k| *k >= key) => {
                        r.map_err(|_| Error::transient(None, "peer closed during upload"))?;
                        return Ok(());
                    }
                    msg = seq_rx.recv() => {
                        if let Some(f) = msg {
                            if let Some(e) = f.message.as_error() {
                                self.note_failure(&e);
                                return Err(e);
                            }
                            return Ok(());
                        }
                        return Err(Error::transient(None, "peer closed during upload"));
                    }
                    res = failed_rx.wait_for(|f| f.is_some()) => {
                        let msg = res
                            .ok()
                            .and_then(|r| r.clone())
                            .unwrap_or_else(|| "upload failed".into());
                        return Err(Error::transient(None, msg));
                    }
                    _ = self.peer.wait_closed() => {
                        return Err(Error::transient(None, "peer closed during upload"));
                    }
                    r = drops.changed() => {
                        if r.is_err() {
                            return Err(Error::transient(None, "peer closed during upload"));
                        }
                        tracing::warn!(
                            pipe = self.pipe,
                            key,
                            "peer socket dropped while upload chunk in flight; resending"
                        );
                    }
                }
            }
        })
    }
}

/// One lazy data-node connection, reopened after a drop. coord: the coordinator peer,
/// replaced by the caller's redial, read here for the `data_node` ticket.
pub struct DataConn {
    coord: Arc<parking_lot::Mutex<Arc<Peer>>>,
    address: Address,
    ca_pem: String,
    project: String,
    peer: tokio::sync::Mutex<Option<Arc<Peer>>>,
}

impl DataConn {
    pub fn new(
        coord: Arc<parking_lot::Mutex<Arc<Peer>>>,
        address: Address,
        ca_pem: String,
        project: String,
    ) -> DataConn {
        DataConn {
            coord,
            address,
            ca_pem,
            project,
            peer: tokio::sync::Mutex::new(None),
        }
    }

    /// The open data peer, or a new one through `data_peer` when there is none or it is
    /// closed; the dial runs inside `Retry::PUBLISH` with a 30 s deadline. One dial at a
    /// time. E: the last dial error.
    pub async fn get(&self) -> Result<Arc<Peer>> {
        let mut slot = self.peer.lock().await;
        if let Some(p) = slot.as_ref()
            && !p.is_closed()
        {
            return Ok(p.clone());
        }
        let retry = Retry {
            deadline: Some(Duration::from_secs(30)),
            ..Retry::PUBLISH
        };
        let peer = retry
            .run(|| {
                let coord = self.coord.lock().clone();
                async move { data_peer(&coord, &self.address, &self.ca_pem, &self.project).await }
                    .boxed()
            })
            .await?;
        *slot = Some(peer.clone());
        Ok(peer)
    }
}

/// Blob `hash` from `peer`: one `Fetch` of BLOB_CHUNK bytes after another; a reply shorter
/// than BLOB_CHUNK is the last. E: the peer's Error (NotFound for an unknown hash).
pub fn fetch_chunks(
    peer: Arc<Peer>,
    hash: Key,
) -> impl futures::Stream<Item = Result<bytes::Bytes>> + Send {
    futures::stream::try_unfold(Some(0u64), move |at| {
        let peer = peer.clone();
        async move {
            let Some(at) = at else {
                return Ok(None);
            };
            let fetch = Message::Fetch {
                seq: peer.seq(),
                hash,
                offset: at,
                len: Some(BLOB_CHUNK as u64),
                loc: None,
            };
            let reply = peer.request(Frame::new(fetch)).await?;
            let bytes = blob_bytes(&reply)?;
            if bytes.len() > BLOB_CHUNK {
                return Err(Error::Protocol(format!(
                    "Blob reply returned {} bytes, expected at most {BLOB_CHUNK}",
                    bytes.len()
                )));
            }
            let next = if bytes.len() == BLOB_CHUNK {
                Some(
                    at.checked_add(bytes.len() as u64)
                        .ok_or_else(|| Error::Protocol("blob offset overflow".into()))?,
                )
            } else {
                None
            };
            Ok(Some((bytes, next)))
        }
    })
}

/// The path of blob `hash` under `dir`: `dir/<hex>` when it exists, else downloads it with
/// `fetch_chunks` into a temp file in `dir`, verifies its BLAKE3 hash, and renames it there,
/// so a reader never sees a part or corrupt bytes. E: Io; Protocol on hash mismatch; fetch error.
pub async fn fetch_to(peer: Arc<Peer>, hash: &Key, dir: &Path) -> Result<PathBuf> {
    use futures::StreamExt;
    use tokio::io::AsyncWriteExt;
    let path = dir.join(hash.to_hex());
    if tokio::fs::try_exists(&path).await? {
        return Ok(path);
    }
    tokio::fs::create_dir_all(dir).await?;
    let tmp = dir.join(format!(".{}.{}", hash.to_hex(), fg_core::new_call_id()));
    let result: Result<PathBuf> = async {
        let mut f = tokio::fs::File::create(&tmp).await?;
        let mut hasher = fg_core::Hasher::default();
        let mut chunks = Box::pin(fetch_chunks(peer, *hash));
        while let Some(c) = chunks.next().await {
            let bytes = c?;
            hasher.raw(&bytes);
            f.write_all(&bytes).await?;
        }
        f.flush().await?;
        let actual = hasher.finish();
        if actual != *hash {
            return Err(Error::Protocol(format!(
                "blob hash mismatch: expected {}, got {}",
                hash.to_hex(),
                actual.to_hex()
            )));
        }
        tokio::fs::rename(&tmp, &path).await?;
        Ok(path)
    }
    .await;
    if result.is_err() {
        let _ = tokio::fs::remove_file(&tmp).await;
    }
    result
}

/// The bytes of a `Blob` reply: its body's one non-null binary row (LargeBinary or Binary).
fn blob_bytes(reply: &Frame) -> Result<bytes::Bytes> {
    if !matches!(reply.message, Message::Blob { .. }) {
        return Err(Error::Protocol(format!(
            "expected Blob reply, got {}",
            reply.message.name()
        )));
    }
    let b = reply
        .body
        .as_ref()
        .ok_or_else(|| Error::Protocol("Blob reply without a body".into()))?;
    if b.num_columns() == 0 || b.num_rows() == 0 {
        return Err(Error::Protocol("Blob reply body has no bytes".into()));
    }
    let col = b.column(0);
    if let Some(a) = col.as_any().downcast_ref::<LargeBinaryArray>() {
        if a.is_null(0) {
            return Err(Error::Protocol("Blob reply body is null".into()));
        }
        return Ok(bytes::Bytes::copy_from_slice(a.value(0)));
    }
    if let Some(a) = col.as_any().downcast_ref::<BinaryArray>() {
        if a.is_null(0) {
            return Err(Error::Protocol("Blob reply body is null".into()));
        }
        return Ok(bytes::Bytes::copy_from_slice(a.value(0)));
    }
    Err(Error::Protocol(format!(
        "Blob reply body column is {}",
        col.data_type()
    )))
}
