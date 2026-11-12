//! Requests and replies over one connection. A reader task routes each reply to the
//! request with the same `seq`; everything else (requests from the peer, pushes such as
//! `Lease`, `Cancel`, `Log`) goes to the incoming queue. When the connection drops, or
//! `abort` declares the peer dead, every waiting request fails.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use fg_core::{Error, Result};
use fg_protocol::{Frame, Message};
use tokio::sync::{mpsc, watch};

use crate::conn::{Conn, TransportKind, Tx};

/// Incoming frames that are not replies; bounded, so a slow handler slows the peer.
const INCOMING: usize = 256;

type Waiters = Arc<Mutex<HashMap<u64, mpsc::Sender<Frame>>>>;

/// Replies one request may have in flight: a query's window and its end.
const REPLIES: usize = fg_protocol::SQL_WINDOW + 1;

pub struct Peer {
    tx: Tx,
    waiting: Waiters,
    next: AtomicU64,
    closed_tx: Arc<watch::Sender<bool>>,
    closed: watch::Receiver<bool>,
    pub kind: TransportKind,
    /// The `Hello` the peer introduced itself with.
    pub hello: Message,
}

/// Replies to one request that streams several (`SqlRows` until `end`).
pub struct Replies {
    rx: mpsc::Receiver<Frame>,
    seq: u64,
    tx: Tx,
    state: Stream,
    /// Where the drop of an unfinished query sends its end (readers drop off the runtime).
    rt: tokio::runtime::Handle,
}

#[derive(Clone, Copy, PartialEq)]
enum Stream {
    Waiting,
    /// Some `SqlRows` came and more follow.
    Rows,
    Done,
}

impl Replies {
    pub async fn next(&mut self) -> Result<Frame> {
        let f = self
            .rx
            .recv()
            .await
            .ok_or_else(|| Error::Protocol("peer closed".into()))?;
        self.state = if is_last(&f.message) {
            Stream::Done
        } else {
            self.tx.send_message(Message::Ack { seq: self.seq }).await?;
            Stream::Rows
        };
        if let Message::Error { kind, message, .. } = &f.message {
            return Err(Error::from_wire(kind, message));
        }
        Ok(f)
    }
}

impl Drop for Replies {
    fn drop(&mut self) {
        if self.state == Stream::Rows {
            let (tx, seq) = (self.tx.clone(), self.seq);
            self.rt
                .spawn(async move { tx.send_message(Message::SqlRows { seq, end: true }).await });
        }
    }
}

fn is_last(m: &Message) -> bool {
    !matches!(m, Message::SqlRows { end: false, .. })
}

/// Sees every frame a peer receives, in order, before it is routed (protocol taps, and
/// log lines that must be collected before the reply they precede is delivered).
pub type Tap = Arc<dyn Fn(&Frame) + Send + Sync>;

impl Peer {
    /// Start routing a connection. Returns the peer and its incoming queue.
    pub fn start(conn: Conn, hello: Message) -> (Arc<Peer>, mpsc::Receiver<Frame>) {
        Self::start_inner(conn, hello, None)
    }

    pub fn start_with_tap(
        conn: Conn,
        hello: Message,
        tap: Tap,
    ) -> (Arc<Peer>, mpsc::Receiver<Frame>) {
        Self::start_inner(conn, hello, Some(tap))
    }

    fn start_inner(
        conn: Conn,
        hello: Message,
        tap: Option<Tap>,
    ) -> (Arc<Peer>, mpsc::Receiver<Frame>) {
        let Conn {
            tx, mut rx, kind, ..
        } = conn;
        let waiting: Waiters = Arc::default();
        let (in_tx, in_rx) = mpsc::channel(INCOMING);
        let (closed_tx, closed) = watch::channel(false);
        let closed_tx = Arc::new(closed_tx);
        let peer = Arc::new(Peer {
            tx,
            waiting: waiting.clone(),
            next: AtomicU64::new(1),
            closed_tx: closed_tx.clone(),
            closed: closed.clone(),
            kind,
            hello,
        });
        let routing = waiting.clone();
        let route = async move {
            loop {
                let frame = match rx.recv().await {
                    Ok(Some(f)) => f,
                    Ok(None) => break,
                    Err(e) => {
                        tracing::debug!("connection read failed: {e}");
                        break;
                    }
                };
                if let Some(tap) = &tap {
                    tap(&frame);
                }
                if let Some(seq) = frame.message.reply_seq() {
                    let last = is_last(&frame.message);
                    let w = {
                        let mut w = routing.lock().unwrap();
                        if last {
                            w.remove(&seq)
                        } else {
                            w.get(&seq).cloned()
                        }
                    };
                    if let Some(w) = w {
                        let _ = w.send(frame).await;
                        continue;
                    }
                }
                if in_tx.send(frame).await.is_err() {
                    break;
                }
            }
        };
        let mut aborted = closed;
        tokio::spawn(async move {
            tokio::select! {
                _ = route => {}
                _ = aborted.wait_for(|c| *c) => {}
            }
            waiting.lock().unwrap().clear();
            closed_tx.send_replace(true);
        });
        (peer, in_rx)
    }

    /// A fresh `seq` for a request.
    pub fn seq(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    /// Send a request (its `seq` from `self.seq()`) and wait for its reply.
    pub async fn request(&self, frame: Frame) -> Result<Frame> {
        self.request_stream(frame).await?.next().await
    }

    /// Send a request whose replies stream.
    pub async fn request_stream(&self, frame: Frame) -> Result<Replies> {
        let seq = frame
            .message
            .request_seq()
            .ok_or_else(|| Error::Protocol(format!("{} is not a request", frame.message.name())))?;
        let (tx, rx) = mpsc::channel(REPLIES);
        self.waiting.lock().unwrap().insert(seq, tx);
        if *self.closed.borrow() {
            self.waiting.lock().unwrap().remove(&seq);
            return Err(Error::Protocol("peer closed".into()));
        }
        let mut closed = self.closed.clone();
        let sent = tokio::select! {
            r = self.tx.send(frame) => r,
            _ = closed.wait_for(|c| *c) => Err(Error::Protocol("peer closed".into())),
        };
        if let Err(e) = sent {
            self.waiting.lock().unwrap().remove(&seq);
            return Err(e);
        }
        Ok(Replies {
            rx,
            seq,
            tx: self.tx.clone(),
            state: Stream::Waiting,
            rt: tokio::runtime::Handle::current(),
        })
    }

    /// A control call: `Request{method, args}` → the `Reply` value.
    pub async fn call(&self, method: &str, args: serde_json::Value) -> Result<serde_json::Value> {
        let f = self.call_frame(method, args, None).await?;
        match f.message {
            Message::Reply { value, .. } => Ok(value),
            other => Err(Error::Protocol(format!(
                "{method}: unexpected {}",
                other.name()
            ))),
        }
    }

    /// A control call with an Arrow body each way.
    pub async fn call_frame(
        &self,
        method: &str,
        args: serde_json::Value,
        body: Option<arrow_array::RecordBatch>,
    ) -> Result<Frame> {
        let msg = Message::Request {
            seq: self.seq(),
            method: method.to_string(),
            args,
        };
        self.request(Frame { message: msg, body }).await
    }

    /// Send a frame that expects no reply (a push, or a reply to the peer's request).
    pub async fn send(&self, frame: Frame) -> Result<()> {
        self.tx.send(frame).await
    }

    pub async fn send_message(&self, m: Message) -> Result<()> {
        self.tx.send_message(m).await
    }

    /// Reply to the peer's request `seq` with a value or an error.
    pub async fn reply(&self, seq: u64, r: Result<serde_json::Value>) -> Result<()> {
        self.reply_frame(seq, r.map(|v| (v, None))).await
    }

    pub async fn reply_frame(
        &self,
        seq: u64,
        r: Result<(serde_json::Value, Option<arrow_array::RecordBatch>)>,
    ) -> Result<()> {
        let frame = match r {
            Ok((value, body)) => Frame {
                message: Message::Reply { seq, value },
                body,
            },
            Err(e) => Frame::new(Message::Error {
                seq,
                kind: e.kind().into(),
                message: e.text(),
            }),
        };
        self.tx.send(frame).await
    }

    /// Treat the peer as dead although its connection is still open (its process exited,
    /// a child it forked holds the socket): every waiting request fails and routing stops.
    pub fn abort(&self) {
        self.waiting.lock().unwrap().clear();
        self.closed_tx.send_replace(true);
    }

    pub fn is_closed(&self) -> bool {
        *self.closed.borrow()
    }

    /// Resolves when the connection is gone.
    pub async fn wait_closed(&self) {
        let mut c = self.closed.clone();
        let _ = c.wait_for(|c| *c).await;
    }

    /// Close our sending side.
    pub async fn close(&self) {
        self.tx.close().await;
    }
}
