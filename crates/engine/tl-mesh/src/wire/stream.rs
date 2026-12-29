//! One ordered byte stream pair. TCP, QUIC and relayed connections all yield these two types.
use std::future::poll_fn;

use bytes::{Bytes, BytesMut};
use h2::Reason;
use tl_core::{Error, runtime};

use super::frame::MAX_FRAGMENT;

/// QUIC reset code of a stream whose far side is gone.
const GONE: u32 = 1;

/// Why a stream ended early.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Broken {
    /// The other side dropped this stream and keeps the connection.
    Cancelled,
    /// The connection failed. A new one may continue the work.
    Lost(String),
    /// The other side answered with this error, or broke the protocol. Trying again would not help.
    Failed(Error),
}

pub(crate) type Wire<T> = std::result::Result<T, Broken>;

impl From<Broken> for Error {
    fn from(broken: Broken) -> Self {
        match broken {
            Broken::Cancelled => runtime("the peer stopped reading"),
            Broken::Lost(cause) => runtime(format!("peer connection lost: {cause}")),
            Broken::Failed(error) => error,
        }
    }
}
impl From<Error> for Broken {
    fn from(error: Error) -> Self {
        Self::Failed(error)
    }
}
impl From<h2::Error> for Broken {
    fn from(error: h2::Error) -> Self {
        match error.reason() {
            Some(Reason::CANCEL | Reason::NO_ERROR) if error.is_reset() => Self::Cancelled,
            _ => Self::Lost(error.to_string()),
        }
    }
}

pub(crate) fn lost(cause: impl std::fmt::Display) -> Broken {
    Broken::Lost(cause.to_string())
}

pub(crate) enum SendStream {
    Tcp(h2::SendStream<Bytes>),
    Quic(quinn::SendStream),
}

impl SendStream {
    /// Hand `data` to the connection once it has room. Its own windows are wider than any `CreditWindow`,
    /// so they only wait for the network.
    pub async fn send(&mut self, mut data: Bytes) -> Wire<()> {
        match self {
            Self::Quic(stream) => stream.write_chunk(data).await.map_err(|e| match e {
                quinn::WriteError::Stopped(_) => Broken::Cancelled,
                e => lost(e),
            }),
            Self::Tcp(stream) => {
                while !data.is_empty() {
                    stream.reserve_capacity(data.len());
                    let room = poll_fn(|cx| stream.poll_capacity(cx)).await;
                    let Some(room) = room else { return Err(closed(stream).await) };
                    let room = room?.min(data.len());
                    if room > 0 {
                        stream.send_data(data.split_to(room), false)?;
                    }
                }
                Ok(())
            }
        }
    }

    pub fn finish(&mut self) -> Wire<()> {
        match self {
            Self::Tcp(stream) => Ok(stream.send_data(Bytes::new(), true)?),
            Self::Quic(stream) => stream.finish().map_err(lost),
        }
    }

    /// End the stream as if its connection had failed. Dropping it looks like a peer that wants no more.
    pub fn abandon(mut self) {
        match &mut self {
            Self::Tcp(stream) => stream.send_reset(Reason::CONNECT_ERROR),
            // Fails if the stream is over already.
            Self::Quic(stream) => drop(stream.reset(GONE.into())),
        }
    }
}

/// `poll_capacity` does not say why there will be no more room.
async fn closed(stream: &mut h2::SendStream<Bytes>) -> Broken {
    match poll_fn(|cx| stream.poll_reset(cx)).await {
        Ok(Reason::CANCEL | Reason::NO_ERROR) => Broken::Cancelled,
        Ok(reason) => lost(reason),
        Err(e) => e.into(),
    }
}

pub(crate) enum RecvStream {
    /// An HTTP/2 request whose response has not started.
    Opening(h2::client::ResponseFuture),
    Tcp(h2::RecvStream),
    Quic(quinn::RecvStream),
}

impl RecvStream {
    /// The next bytes, or `None` after the last ones. Dropping the future loses nothing.
    pub async fn chunk(&mut self) -> Wire<Option<Bytes>> {
        if let Self::Opening(response) = self {
            *self = Self::Tcp(response.await?.into_body());
        }
        match self {
            Self::Opening(_) => Err(lost("the stream did not open")),
            Self::Tcp(stream) => {
                let Some(data) = stream.data().await.transpose()? else { return Ok(None) };
                // Memory is bounded by the credit of each channel, so the connection never has to stall.
                stream.flow_control().release_capacity(data.len())?;
                Ok(Some(data))
            }
            Self::Quic(stream) => {
                let chunk = stream.read_chunk(usize::MAX, true).await;
                chunk.map(|chunk| chunk.map(|chunk| chunk.bytes)).map_err(|e| match e {
                    quinn::ReadError::Reset(code) if code != GONE.into() => Broken::Cancelled,
                    e => lost(e),
                })
            }
        }
    }
}

/// Cuts a stream into pieces of known length. A piece that arrived whole is not copied.
pub(crate) struct Reader {
    stream: RecvStream,
    chunk: Bytes,
    partial: BytesMut,
}

impl Reader {
    pub fn new(stream: RecvStream) -> Self {
        Self { stream, chunk: Bytes::new(), partial: BytesMut::new() }
    }

    /// Exactly `len` bytes, or `None` if the stream ends before the first of them. Cancel-safe: call it
    /// again with the same `len`.
    pub async fn exact(&mut self, len: usize) -> Wire<Option<Bytes>> {
        loop {
            if self.partial.is_empty() && self.chunk.len() >= len {
                return Ok(Some(self.chunk.split_to(len)));
            }
            if !self.chunk.is_empty() {
                let missing = len - self.partial.len();
                // `len` is only what the peer announced, so memory grows with what arrived.
                self.partial.reserve(missing.min(MAX_FRAGMENT));
                self.partial.extend_from_slice(&self.chunk.split_to(missing.min(self.chunk.len())));
                if self.partial.len() == len {
                    return Ok(Some(std::mem::take(&mut self.partial).freeze()));
                }
            }
            match self.stream.chunk().await? {
                Some(chunk) => self.chunk = chunk,
                None if self.partial.is_empty() => return Ok(None),
                None => return Err(lost("the stream ends inside a frame")),
            }
        }
    }

    /// Whatever arrived next, for a relay that does not look at frames.
    pub async fn any(&mut self) -> Wire<Option<Bytes>> {
        match self.chunk.is_empty() {
            true => self.stream.chunk().await,
            false => Ok(Some(std::mem::take(&mut self.chunk))),
        }
    }
}
