//! FGP frames and Link messages.
//!
//! A frame is a 21-byte head (kind u8, stream u64, seq or credit bytes u64, payload length u32,
//! little-endian) and its payload: the stream name, an inline body, an arena ref (offset u64,
//! len u64) or a failure reason. A message body is a u32 LE length, JSON meta (language-neutral),
//! zero padding to a multiple of 64 bytes, then the Arrow IPC stream of its batch, if it has one.

mod msg;

pub use msg::{Call, DeviceRef, Mark, Msg, Reply, Rpc};

use crate::{Error, Reader, Result};
use arrow_buffer::Buffer;

pub const HEAD: usize = 21;

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Frame {
    Open {
        stream: u64,
        name: String,
    },
    Data {
        stream: u64,
        seq: u64,
        body: Body,
    },
    /// The receiver grants `bytes` more.
    Credit {
        stream: u64,
        bytes: u64,
    },
    Close {
        stream: u64,
        seq: u64,
    },
    Fail {
        stream: u64,
        seq: u64,
        reason: String,
    },
}

/// A message body: inline bytes, or a range of the carrier's shared arena.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Body {
    Inline(Buffer),
    Ref { offset: u64, len: u64 },
}

impl Frame {
    pub fn encode(&self) -> Vec<u8> {
        let (kind, stream, n, payload): (u8, u64, u64, &[u8]) = match self {
            Frame::Open { stream, name } => (1, *stream, 0, name.as_bytes()),
            Frame::Data {
                stream,
                seq,
                body: Body::Inline(b),
            } => (2, *stream, *seq, b.as_slice()),
            Frame::Data {
                stream,
                seq,
                body: Body::Ref { offset, len },
            } => {
                let r = [offset.to_le_bytes(), len.to_le_bytes()].concat();
                return [&head(3, *stream, *seq, 16)[..], &r].concat();
            }
            Frame::Credit { stream, bytes } => (4, *stream, *bytes, &[]),
            Frame::Close { stream, seq } => (5, *stream, *seq, &[]),
            Frame::Fail {
                stream,
                seq,
                reason,
            } => (6, *stream, *seq, reason.as_bytes()),
        };
        [&head(kind, stream, n, payload.len())[..], payload].concat()
    }

    /// The payload length that follows a head.
    pub fn payload_len(head: &[u8; HEAD]) -> usize {
        u32::from_le_bytes(head[17..].try_into().unwrap()) as usize
    }

    /// Decodes a head and its payload; an inline body is a slice of `frame`, not a copy.
    pub fn decode(frame: Buffer) -> Result<Frame> {
        let mut r = Reader::new(&frame, "frame");
        let (kind, stream, n) = (r.take(1)?[0], r.u64()?, r.u64()?);
        let len = r.u32()? as usize;
        let payload = r.take(len)?;
        r.end()?;
        let text =
            || String::from_utf8(payload.to_vec()).map_err(|_| Error::Corrupt("frame text".into()));
        Ok(match kind {
            1 => Frame::Open {
                stream,
                name: text()?,
            },
            2 => Frame::Data {
                stream,
                seq: n,
                body: Body::Inline(frame.slice(HEAD)),
            },
            3 => {
                let mut r = Reader::new(payload, "arena ref");
                Frame::Data {
                    stream,
                    seq: n,
                    body: Body::Ref {
                        offset: r.u64()?,
                        len: r.u64()?,
                    },
                }
            }
            4 => Frame::Credit { stream, bytes: n },
            5 => Frame::Close { stream, seq: n },
            6 => Frame::Fail {
                stream,
                seq: n,
                reason: text()?,
            },
            k => return Err(Error::Corrupt(format!("frame kind {k}"))),
        })
    }
}

fn head(kind: u8, stream: u64, n: u64, len: usize) -> [u8; HEAD] {
    let len = u32::try_from(len).expect("frame payload under 4 GiB");
    let head = [
        &[kind][..],
        &stream.to_le_bytes(),
        &n.to_le_bytes(),
        &len.to_le_bytes(),
    ]
    .concat();
    head.try_into().unwrap()
}

#[cfg(test)]
mod tests;
