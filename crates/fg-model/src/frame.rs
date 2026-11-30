//! FGP frames. A frame is a 21-byte head (kind u8, stream u64, seq or credit bytes u64, payload
//! length u32, little-endian) and its payload: the stream name, an inline body, an arena ref
//! (offset u64, len u64), a failure reason, or the offset of an arena ref the reader released.
//! Hand-written: a reader learns the payload length from the fixed head before the payload
//! arrives, and an inline body is a slice of the received buffer, not a copy. A data frame's body
//! is written from `Encoded` segments straight into its destination.

use crate::{Error, Result};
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
    /// The reader dropped every buffer of the arena ref at `offset`: its range is free.
    Release {
        offset: u64,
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
            Frame::Data { stream, seq, body: Body::Inline(b) } => (2, *stream, *seq, b.as_slice()),
            Frame::Data { stream, seq, body: Body::Ref { offset, len } } => {
                let r = [offset.to_le_bytes(), len.to_le_bytes()].concat();
                return [&head(3, *stream, *seq, 16)[..], &r].concat();
            }
            Frame::Credit { stream, bytes } => (4, *stream, *bytes, &[]),
            Frame::Close { stream, seq } => (5, *stream, *seq, &[]),
            Frame::Fail { stream, seq, reason } => (6, *stream, *seq, reason.as_bytes()),
            Frame::Release { offset } => return [&head(7, 0, 0, 8)[..], &offset.to_le_bytes()].concat(),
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
        let text = || String::from_utf8(payload.to_vec()).map_err(|_| Error::Corrupt("frame text".into()));
        Ok(match kind {
            1 => Frame::Open { stream, name: text()? },
            2 => Frame::Data { stream, seq: n, body: Body::Inline(frame.slice(HEAD)) },
            3 => {
                let mut r = Reader::new(payload, "arena ref");
                Frame::Data { stream, seq: n, body: Body::Ref { offset: r.u64()?, len: r.u64()? } }
            }
            4 => Frame::Credit { stream, bytes: n },
            5 => Frame::Close { stream, seq: n },
            6 => Frame::Fail { stream, seq: n, reason: text()? },
            7 => Frame::Release { offset: Reader::new(payload, "release").u64()? },
            k => return Err(Error::Corrupt(format!("frame kind {k}"))),
        })
    }

    /// The head of a data frame whose inline body of `len` bytes follows.
    pub fn data_head(stream: u64, seq: u64, len: usize) -> [u8; HEAD] {
        head(2, stream, seq, len)
    }
}

fn head(kind: u8, stream: u64, n: u64, len: usize) -> [u8; HEAD] {
    let len = u32::try_from(len).expect("frame payload under 4 GiB");
    let head = [&[kind][..], &stream.to_le_bytes(), &n.to_le_bytes(), &len.to_le_bytes()].concat();
    head.try_into().unwrap()
}

/// An encoded message as segments: the meta, then the IPC stream, whose data buffers share the
/// batch's memory.
pub struct Encoded(pub(crate) Vec<Buffer>);

impl Encoded {
    pub fn len(&self) -> usize {
        self.0.iter().map(|b| b.len()).sum()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn parts(&self) -> &[Buffer] {
        &self.0
    }
    /// Writes the message into `out`, which is `len()` bytes.
    pub fn copy_to(&self, out: &mut [u8]) {
        let mut at = 0;
        for b in &self.0 {
            out[at..at + b.len()].copy_from_slice(b);
            at += b.len();
        }
    }
}

/// Reads little-endian fields of a `what`; running out or bytes left over is `Corrupt`.
pub(crate) struct Reader<'a> {
    b: &'a [u8],
    what: &'static str,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(b: &'a [u8], what: &'static str) -> Reader<'a> {
        Reader { b, what }
    }
    pub(crate) fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (head, rest) = self.b.split_at_checked(n).ok_or_else(|| self.corrupt("short"))?;
        self.b = rest;
        Ok(head)
    }
    pub(crate) fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    pub(crate) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    pub(crate) fn end(self) -> Result<()> {
        match self.b.is_empty() {
            true => Ok(()),
            false => Err(self.corrupt("trailing bytes")),
        }
    }
    pub(crate) fn corrupt(&self, why: &str) -> Error {
        Error::Corrupt(format!("{}: {why}", self.what))
    }
}
