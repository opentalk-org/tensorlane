//! FGP frames and Link messages.
//!
//! A frame is a 21-byte head (kind u8, stream u64, seq or credit bytes u64, payload length u32,
//! little-endian) and its payload: the stream name, an inline body, an arena ref (offset u64,
//! len u64) or a failure reason. A message body is a u32 LE length, JSON meta (language-neutral),
//! zero padding to a multiple of 64 bytes, then the Arrow IPC stream of its batch, if it has one.
//! Batch-carrying variants send their batch as the IPC body. Hand-written: a reader learns the
//! payload length from the fixed head before the payload arrives, and an inline body or batch is a
//! slice of the received buffer, not a copy.

use crate::ids::{FileId, GenId, JobId, Key, Pos, PosRange, TableId};
use crate::{Error, Result, record::JobState};
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::{reader::StreamDecoder, writer::StreamWriter};
use serde::{Deserialize, Serialize};
use std::ops::Range;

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
            Frame::Data { stream, seq, body: Body::Inline(b) } => (2, *stream, *seq, b.as_slice()),
            Frame::Data { stream, seq, body: Body::Ref { offset, len } } => {
                let r = [offset.to_le_bytes(), len.to_le_bytes()].concat();
                return [&head(3, *stream, *seq, 16)[..], &r].concat();
            }
            Frame::Credit { stream, bytes } => (4, *stream, *bytes, &[]),
            Frame::Close { stream, seq } => (5, *stream, *seq, &[]),
            Frame::Fail { stream, seq, reason } => (6, *stream, *seq, reason.as_bytes()),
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
            k => return Err(Error::Corrupt(format!("frame kind {k}"))),
        })
    }
}

fn head(kind: u8, stream: u64, n: u64, len: usize) -> [u8; HEAD] {
    let len = u32::try_from(len).expect("frame payload under 4 GiB");
    let head = [&[kind][..], &stream.to_le_bytes(), &n.to_le_bytes(), &len.to_le_bytes()].concat();
    head.try_into().unwrap()
}

const ALIGN: usize = 64;

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub enum Msg {
    /// A worker call; the arguments are the body.
    Call(Call),
    /// Arguments, results, yields and query rows.
    Batch(#[serde(skip, default = "empty")] RecordBatch),
    /// A user error: type name, message and traceback text.
    Error {
        type_name: String,
        message: String,
        traceback: String,
    },
    /// Edge rows read from or written to `file`.
    Rows {
        #[serde(skip, default = "empty")]
        batch: RecordBatch,
        file: FileId,
    },
    /// Retracted positions.
    Void(Vec<PosRange>),
    Mark(Mark),
    /// A CUDA tensor shared through CUDA IPC.
    Device(DeviceRef),
    /// The reader is done with the device ref of this id.
    Release(u64),
    Rpc(Rpc),
    Reply(Reply),
    /// A publish part, node to coordinator; its failure records are the body.
    Part(Part),
    /// Coordinator to node: the stream's parts up to `seq` are committed, and `ids` refills the
    /// gen's file-id block (empty for none).
    Ack {
        seq: u64,
        ids: Range<u64>,
    },
}

/// One part of the publish stream `(generation, table)`, identified by `seq` alone.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct Part {
    pub generation: GenId,
    pub table: TableId,
    pub seq: u64,
    pub cells: Vec<CellFile>,
    /// Retracted rows, resolved by the node: `(fragment, offsets)`.
    pub voids: Vec<(FileId, Vec<u32>)>,
    /// Files read live that the last notice had not shown committed.
    pub deps: Vec<FileId>,
    pub round: Round,
    /// Failure records: `_id`, `column`, `error_type`, `message`, `traceback`.
    #[serde(skip, default = "empty")]
    pub errors: RecordBatch,
}

/// A written cell run `c<id>`: `column` under `op_key` on `fragment`; `value_type` is the Arrow
/// type's text form and `tail` the bytes of its key-map run.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct CellFile {
    pub id: FileId,
    pub fragment: FileId,
    pub column: String,
    pub op_key: Key,
    pub value_type: String,
    pub rows: u64,
    pub failed: u64,
    pub size: u64,
    pub tail: Range<u64>,
}

/// When a part wants its round.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Round {
    Interval,
    /// The node's upload window is full, or its job ended.
    Now,
}

/// A worker call, for any language.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct Call {
    pub op_key: Key,
    pub call_key: Key,
    pub seed: u64,
    /// The launcher's language tag.
    pub lang: String,
    /// The symbol in the bundle.
    pub entry: String,
    #[serde(skip, default = "empty")]
    pub args: RecordBatch,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Mark {
    /// The producer emits nothing more at or below this position.
    Advanced(Pos),
    /// The producer is done.
    End,
    /// Committed up to this version.
    Settled(u64),
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct DeviceRef {
    pub id: u64,
    /// Device UUID.
    pub device: [u8; 16],
    /// The raw CUDA IPC memory handle.
    pub handle: Vec<u8>,
    pub offset: u64,
    pub len: u64,
    pub dtype: String,
    pub shape: Vec<u64>,
    pub strides: Vec<i64>,
}

/// Client requests. Rows follow a request as `Batch` messages on its stream, and query results
/// come back the same way.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Rpc {
    Define {
        table: String,
    },
    Append {
        table: String,
    },
    Update {
        table: String,
        id: String,
    },
    Delete {
        table: String,
        ids: Vec<String>,
    },
    /// Submit the graph IR (fg-logic's canonical bytes).
    Run {
        ir: Vec<u8>,
    },
    Wait {
        job: JobId,
    },
    Sql {
        query: String,
    },
    Get {
        table: String,
        column: String,
    },
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Reply {
    Done,
    Job(JobId),
    State(JobState),
}

fn empty() -> RecordBatch {
    RecordBatch::new_empty(std::sync::Arc::new(arrow_schema::Schema::empty()))
}

impl Msg {
    fn batch_mut(&mut self) -> Option<&mut RecordBatch> {
        match self {
            Msg::Call(Call { args: b, .. })
            | Msg::Batch(b)
            | Msg::Rows { batch: b, .. }
            | Msg::Part(Part { errors: b, .. }) => Some(b),
            _ => None,
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let meta = serde_json::to_vec(self).expect("messages serialize");
        let mut out = (meta.len() as u32).to_le_bytes().to_vec();
        out.extend(meta);
        out.resize(out.len().next_multiple_of(ALIGN), 0);
        let (Msg::Call(Call { args: batch, .. })
        | Msg::Batch(batch)
        | Msg::Rows { batch, .. }
        | Msg::Part(Part { errors: batch, .. })) = self
        else {
            return Ok(out);
        };
        let mut w = StreamWriter::try_new(out, &batch.schema())?;
        w.write(batch)?;
        Ok(w.into_inner()?)
    }

    /// Decodes without copying the batch when `buf` is 64-byte aligned.
    pub fn decode(buf: Buffer) -> Result<Msg> {
        let mut r = Reader::new(&buf, "message");
        let len = r.u32()? as usize;
        let meta = r.take(len)?;
        let corrupt = |e: &dyn std::fmt::Display| Error::Corrupt(format!("message: {e}"));
        let mut msg: Msg = serde_json::from_slice(meta).map_err(|e| corrupt(&e))?;
        let Some(slot) = msg.batch_mut() else {
            return Ok(msg);
        };
        let mut body = buf.slice((4 + len).next_multiple_of(ALIGN).min(buf.len()));
        *slot = StreamDecoder::new().decode(&mut body)?.ok_or_else(|| corrupt(&"no batch"))?;
        Ok(msg)
    }
}

/// Reads little-endian fields of a `what`; running out or bytes left over is `Corrupt`.
struct Reader<'a> {
    b: &'a [u8],
    what: &'static str,
}

impl<'a> Reader<'a> {
    fn new(b: &'a [u8], what: &'static str) -> Reader<'a> {
        Reader { b, what }
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (head, rest) = self.b.split_at_checked(n).ok_or_else(|| self.corrupt("short"))?;
        self.b = rest;
        Ok(head)
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn end(self) -> Result<()> {
        match self.b.is_empty() {
            true => Ok(()),
            false => Err(self.corrupt("trailing bytes")),
        }
    }
    fn corrupt(&self, why: &str) -> Error {
        Error::Corrupt(format!("{}: {why}", self.what))
    }
}

#[cfg(test)]
#[path = "tests/wire.rs"]
mod tests;
