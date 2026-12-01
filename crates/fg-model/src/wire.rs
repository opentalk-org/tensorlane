//! Link messages. A message body is a u32 LE length, JSON meta (language-neutral), zero padding to
//! a multiple of 64 bytes, then the Arrow IPC stream of its batch, if it has one. Batch-carrying
//! variants (`Msg::batch`) send their batch as the IPC body. A message encodes to segments
//! (`Encoded`) whose IPC buffers share the batch's memory, so a carrier writes them straight to
//! their destination; decoding a 64-byte-aligned buffer does not copy the batch.
//!
//! Streams (docs/contracts.md §2.2): `rpc/<n>`, `notice`, `node`, `lease/<gen>`,
//! `publish/<gen>/<table>`, `edge/<writer>/<table>/<follower>`, `feed/<producer>/<table>/<consumer>`,
//! `call/<n>`, `init/<instance>`, `blob/<n>`, `actor/<name>/<seq>`. Variants and fields are only
//! appended, so `tests/testdata/messages.jsonl` only grows.

use crate::frame::Reader;
pub use crate::frame::{Body, Encoded, Frame, HEAD};
use crate::ids::{FileId, GenId, Key, Pos, PosRange, TableId};
pub use crate::lease::*;
pub use crate::part::*;
pub use crate::rpc::{Reply, Rpc};
use crate::{Error, Result};
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::{reader::StreamDecoder, writer::StreamEncoder};
use serde::{Deserialize, Serialize};
use std::ops::Range;

const ALIGN: usize = 64;

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub enum Msg {
    /// A worker call; the arguments are the body.
    Call(Box<Call>),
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
    Part(Box<Part>),
    /// Coordinator to writer: the stream's parts up to `seq` are committed; `ids` and `blocks`
    /// refill the gen's file-id and position blocks (empty for none). One Ack per round and lease:
    /// `siblings` are the lease's other streams the round committed, each up to its seq.
    Ack {
        seq: u64,
        ids: Range<u64>,
        blocks: Range<i64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        siblings: Vec<(TableId, u64)>,
    },
    Lease(Box<Lease>),
    Ended(Ended),
    Fence(Fence),
    /// An error answer to a request stream.
    Failed(Failure),
    Notice(Notice),
    Subscribe(Subscribe),
    Hello(Hello),
    Welcome(Welcome),
    Beat(Beat),
    Feed(Feed),
    Steal(Steal),
    Stolen(Stolen),
    Refused(Refused),
    BlobGet(BlobGet),
    BlobPut(BlobPut),
    BlobInfo(BlobInfo),
    Init(Init),
    Input(Input),
    Pass(Pass),
    Yield(Yield),
    Checkpoint(Checkpoint),
    Return(Return),
    Stats(CallStats),
    ActorCall(ActorCall),
    Drain(Drain),
    Scale(Scale),
    Push(Push),
    Followers(Followers),
    Landed(Landed),
    Ids(Ids),
    /// On `node`: run `fg cache gc` (temp dirs, env dirs and bundles nothing holds).
    Gc,
    /// Worker to node, in a call of several rows: the rows from this one on are not the call's,
    /// the worker never starts them (it gave them up behind a slow row).
    Gave(u64),
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Mark {
    /// The producer emits nothing more at or below this position.
    Advanced(Pos),
    /// The producer is done.
    End,
    /// Committed up to this version.
    Settled(u64),
    /// Rows whose cells the writer found in a cell run rather than computed: never sent as rows.
    Hits(Hits),
}

/// The rows of `column` a writer took from cache `run`: each row's position and its row in the run.
/// A reader holding those rows reads their values from the run (contracts §8.34).
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Hits {
    pub column: String,
    pub run: Box<crate::record::File>,
    pub rows: Vec<(Pos, u32)>,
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

/// The `fg_model::Error` variant of an error answer.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum ErrorKind {
    Invalid,
    NotFound,
    Oom,
    Transient,
    Failed,
    Corrupt,
    Arrow,
    Plan,
    Conflict,
    Gone,
    Denied,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Failure {
    pub kind: ErrorKind,
    pub message: String,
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
    /// One column per IR param, in name order.
    #[serde(skip, default = "empty")]
    pub args: RecordBatch,
    /// The `Init` a class op or actor call runs on.
    pub instance: Option<Key>,
    /// An actor method.
    pub method: Option<String>,
    /// Stream parameters the worker may `Pass` over.
    pub streams: Vec<String>,
    /// Per-call `TMPDIR`; empty before MVP 5.
    pub tmpdir: String,
    /// A `Batch` op: one call over the argument lists, not one per row.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub batch: bool,
    /// The job's bundle file (contracts §6), set by the node's slots: a pooled worker serves any job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bundle: Option<String>,
}

/// Body: one row of init arguments (and `__fg_resume`).
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct Init {
    pub instance: Key,
    pub entry: String,
    pub seed: u64,
    #[serde(skip, default = "empty")]
    pub body: RecordBatch,
    /// As `Call.bundle`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bundle: Option<String>,
}

/// Worker to node: a new `iter()` over stream parameter `param`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Pass {
    pub param: String,
}

/// Node to worker, body: rows of pass `pass` of `param`.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct Input {
    pub param: String,
    pub pass: u32,
    pub end: bool,
    #[serde(skip, default = "empty")]
    pub body: RecordBatch,
}

/// A call's output for arg row `row`, with `read` the rows consumed so far in the current pass of
/// each stream parameter, in `Call.streams` order. As `Yield`, the body is records yielded.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct Yield {
    pub row: u32,
    #[serde(default)]
    pub read: Vec<u64>,
    #[serde(skip, default = "empty")]
    pub body: RecordBatch,
}

/// Body `[state: large_binary]`: the codec bytes of the state after the last yield; the link
/// holds exactly the rows of `read`.
pub type Checkpoint = Yield;

/// Body `[value]`: a generator's or reduce's return value; `read` is empty from a worker that
/// does not report it.
pub type Return = Yield;

#[derive(Clone, Copy, PartialEq, Debug, Serialize, Deserialize)]
pub struct CallStats {
    pub worker_s: f64,
    pub gpu_seconds: f64,
    /// Seconds the call waited on its blob reads (`fg.calls.blob_s`).
    #[serde(default)]
    pub blob_s: f64,
}

/// `at` (O-D3): the blob's pack location, so a cold read needs no probe.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct BlobGet {
    pub hash: String,
    pub at: Option<[u8; 16]>,
    pub range: Range<u64>,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct BlobInfo {
    pub hash: String,
    pub at: [u8; 16],
    pub len: u64,
}

/// `Batch [data: binary]*` follow; none when the hash is known.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct BlobPut {
    pub hash: Option<String>,
    pub len: u64,
}

/// Body: the call's arguments.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct ActorCall {
    pub seq: u64,
    pub method: String,
    #[serde(skip, default = "empty")]
    pub body: RecordBatch,
}

/// A consumer after a relet asks a producer's node to replay `table` after `after`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Feed {
    pub table: TableId,
    pub consumer: GenId,
    pub after: Option<Pos>,
    pub columns: Vec<String>,
}

/// The first message of `edge/`: `writer` pushes rows of `table` (O-D5).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Push {
    pub table: TableId,
    pub writer: GenId,
}

pub(crate) fn empty() -> RecordBatch {
    RecordBatch::new_empty(std::sync::Arc::new(arrow_schema::Schema::empty()))
}

/// The one list of batch-carrying variants, for `&` and `&mut` alike.
macro_rules! batch_of {
    ($msg:expr, $($m:tt)?) => {
        match $msg {
            Msg::Call(c) => Some(&$($m)? c.args),
            Msg::Batch(b)
            | Msg::Rows { batch: b, .. }
            | Msg::Ids(Ids { body: b, .. })
            | Msg::Init(Init { body: b, .. })
            | Msg::Input(Input { body: b, .. })
            | Msg::Yield(Yield { body: b, .. })
            | Msg::Checkpoint(Checkpoint { body: b, .. })
            | Msg::Return(Return { body: b, .. })
            | Msg::ActorCall(ActorCall { body: b, .. }) => Some(b),
            _ => None,
        }
    };
}

impl Msg {
    /// The batch a batch-carrying message sends as its body.
    pub fn batch(&self) -> Option<&RecordBatch> {
        batch_of!(self,)
    }

    /// The body slot of a batch-carrying message, to fill one built from its meta alone.
    pub fn batch_mut(&mut self) -> Option<&mut RecordBatch> {
        batch_of!(self, mut)
    }

    /// Encodes without copying the batch.
    pub fn encoded(&self) -> Result<Encoded> {
        let meta = serde_json::to_vec(self).expect("messages serialize");
        let mut head = (meta.len() as u32).to_le_bytes().to_vec();
        head.extend(meta);
        head.resize(head.len().next_multiple_of(ALIGN), 0);
        let mut parts = vec![Buffer::from_vec(head)];
        if let Some(batch) = self.batch() {
            let mut w = StreamEncoder::try_new(&batch.schema())?;
            parts.extend(w.encode(batch)?);
            parts.extend(w.finish()?);
        }
        Ok(Encoded(parts))
    }

    /// The encoded message in one buffer.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let e = self.encoded()?;
        let mut out = vec![0; e.len()];
        e.copy_to(&mut out);
        Ok(out)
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

#[cfg(test)]
#[path = "tests/wire.rs"]
mod tests;
