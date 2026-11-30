//! Link messages. A message body is a u32 LE length, JSON meta (language-neutral), zero padding to
//! a multiple of 64 bytes, then the Arrow IPC stream of its batch, if it has one. Batch-carrying
//! variants (`Msg::batch`) send their batch as the IPC body. A message encodes to segments
//! (`Encoded`) whose IPC buffers share the batch's memory, so a carrier writes them straight to
//! their destination; decoding a 64-byte-aligned buffer does not copy the batch.

use crate::formats::Row;
use crate::frame::Reader;
pub use crate::frame::{Body, Encoded, Frame, HEAD};
use crate::ids::{FileId, GenId, JobId, Key, Pos, PosRange, TableId};
use crate::{Error, Result, record::JobState};
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::{reader::StreamDecoder, writer::StreamEncoder};
use serde::{Deserialize, Serialize};
use std::ops::Range;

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
    /// Coordinator to node: run a lease.
    Lease(Lease),
    /// Node to coordinator: the lease ended after publishing `last` parts on its stream.
    Ended(Ended),
    /// Coordinator to node: stop the generation; its job was cancelled or failed.
    Fence(GenId),
}

/// One generation's lease: the graph nodes it runs, which all write `table`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Lease {
    pub job: JobId,
    pub generation: GenId,
    pub table: TableId,
    /// fg-logic's canonical lease IR: the graph and the names of the nodes this lease runs.
    pub ir: Vec<u8>,
    /// Fixed input versions: each existing table the graph names, its id and its head.
    pub heads: Vec<(String, TableId, Option<u64>)>,
    /// A `[block, i]` position block of `table`, persisted before the grant.
    pub block: i64,
    /// The generation's first file-id block.
    pub ids: Range<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Ended {
    pub generation: GenId,
    pub table: TableId,
    pub last: u64,
}

/// One part of the publish stream `(generation, table)`, identified by `seq` alone.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct Part {
    pub generation: GenId,
    pub table: TableId,
    pub seq: u64,
    pub cells: Vec<CellFile>,
    /// Data files (fragments) written.
    pub files: Vec<DataFile>,
    /// The `_id` hashes of a user-keyed table's new rows, sorted and deduplicated within the part.
    pub ids: Vec<IdRow>,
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

/// A written fragment `f<id>`; `columns` are its fields' names and Arrow type text forms.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct DataFile {
    pub id: FileId,
    pub rows: u64,
    pub size: u64,
    pub tail: Range<u64>,
    pub columns: Vec<(String, String)>,
}

/// One new row's `_id` hash, its position (evidence for a failed job) and its address (deleted by
/// a later job's upsert).
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct IdRow {
    pub id: Key,
    pub pos: Pos,
    pub at: Row,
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

/// The one list of batch-carrying variants, for `&` and `&mut` alike.
macro_rules! batch_of {
    ($msg:expr) => {
        match $msg {
            Msg::Call(Call { args: b, .. })
            | Msg::Batch(b)
            | Msg::Rows { batch: b, .. }
            | Msg::Part(Part { errors: b, .. }) => Some(b),
            _ => None,
        }
    };
}

impl Msg {
    /// The batch a batch-carrying message sends as its body.
    pub fn batch(&self) -> Option<&RecordBatch> {
        batch_of!(self)
    }

    fn batch_mut(&mut self) -> Option<&mut RecordBatch> {
        batch_of!(self)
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
