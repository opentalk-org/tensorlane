//! Link messages. Batch-carrying variants send their batch as the IPC body.

use crate::ids::{FileId, JobId};
use crate::{Error, Reader, Result, key::Key, pos::Pos, pos::PosRange, record::JobState};
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::{reader::StreamDecoder, writer::StreamWriter};
use serde::{Deserialize, Serialize};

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
    pub(super) fn batch_mut(&mut self) -> Option<&mut RecordBatch> {
        match self {
            Msg::Call(Call { args: b, .. }) | Msg::Batch(b) | Msg::Rows { batch: b, .. } => Some(b),
            _ => None,
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let meta = serde_json::to_vec(self).expect("messages serialize");
        let mut out = (meta.len() as u32).to_le_bytes().to_vec();
        out.extend(meta);
        out.resize(out.len().next_multiple_of(ALIGN), 0);
        let (Msg::Call(Call { args: batch, .. }) | Msg::Batch(batch) | Msg::Rows { batch, .. }) =
            self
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
        *slot = StreamDecoder::new()
            .decode(&mut body)?
            .ok_or_else(|| corrupt(&"no batch"))?;
        Ok(msg)
    }
}
