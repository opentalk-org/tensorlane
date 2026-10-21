use serde::{Deserialize, Serialize};

use crate::{CallRecord, CommitRecord, JobPlan, RunRequest};

/// FGP messages (design §6). Row data never travels in the JSON header: messages that carry
/// rows (`Batch`, `Result`, `Rows`, `Yield`, `Return`, `SqlRows`) have an Arrow IPC body.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Message {
    Hello {
        process: String,
        role: String,
        project: String,
        worker: Option<String>,
        ops: Vec<String>,
        language: String,
        transports: Vec<String>,
        host: String,
        token: Option<String>,
    },
    Assign {
        op: String,
        op_key: String,
        bundle: Option<String>,
        entry: String,
        init: String,
    },
    /// Body: the input columns of one batch (blobs as hashes).
    Batch {
        seq: u64,
        op: String,
        node: String,
    },
    /// Body: outputs, plus per-row errors in `__fg_error*` columns.
    Result {
        seq: u64,
    },
    Read {
        call: String,
        param: String,
        from: u64,
        max_rows: u32,
    },
    Rows {
        call: String,
        param: String,
        end: bool,
    },
    Yield {
        call: String,
    },
    Return {
        call: String,
    },
    Fetch {
        hash: String,
        offset: u64,
        len: Option<u64>,
    },
    Blob {
        hash: String,
        offset: u64,
    },
    Log {
        job: String,
        op: String,
        stream: String,
        line: String,
    },
    Commit(CommitRecord),
    Ack {
        seq: u64,
    },
    Lease {
        plan: Box<JobPlan>,
        generation: u64,
    },
    Heartbeat {
        generation: u64,
    },
    Cancel {
        job: String,
    },
    Submit(Box<RunRequest>),
    Submitted {
        job: String,
    },
    Sql {
        query: String,
        params: serde_json::Value,
    },
    /// Body: one batch of a query result.
    SqlRows {
        end: bool,
    },
    CallDone(CallRecord),
    Error {
        kind: String,
        message: String,
    },
}
