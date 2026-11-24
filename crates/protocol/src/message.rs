use serde::{Deserialize, Serialize};

use crate::{BatchSpec, CallRecord, CommitRecord, JobPlan, Placement};

/// What a batch asks a worker to do with its rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchMode {
    /// 1→1: one value per row.
    Rows,
    /// 1→N: the yields of each row's call.
    Expand,
    /// Start a source call (no rows); its yields are pulled with `Read`.
    Source,
    /// `Batch(cost=fn)`: the cost of each row (column `cost`).
    Costs,
    /// Start a call that reads streams (N→M, N→1, a value call, a per-row call with a
    /// live stream); its yields are pulled with `Read`, its stream rows asked with `Read`.
    Stream,
}

/// How a `Stream` or `Source` batch starts. A `Stream` body has one row with a struct
/// column for each of `row`, `values` and `resume` that is present.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StreamStart {
    pub call_id: String,
    /// The worker seeds the generators the call may draw from (Python `random`, NumPy,
    /// torch) with this, derived from the call key (`seed`), before it starts the call.
    pub seed: u64,
    /// `(param, pass, offset)` where each stream parameter continues.
    pub starts: Vec<(String, u64, u64)>,
    pub rank: u32,
    pub ranks: u32,
    /// Where the rank runs in its DDP group (with more than one rank).
    pub group: Option<RankPlace>,
}

/// A DDP rank's place: the host of rank 0 (the rendezvous), and the rank's index and the
/// group's process count on its own machine.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RankPlace {
    pub master: String,
    pub local_rank: u32,
    pub local_ranks: u32,
}

/// One failed row (or call) after all its attempts, as reported in `Result` / `Yield`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WireError {
    pub row: u32,
    pub attempt: u32,
    pub error_type: String,
    pub message: String,
    pub traceback: String,
    pub out_of_memory: bool,
}

/// Process resources announced in `Hello` (a node: what the machine has; a worker: what
/// it was started with).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Resources {
    pub cpu: f64,
    pub gpu: f64,
    pub memory_bytes: u64,
    /// A node: the memory of each of its GPUs in bytes (0: unknown).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gpu_memory: Vec<u64>,
}

/// Batches of a query result the node sends ahead of the client's acks.
pub const SQL_WINDOW: usize = 8;

/// FGP messages (design §6). Row data never travels in the JSON header: messages that carry
/// rows (`Batch`, `Result`, `Rows`, `Yield`, `Return`, `Blob`, `SqlRows`, `Reply`) carry an
/// Arrow body in the frame. Requests carry a `seq`; their reply carries the same `seq`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Message {
    /// First message on every connection, both ways. The dialing side lists the transports
    /// it supports; the accepting side checks the peer, then answers with the one chosen
    /// (a peer that fails the check gets an `Error` instead).
    Hello {
        process: String,
        role: String,
        project: String,
        worker: Option<String>,
        ops: Vec<String>,
        language: String,
        resources: Resources,
        transports: Vec<String>,
        host: String,
        labels: Vec<String>,
        /// Where peers reach this process (a node's data port).
        listen: Option<String>,
        token: Option<String>,
        /// A worker that is not Python: the version of the code serving each of its `ops`
        /// (a hash of its sources and its dependency lock). It joins the op's key, as the
        /// reached code and package versions of a Python op do (design §3.8).
        #[serde(default)]
        code: std::collections::BTreeMap<String, String>,
    },
    /// node → worker: an op this worker serves in a job. `bundle` is the code bundle hash,
    /// `entry` the hash of the pickled call sites of the job.
    Assign {
        job: String,
        op: String,
        op_key: String,
        bundle: Option<String>,
        entry: String,
        init: String,
        batch: Option<BatchSpec>,
        /// The client's working directory when the worker runs on the client's machine.
        workdir: Option<String>,
    },
    /// Body: the input columns of one batch (blobs as hashes).
    Batch {
        seq: u64,
        job: String,
        op: String,
        node: String,
        mode: BatchMode,
        /// For a fused worker: the index of the process on the receiving node that must
        /// run it (every step of a row runs in one process).
        #[serde(default)]
        process: Option<u32>,
        #[serde(default)]
        stream: Option<StreamStart>,
        /// The call reads stream parameters: the worker asks for their rows with `Read`.
        #[serde(default)]
        feed: bool,
    },
    /// Body: outputs (`Rows`: column `value`; `Expand`: yielded records), per-row errors in
    /// `errors`.
    Result {
        seq: u64,
        errors: Vec<WireError>,
        worker: String,
        /// Seconds the worker spent on the batch: reading it, calling the op, writing the
        /// reply. `None` from a worker that does not measure it.
        #[serde(default)]
        seconds: Option<f64>,
    },
    /// node → worker: the next yields of a running call (`max_rows` = 0 closes it). For
    /// stream parameters: the worker asks for the next rows from a position.
    Read {
        seq: u64,
        call: u64,
        param: String,
        #[serde(default)]
        pass: u64,
        from: u64,
        max_rows: u32,
    },
    /// Body: the next rows of a stream parameter.
    Rows {
        seq: u64,
        call: u64,
        param: String,
        end: bool,
    },
    /// Body: yielded records of a call.
    Yield {
        seq: u64,
        call: u64,
        errors: Vec<WireError>,
        /// Read positions when the chunk ended (JSON), for calls that read streams.
        #[serde(default)]
        positions: Option<String>,
    },
    /// Body: the call's return value (column `value`, one row), if it returned one.
    Return {
        seq: u64,
        call: u64,
        errors: Vec<WireError>,
    },
    /// Content-addressed bytes by hash: `len` bytes from `offset` (to the end without
    /// `len`). A reply carries `BLOB_CHUNK` (8 MB) at most; a reply shorter than that, or
    /// than `len`, is the blob's end.
    Fetch {
        seq: u64,
        hash: String,
        offset: u64,
        len: Option<u64>,
    },
    /// Body: one row, column `bytes` (Binary). On the same machine `path` names the
    /// cached file instead and there is no body.
    Blob {
        seq: u64,
        hash: String,
        offset: u64,
        path: Option<String>,
    },
    Log {
        job: String,
        op: String,
        stream: String,
        line: String,
    },
    Commit {
        seq: u64,
        record: CommitRecord,
    },
    Ack {
        seq: u64,
    },
    /// coordinator → node: a job's plan. The `home` node runs it; every node named in
    /// `placement` starts its share of the worker processes. `generation` fences stale
    /// owners after a re-lease. `credentials`: short-lived options for a client-owned
    /// store (`fg store set`); later ones come from the coordinator's `store_credentials`.
    Lease {
        project: String,
        store: String,
        catalog: String,
        home: String,
        placement: Vec<Placement>,
        plan: Box<JobPlan>,
        generation: u64,
        #[serde(default)]
        credentials: Option<std::collections::BTreeMap<String, String>>,
        /// The job runs in partition leases the node asks for (`next_chunk`), not whole.
        #[serde(default)]
        chunked: bool,
        /// Partition leases given with the job, each as `next_chunk` answers: the node runs
        /// them before it asks for more.
        #[serde(default)]
        given: Vec<serde_json::Value>,
    },
    Heartbeat {
        generation: u64,
    },
    Cancel {
        job: String,
    },
    CallDone {
        seq: u64,
        record: CallRecord,
    },
    /// Body: one batch of a query result; `end` closes the stream of `seq`. The client
    /// acks each batch with `Ack`; the node sends at most `SQL_WINDOW` unacked. A client
    /// that drops the result sends `SqlRows { end: true }` and the node stops the query.
    SqlRows {
        seq: u64,
        end: bool,
    },
    /// A control call between processes (client ↔ coordinator, node ↔ coordinator,
    /// worker → node): `method` names it, `args` are its JSON arguments, the body an
    /// optional Arrow batch.
    Request {
        seq: u64,
        method: String,
        args: serde_json::Value,
    },
    Reply {
        seq: u64,
        value: serde_json::Value,
    },
    /// The receiver no longer reads the arena region at `offset` (shared-memory transport;
    /// consumed by the transport, never delivered).
    Release {
        offset: u64,
    },
    /// node → worker: GPU handles this worker exported (body: one binary column) that no
    /// reader will open; the worker releases them.
    Discard {},
    /// The receiver no longer reads the buffer it was lent as `Ref` `lend` (shared-memory
    /// transport; consumed by the transport, never delivered).
    Unref {
        lend: u64,
    },
    /// The request `seq` failed. `kind` maps back to the same error kind.
    Error {
        seq: u64,
        kind: String,
        message: String,
    },
}

impl Message {
    /// The `seq` of a reply, which routes it to its request.
    pub fn reply_seq(&self) -> Option<u64> {
        match self {
            Message::Result { seq, .. }
            | Message::Yield { seq, .. }
            | Message::Return { seq, .. }
            | Message::Blob { seq, .. }
            | Message::Ack { seq }
            | Message::Reply { seq, .. }
            | Message::Rows { seq, .. }
            | Message::Error { seq, .. }
            | Message::SqlRows { seq, .. } => Some(*seq),
            _ => None,
        }
    }

    /// The `seq` of a request, if this message is one.
    pub fn request_seq(&self) -> Option<u64> {
        match self {
            Message::Batch { seq, .. }
            | Message::Read { seq, .. }
            | Message::Fetch { seq, .. }
            | Message::Commit { seq, .. }
            | Message::CallDone { seq, .. }
            | Message::Request { seq, .. } => Some(*seq),
            _ => None,
        }
    }

    /// Name of the message type, as on the wire.
    pub fn name(&self) -> &'static str {
        match self {
            Message::Hello { .. } => "Hello",
            Message::Assign { .. } => "Assign",
            Message::Batch { .. } => "Batch",
            Message::Result { .. } => "Result",
            Message::Read { .. } => "Read",
            Message::Rows { .. } => "Rows",
            Message::Yield { .. } => "Yield",
            Message::Return { .. } => "Return",
            Message::Fetch { .. } => "Fetch",
            Message::Blob { .. } => "Blob",
            Message::Log { .. } => "Log",
            Message::Commit { .. } => "Commit",
            Message::Ack { .. } => "Ack",
            Message::Lease { .. } => "Lease",
            Message::Heartbeat { .. } => "Heartbeat",
            Message::Cancel { .. } => "Cancel",
            Message::CallDone { .. } => "CallDone",
            Message::SqlRows { .. } => "SqlRows",
            Message::Request { .. } => "Request",
            Message::Reply { .. } => "Reply",
            Message::Release { .. } => "Release",
            Message::Unref { .. } => "Unref",
            Message::Discard { .. } => "Discard",
            Message::Error { .. } => "Error",
        }
    }
}
