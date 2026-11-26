//! FGP messages (spec 3.34). Every variant is header JSON tagged `{"type": ...}` (spec 3.22).
//! Row data and binary fields never travel in the header: they are the frame's body.

use std::collections::BTreeMap;

use fg_core::{Error, Key, Result};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::control::*;
use crate::graph::BatchSpec;

/// `env` of every message on an ordered stream (spec 3.18). pipe: random 64 bits per stream
/// per sender process; key: 1, 2, ... no gaps; from: lowest unacked key at send time.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Env {
    pub pipe: u64,
    pub key: u64,
    pub from: u64,
}

/// The protocol version a `Hello` carries; a mismatch gets one `Error` naming both and only
/// `update` is served (spec 3.34).
pub const PROTOCOL: u32 = 1;
/// A `Hello` is at most 1 MiB (spec 3.24).
pub const HELLO_MAX: usize = 1 << 20;

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(tag = "type")]
pub enum Message {
    /// First message on every connection, both ways. The dialing side lists the transports
    /// it supports; the accepting side answers with the one chosen, or an `Error` alone.
    /// The fields after `code` default, so an older peer's Hello still parses and gets the
    /// version error.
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
        /// A worker that is not Python: the version of the code serving each of its `ops`.
        #[serde(default)]
        code: BTreeMap<String, String>,
        #[serde(default)]
        graphs: Vec<Key>,
        #[serde(default)]
        protocol: u32,
        /// Random, drawn once per process start.
        #[serde(default)]
        process_start: u64,
        /// Leases of the same node process reconnecting (6.29).
        #[serde(default)]
        leases: Vec<LeaseReport>,
        /// The accepting side's answer to a first connection names the new session (24 random
        /// hex); each further connection of that peer sends it back (spec 3.9).
        #[serde(default)]
        session: Option<String>,
        /// A further connection of a session: true = a bulk connection, false = a path one
        /// (spec 3.9, 3.12).
        #[serde(default)]
        bulk: bool,
    },
    /// node → worker: an op this worker serves in a job.
    Assign {
        job: String,
        op: String,
        op_key: Key,
        bundle: Option<Key>,
        entry: Key,
        init: String,
        batch: Option<BatchSpec>,
        /// The client's working directory when the worker runs on the client's machine.
        workdir: Option<String>,
    },
    /// Body: the input columns of one batch, without `_id` (blobs as hashes).
    Batch {
        seq: u64,
        job: String,
        op: String,
        node: String,
        mode: BatchMode,
        /// For a fused worker: the index of the process on the receiving node that must run it.
        #[serde(default)]
        process: Option<u32>,
        #[serde(default)]
        stream: Option<StreamStart>,
        /// The call reads stream parameters: the worker asks for their rows with `Read`.
        #[serde(default)]
        feed: bool,
    },
    /// Body: outputs, per-row errors in `errors`.
    Result {
        seq: u64,
        errors: Vec<WireError>,
        worker: String,
        #[serde(default)]
        seconds: Option<f64>,
        #[serde(default)]
        gpu_seconds: Option<f64>,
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
        #[serde(default)]
        gpu_seconds: Option<f64>,
    },
    /// Body: the call's return value (column `value`, one row), if it returned one.
    Return {
        seq: u64,
        call: u64,
        errors: Vec<WireError>,
    },
    /// Content-addressed bytes by hash: `len` bytes from `offset` (to the end without `len`).
    Fetch {
        seq: u64,
        hash: Key,
        offset: u64,
        len: Option<u64>,
        #[serde(default)]
        loc: Option<BlobLoc>,
    },
    /// Body: one row of bytes. On the same machine `path` names the cached file instead.
    Blob {
        seq: u64,
        hash: Key,
        offset: u64,
        path: Option<String>,
    },
    Log {
        job: String,
        op: String,
        stream: String,
        line: String,
    },
    /// Cumulative ack of one ordered stream; key = PipeRecv::released() (spec 3.19).
    Ack {
        pipe: u64,
        key: u64,
    },
    /// Always one whole message (spec 3.30); a higher generation of the same job replaces the
    /// node's lease of it; the lease ends only by the list of spec 3.8.
    Lease {
        env: Env,
        lease: Box<LeaseSpec>,
    },
    /// One frame of a split message (spec 3.9, 3.12); payload: bytes of the encoded frame.
    Chunk {
        chunk: Chunk,
    },
    /// Rebalance: give up to `give` unread units (spec 6.31, 7.5); answered by
    /// `Publish.shrunk` on that lease's publish stream.
    Shrink {
        env: Env,
        job: String,
        generation: u64,
        set: String,
        give: u32,
    },
    /// The node drops its sealed copy (spec 7.7).
    SecretRevoked {
        env: Env,
        project: String,
        name: String,
    },
    /// The job's whole route table, replacing the node's (spec 6.29, 6.31, 7.8).
    Peers {
        env: Env,
        peers: Peers,
    },
    /// env on coordinator → node only (None to a worker); calls: a DDP group or one call;
    /// lease: one generation to end.
    Cancel {
        #[serde(default)]
        env: Option<Env>,
        job: String,
        #[serde(default)]
        calls: Option<Vec<String>>,
        #[serde(default)]
        lease: Option<u64>,
    },
    /// Job ended; the node drops the job's state (spec 6.23).
    JobDone {
        env: Env,
        job: String,
    },
    /// After each commit; control body (spec 3.36).
    Committed {
        env: Env,
        committed: Committed,
    },
    /// Page lookup of a new index segment, own stream on bulk connections; no env: a node
    /// waits for it by segment name.
    IndexPages {
        project: String,
        table: String,
        pages: IndexPages,
    },
    /// A node's publish; control body (inline parts, ids, schema, known) (spec 3.27).
    Publish {
        env: Env,
        publish: Publish,
    },
    /// Reply to the publish whose stream key is `key` on stream `pipe`.
    Published {
        pipe: u64,
        key: u64,
        ack: PublishAck,
    },
    /// Edge batch; body: rows, cells, or (hash, bytes) blobs per `kind`.
    Push {
        env: Env,
        job: String,
        generation: u64,
        edge: EdgeId,
        kind: RowKind,
        end: bool,
        #[serde(default)]
        fragment: Option<FragmentRef>,
    },
    /// Once a second on the node uplink stream; also the liveness signal (spec 6.26). ops:
    /// the latest cumulative `Progress` per op of the lease ("" = lease total); units_left:
    /// leased units not begun, per rebalanceable stage set.
    Progress {
        env: Env,
        job: String,
        generation: u64,
        node: String,
        ops: BTreeMap<String, Progress>,
        #[serde(default)]
        edges_down: Vec<EdgeId>,
        units_left: BTreeMap<String, u32>,
    },
    /// Body: one batch of a query result; `seq` is the `sql` request's, by which `Peer`
    /// routes it; `end` closes the stream.
    SqlRows {
        seq: u64,
        env: Env,
        end: bool,
    },
    /// A control call: `method` names it, `args` are its JSON arguments as received (each
    /// handler parses them once with `parse_args`), the body an optional control body. env:
    /// Some on the `upload` and `actor_call` streams, None on every other request.
    Request {
        seq: u64,
        method: String,
        args: Box<RawValue>,
        #[serde(default)]
        env: Option<Env>,
    },
    Reply {
        seq: u64,
        value: Box<RawValue>,
    },
    /// The receiver no longer reads the arena region at `offset` (shared-memory transport;
    /// consumed by the transport, never delivered).
    Release {
        offset: u64,
    },
    /// node → worker: GPU handles this worker exported (body: one binary column) that no
    /// reader will open; the worker releases them.
    Discard {},
    /// The receiver no longer reads the buffer it was lent as `Ref` `lend`.
    Unref {
        lend: u64,
    },
    /// The request `seq` failed; ids: DuplicateId ids, BlobGone hashes, BundleMissing hash,
    /// [table, column] of TypeConflict, [name] of SecretRevoked.
    Error {
        seq: u64,
        kind: String,
        message: String,
        #[serde(default)]
        ids: Option<Vec<String>>,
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
            Message::Ack { .. } => "Ack",
            Message::Lease { .. } => "Lease",
            Message::Chunk { .. } => "Chunk",
            Message::Shrink { .. } => "Shrink",
            Message::SecretRevoked { .. } => "SecretRevoked",
            Message::Peers { .. } => "Peers",
            Message::Cancel { .. } => "Cancel",
            Message::JobDone { .. } => "JobDone",
            Message::Committed { .. } => "Committed",
            Message::IndexPages { .. } => "IndexPages",
            Message::Publish { .. } => "Publish",
            Message::Published { .. } => "Published",
            Message::Push { .. } => "Push",
            Message::Progress { .. } => "Progress",
            Message::SqlRows { .. } => "SqlRows",
            Message::Request { .. } => "Request",
            Message::Reply { .. } => "Reply",
            Message::Release { .. } => "Release",
            Message::Discard { .. } => "Discard",
            Message::Unref { .. } => "Unref",
            Message::Error { .. } => "Error",
        }
    }

    /// The envelope of a message on an ordered stream; None otherwise.
    pub fn env(&self) -> Option<Env> {
        match self {
            Message::Lease { env, .. }
            | Message::Shrink { env, .. }
            | Message::SecretRevoked { env, .. }
            | Message::Peers { env, .. }
            | Message::JobDone { env, .. }
            | Message::Committed { env, .. }
            | Message::Publish { env, .. }
            | Message::Push { env, .. }
            | Message::Progress { env, .. }
            | Message::SqlRows { env, .. } => Some(*env),
            Message::Cancel { env, .. } | Message::Request { env, .. } => *env,
            _ => None,
        }
    }

    /// `Error{seq, kind, message, ids}` of `e` (spec 2.1).
    pub fn error(seq: u64, e: &Error) -> Message {
        let w = WireError::from(e);
        Message::Error {
            seq,
            kind: w.error_type,
            message: w.message,
            ids: w.ids,
        }
    }

    /// The error of an `Error` message; None for others.
    pub fn as_error(&self) -> Option<Error> {
        let Message::Error {
            kind, message, ids, ..
        } = self
        else {
            return None;
        };
        let w = WireError {
            row: 0,
            attempt: 0,
            error_type: kind.clone(),
            message: message.clone(),
            traceback: String::new(),
            out_of_memory: false,
            ids: ids.clone(),
        };
        Some(w.to_error())
    }
}

/// A frame header as `Message`. serde cannot read a `RawValue` inside an internally tagged
/// enum (it buffers the variant first), so `Request` and `Reply` are read through their own
/// structs; every other variant through the derive. Every JSON → `Message` parse goes here.
pub(crate) fn from_json(bytes: &[u8]) -> Result<Message> {
    #[derive(Deserialize)]
    struct Tag {
        #[serde(rename = "type")]
        kind: String,
    }
    #[derive(Deserialize)]
    struct Req {
        seq: u64,
        method: String,
        args: Box<RawValue>,
        #[serde(default)]
        env: Option<Env>,
    }
    #[derive(Deserialize)]
    struct Rep {
        seq: u64,
        value: Box<RawValue>,
    }
    // Our own encoder writes the tag first; other writers (worker.py) may not.
    let kind = if bytes.starts_with(br#"{"type":"Request""#) {
        "Request".to_string()
    } else if bytes.starts_with(br#"{"type":"Reply""#) {
        "Reply".to_string()
    } else {
        match serde_json::from_slice::<Message>(bytes) {
            Ok(m) => return Ok(m),
            Err(e) => match serde_json::from_slice::<Tag>(bytes) {
                Ok(t) if t.kind == "Request" || t.kind == "Reply" => t.kind,
                _ => return Err(Error::protocol(e)),
            },
        }
    };
    if kind == "Request" {
        let r: Req = serde_json::from_slice(bytes).map_err(Error::protocol)?;
        Ok(Message::Request {
            seq: r.seq,
            method: r.method,
            args: r.args,
            env: r.env,
        })
    } else {
        let r: Rep = serde_json::from_slice(bytes).map_err(Error::protocol)?;
        Ok(Message::Reply {
            seq: r.seq,
            value: r.value,
        })
    }
}

/// Parses a request's arguments into the handler's own struct.
pub fn parse_args<T: serde::de::DeserializeOwned>(args: &RawValue) -> Result<T> {
    serde_json::from_str(args.get()).map_err(|e| Error::Protocol(format!("bad arguments: {e}")))
}

/// Writes a value as request arguments or a reply value.
pub fn to_raw<T: serde::Serialize>(value: &T) -> Result<Box<RawValue>> {
    serde_json::value::to_raw_value(value).map_err(Error::protocol)
}
