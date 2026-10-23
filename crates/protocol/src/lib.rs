//! FGP, the Fieldgraph protocol: graph definitions the client sends, job plans the
//! coordinator leases to node runtimes, and the messages every process exchanges
//! (design §6). Shared by every process and by non-Rust workers (the JSON header plus
//! Arrow IPC body is language-neutral).

mod control;
mod frame;
mod graph;
mod message;

pub use control::{CallRecord, CallStatus, CommitRecord, ControlPlane, Placement, Progress};
pub use frame::{
    BodyKind, Frame, FrameSplitter, HANDLES, PRODUCER, RawFrame, decode_frame, decode_raw,
    encode_frame, encode_raw, ipc_bytes, ipc_decode, split_handles, worker_body,
};
pub use graph::{
    ArgSpec, ArgValue, BY_BUCKETS, BatchSpec, CallPlan, CodeRef, ColumnSpec, GraphSpec, JobPlan,
    LoopPlan, NodeKind, NodeSpec, OpOptions, OpSpec, ParamSpec, RunRequest, Shape, TableSource,
    TableSpec, Target, WorkerSpec,
};
pub use message::{BatchMode, Message, RankPlace, Resources, StreamStart, WireError};
