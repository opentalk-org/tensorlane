//! FGP, the Fieldgraph protocol: graph definitions the client sends, job plans the
//! coordinator leases to node runtimes, and the messages every process exchanges
//! (design §6). Shared by every process and by non-Rust workers (the JSON header plus
//! Arrow IPC body is language-neutral).

mod control;
mod frame;
mod graph;
mod message;
pub mod transport;

pub use control::{
    CallRecord, CallStatus, CommitRecord, ControlPlane, Covered, Placement, Progress,
};

pub use frame::{
    BodyKind, Frame, FrameSplitter, HANDLES, PRODUCER, RawFrame, SEED, decode_raw, encode_frame,
    encode_raw, ipc_bytes, ipc_decode, seed, split_handles, worker_body,
};
pub use graph::{
    ArgSpec, ArgValue, BY_BUCKETS, BatchSpec, CallPlan, CodeRef, Cost, DEFAULT_WORKER, GraphSpec,
    JobPlan, LoopPlan, NodeKind, NodeSpec, OpSpec, RunRequest, Shape, SliceSpec, SourceArm,
    SplitPlan, StoreUse, TableSource, TableSpec, Target, WorkerSpec, Writer, WriterRows,
    decode_file, encode_file, group_op_key, worker_specs,
};

pub use message::{BatchMode, Message, RankPlace, Resources, SQL_WINDOW, StreamStart, WireError};
