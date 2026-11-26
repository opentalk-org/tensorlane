//! FGP, the Fieldgraph protocol (spec §3): the shared `Pipe`, framing, the control body,
//! every message and wire type, and the transports. Shared by every process and by non-Rust
//! workers (the JSON header plus Arrow IPC body is language-neutral).

mod control;
mod frame;
mod graph;
mod message;
mod pipe;
pub mod transport;

pub use control::{
    Added, BatchMode, BlobLoc, Body, BodyBuilder, BodyIdx, CacheHead, CallRecord, CallStatus,
    Chunk, Committed, ControlPlane, Covered, Declared, DependsOn, EdgeId, FileRef, FirstError,
    FragmentRef, GpuDevice, Ids, IndexPages, InputHead, LeaseReport, LeaseRoute, LeaseSpec,
    LeasedRange, LeasedSet, Msg, Notice, OutputHead, Params, Part, PartKind, Peers, Placement,
    PosRange, ProducerRange, Progress, Publish, PublishAck, RankPlace, Resources, RowKind, Sealed,
    SetRange, ShrunkUnits, SplitMode, StreamStart, TailKeys, VersionRef, WireDataFile, WireError,
    YieldPoint,
};
pub use frame::{
    BodyKind, Frame, FrameSplitter, HANDLES, PRODUCER, RawFrame, SEED, decode_raw, encode_frame,
    encode_raw, ipc_bytes, ipc_decode, seed, split_handles, worker_body,
};
pub use graph::{
    ArgSpec, ArgValue, BY_BUCKETS, BatchSpec, CallPlan, CodeRef, ColumnSpec, Cost, DEFAULT_WORKER,
    GraphSpec, IndexKind, IndexSpec, InitValue, JobPlan, LoopPlan, NodeKind, NodeSpec, OpOptions,
    OpSpec, ParamSpec, RunRequest, Shape, SliceSpec, SourceArm, StoreUse, TableSource, TableSpec,
    Target, WorkerSpec, Writer, WriterRows, worker_specs,
};
pub use message::{Env, HELLO_MAX, Message, PROTOCOL, parse_args, to_raw};
pub use pipe::{
    AckCredit, BULK_CHUNK, CHUNK_PAYLOAD, CONTROL_FLOOR, EDGE_GRACE, NODE_CONTROL_CAP, PATH_CONNS,
    PATH_MAX, Pipe, PipeBudget, PipeOpts, PipeRecv, PipeSend, Reassembly, Retry, Window,
    split_chunks,
};
