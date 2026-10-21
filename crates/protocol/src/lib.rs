//! FGP, the Fieldgraph protocol: graph definitions the client sends, job plans the
//! coordinator leases to node runtimes, and the messages every process exchanges
//! (design §6). Shared by every process and by non-Rust workers (the JSON header plus
//! Arrow IPC body is language-neutral).

mod control;
mod frame;
mod graph;
mod message;

pub use control::{CallRecord, CallStatus, CommitRecord, ControlPlane, Progress};
pub use frame::{Frame, decode_frame, encode_frame};
pub use graph::{
    ArgSpec, ArgValue, BatchSpec, CallPlan, ColumnSpec, GraphSpec, JobPlan, LoopPlan, NodeKind,
    NodeSpec, OpOptions, OpSpec, ParamSpec, RunRequest, Shape, TableSource, TableSpec, Target,
    WorkerSpec,
};
pub use message::Message;
