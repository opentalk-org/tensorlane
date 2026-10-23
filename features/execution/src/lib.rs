#![recursion_limit = "256"]
//! The node runtime's pipeline (design §7): each job becomes stages connected by bounded
//! edges (stored edges spill to disk, `store=False` edges block), batches go through cache
//! probes to workers, and results commit to Lance through per-table commit sinks.

mod commit;
mod edge;
mod reorder;
mod runtime;
mod split;
mod stages;
mod util;
mod worker;

pub use commit::{CommitLog, Write};
pub use edge::{EdgeKind, Msg, Receiver, Sender, edge};
pub use reorder::ReorderBuffer;

pub use runtime::{NodeRuntime, SplitSide};
pub use split::{Inbox, Outlet};
pub use stages::actor::{
    ActorCall, ActorMsg, Actors, Outcome, RAISED, Reply, UNANSWERED, reply_from_wire, reply_to_wire,
};
pub use stages::source::ipc_bytes;
pub use stages::yields::{IDVAL, INDEX, ROW};
pub use worker::{
    LogLine, RowError, RowsRequest, RowsResponse, SourceCall, StreamCall, StreamChunk, StreamFeed,
    StreamRequest, StreamStart, WorkerPool, YieldChunk,
};
