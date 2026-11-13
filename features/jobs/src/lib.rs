//! Jobs (design §3.4): the run rule turns `p.run(...)` into a `JobPlan` (listed nodes, live
//! tables, versions read at job start), and the coordinator tracks status, progress,
//! cancellation and the history recorded in `fg.jobs`.

#![recursion_limit = "256"]

mod appends;
mod coordinator;
mod diagram;
mod host;
mod server;
mod streaming;
pub mod update;
mod writers;

pub use coordinator::{Coordinator, JobOutcome};
pub use diagram::{diagram, draw, draw_json, graph};
pub use host::ProjectHost;
pub use server::{
    DEFAULT_WORKER, Server, ServerOptions, batch_bytes, bytes_batch, data_peer, fetch_chunks,
    identity_from, known_stores, node_peer, parse_memory, policy_rejects, read_range, upload,
    worker_specs,
};
