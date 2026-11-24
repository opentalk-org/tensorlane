//! Jobs (design §3.4): the run rule turns `p.run(...)` into a `JobPlan` (listed nodes, live
//! tables, versions read at job start), and the coordinator tracks status, progress,
//! cancellation and the history recorded in `fg.jobs`.

#![recursion_limit = "256"]

mod appends;
mod coordinator;
mod diagram;
mod host;
pub mod secrets;
mod server;
mod streaming;

pub use coordinator::{Coordinator, JobOutcome};
pub use diagram::{diagram, draw, draw_json, graph};
pub use host::ProjectHost;
pub use server::{Server, ServerOptions, known_stores};
