//! fg-coordinator (spec §6): plans jobs, hands out partition leases, receives publishes,
//! commits every Lance version of every table (one cycle in flight per table), ends jobs, and
//! recovers from lost leases, nodes and its own restart. `ProjectHost` is one project; test
//! mode runs it in the client process as the same commit path. `Server` is `fg server`.
#![recursion_limit = "256"]

mod actors;
mod host;
mod jobs;
mod leases;
mod nodes;
mod placement;
mod plan;
mod publish;
pub mod secrets;
mod server;
mod streaming;
mod version;

pub use host::{CounterBlock, ProjectHost, StoredRecipe, draw, graph};
pub use jobs::{JobOutcome, JobStatus, OwnerLock, job_progress_json};
pub use leases::partition_leases;
pub use nodes::known_stores;
pub use plan::{Planned, RunningCalls, Uncovered};
pub use publish::{FenceWhy, Publisher, Recovered};
pub use server::{Server, ServerOptions};
