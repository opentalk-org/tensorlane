//! Jobs (design §3.4): the run rule turns `p.run(...)` into a `JobPlan` (listed nodes, live
//! tables, versions read at job start), and the coordinator tracks status, progress,
//! cancellation and the history recorded in `fg.jobs`.

mod coordinator;
mod streaming;

pub use coordinator::{Coordinator, JobOutcome};
