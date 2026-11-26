//! Pure graph code (spec §4): lookups over a `GraphSpec`, feedback loops, call keys and input
//! identities, every planning refusal that needs no I/O, the in-job live log, the resume rule
//! and the `fg graph` diagram. No I/O: facts that need fg-store come in as data
//! (`ViewFacts`, `Recorded`).

mod checks;
mod diagram;
mod index;
mod keys;
mod loops;
pub mod streaming;

pub use checks::{APPENDED_TABLES, PlanError, Recorded, RecordedColumn, StaleStep, check};
pub use diagram::{
    BoxKind, Described, Diagram, Edge, Flow, GraphGroup, NodeBox, Sample, StepStatus, describe,
    merge,
};
pub use fg_protocol::YieldPoint;
pub use index::{GraphIndex, Input, InputKind, ViewFacts, stage_sets};
pub use keys::{Identities, Inputs, derive, group_op_key, ranks, result_call_key};
pub use loops::sql_reads_column;
