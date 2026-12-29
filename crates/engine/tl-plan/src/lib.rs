//! Bind names, derive one metadata probe and turn the supplied facts into a plan.
//! Pure computation over snapshots: the engine performs every read and write.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
mod archives;
mod derived;
mod facts;
mod keys;
mod loops;
mod plan;
mod planning;
mod refresh;
mod request;
mod retry;
mod targets;
mod value;
mod work;

pub use archives::restore_versions;
pub use derived::{DerivedKeys, derive_keys, finalize_plan, resolve_graph, resolve_historical};
pub use facts::{
    Accumulated, BaseSnapshot, CostHistory, ExternalSource, FailedAssignment, GroupProjection,
    HistoricalInput, ImportOrigin, InputSnapshots, NodePlanState, OperationPolicy, Patched, Pinned, Pricing,
    ProbeResult, ProbeSpec, Reason, Recovery, ResolvedGraph, ResolvedNode, ResolvedTable, SavedPart,
    SavedPrefix, SavedRows,
};
pub use keys::transfer_graph;
pub use loops::LoopRun;
pub use plan::{Plan, PlanReport, StageCompletion};
pub use request::{CacheRule, PlanRequest, VersionInputs};
pub use retry::{RetrySpec, select_rows};
pub use targets::statements::{Statement as CacheStatement, split as parse_cache};

// The unit tests share their fixtures with the integration tests.
#[cfg(test)]
extern crate self as tl_plan;
#[cfg(test)]
mod tests;
