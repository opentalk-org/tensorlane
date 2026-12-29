//! What the engine tells the planner, and what a plan records of each node.
mod failed;
mod literal;
mod pricing;
mod probe;
mod projection;
pub(crate) mod proof;
mod resolved;

pub use failed::{FailedAssignment, SavedPart, SavedPrefix, SavedRows};
pub(crate) use literal::literal;
pub use pricing::{CostHistory, OperationPolicy, Pricing};
pub use probe::{
    Accumulated, BaseSnapshot, ExternalSource, GroupProjection, InputSnapshots, Patched, Pinned, ProbeResult,
    ProbeSpec, Recovery,
};
pub(crate) use projection::{Projection, closed_inputs};
pub use resolved::{
    HistoricalInput, ImportOrigin, NodePlanState, Reason, ResolvedGraph, ResolvedNode, ResolvedTable,
};
