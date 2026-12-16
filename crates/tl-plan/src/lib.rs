//! Pure two-step planning. No I/O, clocks, catalog or async runtime.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
mod keys;
mod planning;
mod resolved;
mod targets;
mod work;

pub use crate::keys::rekey_source_map;
pub use crate::planning::DerivedKeys;
pub use crate::targets::{cache_rules, resolve_targets};
pub use resolved::{
    KeepMap, NodePlanState, Reason, ResolvedGraph, ResolvedNode, ResolvedTable, ResolvedUnits,
};
use tl_core::{Hash, Map, Result, Set};
use tl_graph::{DesiredGraph, NodeId, TargetPort};
use tl_run::{ArtifactId, CommitId, RunId};
use tl_work::{ChunkVersion, StageWork, TelemetrySnapshot};

// The coordinator passes only logical metadata across the planner/store boundary.

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalSource {
    pub format: String,
    pub uri: String,
}

#[derive(Default, Debug)]
pub struct ProbeSpec {
    pub units: Set<ArtifactId>,
    pub external: Map<NodeId, ExternalSource>,
    pub versions: Map<NodeId, (TargetPort, String)>,
    pub nodes: Set<NodeId>,
}
#[derive(Default, Debug)]
pub struct ProbeResult {
    pub epoch: u64,
    pub evicted: Set<ArtifactId>,
    pub recovered: Map<NodeId, ResolvedNode>,
    pub hits: Map<NodeId, ResolvedNode>,
    pub versions: Map<NodeId, (CommitId, ResolvedNode)>,
}
pub type InputSnapshots = Map<NodeId, Vec<ChunkVersion>>;

/// Borrow the four manifest fields inspected by the planner. The run journal,
/// Git provenance, blob inventory, metrics and storage policy stay with the owner.
///
/// ```compile_fail,E0609
/// fn revision(base: tl_plan::BaseSnapshot<'_>) {
///     let _ = base.git;
/// }
/// ```
#[derive(Clone, Copy, Debug)]
pub struct BaseSnapshot<'a> {
    pub id: &'a CommitId,
    /// Expected destination head. A new branch has no head, even with --from.
    pub destination: Option<&'a CommitId>,
    pub nodes: &'a Map<NodeId, ResolvedNode>,
    pub ops: &'a Map<NodeId, Hash>,
    pub keep_map: &'a KeepMap,
    /// Optional read-only dependency snapshots, keyed by their local graph IDs.
    pub imports: Option<&'a Map<NodeId, ResolvedNode>>,
}

#[derive(Clone, Debug)]
pub enum CacheRule {
    Keep { node: NodeId, base: NodeId, wildcard: bool },
    Unkeep(Hash),
    Refresh(NodeId, Option<String>),
    Unrefresh(NodeId, Option<String>),
}
#[derive(Clone, Debug, Default)]
pub struct RetrySpec {
    pub run_id: RunId,
    pub only_errors: bool,
    pub filter: Option<String>,
}
#[derive(Clone, Debug, Default)]
pub struct PlanRequest {
    pub graph: DesiredGraph,
    pub targets: Vec<TargetPort>,
    pub branch: Option<String>,
    pub from_ref: Option<String>,
    pub follow: bool,
    pub retry: Option<RetrySpec>,
    pub cache: Vec<CacheRule>,
    pub expected_plan_hash: Option<Hash>,
}
#[derive(Clone, Debug, Default)]
pub struct PlanReport {
    pub cached: usize,
    pub warnings: Vec<String>,
    pub est_worker_s: Option<f64>,
    pub est_usd: Option<f64>,
}
#[derive(Clone, Debug, Default)]
pub struct ExecutionPlan {
    /// A fully cached follow run still listens for input changes.
    pub follow: bool,
    pub active: Set<NodeId>,
    pub cache: Vec<CacheRule>,
    pub plan_hash: Hash,
    pub resolved: ResolvedGraph,
    pub stages: Vec<StageWork>,
    pub report: PlanReport,
    pub keep_map: KeepMap,
    pub graph: DesiredGraph,
    pub targets: Vec<TargetPort>,
}
#[derive(Default, Debug)]
pub struct Pricing {
    pub history: Map<Hash, TelemetrySnapshot>,
    pub cross_region: Vec<String>,
}

/// Select the requested closure and describe one batch of metadata probes.
/// Keep DerivedKeys with the coordinator. Only ProbeSpec goes to the store.
pub fn derive_keys(request: &PlanRequest, base: &BaseSnapshot<'_>) -> Result<(DerivedKeys, ProbeSpec)> {
    let mut report = PlanReport::default();
    let keep = keys::apply_keep(request, base, &mut report)?;
    planning::prepare(request, base, keep, report)
}

/// Bind immutable versions from this probe and produce ordered work. Any
/// mismatched expected plan hash fails before the owner can dispatch a job.
pub fn finalize_plan(
    mut keys: DerivedKeys,
    probe: &ProbeResult,
    inputs: &InputSnapshots,
    pricing: &Pricing,
) -> Result<ExecutionPlan> {
    keys.bind_versions(probe)?;
    planning::schedule(keys, probe, inputs, pricing)
}

/// Read the state at a historical commit without planning a new run.
pub fn resolve_commit(m: &BaseSnapshot<'_>) -> ResolvedGraph {
    ResolvedGraph { nodes: m.nodes.clone() }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
extern crate self as tl_plan;
