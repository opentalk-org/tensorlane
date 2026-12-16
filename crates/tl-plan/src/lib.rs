//! Pure two-step planning. No I/O, clocks, catalog or async runtime.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
mod keys;
mod planning;
mod targets;
mod work;

pub use crate::keys::rekey_source_map;
pub use crate::planning::DerivedKeys;
pub use crate::targets::{cache_rules, resolve_targets};
use tl_core::{Hash, Result, Set};
use tl_graph::{DesiredGraph, NodeId, SourceMap, TargetPort};
use tl_run::RunId;
use tl_work::{
    BaseSnapshot, InputSnapshots, KeepMap, Pricing, ProbeResult, ProbeSpec, ResolvedGraph, StageWork,
};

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

/// Historical resolution applies the same KEEP map as the planner to the
/// source map compiled from the selected commit before exposing its tables.
pub fn resolve_historical(
    base: &BaseSnapshot<'_>,
    graph: &DesiredGraph,
    names: &mut SourceMap,
) -> Result<ResolvedGraph> {
    rekey_source_map(graph, names, base.keep_map)?;
    Ok(resolve_commit(base))
}

#[cfg(test)]
mod tests;
