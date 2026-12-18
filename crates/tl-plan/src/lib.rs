//! Bind names, derive metadata probes and turn the supplied facts into an execution plan.
//! Pure computation over snapshots. The owner performs the catalog reads.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
mod keys;
mod planning;
mod targets;
mod work;

pub use targets::statements::{Statement as CacheStatement, split as parse_cache};
use targets::{cache_rules, resolve_targets};
use tl_catalog::{
    BaseSnapshot, Changes, Completion, InputSnapshots, KeepMap, Observations, Pricing, ProbeResult,
    ProbeSpec, ResolvedGraph, ResolvedNode,
};
use tl_core::{Error, Hash, Map, Result, Set};
use tl_graph::{Compilation, DesiredGraph, NodeId, PortId, SourceMap, TargetPort};
use tl_run::{CommitId, RunId};
use tl_work::StageWork;

#[derive(Clone, Debug)]
pub enum CacheRule {
    /// Constructed only by binding a compatible current and historical operation.
    #[non_exhaustive]
    Keep {
        node: NodeId,
        base: NodeId,
        wildcard: bool,
    },
    Unkeep(Hash),
    Refresh(NodeId, Option<String>),
    Unrefresh(NodeId, Option<String>),
    UnrefreshAll,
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
    pub retry: Option<RetrySpec>,
    pub cache: Vec<CacheRule>,
    /// Commit used to bind historical operation IDs, independent of the destination head.
    pub bound_commit: Option<CommitId>,
    pub expected_plan_hash: Option<Hash>,
}
#[derive(Clone, Debug, Default)]
pub struct PlanReport {
    pub cached: usize,
    /// Reuse cannot be decided until the owner binds replay facts.
    pub pending: Set<NodeId>,
    /// Prerequisites behind a proven result, with no demand of their own.
    pub pruned: Set<NodeId>,
    pub warnings: Vec<String>,
    pub est_worker_s: Option<f64>,
    pub est_usd: Option<f64>,
}
#[derive(Clone, Debug, Default)]
pub struct ExecutionPlan {
    propagation: planning::Propagation,
    /// Live identities across the full graph, including unselected siblings for publication.
    pub active: Set<NodeId>,
    pub cache: Vec<CacheRule>,
    pub plan_hash: Hash,
    pub resolved: ResolvedGraph,
    /// Protected execution and page identities for retained results.
    pub reuse: Map<NodeId, Completion>,
    pub observations: Map<NodeId, Observations>,
    pub stages: Vec<StageWork>,
    pub report: PlanReport,
    pub keep_map: KeepMap,
    /// Executable closure only. Dependencies bound to imported snapshots are leaves.
    pub graph: DesiredGraph,
    pub targets: Vec<TargetPort>,
}
/// Owner-verified output of one admitted stage. Each optional index covers
/// all changed positions between the old and new content roots of that port.
#[derive(Clone, Debug)]
pub struct StageCompletion {
    pub plan_hash: Hash,
    pub stage: usize,
    pub proof: Completion,
    pub changes: Map<PortId, Changes>,
}

impl ExecutionPlan {
    /// Bind sealed outputs and return newly runnable stage indices. Equal
    /// projected versions satisfy downstream demand without dispatch. Stage
    /// indices and the admission hash remain stable throughout the run.
    pub fn complete_stage(&mut self, result: StageCompletion) -> Result<Vec<usize>> {
        planning::complete(self, result)
    }
}

impl PlanRequest {
    /// Historical records needed before canonical IDs and the probe can be bound.
    pub fn base_nodes(&self) -> Result<Set<NodeId>> {
        let mut ids: Set<_> = planning::closure(&self.graph, &self.targets)?.into_iter().collect();
        ids.extend(self.cache.iter().filter_map(|rule| match rule {
            CacheRule::Keep { base, .. } => Some(base.clone()),
            _ => None,
        }));
        Ok(ids)
    }

    /// KEEP can also change the identities of downstream operations. Once
    /// predecessor records are present, request only newly named records.
    pub fn additional_nodes(&self, base: &BaseSnapshot<'_>) -> Result<Set<NodeId>> {
        let aliases = keys::apply_keep(self, base, &mut PlanReport::default())?;
        if aliases.is_empty() {
            return Ok(Set::new());
        }
        let selected = planning::closure(&self.graph, &self.targets)?;
        let (_, ids) = keys::selected(self, &aliases, &selected.iter().cloned().collect())?;
        Ok(selected
            .into_iter()
            .filter_map(|id| {
                let new = &ids[&id];
                (new != &id && !base.nodes.contains_key(new)).then(|| new.clone())
            })
            .collect())
    }

    /// Resolve file selectors and optional cache directives before discarding display names.
    /// Pair an archived compilation with the snapshot whose KEEP aliases it used.
    pub fn bind(
        current: Compilation,
        paths: &[String],
        branch: String,
        cache: Option<&str>,
        base: Option<(&Compilation, &BaseSnapshot<'_>)>,
    ) -> Result<Self> {
        let Compilation { graph, names } = current;
        let targets = resolve_targets(&graph, &names, paths)?;
        let cache = match cache {
            Some(program) => {
                let prior = base.map(|(c, _)| (&c.graph, &c.names));
                let mut rules = cache_rules(program, &graph, &names, prior, &targets)?;
                if let Some((old, snapshot)) = base {
                    keys::bind_prior(&mut rules, &old.graph, snapshot.keep_map)?;
                }
                rules
            }
            None => Vec::new(),
        };
        let bound_commit = base.map(|(_, snapshot)| snapshot.id.clone());
        Ok(Self { graph, targets, cache, branch: Some(branch), bound_commit, ..Self::default() })
    }
}

/// Opaque state between deriving a probe and supplying its results.
#[derive(Debug)]
pub struct DerivedKeys<'a> {
    binding: Hash,
    imports: Map<NodeId, &'a ResolvedNode>,
    req: PlanRequest,
    base: BaseSnapshot<'a>,
    active: Set<NodeId>,
    order: Vec<NodeId>,
    keep: KeepMap,
    report: PlanReport,
}

impl DerivedKeys<'_> {
    /// Apply the effective KEEP map once, before the owner binds historical
    /// selectors or renders a plan. The planner retains no presentation names.
    pub fn resolve_names(&self, graph: &DesiredGraph, names: &mut SourceMap) -> Result<()> {
        if self.keep.is_empty() {
            return Ok(());
        }
        keys::rekey_source_map(graph, names, &self.keep)
    }
}

/// Select the requested closure and describe one batch of metadata probes.
/// Keep DerivedKeys with the coordinator. Only ProbeSpec goes to the store.
pub fn derive_keys<'a>(
    request: &PlanRequest,
    base: &BaseSnapshot<'a>,
) -> Result<(DerivedKeys<'a>, ProbeSpec)> {
    if base.authorization.is_empty() {
        return Err(Error::PermissionDenied("missing catalog grant scope".into()));
    }
    if request.bound_commit.as_ref().is_some_and(|id| id != base.id) {
        return Err(Error::PlanStale);
    }
    let mut report = PlanReport::default();
    let keep = keys::apply_keep(request, base, &mut report)?;
    planning::prepare(request, base, keep, report)
}

/// Bind immutable versions from this probe and produce ordered work. Any
/// mismatched expected plan hash fails before the owner can dispatch a job.
pub fn finalize_plan(
    keys: DerivedKeys<'_>,
    probe: &ProbeResult,
    inputs: &InputSnapshots,
    pricing: &Pricing,
) -> Result<ExecutionPlan> {
    if probe.binding != keys.binding || probe.certificates.values().any(|c| c.checked_epoch != probe.epoch) {
        return Err(Error::PlanStale);
    }
    planning::schedule(keys, probe, inputs, pricing)
}

/// Historical resolution applies the same KEEP map as the planner to the
/// source map compiled from the selected commit. Borrow the pinned node index
/// for the lifetime of the read, without copying chunk or artifact inventories.
pub fn resolve_historical<'a>(
    base: &BaseSnapshot<'a>,
    graph: &DesiredGraph,
    names: &mut SourceMap,
) -> Result<&'a Map<NodeId, ResolvedNode>> {
    keys::rekey_source_map(graph, names, base.keep_map)?;
    Ok(base.nodes)
}

#[cfg(test)]
mod tests;
