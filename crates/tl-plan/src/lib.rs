//! Bind names, derive metadata probes and turn the supplied facts into an execution plan.
//! Pure computation over snapshots. The owner performs the catalog reads.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
mod archives;
mod keys;
mod loops;
mod planning;
mod targets;
mod value;
mod work;

pub use archives::restore_versions;
pub use keys::transfer_graph;
pub use loops::LoopRun;
pub use targets::statements::{Statement as CacheStatement, split as parse_cache};
use targets::{cache_rules, resolve_targets};
use tl_catalog::{
    BaseSnapshot, Changes, Completion, InputSnapshots, KeepMap, Observations, Pricing, ProbeResult,
    ProbeSpec, ResolvedGraph, ResolvedNode,
};
use tl_core::{Error, Hash, Map, Result, Set};
use tl_graph::{Compilation, DesiredGraph, InputSpec, NodeId, OpKind, PortId, SourceMap, TargetPort};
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
    /// Predicates bind to one output, even when every sibling is refreshed.
    Port {
        node: NodeId,
        port: PortId,
        predicate: String,
        fields: Map<String, usize>,
        undo: bool,
    },
    UnrefreshAll,
}
#[derive(Clone, Debug, Default)]
pub struct RetrySpec {
    pub failed: Map<NodeId, tl_catalog::FailedAssignment>,
    pub skipped: Set<NodeId>,
    pub run_id: RunId,
    pub only_errors: bool,
    pub filter: Option<String>,
    /// Operations the failed run sealed, as its probe found them. An `until`
    /// loop plans ahead over them like over recorded iterations.
    pub accepted: Set<NodeId>,
}

impl RetrySpec {
    /// Whether a whole REFRESH is repeated. A retry of errors only repeats the
    /// one that failed, which needs its kept rows.
    fn refreshes(&self, id: &NodeId) -> bool {
        !self.only_errors && self.filter.is_none()
            || self.failed.get(id).is_some_and(tl_catalog::FailedAssignment::whole)
    }

    fn completes_whole(&self, id: &NodeId) -> bool {
        self.failed.get(id).is_some_and(|f| f.saved.is_some() && f.whole())
    }
}
#[derive(Clone, Debug, Default)]
pub struct PlanRequest {
    /// Selected source origins for the owner to resolve before deriving anonymous keys.
    pub origins: Set<String>,
    pub graph: DesiredGraph,
    pub targets: Vec<TargetPort>,
    /// Directly requested historical columns, before port deduplication.
    pub version_columns: Map<NodeId, Set<usize>>,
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
    pub auto_drops: Map<NodeId, Hash>,
    pub cached: usize,
    /// Reuse cannot be decided until the owner binds replay facts.
    pub pending: Set<NodeId>,
    /// Prerequisites behind a proven result, with no demand of their own.
    pub pruned: Set<NodeId>,
    pub warnings: Vec<String>,
    pub refused: Option<String>, // Why a run must not publish this plan.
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
    /// Cold-start `PersistMode::Auto` stages authorized for mid-job pilot
    /// sampling when a live consumer attaches at dispatch.
    pub auto_pricing: Map<NodeId, tl_catalog::CostPricing>,
    pub keep_map: KeepMap,
    /// See `BaseSnapshot::answers`.
    pub answers: Map<Hash, Vec<Hash>>,
    /// Executable closure only. Dependencies bound to imported snapshots are leaves.
    pub graph: DesiredGraph,
    pub targets: Vec<TargetPort>,
    /// Loops whose iterations run in this plan.
    loops: Map<NodeId, loops::LoopRun>,
    /// Answers of planned iterations after an open decision.
    waiting: Map<NodeId, tl_catalog::Answers>,
    /// Planned iterations after a loop's stop decision, never run or published.
    pub hidden: Set<NodeId>,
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
    /// indices and the admission hash remain stable throughout the run; a
    /// loop's next iteration appends stages, and a loop stage stays held
    /// until its last iteration has sealed.
    pub fn complete_stage(&mut self, result: StageCompletion) -> Result<Vec<usize>> {
        let mut ready = planning::complete(self, result)?;
        ready.extend(self.advance_loops()?);
        ready.retain(|i| !self.held(*i));
        Ok(ready)
    }
}

/// Occurrences must stay distinct until each archived alias is resolved.
/// Columns are physical ordinals within the occurrence's original port.
#[derive(Default)]
pub struct VersionInputs {
    pub references: Map<String, Vec<(NodeId, TargetPort)>>,
    pub columns: Map<NodeId, Set<usize>>,
}

impl PlanRequest {
    /// Distinct archive references and the selected occurrences to resolve
    /// against each one. Selection does not depend on the resolved keys.
    /// Keep the requested column ordinals until the archive has resolved
    /// every alias, including inputs to computed fields.
    pub fn selected_versions(&self) -> Result<VersionInputs> {
        let mut versions = VersionInputs::default();
        for id in planning::closure(&self.graph, &self.targets)? {
            let node = &self.graph.nodes[&id];
            if let OpKind::Input(InputSpec::Version { source, reference }) = &node.kind {
                versions
                    .columns
                    .insert(id.clone(), self.version_columns.get(&id).cloned().unwrap_or_default());
                versions.references.entry(reference.clone()).or_default().push((id, source.clone()));
            }
            // The selected closure visits every parent before its children.
            for input in node.inputs.values() {
                if let Some(i) = input.column
                    && let Some(columns) = versions.columns.get_mut(&input.node)
                {
                    columns.insert(i);
                }
            }
        }
        Ok(versions)
    }

    /// Historical records needed before canonical IDs and the probe can be bound.
    pub fn base_nodes(&self) -> Result<Set<NodeId>> {
        self.graph.nodes.values().try_for_each(keys::check_version)?;
        let mut ids: Set<_> = planning::closure(&self.graph, &self.targets)?.into_iter().collect();
        ids.extend(self.cache.iter().filter_map(|rule| match rule {
            CacheRule::Keep { base, .. } => Some(base.clone()),
            _ => None,
        }));
        Ok(ids)
    }

    /// KEEP can also change the identities of downstream operations, and
    /// loop iterations add their own. Once predecessor records are present,
    /// request only newly named records. A loop with `until` names its next
    /// iteration once the current one is recorded, so the owner repeats this
    /// until nothing new is named.
    pub fn additional_nodes(&self, base: &BaseSnapshot<'_>) -> Result<Set<NodeId>> {
        loops::additional(self, base)
    }

    /// Whether planning unrolls a loop, whose plan can grow with records.
    pub fn has_loops(&self) -> bool {
        self.graph.nodes.values().any(|n| matches!(n.kind, tl_graph::OpKind::Loop { .. }))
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
        let mut origins = Set::new();
        let mut version_columns = Map::new();
        let targets = resolve_targets(&graph, &names, paths, &mut origins, &mut version_columns)?;
        let cache = match cache {
            Some(program) => {
                let prior = base.map(|(c, _)| (&c.graph, &c.names));
                let mut rules = cache_rules(program, &graph, &names, prior, &targets, &mut origins)?;
                if let Some((old, snapshot)) = base {
                    keys::bind_prior(&mut rules, old, snapshot.keep_map)?;
                }
                rules
            }
            None => Vec::new(),
        };
        let bound_commit = base.map(|(_, snapshot)| snapshot.id.clone());
        Ok(Self {
            graph,
            origins,
            targets,
            version_columns,
            cache,
            branch: Some(branch),
            bound_commit,
            ..Self::default()
        })
    }

    /// Replace local version slots before applying the destination's KEEP
    /// rules. Unselected bindings revert to their source identities.
    pub fn bind_versions(
        self,
        names: SourceMap,
        versions: Map<NodeId, (TargetPort, CommitId)>,
    ) -> Result<Compilation> {
        let mut selected = 0;
        for id in planning::closure(&self.graph, &self.targets)? {
            if matches!(self.graph.nodes[&id].kind, OpKind::Input(InputSpec::Version { .. })) {
                if !versions.contains_key(&id) {
                    return Err(Error::PlanStale);
                }
                selected += 1;
            }
        }
        if selected != versions.len() {
            return Err(Error::PlanStale);
        }
        archives::bind(Compilation { graph: self.graph, names }, versions)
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
    loops: Map<NodeId, loops::LoopRun>,
}

impl DerivedKeys<'_> {
    /// Bind the owner’s sealed-input delivery contract to the effective graph
    /// after KEEP. A retry may never substitute a different recorded trace.
    pub fn bind_closed_inputs(&self, probe: &mut ProbeResult) -> Result<()> {
        for id in &self.order {
            if let Some(closed) = Observations::closed(&self.req.graph.nodes[id]) {
                if let Some(recorded) = probe.observations.get(id) {
                    if *recorded != closed {
                        return Err(Error::PlanStale);
                    }
                } else {
                    probe.observations.insert(id.clone(), closed);
                }
            }
        }
        Ok(())
    }

    /// Apply the effective KEEP map once, before the owner binds historical
    /// selectors or renders a plan. The planner retains no presentation names.
    pub fn resolve_names(&self, graph: &DesiredGraph, names: &mut SourceMap) -> Result<()> {
        if self.keep.is_empty() {
            return Ok(());
        }
        keys::rekey_source_map(graph, names, &self.keep).map(drop)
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

/// Keep the archived graph and all display bindings in the same ID space.
/// In particular, KEEP rewrites the lineage of every downstream consumer.
pub fn resolve_graph(base: &BaseSnapshot<'_>, c: &mut Compilation) -> Result<()> {
    c.graph = keys::rekey_source_map(&c.graph, &mut c.names, base.keep_map)?;
    Ok(())
}

/// After [`restore_versions`], apply the same KEEP map as the planner
/// to the names from the selected commit. Borrow the pinned node index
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

/// Keep unselected holes pending. Only verified matching row IDs enter
/// the retry, while each ordered offset stays bound to its saved snapshot.
pub fn select_rows(
    failures: &mut Map<NodeId, tl_catalog::FailedAssignment>,
    selected: &Map<String, Set<String>>,
) -> Result<()> {
    for (id, failure) in failures {
        let Some(ids) = selected.get(&id.0) else { continue };
        if failure.saved.as_ref().is_none_or(|s| s.consumed.is_some()) {
            continue;
        }
        let mut count = ids.len();
        let total: usize = failure.rows().map(|s| s.missing.len()).sum();
        for saved in failure.saved.as_deref_mut().into_iter().chain(&mut failure.later) {
            let omitted: Vec<_> = saved
                .ids
                .iter()
                .zip(&saved.missing)
                .filter_map(|(uid, &pos)| (!ids.contains(uid)).then_some(pos))
                .collect();
            count += omitted.len();
            if !omitted.is_empty() {
                saved.omitted = Some((omitted, failure.message.clone()));
            }
        }
        if ids.is_empty() || count != total {
            return Err(Error::PlanStale);
        }
    }
    Ok(())
}
