//! The two pure steps: name the facts that a plan needs, then plan from them.
use crate::facts::closed_inputs;
use crate::{
    BaseSnapshot, InputSnapshots, Plan, PlanReport, PlanRequest, Pricing, ProbeResult, ProbeSpec,
    ResolvedNode, keys, loops, planning,
};
use tl_core::{Error, Hash, Map, Result, Set};
use tl_graph::{Compilation, DesiredGraph, NodeId, SourceMap};
use tl_types::KeepMap;

/// Opaque state between deriving a probe and supplying its results.
#[derive(Debug)]
pub struct DerivedKeys<'a> {
    pub(crate) binding: Hash,
    pub(crate) imports: Map<NodeId, &'a ResolvedNode>,
    pub(crate) req: PlanRequest,
    pub(crate) base: BaseSnapshot<'a>,
    pub(crate) active: Set<NodeId>,
    pub(crate) order: Vec<NodeId>,
    pub(crate) keep: KeepMap,
    pub(crate) report: PlanReport,
    pub(crate) loops: Map<NodeId, loops::LoopRun>,
}

impl DerivedKeys<'_> {
    /// Bind the engine's sealed-input delivery contract to the effective graph
    /// after KEEP. A retry may never substitute a different recorded trace.
    pub fn bind_closed_inputs(&self, probe: &mut ProbeResult) -> Result<()> {
        for id in &self.order {
            if let Some(closed) = closed_inputs(&self.req.graph.nodes[id]) {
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

    /// Apply the effective KEEP map once, before the engine binds historical
    /// selectors or renders a plan. The planner retains no presentation names.
    pub fn resolve_names(&self, graph: &DesiredGraph, names: &mut SourceMap) -> Result<()> {
        if self.keep.is_empty() {
            return Ok(());
        }
        keys::rekey_source_map(graph, names, &self.keep).map(drop)
    }
}

/// Select the requested closure and describe one batch of metadata probes.
/// The engine keeps `DerivedKeys`. Only `ProbeSpec` goes to the store.
pub fn derive_keys<'a>(
    request: &PlanRequest,
    base: &BaseSnapshot<'a>,
) -> Result<(DerivedKeys<'a>, ProbeSpec)> {
    if request.bound_commit.as_ref().is_some_and(|id| id != base.id) {
        return Err(Error::PlanStale);
    }
    let mut report = PlanReport::default();
    let keep = keys::apply_keep(request, base, &mut report)?;
    planning::prepare(request, base, keep, report)
}

/// Bind immutable versions from this probe and produce ordered work. Any
/// mismatched expected plan hash fails before anything is dispatched.
pub fn finalize_plan(
    keys: DerivedKeys<'_>,
    probe: &ProbeResult,
    inputs: &InputSnapshots,
    pricing: &Pricing,
) -> Result<Plan> {
    let mut proofs = probe.certificates.values().chain(probe.replaced.values());
    if probe.binding != keys.binding || proofs.any(|proof| proof.checked_epoch != probe.epoch) {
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
