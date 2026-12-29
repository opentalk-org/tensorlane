//! Refine only the edges reached by a sealed result. Keep the admission
//! fingerprint stable and stage numbers fixed across all completions.
use super::domains;
use super::sparse::{self, Indexes};
use super::versions::{self, scope_matches};
use crate::facts::{Projection, proof};
use crate::{
    Accumulated, GroupProjection, NodePlanState, Plan, ProbeResult, ResolvedGraph, ResolvedNode,
    StageCompletion,
};
use tl_core::{Error, Hash, Map, Result, Set, invalid};
use tl_graph::{ComputeShape, DesiredGraph, NodeId, OpKind, OpNode, PersistMode, PortId};
use tl_types::{
    CompletionProof, MaskSpec, StageWork, TableChanges, TableHandle, WorkIndex, WorkKind, WorkVolume,
};

#[derive(Clone, Debug, Default)]
pub(crate) struct Propagation {
    epoch: u64,
    pub(super) whole_refresh: Set<usize>,
    pub(super) replaces: Map<usize, Hash>,
    children: Map<NodeId, Vec<usize>>,
    remaining: Map<usize, usize>,
    changes: Map<NodeId, Map<PortId, TableChanges>>,
    deltas: Deltas,
}

/// The facts of the probe that a stage with open inputs still needs.
#[derive(Clone, Debug, Default)]
struct Deltas {
    previous_sources: Map<NodeId, TableHandle>,
    changes: Map<NodeId, TableChanges>,
    accumulated: Map<NodeId, Accumulated>,
    accumulated_buckets: Map<NodeId, Accumulated>,
    buckets: Map<NodeId, Map<Vec<usize>, WorkIndex>>,
    projected_buckets: Map<NodeId, Map<GroupProjection, WorkIndex>>,
}

impl Propagation {
    pub(super) fn new(epoch: u64) -> Self {
        Self { epoch, ..Self::default() }
    }

    /// Keep what a stage with open inputs needs to select its changed rows once
    /// the last of them seals.
    pub(super) fn retain_deltas(&mut self, stages: &[StageWork], graph: &DesiredGraph, probe: &ProbeResult) {
        fn copy<T: Clone>(from: &Map<NodeId, T>, to: &mut Map<NodeId, T>, ids: &Set<&NodeId>) {
            to.extend(ids.iter().filter_map(|&id| Some((id.clone(), from.get(id)?.clone()))));
        }
        let open = |stage: &&StageWork| matches!(stage.volume, WorkVolume::Dynamic { .. });
        let readers: Set<_> = stages.iter().filter(open).map(|stage| &stage.node_id).collect();
        let parents: Set<_> =
            readers.iter().flat_map(|id| graph.nodes[*id].inputs.values()).map(|r| &r.node).collect();
        let deltas = &mut self.deltas;
        copy(&probe.accumulated, &mut deltas.accumulated, &readers);
        copy(&probe.accumulated_buckets, &mut deltas.accumulated_buckets, &readers);
        copy(&probe.previous_sources, &mut deltas.previous_sources, &parents);
        copy(&probe.changes, &mut deltas.changes, &parents);
        copy(&probe.buckets, &mut deltas.buckets, &parents);
        copy(&probe.projected_buckets, &mut deltas.projected_buckets, &parents);
    }

    /// Whether a stage still has open inputs.
    pub(crate) fn waits(&self, stage: usize) -> bool {
        self.remaining.get(&stage).is_some_and(|count| *count != 0)
    }

    pub(crate) fn register(
        &mut self,
        stage: usize,
        volume: &WorkVolume,
        node: &OpNode,
        graph: &ResolvedGraph,
    ) {
        let waiting;
        let blocked_by = match volume {
            WorkVolume::Dynamic { blocked_by } => blocked_by,
            WorkVolume::Exact { .. } => {
                waiting = domains::waiting(node, graph).into_iter().collect::<Vec<_>>();
                if waiting.is_empty() {
                    return;
                }
                &waiting
            }
        };
        if blocked_by.is_empty() {
            return;
        }
        self.remaining.insert(stage, blocked_by.len());
        for parent in blocked_by {
            self.children.entry(parent.clone()).or_default().push(stage);
        }
    }
}

fn root<'a>(plan: &'a Plan, id: &NodeId, port: &str) -> Option<&'a TableHandle> {
    plan.resolved.nodes.get(id)?.tables.get(port)?.root.as_ref()
}

fn active(plan: &Plan, index: usize) -> Result<&StageWork> {
    let stage = plan.stages.get(index).ok_or_else(|| invalid("unknown stage"))?;
    let id = &stage.node_id;
    if plan.execution.propagation.waits(index)
        || matches!(stage.work, WorkKind::Dynamic | WorkKind::Actor(_))
        || plan.held(index)
        || plan.sealed(id)
        || plan.report.pending.contains(id)
    {
        return Err(Error::PlanStale);
    }
    Ok(stage)
}

impl Plan {
    /// Keep the logical mask for admission and propagation. A forced whole
    /// stage can execute over its full assigned domain without a SQL filter.
    /// Whether the stage makes every call, also to repeat them for a REFRESH.
    pub fn whole_call(&self, index: usize) -> bool {
        matches!(self.stages[index].mask, MaskSpec::None) || self.whole_refresh(index)
    }

    pub(super) fn whole_refresh(&self, index: usize) -> bool {
        self.execution.propagation.whole_refresh.contains(&index)
    }

    pub fn assignment_stage(&self, index: usize) -> Result<StageWork> {
        let mut stage = active(self, index)?.clone();
        if self.whole_refresh(index) && matches!(stage.volume, WorkVolume::Exact { .. }) {
            stage.mask = MaskSpec::None;
        }
        let op = &self.graph.nodes[&stage.node_id];
        if matches!(op.kind, OpKind::Loop { .. })
            && matches!(stage.work, WorkKind::Loop)
            && let WorkVolume::Exact { chunks, .. } = &mut stage.volume
        {
            *chunks = 1;
        }
        let OpKind::Compute { shape, .. } = op.kind else { return Ok(stage) };
        if matches!(stage.mask, MaskSpec::Pages(_)) && op.selection_slot().is_none() {
            // Only a writer with a parent-to-output mapping can patch a page.
            stage.mask = MaskSpec::None;
            (stage.work, stage.volume) = domains::resolved(op, &stage.mask, |input| {
                root(self, &input.node, input.port.as_deref().unwrap_or_default())
            })?;
        }
        // A refreshed singleton reduction still owns its complete input.
        if matches!(stage.mask, MaskSpec::None)
            || matches!(stage.mask, MaskSpec::PushdownSql(_))
                && (op.one_row_scope()
                    || op.actors.is_empty()
                        && matches!(shape, ComputeShape::Map1To1 | ComputeShape::Expand1ToN)
                        && self.reuse.contains_key(&op.id))
        {
            match shape {
                ComputeShape::Map1To1 | ComputeShape::Expand1ToN => {
                    let input = op.inputs.get("row").ok_or(Error::PlanStale)?;
                    let domain = root(self, &input.node, input.port.as_deref().unwrap_or_default());
                    domains::assign_rows(&mut stage, domain.ok_or(Error::PlanStale)?)?;
                }
                ComputeShape::Reduce | ComputeShape::ManyToMany => {
                    let WorkVolume::Exact { chunks, .. } = &mut stage.volume else {
                        return Err(Error::PlanStale);
                    };
                    *chunks = 1;
                }
                _ => {}
            }
        }
        Ok(stage)
    }
}

fn validate(plan: &Plan, result: &StageCompletion) -> Result<()> {
    let stage = active(plan, result.stage)?;
    let id = &stage.node_id;
    let node = &plan.graph.nodes[id];
    let state = &plan.resolved.nodes[id];
    let proof = &result.proof;
    if plan.plan_hash != result.plan_hash
        || proof.checked_epoch != plan.execution.propagation.epoch
        || proof.dependencies != state.snapshot_hash
        || state.execution.as_ref().is_some_and(|e| e != &proof.execution)
        || !proof::proves(proof, node)
        || if node.persist == PersistMode::Ephemeral {
            !proof.available.is_empty()
        } else {
            proof.available.len() != proof.ports.len()
        }
        || !scope_matches(node, proof, |id, port| root(plan, id, port))
        || plan.loop_run(id).is_some_and(|run| run.last().map(u64::from) != Some(proof.coverage.scopes))
        || proof.ports.iter().any(|(port, after)| root(plan, id, port).is_some_and(|r| r != after))
    {
        return Err(Error::PlanStale);
    }
    Ok(())
}

/// Compute a small overlay first. A rejected completion or invalid aggregate
/// count must leave the entire frontier, including other branches, retryable.
#[derive(Default)]
pub(super) struct Release {
    pub(super) remaining: Map<usize, usize>,
    pub(super) cached: Vec<usize>,
    pub(super) rebound: Vec<(usize, Hash, Option<MaskSpec>)>,
    pub(super) ready: Vec<(usize, Hash, StageWork)>,
}

pub(super) struct Frontier<'a> {
    pub(super) plan: &'a Plan,
    pub(super) producer: &'a NodeId,
    pub(super) changes: &'a Map<PortId, TableChanges>,
    pub(super) sealed: Map<&'a NodeId, &'a CompletionProof>,
}

impl<'a> Frontier<'a> {
    fn root(&self, id: &NodeId, port: &str) -> Option<&'a TableHandle> {
        match self.sealed.get(id) {
            Some(proof) => proof.ports.get(port),
            None => root(self.plan, id, port),
        }
    }

    fn change(&self, id: &NodeId, port: &str) -> Option<&'a TableChanges> {
        let changes = if id == self.producer {
            self.changes
        } else {
            self.plan.execution.propagation.changes.get(id)?
        };
        changes.get(port)
    }

    /// Positions of `node` to compute again, given the changes of this run
    /// and, with `edits`, those of the sources.
    fn select(&self, node: &OpNode, prior: &CompletionProof, edits: bool) -> Option<WorkIndex> {
        let Propagation { epoch, deltas, .. } = &self.plan.execution.propagation;
        let indexes = Indexes {
            epoch: *epoch,
            accumulated: &deltas.accumulated,
            accumulated_buckets: &deltas.accumulated_buckets,
            buckets: &deltas.buckets,
            projected_buckets: &deltas.projected_buckets,
        };
        let change = |id: &NodeId, port: &str| {
            self.change(id, port).or_else(|| deltas.changes.get(id).filter(|_| edits))
        };
        let lookup = |id: &NodeId, port: &str| {
            let reused = self.plan.reuse.get(id).and_then(|p| p.ports.get(port));
            let before = reused.or_else(|| deltas.previous_sources.get(id));
            Some((self.root(id, port)?, change(id, port).map(|c| &c.selection).zip(before)))
        };
        sparse::select(node, prior, &indexes, lookup, change)
    }

    pub(super) fn resolve(&self, i: usize, next: &mut Release) -> Result<Option<&'a CompletionProof>> {
        let plan = self.plan;
        let stage = &plan.stages[i];
        let id = &stage.node_id;
        let node = &plan.graph.nodes[id];
        let snapshot = versions::snapshot(
            node,
            |slot, id, port| {
                if tl_graph::is_actor_slot(slot) {
                    let node = plan.resolved.nodes.get(id);
                    let state = node
                        .and_then(|node| node.actors.as_ref())
                        .or_else(|| self.sealed.get(id).map(|p| &p.execution))
                        .or_else(|| node?.execution.as_ref())?;
                    return Some(Projection::state(state));
                }
                let root = self.root(id, port)?;
                let ready = match self.sealed.get(id) {
                    Some(proof) => proof.coverage.ready.as_ref(),
                    None => plan.resolved.nodes.get(id)?.tables.get(port)?.ready.as_ref(),
                };
                Some(Projection { ready, snapshot: &root.content, root: Some(root) })
            },
            plan.observations.get(id),
            |source| plan.resolved.nodes.get(source).map(|node| &node.snapshot_hash),
        )?;
        // A whole refresh runs its full domain and never reads a prior view.
        let mask = (!self.plan.whole_refresh(i))
            .then(|| versions::rebase(&stage.mask, plan.reuse.get(id), &snapshot))
            .flatten();
        // Exact row pipelines can be scheduled immediately, but the
        // predicted dependency hash is never a durable certificate.
        if matches!(stage.volume, WorkVolume::Exact { .. }) {
            next.rebound.push((i, snapshot, mask));
            return Ok(None);
        }
        let prior = plan.reuse.get(id).filter(|_| matches!(stage.mask, MaskSpec::None));
        if let Some(hit) = prior
            && hit.dependencies == snapshot
            && scope_matches(node, hit, |id, port| self.root(id, port))
        {
            return Ok(Some(hit));
        }
        let mut stage = StageWork { mask: mask.unwrap_or_else(|| stage.mask.clone()), ..stage.clone() };
        let temporary = |id: &NodeId| plan.graph.nodes[id].persist == PersistMode::Ephemeral;
        let streams = temporary(id)
            || node.inputs.values().any(|r| {
                temporary(&r.node) && !matches!(plan.resolved.nodes[&r.node].state, NodePlanState::Cached)
            });
        // The last edit of a source stays on record after a run consumed it.
        // Beside the changes of this run it is a second, unrelated mask.
        if let Some(prior) = prior
            && !streams
            && node.actors.is_empty()
            && let Some(index) = self.select(node, prior, true).or_else(|| self.select(node, prior, false))
        {
            stage.mask = MaskSpec::Pages(index);
        }
        (stage.work, stage.volume) = domains::resolved(node, &stage.mask, |input| {
            self.root(&input.node, input.port.as_deref().unwrap_or_default())
        })?;
        next.ready.push((i, snapshot, stage));
        Ok(None)
    }

    fn release(mut self) -> Result<Release> {
        let plan = self.plan;
        let progress = &plan.execution.propagation;
        let mut next = Release::default();
        let mut stack = vec![self.producer];
        while let Some(parent) = stack.pop() {
            for &i in progress.children.get(parent).into_iter().flatten() {
                let left = next.remaining.entry(i).or_insert(progress.remaining[&i]);
                *left -= 1;
                if *left != 0 {
                    continue;
                }
                if let Some(hit) = self.resolve(i, &mut next)? {
                    let id = &plan.stages[i].node_id;
                    self.sealed.insert(id, hit);
                    next.cached.push(i);
                    stack.push(id);
                }
            }
        }
        Ok(next)
    }
}

fn seal(state: &mut ResolvedNode, proof: &CompletionProof, status: NodePlanState) {
    state.state = status;
    state.snapshot_hash.clone_from(&proof.dependencies);
    state.execution = Some(proof.execution.clone());
    state.overrides = proof.overrides;
    for (port, table) in &mut state.tables {
        table.root = Some(proof.ports[port].clone());
        table.ready.clone_from(&proof.coverage.ready);
    }
}

pub(crate) fn complete(plan: &mut Plan, result: StageCompletion) -> Result<Vec<usize>> {
    validate(plan, &result)?;
    let stage = &plan.stages[result.stage];
    let id = &stage.node_id;
    let changes = sparse::outputs(
        &plan.graph.nodes[id],
        &stage.mask,
        plan.reuse.get(id),
        &result.proof,
        result.changes,
    )?;
    let next = Frontier { plan, producer: id, changes: &changes, sealed: Map::from([(id, &result.proof)]) }
        .release()?;

    let nodes = &mut plan.resolved.nodes;
    seal(nodes.get_mut(id).unwrap(), &result.proof, NodePlanState::Completed);
    if !changes.is_empty() && plan.execution.propagation.children.contains_key(id) {
        plan.execution.propagation.changes.insert(id.clone(), changes);
    }
    plan.execution.propagation.remaining.extend(next.remaining);
    for (i, snapshot, mask) in next.rebound {
        nodes.get_mut(&plan.stages[i].node_id).unwrap().snapshot_hash = snapshot;
        if let Some(mask) = mask {
            plan.stages[i].mask = mask;
        }
    }
    plan.report.cached += next.cached.len();
    for index in next.cached {
        let id = &plan.stages[index].node_id;
        seal(nodes.get_mut(id).unwrap(), &plan.reuse[id], NodePlanState::Cached);
    }
    let mut ready = Vec::with_capacity(next.ready.len());
    for (index, snapshot, stage) in next.ready {
        nodes.get_mut(&stage.node_id).unwrap().snapshot_hash = snapshot;
        plan.stages[index] = stage;
        ready.push(index);
    }
    Ok(ready)
}
