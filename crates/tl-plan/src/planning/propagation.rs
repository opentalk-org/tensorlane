//! Refine only the edges reached by a sealed result. Keep the admission
//! fingerprint stable and stage numbers fixed across all completions.
use super::decisions::scope_matches;
use super::versions::{self, Projection};
use super::{domains, sparse};
use crate::{ExecutionPlan, StageCompletion};
use tl_catalog::{Changes, Completion, NodePlanState, ResolvedNode, TableRoot};
use tl_core::{Error, Hash, Map, Result, invalid};
use tl_graph::{ComputeShape, NodeId, OpKind, PortId};
use tl_work::{MaskSpec, StageWork, WorkKind, WorkVolume};

#[derive(Clone, Debug, Default)]
pub(crate) struct Propagation {
    epoch: u64,
    pub(super) whole_refresh: tl_core::Set<usize>,
    children: Map<NodeId, Vec<usize>>,
    remaining: Map<usize, usize>,
    changes: Map<NodeId, Map<PortId, Changes>>,
}

impl Propagation {
    pub(super) fn new(epoch: u64) -> Self {
        Self { epoch, ..Self::default() }
    }

    pub(super) fn register(
        &mut self,
        stage: usize,
        volume: &WorkVolume,
        node: &tl_graph::OpNode,
        graph: &tl_catalog::ResolvedGraph,
    ) {
        let waiting;
        let blocked_by = match volume {
            WorkVolume::Dynamic { blocked_by } => blocked_by,
            WorkVolume::Exact { .. } => {
                waiting = node
                    .inputs
                    .values()
                    .filter(|input| {
                        graph.nodes[&input.node].tables[input.port.as_deref().unwrap_or_default()]
                            .root
                            .is_none()
                    })
                    .map(|r| r.node.clone())
                    .collect::<tl_core::Set<_>>()
                    .into_iter()
                    .collect::<Vec<_>>();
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

fn root<'a>(plan: &'a ExecutionPlan, id: &NodeId, port: &str) -> Option<&'a TableRoot> {
    plan.resolved.nodes.get(id)?.tables.get(port)?.root.as_ref()
}

fn active(plan: &ExecutionPlan, index: usize) -> Result<&StageWork> {
    let stage = plan.stages.get(index).ok_or_else(|| invalid("unknown stage"))?;
    let id = &stage.node_id;
    if plan.propagation.remaining.get(&index).is_some_and(|count| *count != 0)
        || matches!(stage.work, WorkKind::Dynamic | WorkKind::Actor(_))
        || matches!(plan.resolved.nodes[id].state, NodePlanState::Cached | NodePlanState::Completed)
        || plan.report.pending.contains(id)
    {
        return Err(Error::PlanStale);
    }
    Ok(stage)
}

impl ExecutionPlan {
    /// Only a new, unmasked stage can start from provisional input. A
    /// previous result may still absorb an upstream change at closure.
    pub fn stream_stage(&self, index: usize) -> Option<StageWork> {
        let stage = self.stages.get(index)?;
        let id = &stage.node_id;
        let op = &self.graph.nodes[id];
        let blocked_by = match &stage.volume {
            WorkVolume::Dynamic { blocked_by } => blocked_by.as_slice(),
            WorkVolume::Exact { .. } => {
                // A known length still requires a subscription when there
                // is no stored payload. pulls_from checks every input slot.
                let parent = &op.inputs.values().next()?.node;
                if self.graph.nodes.get(parent)?.persist != tl_graph::PersistMode::Ephemeral {
                    return None;
                }
                std::slice::from_ref(parent)
            }
        };
        if self.reuse.contains_key(id)
            || self.report.pending.contains(id)
            || !matches!(stage.mask, MaskSpec::None)
            || !stage.checkpoints.is_empty()
            || !op.pulls_from(blocked_by)
        {
            return None;
        }
        let mut provisional = stage.clone();
        if matches!(stage.volume, WorkVolume::Exact { .. }) {
            provisional.volume = WorkVolume::Dynamic { blocked_by: blocked_by.to_vec() };
        }
        provisional.work = match op.kind {
            OpKind::Sql(_) | OpKind::Compute { shape: ComputeShape::Map1To1, .. } => WorkKind::Dynamic,
            _ => WorkKind::Bucketed,
        };
        Some(provisional)
    }
    /// Keep the logical mask for admission and propagation. A forced whole
    /// stage can execute over its full assigned domain without a SQL filter.
    pub fn assignment_stage(&self, index: usize) -> Result<StageWork> {
        let mut stage = active(self, index)?.clone();
        if self.propagation.whole_refresh.contains(&index) && matches!(stage.volume, WorkVolume::Exact { .. })
        {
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
        let single_map = op.actors.is_empty()
            && shape == ComputeShape::Map1To1
            && op.outputs.len() == 1
            && op.outputs.contains_key("");
        if matches!(stage.mask, MaskSpec::Pages(_)) && !single_map {
            // A driving-row index is not an output offset index. The aligned
            // single-port writer alone can patch positions in place. Keep the
            // admitted selection but assign the complete domain for other bundles.
            stage.mask = MaskSpec::None;
            (stage.work, stage.volume) = domains::resolved(op, &stage.mask, |input| {
                root(self, &input.node, input.port.as_deref().unwrap_or_default())
            })?;
        }
        if matches!(stage.mask, MaskSpec::None)
            || single_map && matches!(stage.mask, MaskSpec::PushdownSql(_)) && self.reuse.contains_key(&op.id)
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

fn validate(plan: &ExecutionPlan, result: &StageCompletion) -> Result<()> {
    let stage = active(plan, result.stage)?;
    let id = &stage.node_id;
    let node = &plan.graph.nodes[id];
    let state = &plan.resolved.nodes[id];
    let proof = &result.proof;
    if plan.plan_hash != result.plan_hash
        || proof.checked_epoch != plan.propagation.epoch
        || proof.dependencies != state.snapshot_hash
        || state.execution.as_ref().is_some_and(|e| e != &proof.execution)
        || !proof.matches(node)
        || if node.persist == tl_graph::PersistMode::Ephemeral {
            !proof.available.is_empty()
        } else {
            proof.available.len() != proof.ports.len()
        }
        || !scope_matches(node, proof, |id, port| root(plan, id, port))
        || proof.ports.iter().any(|(port, after)| root(plan, id, port).is_some_and(|r| r != after))
    {
        return Err(Error::PlanStale);
    }
    Ok(())
}

/// Compute a small overlay first. A rejected completion or invalid aggregate
/// count must leave the entire frontier, including other branches, retryable.
#[derive(Default)]
struct Release {
    remaining: Map<usize, usize>,
    cached: Vec<usize>,
    rebound: Vec<(usize, Hash)>,
    ready: Vec<(usize, Hash, StageWork)>,
}

struct Frontier<'a> {
    plan: &'a ExecutionPlan,
    producer: &'a NodeId,
    changes: &'a Map<PortId, Changes>,
    sealed: Map<&'a NodeId, &'a Completion>,
}

impl<'a> Frontier<'a> {
    fn root(&self, id: &NodeId, port: &str) -> Option<&'a TableRoot> {
        match self.sealed.get(id) {
            Some(proof) => proof.ports.get(port),
            None => root(self.plan, id, port),
        }
    }

    fn change(&self, id: &NodeId, port: &str) -> Option<&Changes> {
        let changes =
            if id == self.producer { self.changes } else { self.plan.propagation.changes.get(id)? };
        changes.get(port)
    }

    fn resolve(&self, i: usize, next: &mut Release) -> Result<Option<&'a Completion>> {
        let plan = self.plan;
        let stage = &plan.stages[i];
        let id = &stage.node_id;
        let node = &plan.graph.nodes[id];
        let snapshot = versions::dependencies(
            node,
            |slot, id, port| {
                if slot == tl_graph::ACTOR_STATE {
                    let execution = self
                        .sealed
                        .get(id)
                        .map(|p| &p.execution)
                        .or_else(|| plan.resolved.nodes.get(id)?.execution.as_ref())?;
                    return Some(Projection::state(execution));
                }
                let root = self.root(id, port)?;
                Some(Projection { snapshot: &root.content, root: Some(root) })
            },
            plan.observations.get(id),
        )?;
        // Exact row pipelines can be scheduled immediately, but the
        // predicted dependency hash is never a durable certificate.
        if matches!(stage.volume, WorkVolume::Exact { .. }) {
            next.rebound.push((i, snapshot));
            return Ok(None);
        }
        let prior = plan.reuse.get(id).filter(|_| matches!(stage.mask, MaskSpec::None));
        if let Some(hit) = prior
            && hit.dependencies == snapshot
            && scope_matches(node, hit, |id, port| self.root(id, port))
        {
            return Ok(Some(hit));
        }
        let mut stage = stage.clone();
        if let Some(prior) = prior
            && let Some(index) = sparse::aligned(node, prior, |id, port| {
                let change = self.change(id, port);
                let previous = self.plan.reuse.get(id).and_then(|p| p.ports.get(port));
                let delta = change.map(|c| &c.selection).zip(previous);
                Some(sparse::projected(node, id, (self.root(id, port)?, delta), change))
            })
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
        let progress = &plan.propagation;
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

fn seal(state: &mut ResolvedNode, proof: &Completion, status: NodePlanState) {
    state.state = status;
    state.snapshot_hash.clone_from(&proof.dependencies);
    state.execution = Some(proof.execution.clone());
    state.overrides = proof.overrides;
    for (port, table) in &mut state.tables {
        table.root = Some(proof.ports[port].clone());
    }
}

pub(crate) fn complete(plan: &mut ExecutionPlan, result: StageCompletion) -> Result<Vec<usize>> {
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
    if !changes.is_empty() && plan.propagation.children.contains_key(id) {
        plan.propagation.changes.insert(id.clone(), changes);
    }
    plan.propagation.remaining.extend(next.remaining);
    for (i, snapshot) in next.rebound {
        nodes.get_mut(&plan.stages[i].node_id).unwrap().snapshot_hash = snapshot;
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
