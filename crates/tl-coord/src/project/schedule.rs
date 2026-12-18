//! Scheduling depends only on planned work and immutable completion facts.
//! A known literal root does not imply that its physical rows exist yet.
mod unit;
use super::build::{Builds, Ready};
use crate::{ActiveJob, RunScope};
use tl_catalog::NodePlanState;
use tl_core::{Error, Map, Result, Set, digest, invalid};
use tl_graph::{ComputeShape, InputSpec, InvocationScope, NodeId, OpKind};
use tl_job::{Capacity, Execution, JobId, JobInput, JobTask, WorkerId};
use tl_plan::ExecutionPlan;
use tl_run::ArtifactId;
use tl_work::{ChunkVersion, MaskSpec, StageWork, UnitKey, WorkKind, WorkVolume};
pub(super) use unit::identity;

pub(super) struct Chain {
    pub stage: usize,
    pub binaries: Map<usize, Map<String, ArtifactId>>,
    pub streams: Vec<Stream>,
}

pub(super) struct Stream {
    pub temporary: bool,
    pub consumers: Vec<(usize, StageWork)>,
    pub siblings: Vec<usize>,
    /// Stages already selected by the same admission. Each has a slot.
    pub parents: Vec<usize>,
}

impl Stream {
    pub fn needed(&self) -> usize {
        self.consumers.len() + self.siblings.len()
    }
}

pub(super) struct Schedule {
    by_node: Map<NodeId, usize>,
    ready: Set<usize>,
    builds: Builds,
    waiting: Map<usize, usize>,
    children: Map<NodeId, Vec<usize>>,
}

// Admission precedes capture. Each declaration's selected transitions
// form one chain, independent of the order of requested targets.
pub(super) fn check_actors(plan: &ExecutionPlan) -> Result<()> {
    let mut successors = Set::new();
    for op in plan.graph.nodes.values() {
        if op.actors.is_empty() && op.actor_parent().is_none() {
            continue;
        }
        if !op.scalar_actor() {
            return Err(invalid("expected one scalar Python actor assignment"));
        }
        let parent = op.actor_parent();
        if !successors.insert((&op.actors[0], parent))
            || parent.is_some_and(|id| plan.graph.nodes.get(id).is_none_or(|n| n.actors != op.actors))
        {
            return Err(invalid("unbound or forked actor state"));
        }
    }
    Ok(())
}

impl Schedule {
    pub fn new(plan: &ExecutionPlan) -> Self {
        let mut schedule = Self {
            by_node: Map::new(),
            ready: Set::new(),
            builds: Builds::default(),
            waiting: Map::new(),
            children: Map::new(),
        };
        for (i, stage) in plan.stages.iter().enumerate() {
            // The assignment owns its actor until the final state and worker
            // status are verified. No second payload lease for its startup.
            if matches!(stage.work, WorkKind::Actor(_)) {
                continue;
            }
            let op = &plan.graph.nodes[&stage.node_id];
            schedule.builds.select(&op.kind);
            schedule.by_node.insert(op.id.clone(), i);
            let parents: Set<_> =
                op.inputs
                    .values()
                    .map(|r| &r.node)
                    .filter(|id| {
                        plan.resolved.nodes.get(*id).is_some_and(|n| {
                            !matches!(n.state, NodePlanState::Cached | NodePlanState::Completed)
                        })
                    })
                    .collect();
            if parents.is_empty() {
                schedule.ready.insert(i);
            } else {
                schedule.waiting.insert(i, parents.len());
                for parent in parents {
                    schedule.children.entry(parent.clone()).or_default().push(i);
                }
            }
        }
        schedule
    }

    pub fn next(
        &mut self,
        plan: &ExecutionPlan,
        slots: usize,
        deferred: impl Iterator<Item = usize>,
    ) -> Result<Option<Ready<Chain>>> {
        // A shorter branch may need a temporary sibling which has not
        // been produced yet. Advance the earliest consumer first, so that
        // the longer branch can reach the same join even with one slot.
        let mut prepared = deferred
            .filter(|i| self.ready.contains(i))
            .min_by_key(|i| self.children.get(&plan.stages[*i].node_id).and_then(|v| v.first()).copied());
        'ready: while let Some(i) =
            prepared.take().filter(|i| self.ready.remove(i)).or_else(|| self.ready.pop_first())
        {
            let id = &plan.stages[i].node_id;
            if matches!(plan.resolved.nodes[id].state, NodePlanState::Cached) {
                self.finished(id)?;
                continue;
            }
            let streams = self.streams(plan, i, slots);
            let mut binaries = Map::new();
            // Park all ready producers together across a build. Starting any
            // sibling alone could strand its consumer until the producer
            // returns, even if the producer is waiting for its first pull.
            let roots = || std::iter::once(i).chain(streams.iter().flat_map(|s| s.siblings.iter().copied()));
            for stage in roots().chain(streams.iter().flat_map(|s| s.consumers.iter().map(|(i, _)| *i))) {
                match self.builds.request(plan, stage, roots()) {
                    Some(Ready::Execute(modules)) if modules.is_empty() => {}
                    Some(Ready::Execute(modules)) => {
                        binaries.insert(stage, modules);
                    }
                    pending => {
                        for root in roots() {
                            self.ready.remove(&root);
                        }
                        if let Some(Ready::Build(target)) = pending {
                            return Ok(Some(Ready::Build(target)));
                        }
                        continue 'ready;
                    }
                }
            }
            return Ok(Some(Ready::Execute(Chain { stage: i, binaries, streams })));
        }
        Ok(None)
    }

    fn streams(&self, plan: &ExecutionPlan, root: usize, slots: usize) -> Vec<Stream> {
        let mut remaining = slots.saturating_sub(1);
        let mut streams = Vec::new();
        // One frontier per admission. Visit every branch with capacity and
        // bind joins to the selected producers, never to unrelated readers.
        let mut pending = Set::from([root]);
        while let Some(stream) = pending.iter().find_map(|&i| self.stream(plan, i, &pending)) {
            for i in &stream.parents {
                pending.remove(i);
            }
            let needed = stream.needed();
            if needed <= remaining {
                remaining -= needed;
                pending.extend(stream.consumers.iter().map(|(i, _)| *i));
            } else if !stream.temporary {
                continue;
            }
            // Temporary readers without slots must still be attached. Their
            // descendants are considered when they become ready.
            streams.push(stream);
        }
        streams
    }

    pub fn built(&mut self, entry: String, binary: ArtifactId) -> Result<()> {
        self.ready.extend(self.builds.accept(entry, binary)?);
        Ok(())
    }
    pub fn finished(&mut self, node: &NodeId) -> Result<()> {
        for child in self.children.remove(node).unwrap_or_default() {
            let wait = self.waiting.get_mut(&child).ok_or(Error::PlanStale)?;
            *wait = wait.checked_sub(1).ok_or(Error::PlanStale)?;
            if *wait == 0 {
                self.ready.insert(child);
                self.waiting.remove(&child);
            }
        }
        Ok(())
    }

    /// All producers must be able to start together. Never retain one
    /// producer's slot while waiting for the others to become ready.
    fn stream(&self, plan: &ExecutionPlan, stage: usize, pending: &Set<usize>) -> Option<Stream> {
        let parent = &plan.stages[stage].node_id;
        let stages = self.children.get(parent)?;
        let consumers: Vec<_> =
            stages.iter().map(|&i| Some((i, plan.stream_stage(i)?))).collect::<Option<_>>()?;
        let WorkVolume::Dynamic { blocked_by } = &consumers.first()?.1.volume else { return None };
        // One subscription group binds the same set of parent leases to
        // every consumer. A partially ready join must wait for its inputs.
        if !blocked_by.contains(parent)
            || consumers.iter().any(|(i, w)| {
                self.waiting.get(i) != Some(&blocked_by.len())
                    || !matches!(&w.volume, WorkVolume::Dynamic {blocked_by:ids} if ids == blocked_by)
            })
        {
            return None;
        }
        let mut parents = vec![stage];
        let mut siblings = Vec::new();
        let mut temporary = false;
        for id in blocked_by {
            let op = &plan.graph.nodes[id];
            temporary |= op.persist == tl_graph::PersistMode::Ephemeral;
            if op.outputs.len() != 1
                || !op.outputs.contains_key("")
                || !op.actors.is_empty()
                || self.children.get(id)? != stages
                || !match &op.kind {
                    OpKind::Compute { call, shape, .. } => {
                        *shape == ComputeShape::Map1To1 || call.output == tl_graph::OutputDelivery::Iterator
                    }
                    OpKind::Sql(spec) => spec.streams_rows(),
                    _ => false,
                }
            {
                return None;
            }
            if id == parent {
                continue;
            }
            let index = *self.by_node.get(id)?;
            if pending.contains(&index) {
                parents.push(index);
                continue;
            }
            // Selected continuations and SQL page-parallel leases need their
            // own scheduling turn.
            if !self.ready.contains(&index)
                || !matches!(op.kind, OpKind::Compute { .. })
                || !matches!(plan.stages[index].mask, MaskSpec::None)
                || matches!(plan.resolved.nodes[id].state, NodePlanState::Cached)
            {
                return None;
            }
            siblings.push(index);
        }
        Some(Stream { consumers, siblings, parents, temporary })
    }

    pub(super) fn claim(&mut self, stream: &Stream) {
        for (i, _) in &stream.consumers {
            self.waiting.remove(i);
        }
        for index in &stream.siblings {
            self.ready.remove(index);
        }
        if let WorkVolume::Dynamic { blocked_by } = &stream.consumers[0].1.volume {
            for id in blocked_by {
                self.children.remove(id);
            }
        }
    }

    pub fn resume(&mut self, stage: usize) {
        self.ready.insert(stage);
    }

    pub fn closed(&self) -> bool {
        self.ready.is_empty() && self.waiting.is_empty() && !self.builds.pending()
    }
}

pub(super) fn assign(
    plan: &ExecutionPlan,
    scope: &RunScope,
    mut stage: StageWork,
    worker: WorkerId,
    resources: Capacity,
    binaries: Map<String, ArtifactId>,
    peer: Option<&Map<NodeId, tl_job::Lease>>,
) -> Result<ActiveJob> {
    let op = &plan.graph.nodes[&stage.node_id];
    let node = &op.id;
    let state = &plan.resolved.nodes[node];
    let ready = match &stage.mask {
        MaskSpec::None | MaskSpec::Changes(_) => true,
        MaskSpec::PushdownSql(actions) => {
            !actions.is_empty()
                && matches!(op.kind, OpKind::Compute { shape: ComputeShape::Map1To1, .. })
                && op.outputs.len() == 1
                && op.outputs.contains_key("")
                && plan.reuse.get(node).is_some_and(|p| p.dependencies == state.snapshot_hash)
        }
        _ => false,
    };
    if plan.report.pending.contains(node) || !ready {
        return Err(invalid("unresolved observation or selection for this job"));
    }
    let mut inputs = Map::new();
    for (slot, input) in &op.inputs {
        if let Some(leases) = peer {
            let parent = leases.get(&input.node).ok_or(Error::PlanStale)?;
            let stream = digest(
                "live-input",
                [scope.source.run_id.as_str(), &parent.job.0, &parent.generation.to_string(), &node.0, slot],
            );
            inputs.insert(slot.clone(), JobInput::Peer { worker: parent.worker.clone(), stream });
            continue;
        }
        let parent = &plan.resolved.nodes[&input.node];
        if slot == tl_graph::ACTOR_STATE {
            let execution = parent.execution.clone().ok_or(Error::PlanStale)?;
            inputs.insert(slot.clone(), JobInput::Actor { execution });
            continue;
        }
        let table = &parent.tables[input.port.as_deref().unwrap_or_default()];
        let root = table.root.as_ref().ok_or(Error::PlanStale)?;
        inputs.insert(slot.clone(), JobInput::Stored(vec![ArtifactId(root.content.clone())]));
    }
    let (unit, execution) = identity(op, &mut stage, &state.snapshot_hash, peer.is_some())?;
    let id = JobId(digest("job", [scope.source.run_id.as_str(), &execution, unit.key()]));
    let work = Execution {
        binaries,
        operation: op.clone(),
        execution,
        dependencies: state.snapshot_hash.clone(),
        stage,
        inputs,
        units: Set::from([unit]),
    };
    let assignment = scope.assign(id, worker, 1, resources, JobTask::Execute(Box::new(work)))?;
    // Issuance validates the complete assignment. Only a decoded assignment
    // needs the additional caller-facing RunScope::track check.
    Ok(ActiveJob::new(assignment))
}

#[cfg(test)]
mod forms;
