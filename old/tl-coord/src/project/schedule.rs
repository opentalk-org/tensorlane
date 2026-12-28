//! Scheduling depends only on planned work and immutable completion facts.
//! A known literal root does not imply that its physical rows exist yet.
mod stream;
mod streams;
mod unit;
use super::build::{Builds, Ready};
use crate::{ActiveJob, RunScope};
use stream::Delay;
pub(super) use stream::Stream;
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

pub(super) struct Schedule {
    by_node: Map<NodeId, usize>,
    pub recovering: Set<NodeId>,
    ready: Set<usize>,
    builds: Builds,
    waiting: Map<usize, usize>,
    // Subscribers assembled from producers admitted at different times.
    bound: Map<usize, Set<NodeId>>,
    children: Map<NodeId, Vec<usize>>,
    /// Loop stages that wait for their last iteration (`ExecutionPlan::held`).
    held: Set<usize>,
    /// Stages registered so far. A loop's next iteration appends stages.
    known: usize,
}

// Admission precedes capture. Each declaration's selected transitions
// form one chain, independent of the order of requested targets.
pub(super) fn check_actors(plan: &ExecutionPlan) -> Result<()> {
    let mut successors = Set::new();
    for op in plan.graph.nodes.values() {
        // A loop's iterations carry its actor transitions; the loop itself
        // only forwards the last positions (`ExecutionPlan::loop_actors`).
        if op.loop_stage().is_none() && matches!(op.kind, OpKind::Loop { .. }) {
            continue;
        }
        let mut parents = Map::new();
        for (slot, input) in op.inputs.iter().filter(|(k, _)| tl_graph::is_actor_slot(k)) {
            let actor = op.actor_input(slot).ok_or_else(|| invalid("missing assigned actor"))?;
            let parent =
                plan.graph.nodes.get(&input.node).ok_or_else(|| invalid("missing actor predecessor"))?;
            // A call of an upstream project comes as a table with its state.
            let copied = plan.resolved.nodes.get(&input.node).is_some_and(|node| node.actors.is_some());
            let bound = match &parent.kind {
                OpKind::Input(_) => copied,
                OpKind::Loop { body, .. } => body.actors.contains_key(actor),
                _ => parent.actors.first() == Some(actor),
            };
            if !bound || parents.insert(actor, &input.node).is_some() {
                return Err(invalid("unbound or forked actor state"));
            }
        }
        let mut bind = |actor| {
            if !successors.insert((actor, parents.remove(actor))) {
                return Err(invalid("unbound or forked actor state"));
            }
            Ok(())
        };
        if !op.actors.is_empty() {
            if !op.scalar_actor() {
                return Err(invalid("expected one serial Python actor assignment"));
            }
            bind(&op.actors[0])?;
        }
        if !parents.is_empty() {
            return Err(invalid("unassigned actor state"));
        }
    }
    Ok(())
}

impl Schedule {
    pub fn new(plan: &ExecutionPlan) -> Self {
        let mut schedule = Self {
            by_node: Map::new(),
            recovering: Set::new(),
            ready: Set::new(),
            builds: Builds::default(),
            waiting: Map::new(),
            bound: Map::new(),
            children: Map::new(),
            held: Set::new(),
            known: 0,
        };
        schedule.sync(plan);
        schedule
    }

    /// Register stages appended since the last call, release loop stages
    /// whose last iteration has sealed and drop hidden iterations.
    pub fn sync(&mut self, plan: &ExecutionPlan) {
        for i in self.known..plan.stages.len() {
            self.register(plan, i);
        }
        self.known = plan.stages.len();
        let released: Vec<usize> = self.held.iter().copied().filter(|i| !plan.held(*i)).collect();
        for i in released {
            self.held.remove(&i);
            self.release(i);
        }
        if !plan.hidden.is_empty() {
            let hidden = |i: &usize| plan.hidden.contains(&plan.stages[*i].node_id);
            self.ready.retain(|i| !hidden(i));
            self.waiting.retain(|i, _| !hidden(i));
            for children in self.children.values_mut() {
                children.retain(|i| !hidden(i));
            }
        }
    }

    fn register(&mut self, plan: &ExecutionPlan, i: usize) {
        let stage = &plan.stages[i];
        // The assignment owns its actor until the final state and worker
        // status are verified. No second payload lease for its startup.
        if matches!(stage.work, WorkKind::Actor(_))
            || matches!(plan.resolved.nodes[&stage.node_id].state, NodePlanState::Completed)
            || plan.hidden.contains(&stage.node_id)
        {
            return;
        }
        let op = &plan.graph.nodes[&stage.node_id];
        self.builds.select(&op.kind);
        self.by_node.insert(op.id.clone(), i);
        let open = |id: &&NodeId| {
            plan.resolved
                .nodes
                .get(*id)
                .is_some_and(|n| !matches!(n.state, NodePlanState::Cached | NodePlanState::Completed))
        };
        // A later iteration never starts before the previous stop decision.
        let parents: Set<_> =
            op.inputs.values().map(|r| &r.node).chain(plan.gate(&op.id)).filter(open).collect();
        let held = plan.held(i);
        if parents.is_empty() && !held {
            self.ready.insert(i);
            return;
        }
        self.waiting.insert(i, parents.len() + usize::from(held));
        if held {
            self.held.insert(i);
        }
        for parent in parents {
            self.children.entry(parent.clone()).or_default().push(i);
        }
    }

    fn release(&mut self, child: usize) {
        let Some(wait) = self.waiting.get_mut(&child) else { return };
        *wait = wait.saturating_sub(1);
        if *wait == 0 {
            self.ready.insert(child);
            self.waiting.remove(&child);
            self.bound.remove(&child);
        }
    }

    pub fn next<T>(
        &mut self,
        plan: &ExecutionPlan,
        slots: usize,
        deferred: &mut Map<usize, T>,
        mut reuse: impl FnMut(usize) -> Result<Option<tl_catalog::Completion>>,
    ) -> Result<Option<Ready<Chain>>> {
        self.release_cached(plan, deferred)?;
        // A shorter branch may need a temporary sibling which has not
        // been produced yet. Advance the earliest consumer first, so that
        // the longer branch can reach the same join even with one slot.
        let mut prepared = deferred
            .keys()
            .copied()
            .filter(|i| self.ready.contains(i) && self.peer_wait(plan, *i).is_none())
            .min_by_key(|i| self.children.get(&plan.stages[*i].node_id).and_then(|v| v.first()).copied());
        'ready: while let Some(i) = prepared.take().or_else(|| self.next_root(plan)) {
            self.ready.remove(&i);
            let id = &plan.stages[i].node_id;
            if plan.graph.nodes[id].loop_stage().is_none()
                && matches!(plan.graph.nodes[id].kind, OpKind::Loop { .. })
            {
                return Ok(Some(Ready::Loop(i)));
            }
            // Probe before attaching live readers: a hit needs no stream.
            if !deferred.contains_key(&i)
                && let Some(done) = reuse(i)?
            {
                return Ok(Some(Ready::Reused(i, Box::new(done))));
            }
            let streams = self.streams(plan, i, slots);
            let mut binaries = Map::new();
            // Park all ready producers together across a build. Starting any
            // sibling alone could strand its consumer until the producer
            // returns, even if the producer is waiting for its first pull.
            let roots = || std::iter::once(i).chain(streams.iter().flat_map(|s| s.siblings.iter().copied()));
            for stage in roots().chain(streams.iter().flat_map(|s| s.consumers.keys().copied())) {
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

    /// Leave room for independent ready assignments before adding replicas.
    pub fn parallelism(&self, available: usize) -> usize {
        available.saturating_sub(self.ready.len()).max(1)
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
                self.bound.remove(&child);
            }
        }
        Ok(())
    }

    /// Block only descendants that have not yet been assigned. A live or
    /// buffered reader may already own grants and needs whole-run revocation.
    pub fn suspend(&mut self, plan: &ExecutionPlan, id: &NodeId) -> Option<usize> {
        let Some(readers) = self.children.get(id) else { return Some(0) };
        let mut pending = readers.clone();
        let mut blocked = Set::new();
        while let Some(i) = pending.pop() {
            if !blocked.insert(i) {
                continue;
            }
            if self.bound.contains_key(&i) || !self.waiting.contains_key(&i) {
                return None;
            }
            if let Some(readers) = self.children.get(&plan.stages[i].node_id) {
                pending.extend_from_slice(readers);
            }
        }
        // Never start a temporary producer whose only subscriber disappeared.
        for (parent, children) in &self.children {
            if plan.graph.nodes[parent].persist == tl_graph::PersistMode::Ephemeral
                && children.iter().all(|i| blocked.contains(i))
                && !blocked.contains(self.by_node.get(parent)?)
            {
                return None;
            }
        }
        for i in &blocked {
            self.waiting.remove(i);
        }
        self.children.retain(|_, children| {
            children.retain(|i| !blocked.contains(i));
            !children.is_empty()
        });
        Some(blocked.len())
    }

    // A filtered retry may leave only closed, independent failures unresolved.
    pub fn omit(&mut self, plan: &ExecutionPlan, id: &NodeId) -> Result<usize> {
        if !self.ready.remove(self.by_node.get(id).ok_or(Error::PlanStale)?) {
            return Err(Error::PlanStale);
        }
        Ok(1 + self.suspend(plan, id).ok_or(Error::PlanStale)?)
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
    // The node and attempt that hold the lease. A replacement on another
    // node keeps the job identity; only its generation fences the lost one.
    (worker, generation): (WorkerId, u64),
    resources: Capacity,
    binaries: Map<String, ArtifactId>,
    peer: Option<&Map<NodeId, tl_job::Lease>>,
) -> Result<ActiveJob> {
    let op = &plan.graph.nodes[&stage.node_id];
    let node = &op.id;
    let state = &plan.resolved.nodes[node];
    let ready = match &stage.mask {
        MaskSpec::None | MaskSpec::Changes(_) => true,
        // The assignment validates the mask against the operation and work kind.
        MaskSpec::PushdownSql(_) => {
            plan.reuse.get(node).is_some_and(|p| p.dependencies == state.snapshot_hash)
        }
        _ => false,
    };
    if plan.report.pending.contains(node) || !ready {
        return Err(invalid("unresolved observation or selection for this job"));
    }
    let mut inputs = Map::new();
    for (slot, input) in &op.inputs {
        if let Some(parent) = peer.and_then(|leases| leases.get(&input.node)) {
            let stream = digest(
                "live-input",
                [scope.source.run_id.as_str(), &parent.job.0, &parent.generation.to_string(), &node.0, slot],
            );
            inputs.insert(slot.clone(), JobInput::Peer { worker: parent.worker.clone(), stream });
            continue;
        }
        let parent = &plan.resolved.nodes[&input.node];
        if tl_graph::is_actor_slot(slot) {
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
        auto_pricing: None,
    };
    // A replacement keeps the job identity. Only its generation fences
    // late events and grants of the lost lease.
    let assignment = scope.assign(id, worker, generation, resources, JobTask::Execute(Box::new(work)))?;
    // Issuance validates the complete assignment. Only a decoded assignment
    // needs the additional caller-facing RunScope::track check.
    Ok(ActiveJob::new(assignment))
}

#[cfg(test)]
#[path = "schedule/tests/forms.rs"]
mod forms;

#[cfg(test)]
#[path = "schedule/tests/narrow.rs"]
mod narrow;
