//! The loop that starts every stage as soon as its inputs exist. Independent work goes on after a failure.
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_graph::{NodeId, OpKind, OpNode, PortId};
use tl_objects::Tally;
use tl_plan::{NodePlanState, Plan, Reason, StageCompletion};
use tl_types::{Gaps, MaskSpec, NodeState, TargetKey, WorkKind};
use tokio::task::JoinSet;
use tokio::time::{MissedTickBehavior, interval};

use super::Run;
use super::cluster::aided;
use super::follow::moves::Span;
use super::fuse::{ChainEnd, End};
use super::stage::StageEnd;
use super::units::{UnitRun, cancelled, driver, fatal, stopped};
use crate::progress::Outline;
use crate::sql::RowIds;

/// What a plan has left to do, without the operations that failed.
pub(super) fn outline(plan: &Plan, failed: &Map<NodeId, String>) -> Outline {
    let mut outline = Outline { cached: plan.report().cached, ..Outline::default() };
    for stage in plan.stages() {
        let state = plan.resolved().nodes.get(&stage.node_id).map(|node| &node.state);
        let done = matches!(state, Some(NodePlanState::Cached | NodePlanState::Completed));
        if !done && !failed.contains_key(&stage.node_id) && !plan.hidden().contains(&stage.node_id) {
            outline.add(&stage.volume);
        }
    }
    outline
}

impl Run {
    /// Take over what planning brought back: results of a failed run, and those from before a REFRESH. The plan finds
    /// more of them while the inputs that it waited for become known.
    pub(super) fn adopt(&mut self) -> Result<()> {
        if let Some(retry) = &self.request.retry {
            for (id, node) in &retry.accepted {
                if self.fresh.contains(id) {
                    continue;
                }
                let known = self.prepared.plan.resolved().nodes.get(id);
                if known.is_some_and(|known| known.state == NodePlanState::Cached) {
                    self.results.insert(id.clone(), node.clone());
                    self.fresh.insert(id.clone());
                }
            }
        }
        for (id, node) in &self.prepared.head.meta.nodes {
            let resolved = self.prepared.plan.resolved().nodes.get(id);
            let resolved = resolved.filter(|resolved| resolved.state == NodePlanState::Cached);
            let (Some(original), Some(resolved)) = (&node.original, resolved) else { continue };
            if self.fresh.contains(id) {
                continue;
            }
            // An UNREFRESH of an operation whose rows are not replaced one by one.
            if resolved.execution.as_ref() == Some(&original.proof.execution)
                && node.result.proof.execution != original.proof.execution
            {
                let result = super::refresh::original(&self.engine.stores().tables(), node)?;
                let restored = NodeState { result, original: None, ..node.clone() };
                self.results.insert(id.clone(), restored);
                self.fresh.insert(id.clone());
            }
        }
        Ok(())
    }

    /// Run all stages. Failed calls are noted. An error means that the run cannot go on.
    pub(super) async fn drive(&mut self) -> Result<()> {
        let mut started = Set::new();
        let mut active = JoinSet::new();
        let mut beat = interval(self.engine.services().heartbeat);
        beat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        beat.reset();
        let mut stop = self.stop.clone();
        let services = self.engine.services();
        let peers = services.cluster.clone().filter(|_| services.executor.fuses());
        loop {
            let ready: Vec<_> = (0..self.prepared.plan.stages().len())
                .filter(|index| !started.contains(index) && self.ready(*index))
                .collect();
            let (loops, others): (Vec<_>, Vec<_>) = ready.into_iter().partition(|index| {
                self.prepared.plan.stages()[*index].work == WorkKind::Loop
                    && self.operation(*index).loop_stage().is_none()
            });
            for index in &loops {
                started.insert(*index);
                self.close_loop(*index).await?;
            }
            let found = self.known(&others).await?;
            let hits = found.len();
            for (index, node) in found {
                // A record that does not fit is only a miss.
                if self.complete(index, node, Map::new()).is_ok() {
                    started.insert(index);
                    self.live.complete(&self.operation(index).id, true, self.outline());
                }
            }
            // Where other peers take units, a chain would only keep this process busy.
            let here = match &peers {
                Some(cluster) if others.iter().any(|index| !started.contains(index)) => {
                    !aided(cluster).await?
                }
                Some(_) => false,
                None => true,
            };
            for index in others {
                if started.insert(index) {
                    let chain = self.chain(index, here);
                    if chain.len() > 1 {
                        started.extend(&chain);
                        let chain = self.fuse(chain)?;
                        active.spawn(Tally::carry(async { End::Chain(chain.run().await) }));
                    } else {
                        let task = self.task(index, None)?;
                        active.spawn(Tally::carry(async { End::Stage(Box::new(task.run().await)) }));
                    }
                }
            }
            if !loops.is_empty() || hits > 0 {
                continue;
            }
            if active.is_empty() {
                break;
            }
            tokio::select! {
                end = active.join_next() => {
                    let end = end.ok_or_else(|| runtime("no stage is left"))?.map_err(runtime)?;
                    match end {
                        End::Stage(end) => self.finish_stage(*end).await?,
                        End::Chain(ChainEnd { stages, runs: Ok(runs) }) => {
                            if let Some(task) = self.finish_chain(&stages, runs).await? {
                                active.spawn(Tally::carry(async { End::Stage(Box::new(task.run().await)) }));
                            }
                        }
                        End::Chain(ChainEnd { stages, runs: Err(_) }) => {
                            // One after another, the stages tell which rows fail, and keep the others.
                            started.retain(|index| !stages.contains(index));
                            self.unfused.extend(stages);
                        }
                    }
                }
                _ = beat.tick() => {
                    // Without it, only the work since the last one is lost with this process.
                    let saved = self.checkpoint().await;
                    self.presence.pulse.note(saved);
                }
                () = stopped(&mut stop) => {
                    active.shutdown().await;
                    return Err(cancelled());
                }
            }
        }
        self.check_end()
    }

    pub(super) fn outline(&self) -> Outline {
        outline(&self.prepared.plan, &self.failed)
    }

    pub(super) fn operation(&self, index: usize) -> &OpNode {
        &self.prepared.plan.graph().nodes[&self.prepared.plan.stages()[index].node_id]
    }

    pub(super) fn sealed(&self, id: &NodeId) -> bool {
        let node = self.prepared.plan.resolved().nodes.get(id);
        node.is_some_and(|node| matches!(node.state, NodePlanState::Cached | NodePlanState::Completed))
    }

    fn ready(&self, index: usize) -> bool {
        let plan = &self.prepared.plan;
        let stage = &plan.stages()[index];
        let id = &stage.node_id;
        // A held loop, an operation that waits for its inputs, and one that is done have no assignment.
        if plan.hidden().contains(id) || self.failed.contains_key(id) || plan.assignment_stage(index).is_err()
        {
            return false;
        }
        if plan.gate(id).is_some_and(|gate| !self.sealed(gate)) {
            return false;
        }
        let op = &plan.graph().nodes[id];
        if op.loop_stage().is_none() && matches!(op.kind, OpKind::Loop { .. }) {
            return plan.loop_exports(id).is_ok();
        }
        let actors = op.inputs.iter().filter(|(slot, _)| tl_graph::is_actor_slot(slot));
        actors.into_iter().all(|(_, input)| self.sealed(&input.node)) && self.supplied(index)
    }

    /// Results of these stages that some run stored under the same key.
    async fn known(&self, stages: &[usize]) -> Result<Vec<(usize, NodeState)>> {
        if !self.keeps_records() {
            return Ok(Vec::new());
        }
        let mut keys = Vec::new();
        for &index in stages {
            if self.reusable(index)
                && let Some(key) = self.prepared.plan.unit_key(index)?
            {
                keys.push((index, key.0));
            }
        }
        let wanted: Vec<_> = keys.iter().map(|(_, key)| key.clone()).collect();
        let records = self.engine.stores().cached(&wanted).await;
        let found = keys.into_iter().zip(records).filter_map(|((index, _), result)| {
            let op = self.operation(index);
            let resolved = &self.prepared.plan.resolved().nodes[&op.id];
            let result = result.filter(|known| known.proof.dependencies == resolved.snapshot_hash)?;
            let (op_hash, canonical) = (op.op_hash.clone(), resolved.canonical_op_hash.clone());
            Some((index, NodeState { op_hash, canonical, result, ..NodeState::default() }))
        });
        Ok(found.collect())
    }

    /// The unit cache is for tables of this store alone.
    pub(super) fn keeps_records(&self) -> bool {
        self.prepared.head.commit.origin_table.iter().all(|origin| *origin == 0)
    }

    /// Whether equal inputs promise an equal result for a stage, and somebody can find it.
    pub(super) fn reusable(&self, index: usize) -> bool {
        self.operation(index).persist.durable() && self.repeatable(index)
    }

    /// Whether equal inputs promise an equal result for a stage.
    pub(super) fn repeatable(&self, index: usize) -> bool {
        let (plan, op) = (&self.prepared.plan, self.operation(index));
        let stage = &plan.stages()[index];
        let forced = |reason: &Reason| {
            matches!(
                reason,
                Reason::RefreshSlice
                    | Reason::NonDeterministicActor
                    | Reason::VolatileSql
                    | Reason::RuntimeSecret
                    | Reason::PriorFailures
            )
        };
        let reasons = match &plan.resolved().nodes[&stage.node_id].state {
            NodePlanState::Partial(reasons) | NodePlanState::Stale(reasons) => reasons.as_slice(),
            _ => &[],
        };
        matches!(stage.mask, MaskSpec::None | MaskSpec::Pages(_))
            && !reasons.iter().any(forced)
            && op.actors.is_empty()
            && op.secret_names().is_empty()
            && !matches!(&op.kind, OpKind::Sql(spec) if spec.volatile)
            && !matches!(op.kind, OpKind::Loop { .. } | OpKind::Input(_))
    }

    /// Accept a complete result. `kept` tells which rows it shares with the one that it replaces.
    pub(super) fn complete(
        &mut self,
        index: usize,
        mut node: NodeState,
        kept: Map<PortId, Vec<Span>>,
    ) -> Result<()> {
        let id = self.prepared.plan.stages()[index].node_id.clone();
        if let Some(planned) = &self.prepared.plan.resolved().nodes[&id].execution {
            node.result.proof.execution.clone_from(planned);
        }
        let completion = StageCompletion {
            plan_hash: self.prepared.plan.plan_hash().clone(),
            stage: index,
            proof: node.result.proof.clone(),
            changes: Map::new(),
        };
        let cached = self.prepared.plan.report().cached;
        self.prepared.plan.complete_stage(completion)?;
        if self.prepared.plan.report().cached > cached {
            self.adopt()?;
        }
        self.note_moves(index, kept);
        let op = self.operation(index);
        (node.reads, node.origin) = (self.reads(op), self.origin(op));
        self.results.insert(id.clone(), node);
        self.fresh.insert(id);
        Ok(())
    }

    pub(super) async fn finish_stage(&mut self, end: StageEnd) -> Result<()> {
        let StageEnd { index, runs, result, kept } = end;
        let op = self.operation(index).clone();
        let name = self.prepared.label(&op.id);
        self.dispatched += runs.len() as u64;
        self.log.stage(&self.id, &name, &op, &runs);
        if result.is_ok() {
            self.note_filter(&op, &runs);
        }
        match result {
            Ok(mut node) => match &node.gaps {
                None => {
                    self.complete(index, node, kept).map_err(|error| error.context(&name))?;
                    self.live.complete(&op.id, false, self.outline());
                }
                Some(gaps) => {
                    let message = format!("{name}: {} rows failed: {}", gaps.rows.len(), gaps.message);
                    self.failed.insert(op.id.clone(), message);
                    node.origin = self.origin(&op);
                    let source = driver(&op).and_then(|target| self.row_source(&target));
                    let ids = match source {
                        Some(source) => {
                            let tables = self.engine.tables_of(&self.prepared.head.commit);
                            Some(RowIds::read(&tables, &source).await?)
                        }
                        None => None,
                    };
                    self.log.gaps(&self.id, (&name, &op.id), gaps, &runs, ids.as_ref())?;
                    self.partial.insert(op.id.clone(), node);
                }
            },
            // A file outside the store changed while the run read it. Nothing that depends on it could be published.
            Err(Error::PlanStale) if matches!(op.kind, OpKind::Input(_)) => return Err(Error::PlanStale),
            Err(error) => {
                if !self.log.lost(&self.id, (&name, &op.id), &runs) {
                    self.log.failure(&self.id, &name, &error);
                }
                self.failed.insert(op.id.clone(), format!("{name}: {error}"));
                self.partial.insert(op.id.clone(), self.whole_gap(&op, &error, &runs));
            }
        }
        if self.failed.contains_key(&op.id) {
            self.live.failed(&op.id, &name, self.outline());
        }
        Ok(())
    }

    /// The note that an operation left nothing behind.
    fn whole_gap(&self, op: &OpNode, error: &Error, runs: &[UnitRun]) -> NodeState {
        let resolved = &self.prepared.plan.resolved().nodes[&op.id];
        NodeState {
            op_hash: op.op_hash.clone(),
            canonical: resolved.canonical_op_hash.clone(),
            gaps: Some(Gaps {
                message: error.to_string(),
                dependencies: resolved.snapshot_hash.clone(),
                whole: true,
                fatal: fatal(error),
                emitted: runs.iter().find_map(|run| run.emitted.clone()),
                ..Gaps::default()
            }),
            ..NodeState::default()
        }
    }

    /// Without a failure, every stage must have run.
    fn check_end(&self) -> Result<()> {
        if !self.failed.is_empty() {
            return Ok(());
        }
        let plan = &self.prepared.plan;
        let open = plan.stages().iter().map(|stage| &stage.node_id);
        match open.into_iter().find(|id| !plan.hidden().contains(*id) && !self.sealed(id)) {
            Some(id) if plan.report().pending.contains(id) => Err(invalid(format!(
                "{} depends on what is known during a run only",
                self.prepared.label(id)
            ))),
            Some(id) => Err(runtime(format!("{} never became ready", self.prepared.label(id)))),
            None => Ok(()),
        }
    }

    /// Whether the store will have this table after the run.
    pub(super) fn stored(&self, target: &TargetKey) -> bool {
        self.results.get(&target.node).is_some_and(NodeState::is_stored)
    }
}
