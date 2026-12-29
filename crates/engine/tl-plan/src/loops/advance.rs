//! Runtime progress of planned loops: each sealed decision either appends
//! the next iteration or fixes the last one and releases the loop's stage.
use super::{LoopRun, decision};
use crate::facts::closed_inputs;
use crate::{NodePlanState, Plan, ResolvedNode};
use tl_core::{Error, Map, Result, Set, digest};
use tl_graph::{ActorId, InputRef, Iteration, LoopExport, NodeId, OpKind, OpNode, PersistMode, PortId};
use tl_types::{Answers, MaskSpec, StageWork, WorkKind, WorkVolume};

impl Plan {
    /// The loop of a held stage. Its stage is not ready while held.
    pub fn held(&self, stage: usize) -> bool {
        self.execution.loops.values().any(|run| run.stage == Some(stage))
    }

    pub fn loop_run(&self, id: &NodeId) -> Option<&LoopRun> {
        self.execution.loops.get(id)
    }

    /// The exports of the decided last iteration, bound to its instances.
    pub fn loop_exports(&self, id: &NodeId) -> Result<&Map<PortId, LoopExport>> {
        let run = self.execution.loops.get(id).ok_or(Error::PlanStale)?;
        let last = run.last.ok_or(Error::PlanStale)?;
        let it = run.iterations.iter().find(|it| it.number == last).ok_or(Error::PlanStale)?;
        Ok(&it.exports)
    }

    /// The last call site of each body actor in the decided last iteration.
    pub fn loop_actors(&self, id: &NodeId) -> Result<Map<ActorId, NodeId>> {
        let run = self.execution.loops.get(id).ok_or(Error::PlanStale)?;
        let it = run.iterations.iter().find(|it| Some(it.number) == run.last).ok_or(Error::PlanStale)?;
        let OpKind::Loop { body, .. } = &self.graph.nodes[id].kind else { return Err(Error::PlanStale) };
        tl_graph::last_calls(body)
            .into_iter()
            .map(|(actor, call)| Ok((actor, it.ids.get(&call).ok_or(Error::PlanStale)?.clone())))
            .collect()
    }

    /// Apply sealed results to the loops they decide or unblock: plan the
    /// next iteration after a decision to continue, or fix the last one.
    /// Returns appended stages that are already runnable and released loops.
    pub(crate) fn advance_loops(&mut self) -> Result<Vec<usize>> {
        let mut ready = Vec::new();
        let mut pending: Vec<NodeId> = self.execution.loops.keys().cloned().collect();
        while let Some(id) = pending.pop() {
            let Some(run) = self.execution.loops.get(&id).filter(|run| run.stage.is_some()) else { continue };
            if run.last.is_some() {
                let open: Set<NodeId> = run.blockers.iter().filter(|b| !self.sealed(b)).cloned().collect();
                // The exports can seal before a captured input that they do not read.
                let waits = run.stage.is_some_and(|stage| self.execution.propagation.waits(stage));
                let run = self.execution.loops.get_mut(&id).ok_or(Error::PlanStale)?;
                if open.is_empty() && !waits {
                    ready.extend(run.stage.take());
                }
                run.blockers = open;
                continue;
            }
            // Walk the decisions in iteration order: wait for the first
            // unsealed one, stop at the first stop or bound, and plan the
            // next iteration after a sealed continue in the last one.
            let OpKind::Loop { max_iters, .. } = &self.graph.nodes[&id].kind else {
                return Err(Error::PlanStale);
            };
            let mut finish = None;
            let mut waiting = false;
            for it in &run.iterations {
                let stop = match &it.until {
                    None => false,
                    Some(until) if !self.sealed(&until.id) => {
                        waiting = true;
                        break;
                    }
                    Some(until) => decision(self.resolved.nodes.get(&until.id)).ok_or(Error::PlanStale)?,
                };
                if stop || *max_iters == Some(it.number) {
                    finish = Some(it.number);
                    break;
                }
            }
            if let Some(number) = finish {
                self.finish_loop(&id, number, &mut ready)?;
            } else if waiting {
                continue;
            } else {
                let last = run.iterations.last().ok_or(Error::PlanStale)?;
                let next = tl_graph::iteration(&self.graph.nodes[&id], Some(last))?;
                self.append(&next, &mut ready)?;
                self.execution.loops.get_mut(&id).ok_or(Error::PlanStale)?.iterations.push(next);
            }
            pending.push(id);
        }
        Ok(ready)
    }

    /// Fix the last iteration. Planned iterations after it are hidden: they
    /// never run and are not published.
    fn finish_loop(&mut self, id: &NodeId, number: u32, ready: &mut Vec<usize>) -> Result<()> {
        let run = self.execution.loops.get_mut(id).ok_or(Error::PlanStale)?;
        let at = run.iterations.iter().position(|it| it.number == number).ok_or(Error::PlanStale)?;
        let later: Vec<Iteration> = run.iterations.drain(at + 1..).collect();
        run.last = Some(number);
        let projected = self.project_exports(id, at, ready)?;
        let run = self.execution.loops.get_mut(id).ok_or(Error::PlanStale)?;
        run.iterations[at].exports = projected;
        let it = &run.iterations[at];
        let mut blockers: Set<NodeId> = it
            .exports
            .values()
            .flat_map(|e| std::iter::once(&e.row).chain(&e.columns))
            .map(|r| r.node.clone())
            .collect();
        for hidden in super::discard(&self.execution.loops, later) {
            self.active.remove(&hidden);
            self.hidden.insert(hidden);
        }
        blockers.extend(self.loop_actors(id)?.into_values());
        self.execution.loops.get_mut(id).ok_or(Error::PlanStale)?.blockers = blockers;
        Ok(())
    }

    /// The loop's ports are bound to whole tables. An export assembled from
    /// several bindings (an extended or filtered table) is first projected
    /// by an ordinary Union stage of one writer.
    fn project_exports(
        &mut self,
        id: &NodeId,
        at: usize,
        ready: &mut Vec<usize>,
    ) -> Result<Map<PortId, LoopExport>> {
        let run = &self.execution.loops[id];
        let mut exports = run.iterations[at].exports.clone();
        let mut projections = Iteration {
            number: run.iterations[at].number,
            ids: Map::new(),
            nodes: Map::new(),
            order: Vec::new(),
            exports: Map::new(),
            until: None,
        };
        let outputs = &self.graph.nodes[id].outputs;
        for (port, export) in &mut exports {
            let row = &export.row;
            let whole = export
                .columns
                .iter()
                .enumerate()
                .all(|(i, c)| c.node == row.node && c.port == row.port && c.column == Some(i));
            let width = self
                .resolved
                .nodes
                .get(&row.node)
                .and_then(|n| n.tables.get(row.port.as_deref().unwrap_or_default()));
            if whole && width.is_some_and(|t| t.schema.len() == export.columns.len()) {
                continue;
            }
            let schema = outputs.get(port).ok_or(Error::PlanStale)?;
            let mut inputs = Map::from([("0".to_owned(), row.clone())]);
            for (j, column) in export.columns.iter().enumerate() {
                inputs.insert(format!("0.{j}"), column.clone());
            }
            let op_hash = digest("loop-export", [tl_graph::schema_hash(schema)]);
            let node = OpNode {
                id: tl_graph::lineage(&op_hash, &inputs),
                op_hash,
                kind: OpKind::Union,
                inputs,
                outputs: Map::from([(String::new(), schema.clone())]),
                persist: PersistMode::Stored,
                actors: Vec::new(),
                hints: Default::default(),
            };
            let target = InputRef { node: node.id.clone(), port: None, column: None };
            export.columns = (0..schema.len()).map(|j| target.clone().at(j)).collect();
            export.row = target;
            projections.order.push(node.id.clone());
            projections.nodes.insert(node.id.clone(), node);
        }
        self.append(&projections, ready)?;
        Ok(exports)
    }

    /// Whether a later iteration reads this operation's output: an
    /// iteration's feedback or an actor position the next one continues.
    pub fn feeds_iteration(&self, id: &NodeId) -> bool {
        self.execution.loops.values().any(|run| {
            run.iterations
                .iter()
                .skip(1)
                .any(|it| it.nodes.values().any(|n| n.inputs.values().any(|r| r.node == *id)))
        })
    }

    /// The stop decision a later iteration's operation waits for. A loop
    /// with `until` never starts an iteration before the previous decision.
    /// An operation that something else needs as well waits for no decision.
    pub fn gate(&self, id: &NodeId) -> Option<&NodeId> {
        let mut found = None;
        for run in self.execution.loops.values() {
            let Some(at) = run.iterations.iter().position(|it| it.nodes.contains_key(id)) else { continue };
            if run.outside.contains(id) {
                return None;
            }
            // The first loop that gets to it starts it.
            let previous = at.checked_sub(1).and_then(|at| run.iterations[at].until.as_ref());
            let gate = &previous?.id;
            if found.is_none() || self.sealed(gate) {
                found = Some(gate);
            }
        }
        found
    }

    /// Add one iteration's operations as stages waiting for their parents.
    fn append(&mut self, it: &Iteration, ready: &mut Vec<usize>) -> Result<()> {
        for node in it.order.iter().map(|id| &it.nodes[id]).chain(&it.until) {
            // Another loop can have planned the same operation. One that stopped
            // earlier can have hidden it, together with its stage.
            if self.resolved.nodes.contains_key(&node.id) {
                if self.hidden.remove(&node.id) {
                    self.active.insert(node.id.clone());
                    let own = |s: &StageWork| s.node_id == node.id && !matches!(s.work, WorkKind::Actor(_));
                    let stage = self.stages.iter().position(own);
                    ready.extend(stage.filter(|index| self.runnable(*index)));
                }
                continue;
            }
            let index = self.stages.len();
            let blocked_by: Vec<NodeId> = node
                .inputs
                .values()
                .map(|r| &r.node)
                .filter(|p| !self.sealed(p))
                .cloned()
                .collect::<Set<_>>()
                .into_iter()
                .collect();
            let inherited = || Answers::inherit(self.answers.get(&node.op_hash));
            let answers = self.execution.waiting.remove(&node.id).unwrap_or_else(inherited);
            let mut state = ResolvedNode {
                canonical_op_hash: self.keep_map.get(&node.op_hash).unwrap_or(&node.op_hash).clone(),
                state: NodePlanState::New,
                answers,
                ..Default::default()
            };
            for (port, schema) in &node.outputs {
                state.tables.entry(port.clone()).or_default().schema.clone_from(schema);
            }
            let open = !blocked_by.is_empty();
            let volume = WorkVolume::Dynamic { blocked_by };
            let mut stage =
                crate::work::stage_for(None, node, &state, MaskSpec::None, WorkKind::Dynamic, volume);
            self.assign_answers(node, &mut state.answers, &mut stage)?;
            // As `bind_closed_inputs` does for the operations known from the start.
            if let Some(closed) = closed_inputs(node) {
                self.observations.entry(node.id.clone()).or_insert(closed);
            }
            self.graph.nodes.insert(node.id.clone(), node.clone());
            self.active.insert(node.id.clone());
            self.resolved.nodes.insert(node.id.clone(), state);
            self.execution.propagation.register(index, &stage.volume, node, &self.resolved);
            self.stages.push(stage);
            if open {
                crate::planning::predict(self, index)?;
            } else {
                crate::planning::admit(self, index)?;
                ready.push(index);
            }
        }
        Ok(())
    }

    /// Let a stage that joins the plan reuse and record answers as planning
    /// lets every other one, under the name that the run already has.
    fn assign_answers(&mut self, node: &OpNode, answers: &mut Answers, stage: &mut StageWork) -> Result<()> {
        let rules = &self.execution.reuse;
        rules.assign(&self.graph, &self.cache, node, false, answers, stage)?;
        stage.sql_partitions = stage.canonical_op_hash == node.op_hash
            && !crate::work::volatile_sql(node)
            && rules.partitions(&self.graph, &self.cache, node);
        let renewed = answers.renewed();
        if let Some(run) = &self.execution.run {
            run.name(&mut answers.marks);
            run.name(&mut answers.below);
        }
        if !stage.answers.is_empty() {
            stage.answers.clone_from(&answers.marks);
        }
        if renewed {
            self.answers.insert(node.op_hash.clone(), answers.marks.clone());
        }
        Ok(())
    }
}
