//! Early cutoff by value (docs/storage.md, "Cache checks": equal consumed
//! values). A ready scope whose lineage changed but whose consumed values did
//! not is sealed from the earlier result before anything is leased: no worker,
//! no payload read or write, one catalog transaction.
use tl_catalog::{Completion, FailedAssignment};
use tl_core::{Error, Map, Result};
use tl_graph::{ComputeShape, NodeId, OpKind};
use tl_plan::{ExecutionPlan, StageCompletion};
use tl_store::{PublicationStore, Store};

/// Only aligned results are rebound so far: their stored columns are the
/// result for any parent with equal membership. Other layouts compute.
pub(super) fn reuse<S>(
    plan: &ExecutionPlan,
    store: &Store<S>,
    run: &str,
    saved: &Map<NodeId, Box<FailedAssignment>>,
    stage: usize,
) -> Result<Option<Completion>> {
    let id = &plan.stages[stage].node_id;
    if matches!(plan.graph.nodes[id].kind, OpKind::Union) {
        return concat(plan, store, run, id);
    }
    if saved.contains_key(id) {
        return Ok(None);
    }
    let Some(key) = plan.value_key(stage)? else { return Ok(None) };
    let node = &plan.graph.nodes[id];
    let slot = match &node.kind {
        OpKind::Compute { shape: ComputeShape::Map1To1, .. } if !node.routes_alternatives() => "row",
        OpKind::Sql(spec) if spec.aligned && !spec.filtered() => "$in0",
        _ => return Ok(None),
    };
    let Some(input) = node.inputs.get(slot) else { return Ok(None) };
    let driver = plan
        .resolved
        .nodes
        .get(&input.node)
        .and_then(|n| n.tables.get(input.port.as_deref().unwrap_or_default()))
        .and_then(|t| t.root.as_ref());
    let Some(driver) = driver else { return Ok(None) };
    store.rebind_value(run, node, &plan.resolved.nodes[id].snapshot_hash, &key, driver)
}

/// A stored spread whose writers are all sealed is their blocks in spread
/// order. Each writer must supply every output column from its own table.
fn concat<S>(plan: &ExecutionPlan, store: &Store<S>, run: &str, id: &NodeId) -> Result<Option<Completion>> {
    let node = &plan.graph.nodes[id];
    let Some(output) = node.outputs.get("").filter(|_| node.persist.durable()) else { return Ok(None) };
    let count = node.inputs.values().filter(|input| input.column.is_none()).count();
    let mut writers = Vec::with_capacity(count);
    for i in 0..count {
        let Some(row) = node.inputs.get(&i.to_string()) else { return Ok(None) };
        let Some(parent) = plan.resolved.nodes.get(&row.node) else { return Ok(None) };
        let port = row.port.as_deref().unwrap_or_default();
        let root = parent.tables.get(port).and_then(|table| table.root.as_ref());
        let (Some(execution), Some(root)) = (&parent.execution, root) else { return Ok(None) };
        let column = |j: usize| {
            let source = node.inputs.get(&format!("{i}.{j}"))?;
            (source.node == row.node && source.port == row.port).then_some(source.column?)
        };
        let Some(columns) = (0..output.len()).map(column).collect::<Option<Vec<_>>>() else {
            return Ok(None);
        };
        writers.push(tl_store::SpreadWriter { node: &row.node, execution, port, root, columns });
    }
    if writers.is_empty() {
        return Ok(None);
    }
    store.seal_spread(run, node, &plan.resolved.nodes[id].snapshot_hash, &writers)
}

impl<S: Send + Sync + 'static> super::Admitted<S>
where
    Store<S>: PublicationStore + Clone + Send + Sync + 'static,
{
    /// Seal a loop's own stage from its last iteration: its ports are that
    /// iteration's export roots and its actors continue from their last
    /// call sites. One catalog transaction, no lease, no payload write.
    pub(super) async fn bind_loop(&mut self, stage: usize) -> Result<NodeId> {
        let id = self.plan.stages[stage].node_id.clone();
        let mut ports = Map::new();
        for (port, export) in self.plan.loop_exports(&id)? {
            let row = &export.row;
            let whole = export
                .columns
                .iter()
                .enumerate()
                .all(|(i, c)| c.node == row.node && c.port == row.port && c.column == Some(i));
            let table = self
                .plan
                .resolved
                .nodes
                .get(&row.node)
                .and_then(|n| n.tables.get(row.port.as_deref().unwrap_or_default()));
            let table = table.ok_or(Error::PlanStale)?;
            if !whole || table.schema.len() != export.columns.len() {
                return Err(tl_core::invalid(
                    "a loop export must be one whole binding of the last iteration",
                ));
            }
            ports.insert(port.clone(), table.root.clone().ok_or(Error::PlanStale)?);
        }
        let run = self.plan.loop_run(&id).ok_or(Error::PlanStale)?;
        let iterations = run.last().ok_or(Error::PlanStale)?;
        let mut actors = Map::new();
        for (actor, call) in self.plan.loop_actors(&id)? {
            let execution = self.plan.resolved.nodes[&call].execution.clone().ok_or(Error::PlanStale)?;
            actors.insert(actor, (call, execution));
        }
        let op = &self.plan.graph.nodes[&id];
        let dependencies = self.plan.resolved.nodes[&id].snapshot_hash.clone();
        let run_id = self.info.progress.run.clone();
        let proof = self.store.bind_loop(&run_id, op, &dependencies, ports, iterations, &actors).await?;
        let node = self.reused(stage, proof)?;
        let live = self.info.live.as_mut().ok_or(Error::PlanStale)?;
        live.ops.entry(node.0.clone()).or_default().state = tl_api::OpState::Done;
        Ok(node)
    }

    /// Let the worker keep the groups or windows that did not change.
    pub(super) fn keep_scopes(
        &self,
        stage: usize,
        op: &tl_graph::OpNode,
        grant: &mut tl_store::JobGrant,
        access: &mut tl_store::JobAccess<S>,
    ) -> Result<()> {
        if let Some((prior, index)) = self.plan.grouped_reuse(stage) {
            access.retain_groups(op, prior, index)
        } else if let Some(prior) = self.plan.compared(stage)
            && access.compare_scopes(op, prior)?
        {
            grant.replaces = Some((prior.execution.clone(), false));
            Ok(())
        } else {
            Ok(())
        }
    }

    /// Complete a stage sealed from an equal earlier value; nothing changed.
    pub(super) fn reused(&mut self, stage: usize, proof: Completion) -> Result<NodeId> {
        let node = self.plan.stages[stage].node_id.clone();
        let plan_hash = self.plan.plan_hash.clone();
        self.plan.complete_stage(StageCompletion { stage, plan_hash, proof, changes: Map::new() })?;
        let live = self.info.live.as_mut().ok_or(Error::PlanStale)?;
        live.completed_stages += 1;
        live.pending_stages = live.pending_stages.saturating_sub(1);
        live.ops.entry(node.0.clone()).or_default().state = tl_api::OpState::Reused;
        Ok(node)
    }
}
