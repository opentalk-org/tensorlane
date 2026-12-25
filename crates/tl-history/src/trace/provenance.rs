//! Both pipeline and interactive metadata projections require the same
//! immutable execution, coverage and ordered writer checks.
use crate::{
    commits::{Commit, Entry},
    history::History,
    proofs::Certificate,
    trace::*,
};
use tl_catalog::{NodePlanState, ResolvedGraph};

impl<S> QueryAccess<S> {
    /// Return exclusive ends for the ordered writer occurrences of a
    /// spread. The SQL binding supplies display names from this snapshot.
    pub fn writers(
        &self,
        row: &(NodeId, String),
        graph: &DesiredGraph,
        parents: bool,
    ) -> Result<(Vec<Writer>, Option<RowParents>)> {
        let selected = self.tables.get(row).ok_or(Error::PlanStale)?;
        self.store.read(|tx, f| {
            self._snapshot.check(f)?;
            let id = self._snapshot.base.destination.as_deref().ok_or(Error::PlanStale)?;
            let snapshot = Commit::load(tx, id)?;
            let nodes = verified_nodes(tx, f, &snapshot, std::iter::once(&row.0))?;
            let port = TargetPort { node: row.0.clone(), port: (!row.1.is_empty()).then(|| row.1.clone()) };
            if root(&nodes, &port)? != &selected.root {
                return Err(Error::PlanStale);
            }
            ranges(tx, graph, &nodes, port, parents, |id| {
                let row = snapshot.entry(tx, id)?.ok_or(Error::PlanStale)?;
                Ok((row.job, row.call))
            })
        })
    }
}

impl<S> History<'_, S> {
    /// Resolve writer and parent metadata under an active, fenced run.
    /// No row payload or worker software runs inside the transaction.
    pub fn pipeline_writers(
        self,
        run: &str,
        graph: &DesiredGraph,
        resolved: &ResolvedGraph,
        port: TargetPort,
        parents: bool,
        metrics: &Map<NodeId, tl_work::TelemetrySnapshot>,
    ) -> Result<(Vec<Writer>, Option<RowParents>)> {
        self.owner.read(|tx, f| {
            let state = tl_owner::load_run(tx, run)?;
            let current = f.head(tx, &state.head.branch)?;
            if state.outcome.is_some()
                || current.owner_term != state.head.owner_term
                || current.authorization != state.head.authorization
                || current.eviction_epoch != state.head.eviction_epoch
            {
                return Err(Error::PlanStale);
            }
            let mut nodes = Nodes::new();
            let mut pending = vec![port.node.clone()];
            while let Some(id) = pending.pop() {
                if nodes.contains_key(&id) {
                    continue;
                }
                let node = resolved.nodes.get(&id).ok_or(Error::PlanStale)?;
                if node.origin.is_some() {
                    return Err(Error::PermissionDenied("SQL writer history requires local inputs".into()));
                }
                if node.lineage_hash != id.0
                    || !matches!(node.state, NodePlanState::Cached | NodePlanState::Completed)
                {
                    return Err(Error::PlanStale);
                }
                let proof = Certificate::load(tx, f, &id, node)?;
                proof.verify(|id| resolved.nodes.get(id))?;
                if id == port.node && parents
                    || matches!(graph.nodes.get(&id).map(|op| &op.kind), Some(OpKind::Union))
                {
                    pending.extend(proof.dependencies().cloned());
                    if pending.len() + nodes.len() > 4096 {
                        return Err(tl_core::invalid("too many SQL history inputs"));
                    }
                }
                nodes.insert(id, (node.clone(), proof));
            }
            let base = state.head.expected.as_deref().map(|id| Commit::load(tx, id)).transpose()?;
            let seed = state.seed.as_deref().map(|id| Commit::load(tx, id)).transpose()?;
            ranges(tx, graph, &nodes, port, parents, |id| {
                if matches!(
                    graph.nodes.get(id).map(|op| &op.kind),
                    Some(OpKind::Input(tl_graph::InputSpec::Editable))
                ) {
                    return Ok((None, None));
                }
                let before = base.as_ref().map(|c| c.entry(tx, id)).transpose()?.flatten();
                let seeded = seed.as_ref().map(|c| c.entry(tx, id)).transpose()?.flatten();
                Entry::producer(tx, &nodes[id].0, run, metrics.get(id), before.as_ref(), seeded.as_ref())
            })
        })
    }
}

fn ranges(
    tx: &dyn Transaction,
    graph: &DesiredGraph,
    nodes: &Nodes,
    port: TargetPort,
    parents: bool,
    mut producer: impl FnMut(&NodeId) -> Result<(Option<String>, Option<String>)>,
) -> Result<(Vec<Writer>, Option<RowParents>)> {
    let rows = root(nodes, &port)?.rows;
    let mut jobs = Map::new();
    let mut writer = |end, port: TargetPort| -> Result<Writer> {
        let (job, call) = match jobs.entry(port.node.clone()) {
            std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::btree_map::Entry::Vacant(e) => e.insert(producer(&port.node)?),
        };
        Ok((end, port, job.clone(), call.clone()))
    };
    let parents = parents.then(|| row_parents(tx, graph, nodes, &port)).transpose()?;
    if !matches!(graph.nodes.get(&port.node).map(|op| &op.kind), Some(OpKind::Union)) {
        // A sparse allocation can have base positions beyond its live count.
        return Ok((vec![writer(u64::MAX, port)?], parents));
    }
    let mut pending = vec![port];
    let mut writers = Vec::new();
    let mut end = 0u64;
    let mut budget = 4096usize;
    while let Some(port) = pending.pop() {
        let (_, cert) = nodes.get(&port.node).ok_or(Error::PlanStale)?;
        if let Some(op) = graph.nodes.get(&port.node)
            && matches!(op.kind, OpKind::Union)
        {
            let inputs = cert.inputs.as_ref().ok_or(Error::PlanStale)?;
            cert.executed_by(&op.op_hash)?;
            if cert.proof.overrides || inputs.iter().map(|(slot, (r, _))| (slot, r)).ne(op.inputs.iter()) {
                return Err(Error::PlanStale);
            }
            let n = inputs.values().filter(|(r, _)| r.column.is_none()).count();
            budget = budget.checked_sub(n).ok_or_else(|| tl_core::invalid("too many SQL writer ranges"))?;
            for i in (0..n).rev() {
                let source = &inputs.get(&i.to_string()).ok_or(Error::PlanStale)?.0;
                if source.column.is_some() {
                    return Err(Error::PlanStale);
                }
                pending.push(source.target());
            }
        } else {
            let rows = root(nodes, &port)?.rows;
            if rows != 0 {
                end = end.checked_add(rows).ok_or(Error::PlanStale)?;
                writers.push(writer(end, port)?);
            }
        }
    }
    if end != rows {
        return Err(Error::PlanStale);
    }
    Ok((writers, parents))
}
