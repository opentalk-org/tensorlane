//! Groups and windows that a change of their inputs leaves alone. The run finds the earlier result and what it was
//! computed from. The worker compares the rows of each group, and calls only those that differ.
use tl_core::{Map, Set};
use tl_graph::{OpKind, OpNode, PersistMode, is_actor_slot};
use tl_types::{TableRoot, TargetKey};

use crate::rows::integers;
use crate::run::Run;
use crate::run::counts::Counts;
use crate::run::units::UnitRun;
use crate::seams::{EarlierPort, EarlierResult, UnitInput};

/// Rows of the earlier inputs and results together, above which reading them costs more than it could save.
pub(crate) const MAX_ROWS: u64 = 4 << 20;

/// The number of rows of each group, if some have another one than one.
pub(crate) fn group_rows(op: &OpNode, runs: &[UnitRun], port: &str) -> Option<Counts> {
    let [run] = runs else { return None };
    let receipt = run.outcome.as_ref().ok().filter(|_| op.keeps_scopes())?;
    let routed = receipt.union_routes.get(port).map(|output| &output.routes.parent_offsets);
    let mut counts = Counts::default();
    for group in routed.unwrap_or(&receipt.parent_offsets) {
        counts.push(1, i64::try_from(group.child_len).ok()?);
    }
    let uneven = counts.runs().any(|(_, rows)| rows != 1);
    uneven.then_some(counts)
}

impl Run {
    /// The result that a grouped stage replaces. `None` unless some of its groups may stay.
    pub(crate) fn earlier_groups(&self, index: usize) -> Option<EarlierResult> {
        let (plan, op) = (&self.prepared.plan, self.operation(index));
        let prior = plan.compared(index).filter(|_| self.repeatable(index))?;
        let canonical = &plan.resolved().nodes[&op.id].canonical_op_hash;
        let node = self.results.get(&op.id).filter(|node| {
            node.is_stored()
                && (&node.op_hash, &node.canonical) == (&op.op_hash, canonical)
                && node.result.proof.execution == prior.execution
        })?;
        let OpKind::Compute { call, .. } = &op.kind else { return None };
        let collected = call.collected();
        let grouped: Set<_> = collected.keys().copied().chain(collected.values().flatten()).collect();
        let origins = &self.prepared.head.commit.origin_table;
        let table = |schema, root: &TableRoot, persist| UnitInput {
            schema,
            root: root.clone(),
            rows: None,
            origins: origins.clone(),
            persist,
            labels: None,
            picked: None,
        };
        let mut inputs = Map::new();
        for (slot, input) in op.inputs.iter().filter(|(slot, _)| !is_actor_slot(slot)) {
            let target = TargetKey::from(input.target());
            let read = node.reads.get(&target)?;
            if grouped.contains(slot) {
                // Columns are found by their number, which an edit of the declaration can change.
                let now = self.table(&target).filter(|now| now.schema == read.schema)?;
                inputs.insert(target, table(now.schema, read.root.as_ref()?, now.persist));
            } else if read.table.content != self.handle(&target)?.content {
                // Every group read all of it.
                return None;
            }
        }
        let port = |(port, root): (&tl_graph::PortId, &TableRoot)| {
            let counts = node.result.counts.get(port);
            let counts = counts.map(|counts| table(integers(), counts, PersistMode::Stored));
            Some((
                port.clone(),
                EarlierPort { rows: table(op.outputs.get(port)?.clone(), root, op.persist), counts },
            ))
        };
        let ports = node.result.tables.iter().map(port).collect::<Option<Map<_, _>>>()?;
        let read = inputs.values().chain(ports.values().map(|port| &port.rows));
        (read.map(|table| table.root.rows).sum::<u64>() <= MAX_ROWS)
            .then_some(EarlierResult { inputs, ports })
    }
}
