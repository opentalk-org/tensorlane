//! Properties of operations that several planning steps ask about.
use crate::{ResolvedNode, RetrySpec};
use ComputeShape::Map1To1;
use tl_core::{Map, Set};
use tl_graph::{ActorId, ComputeShape, DesiredGraph, InputSpec, NodeId, OpKind, OpNode, TargetPort};
use tl_types::{MaskSpec, RowFilter, StageWork, WorkKind, WorkVolume};

pub(crate) fn required_actors(n: &OpNode) -> Set<ActorId> {
    let mut ids = n.actors.iter().cloned().collect::<Set<_>>();
    if let OpKind::Loop { body, .. } = &n.kind {
        for op in body.nodes.values() {
            ids.extend(required_actors(op));
        }
    }
    ids
}
pub(crate) fn volatile_sql(node: &OpNode) -> bool {
    match &node.kind {
        OpKind::Sql(spec) => spec.volatile,
        OpKind::Loop { body, .. } => body.nodes.values().any(volatile_sql),
        _ => false,
    }
}
pub(crate) fn changes_rows(n: &OpNode) -> bool {
    n.routes_alternatives()
        || n.projection_slot().is_none()
            && !matches!(
                n.kind,
                OpKind::Input(InputSpec::Inline(_) | InputSpec::Editable | InputSpec::External { .. })
                    | OpKind::Compute { shape: Map1To1, .. }
            )
}

pub(crate) fn required_ports<'a>(
    graph: &'a DesiredGraph,
    targets: &'a [TargetPort],
) -> Map<&'a NodeId, Set<&'a str>> {
    let mut ports: Map<&'a NodeId, Set<&'a str>> = Map::new();
    for target in targets {
        ports.entry(&target.node).or_default().insert(target.port.as_deref().unwrap_or_default());
    }
    for node in graph.nodes.values() {
        for (slot, input) in &node.inputs {
            if !tl_graph::is_actor_slot(slot) {
                ports.entry(&input.node).or_default().insert(input.port.as_deref().unwrap_or_default());
            }
        }
    }
    ports
}

pub(crate) fn stage_for(
    retry: Option<&RetrySpec>,
    node: &OpNode,
    state: &ResolvedNode,
    mask: MaskSpec,
    work: WorkKind,
    volume: WorkVolume,
) -> StageWork {
    let row_filter = match retry {
        Some(RetrySpec { filter: Some(predicate), only_errors, .. }) => {
            RowFilter::RetrySql { predicate: predicate.clone(), only_errors: *only_errors }
        }
        // An entire failed assignment, or the rows it kept, is already the
        // intersection when the immutable domain and the exact operation match.
        Some(r)
            if r.only_errors
                && r.failed.get(&node.id).is_some_and(|f| {
                    f.operation == node.op_hash && f.dependencies == state.snapshot_hash
                }) =>
        {
            RowFilter::All
        }
        Some(r) if r.only_errors => RowFilter::OnlyFailedRows,
        _ => RowFilter::All,
    };
    StageWork {
        value_policy: None,
        answers: Vec::new(),
        sql_partitions: false,
        node_id: node.id.clone(),
        canonical_op_hash: state.canonical_op_hash.clone(),
        work,
        volume,
        mask,
        row_filter,
    }
}
