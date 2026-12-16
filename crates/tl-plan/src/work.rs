use super::{CacheRule, PlanReport, PlanRequest, RetrySpec};
use ComputeShape::{Expand1ToN, ManyToMany, Map1To1, Reduce, Source};
use tl_core::Set;
use tl_graph::{ActorId, Arg, ComputeShape, InputSpec, NodeId, OpKind, OpNode};
use tl_run::ArtifactId;
use tl_work::{
    ChunkVersion, MaskSpec, NodePlanState, Pricing, Reason, ResolvedNode, RowFilter, SliceAction, StageWork,
    UnitKey, WorkKind, WorkVolume,
};

pub fn required_actors(n: &OpNode) -> Set<ActorId> {
    let mut ids = n.actors.iter().cloned().collect::<Set<_>>();
    if let OpKind::Loop { body, .. } = &n.kind {
        for op in body.nodes.values() {
            ids.extend(required_actors(op));
        }
    }
    ids
}
pub fn supports_follow(n: &OpNode) -> bool {
    match &n.kind {
        OpKind::Sql(s) => s.incremental,
        OpKind::Loop { .. } => false,
        OpKind::Compute { shape: Reduce, call, .. } => call
            .args
            .values()
            .any(|a| matches!(a,Arg::Stream(_,opts) if opts.contains_key("by")||opts.contains_key("count"))),
        _ => true,
    }
}
pub fn changes_rows(n: &OpNode) -> bool {
    !matches!(
        n.kind,
        OpKind::Input(InputSpec::Inline(_) | InputSpec::Editable) | OpKind::Compute { shape: Map1To1, .. }
    )
}

pub fn unavailable(prev: &ResolvedNode, missing: &Set<ArtifactId>) -> bool {
    prev.ready.values().any(|a| missing.contains(a))
        || prev.checkpoints.values().any(|cp| missing.contains(&cp.state))
        || prev.tables.values().any(|t| {
            !t.blob_refs.is_disjoint(missing)
                || t.retained_chunks().any(|c| {
                    c.artifact.as_ref().is_some_and(|a| missing.contains(a))
                        || c.mask.as_ref().is_some_and(|m| missing.contains(m))
                        || c.overlay
                            .as_ref()
                            .is_some_and(|o| missing.contains(&o.mask) || missing.contains(&o.delta))
                })
        })
}

pub fn refresh(cache: &[CacheRule], id: &NodeId, generator_overlay: bool) -> MaskSpec {
    let mut actions = vec![];
    for rule in cache {
        match rule {
            CacheRule::Refresh(n, expr) if n == id => {
                actions.push(SliceAction::Refresh(expr.as_deref().unwrap_or("TRUE").into()));
            }
            CacheRule::Unrefresh(n, Some(expr)) if n == id => {
                actions.push(SliceAction::Unrefresh(expr.clone()));
            }
            CacheRule::Unrefresh(n, None) if n == id => {
                actions.clear();
                // Flat overlays can be dropped directly in metadata. Generators
                // also need the saved parent ranges restored by the stage.
                if generator_overlay {
                    actions.push(SliceAction::Unrefresh("TRUE".into()));
                }
            }
            _ => (),
        }
    }
    if actions.is_empty() { MaskSpec::None } else { MaskSpec::PushdownSql(actions) }
}

pub fn stage_for(
    req: &PlanRequest,
    node: &OpNode,
    state: &ResolvedNode,
    mask: MaskSpec,
    mut chunks: Vec<ChunkVersion>,
    waiting: Vec<NodeId>,
) -> StageWork {
    let dynamic = !waiting.is_empty();
    if !dynamic
        && matches!(mask, MaskSpec::None)
        && matches!(node.kind, OpKind::Compute { shape: Map1To1 | Expand1ToN, .. })
        && matches!(&state.state,NodePlanState::Stale(rs)|NodePlanState::Partial(rs) if rs.iter().all(|r|matches!(r,Reason::NewInputChunks|Reason::PriorFailures)))
    {
        chunks.retain(|c| {
            state.incomplete.contains(&c.hash)
                || !state.ready.contains_key(&(None, UnitKey::Chunk(c.hash.clone())))
        });
    }
    let volume = if dynamic {
        WorkVolume::Dynamic { blocked_by: waiting }
    } else {
        WorkVolume::Exact {
            chunks: chunks.len() as u32,
            rows_upper_bound: chunks.iter().map(|c| c.rows).sum(),
        }
    };
    let work = if req.follow {
        WorkKind::LiveStream
    } else if dynamic {
        WorkKind::Dynamic
    } else {
        match &node.kind {
            OpKind::Loop { .. } => WorkKind::Loop,
            OpKind::Compute { shape: Source, .. } | OpKind::Input(_) => WorkKind::Source,
            OpKind::Compute { shape: Reduce | ManyToMany, .. } => WorkKind::Bucketed,
            _ => WorkKind::Chunked(chunks),
        }
    };
    let row_filter = match &req.retry {
        Some(RetrySpec { filter: Some(predicate), only_errors, .. }) => {
            RowFilter::RetrySql { predicate: predicate.clone(), only_errors: *only_errors }
        }
        Some(r) if r.only_errors => RowFilter::OnlyFailedRows,
        _ => RowFilter::All,
    };
    StageWork {
        node_id: node.id.clone(),
        lineage_hash: node.id.0.clone(),
        canonical_op_hash: state.canonical_op_hash.clone(),
        work,
        volume,
        mask,
        row_filter,
        checkpoints: state.checkpoints.clone(),
    }
}
pub fn estimate(stage: &StageWork, node: &OpNode, pricing: &Pricing, report: &mut PlanReport) {
    if matches!(node.kind, OpKind::Input(_) | OpKind::Union) {
        return;
    }
    let history = pricing.history.get(&node.op_hash).filter(|m| m.rows > 0);
    let rows = match stage.volume {
        WorkVolume::Exact { rows_upper_bound: n, .. } if n > 0 => Some(n as f64),
        _ => None,
    };
    let cost = node
        .hints
        .get("cost_per_1k_rows")
        .and_then(|v| v.parse::<f64>().ok())
        .map(|v| v / 1000.)
        .or_else(|| history.map(|h| h.usd / h.rows as f64));
    report.est_usd = report.est_usd.and_then(|total| Some(total + rows? * cost?));
    report.est_worker_s =
        report.est_worker_s.and_then(|total| Some(total + rows? * history?.worker_s / history?.rows as f64));
}
