use super::{CacheRule, PlanReport, RetrySpec};
use ComputeShape::Map1To1;
use tl_catalog::{Pricing, ResolvedNode};
use tl_core::{Map, Set};
use tl_graph::{ActorId, ComputeShape, InputSpec, NodeId, OpKind, OpNode};
use tl_work::{MaskSpec, RowFilter, SliceAction, StageWork, WorkKind, WorkVolume};

pub(crate) fn required_actors(n: &OpNode) -> Set<ActorId> {
    let mut ids = n.actors.iter().cloned().collect::<Set<_>>();
    if let OpKind::Loop { body, .. } = &n.kind {
        for op in body.nodes.values() {
            ids.extend(required_actors(op));
        }
    }
    ids
}
pub(crate) fn changes_rows(n: &OpNode) -> bool {
    n.routes_alternatives()
        || !matches!(
            n.kind,
            OpKind::Input(InputSpec::Inline(_) | InputSpec::Editable | InputSpec::External { .. })
                | OpKind::Compute { shape: Map1To1, .. }
        )
}

/// Retain only the ordered actions after the last whole-table rollback.
#[derive(Default)]
pub(crate) struct Slices {
    pub(crate) clear: bool,
    actions: Vec<SliceAction>,
}

impl Slices {
    pub(crate) fn mask(mut self, restore_base: bool) -> MaskSpec {
        if restore_base {
            self.actions.insert(0, SliceAction::Unrefresh("TRUE".into()));
        }
        if self.actions.is_empty() { MaskSpec::None } else { MaskSpec::PushdownSql(self.actions) }
    }
}

#[derive(Default)]
pub(crate) struct Refreshes {
    clear_all: bool,
    nodes: Map<NodeId, Slices>,
}

impl Refreshes {
    pub(crate) fn new(cache: &[CacheRule]) -> Self {
        let mut index = Self::default();
        for rule in cache {
            match rule {
                CacheRule::UnrefreshAll => {
                    index.clear_all = true;
                    index.nodes.clear();
                }
                CacheRule::Refresh(id, predicate) => {
                    let sql = predicate.as_deref().unwrap_or("TRUE");
                    index.nodes.entry(id.clone()).or_default().actions.push(SliceAction::Refresh(sql.into()));
                }
                CacheRule::Unrefresh(id, Some(sql)) => {
                    index
                        .nodes
                        .entry(id.clone())
                        .or_default()
                        .actions
                        .push(SliceAction::Unrefresh(sql.clone()));
                }
                CacheRule::Unrefresh(id, None) => {
                    index.nodes.insert(id.clone(), Slices { clear: true, actions: vec![] });
                }
                _ => {}
            }
        }
        index
    }

    pub(crate) fn take(&mut self, id: &NodeId) -> Slices {
        let mut slices = self.nodes.remove(id).unwrap_or_default();
        slices.clear |= self.clear_all;
        slices
    }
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
        checkpoints: Map::new(),
    }
}
pub(crate) fn estimate(stage: &StageWork, node: &OpNode, pricing: &Pricing, report: &mut PlanReport) {
    if matches!(
        node.kind,
        OpKind::Input(InputSpec::Editable | InputSpec::Inline(_) | InputSpec::Version { .. }) | OpKind::Union
    ) {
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
