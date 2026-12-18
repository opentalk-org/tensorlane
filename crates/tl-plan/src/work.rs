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
        || n.projection_slot().is_none()
            && !matches!(
                n.kind,
                OpKind::Input(InputSpec::Inline(_) | InputSpec::Editable | InputSpec::External { .. })
                    | OpKind::Compute { shape: Map1To1, .. }
            )
}

/// A scalar operation with ordered row inputs, including any number of
/// literal arguments. Site policy must separately authorize replay or reuse.
pub(crate) fn scalar_map(node: &OpNode) -> bool {
    use tl_graph::{Arg, Delivery};
    let OpKind::Compute { call, .. } = &node.kind else { return false };
    node.projection_slot() == Some("row")
        && node.actors.is_empty()
        && call.constructor.is_empty()
        && call
            .args
            .values()
            .all(|arg| matches!(arg, Arg::Literal(_) | Arg::Input { delivery: Delivery::Row, .. }))
}

/// Retain only the ordered actions after the last whole-table rollback.
#[derive(Default)]
pub(crate) struct Slices {
    pub(crate) clear: bool,
    pub(crate) conditional: bool,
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
                    let slices = index.nodes.entry(id.clone()).or_default();
                    slices.conditional |= predicate.is_some();
                    slices.actions.push(SliceAction::Refresh(sql.into()));
                }
                CacheRule::Unrefresh(id, Some(sql)) => {
                    let slices = index.nodes.entry(id.clone()).or_default();
                    slices.conditional = true;
                    slices.actions.push(SliceAction::Unrefresh(sql.clone()));
                }
                CacheRule::Unrefresh(id, None) => {
                    index.nodes.insert(id.clone(), Slices { clear: true, ..Slices::default() });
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
        // An entire failed assignment is already the intersection when
        // the immutable domain and the exact operation still match.
        Some(r)
            if r.only_errors
                && matches!(mask, MaskSpec::None)
                && r.failed.as_ref().is_some_and(|f| {
                    f.node == node.id && f.operation == node.op_hash && f.dependencies == state.snapshot_hash
                }) =>
        {
            RowFilter::All
        }
        Some(r) if r.only_errors => RowFilter::OnlyFailedRows,
        _ => RowFilter::All,
    };
    StageWork {
        value_policy: None,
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

/// An empty plan has no estimate. After the first compute stage, missing
/// evidence for any stage makes the corresponding total unknown.
#[derive(Default)]
pub(crate) struct Estimates {
    totals: Option<(Option<f64>, Option<f64>)>,
}

impl Estimates {
    pub(crate) fn add(&mut self, stage: &StageWork, node: &OpNode, pricing: &Pricing) {
        if matches!(
            node.kind,
            OpKind::Input(
                InputSpec::Editable
                    | InputSpec::Inline(_)
                    | InputSpec::Version { .. }
                    | InputSpec::PinnedVersion { .. }
            ) | OpKind::Union
        ) {
            return;
        }
        let (seconds, usd) = self.totals.get_or_insert((Some(0.), Some(0.)));
        let history = pricing.history.get(&node.op_hash).filter(|m| m.rows > 0);
        let rows = match stage.volume {
            WorkVolume::Exact { rows_upper_bound: n, .. } if n > 0 => Some(n as f64),
            _ => None,
        };
        let historical = |metric: fn(&tl_work::TelemetrySnapshot) -> f64| {
            let previous = history?;
            Some((rows? / previous.rows as f64) * metric(previous))
        };
        *seconds = sum(*seconds, historical(|m| m.worker_s));
        let cost = match node.hints.get("cost_per_1k_rows") {
            Some(rate) => rows.zip(rate.parse::<f64>().ok()).map(|(n, price)| n / 1000. * price),
            None => historical(|m| m.usd),
        };
        *usd = sum(*usd, cost);
    }

    pub(crate) fn report(self, report: &mut PlanReport) {
        (report.est_worker_s, report.est_usd) = self.totals.unwrap_or_default();
    }
}

fn sum(total: Option<f64>, amount: Option<f64>) -> Option<f64> {
    let next = total? + amount.filter(|value| *value >= 0.)?;
    next.is_finite().then_some(next)
}

/// A policy is an owner attestation for the exact executable. Never infer
/// purity from the cost, the output or a user-supplied execution hint.
pub(crate) fn reuse(
    node: &OpNode,
    graph: &tl_graph::DesiredGraph,
    policy: tl_work::ValuePolicy,
) -> tl_core::Result<Option<tl_work::ValuePolicy>> {
    use tl_graph::TypeSpec;
    use tl_work::ValueMode::Force;
    // Without measured non-IPC history Auto cannot justify either cost.
    if policy.probe != Force && policy.fill != Force {
        return Ok(None);
    }
    let unsupported = || tl_core::invalid("forced value reuse requires a pure fixed-width scalar row map");
    let fixed = |ty: &TypeSpec| {
        let ty = if let TypeSpec::Nullable(inner) = ty { inner.as_ref() } else { ty };
        matches!(ty, TypeSpec::Int | TypeSpec::Bool | TypeSpec::Float | TypeSpec::Timestamp)
    };
    if !scalar_map(node) || !node.outputs[""].iter().all(|f| fixed(&f.ty)) {
        return Err(unsupported());
    }
    for source in node.inputs.values() {
        let Some(i) = source.column else { continue };
        let field = graph
            .nodes
            .get(&source.node)
            .and_then(|parent| parent.outputs.get(source.port.as_deref().unwrap_or_default()))
            .and_then(|schema| schema.get(i))
            .ok_or_else(unsupported)?;
        if !fixed(&field.ty) {
            return Err(unsupported());
        }
    }
    Ok(Some(policy))
}
