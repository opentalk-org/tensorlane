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

/// Retain only the ordered actions after the last whole-table rollback.
#[derive(Clone, Default)]
pub(crate) struct Slices {
    pub(crate) clear: bool,
    pub(crate) conditional: bool,
    actions: Vec<SliceAction>,
}

impl Slices {
    /// A whole-table UNREFRESH and nothing after it.
    pub(crate) fn undoes(&self) -> bool {
        self.clear && self.actions.is_empty()
    }

    /// Put the marks of what this run computes in front of the earlier ones.
    /// `all` tells that every call runs, whatever was selected.
    pub(crate) fn mark(&self, answers: &mut tl_catalog::Answers, all: bool) {
        let whole = |a: &SliceAction| matches!(a, SliceAction::Whole { undo: false });
        if self.clear {
            answers.marks.clone_from(&answers.below);
        }
        // Restored rows are not computed, so nothing marks which they are.
        if all || self.actions.iter().any(|a| a.undo() || whole(a)) {
            answers.renew();
        } else if !self.actions.is_empty() {
            answers.extend();
        }
    }

    pub(crate) fn mask(mut self, restore_base: bool) -> MaskSpec {
        if restore_base {
            self.actions.insert(0, SliceAction::Whole { undo: true });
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
                CacheRule::Port { node, port, predicate, fields, undo } => {
                    let slices = index.nodes.entry(node.clone()).or_default();
                    slices.conditional = true;
                    slices.actions.push(SliceAction::Port {
                        port: port.clone(),
                        predicate: predicate.clone(),
                        fields: fields.clone(),
                        undo: *undo,
                    });
                }
                CacheRule::Refresh(id, predicate) => {
                    let slices = index.nodes.entry(id.clone()).or_default();
                    slices.conditional |= predicate.is_some();
                    slices.actions.push(
                        predicate
                            .clone()
                            .map(SliceAction::Refresh)
                            .unwrap_or(SliceAction::Whole { undo: false }),
                    );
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

pub(crate) fn cache_targets_node(cache: &[CacheRule], node: &OpNode) -> bool {
    cache.iter().any(|rule| match rule {
        CacheRule::Keep { node: target, .. }
        | CacheRule::Refresh(target, _)
        | CacheRule::Unrefresh(target, _)
        | CacheRule::Port { node: target, .. } => target == &node.id,
        CacheRule::Unkeep(hash) => hash == &node.op_hash,
        CacheRule::UnrefreshAll => false,
    })
}

pub(crate) fn required_ports<'a>(
    graph: &'a tl_graph::DesiredGraph,
    targets: &'a [tl_graph::TargetPort],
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
        provenance: Default::default(),
        sql_partitions: false,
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

impl super::ExecutionPlan {
    /// Project the same columns that will be read by the row invocation.
    /// The retry never broadens the assignment's input grants.
    pub fn bind_retry_map(&mut self, retry: &RetrySpec) -> tl_core::Result<&tl_work::RetryMap> {
        use tl_core::{Error, invalid};
        use tl_graph::TypeSpec;
        let expected = || invalid("retry input predicates require one retained map");
        let i =
            self.stages.iter().position(|s| retry.failed.contains_key(&s.node_id)).ok_or_else(expected)?;
        let whole = self.whole_call(i);
        let stage = &mut self.stages[i];
        let RowFilter::RetrySql { predicate, only_errors: true } = &stage.row_filter else {
            return Err(expected());
        };
        let id = &stage.node_id;
        let failure = retry.failed.get(id).ok_or_else(expected)?;
        let saved = failure.saved.as_ref().ok_or_else(expected)?;
        let op = &self.graph.nodes[id];
        if retry.failed.len() != 1
            || !retry.skipped.is_empty()
            || failure.operation != op.op_hash
            || failure.dependencies != self.resolved.nodes[id].snapshot_hash
            || saved.consumed.is_some()
            || saved.omitted.is_some()
            // A predicate reads one batch of rows. An edit has one per block.
            || !failure.later.is_empty()
            || failure.prefix.is_some()
            || failure.whole() != whole
            || op.projection_slot() != Some("row")
        {
            return Err(expected());
        }
        let mut columns = Map::new();
        let mut seen = Set::new();
        for (slot, input) in &op.inputs {
            let Some(i) = input.column else { continue };
            if op.side_slot(slot) || !seen.insert(input) {
                continue;
            }
            let field = self
                .resolved
                .nodes
                .get(&input.node)
                .and_then(|n| n.tables.get(input.port.as_deref().unwrap_or_default()))
                .and_then(|t| t.schema.get(i))
                .ok_or(Error::PlanStale)?;
            let ty = match &field.ty {
                TypeSpec::Nullable(inner) => inner.as_ref(),
                ty => ty,
            };
            if !matches!(field.name.as_str(), "job" | "op" | "_id" | "message")
                && matches!(
                    ty,
                    TypeSpec::Int
                        | TypeSpec::Float
                        | TypeSpec::Str
                        | TypeSpec::Bool
                        | TypeSpec::Bytes
                        | TypeSpec::Timestamp
                )
            {
                columns.insert(slot.clone(), field.clone());
            }
        }
        let failures: Map<_, _> =
            saved
                .missing
                .iter()
                .copied()
                .zip(
                    saved.ids.iter().enumerate().map(|(i, uid)| {
                        (uid.clone(), saved.messages.get(i).unwrap_or(&failure.message).clone())
                    }),
                )
                .collect();
        if failures.len() != saved.missing.len()
            || failures.len() != saved.ids.len()
            || failures.len() > 2048
            || failures.values().map(|(_, m)| m.len()).sum::<usize>() > 65536
        {
            return Err(Error::PlanStale);
        }
        stage.row_filter = RowFilter::Map(Box::new(tl_work::RetryMap {
            job: retry.run_id.clone(),
            predicate: predicate.clone(),
            columns,
            failures,
        }));
        let RowFilter::Map(map) = &stage.row_filter else { return Err(Error::PlanStale) };
        Ok(map)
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

/// Automatic reuse covers operations that observe only their arguments:
/// no actors, no secrets, no ready order and no volatile SQL
/// (docs/requirements.md). Measured cost then decides probes and fills.
pub(crate) fn automatic(node: &OpNode) -> bool {
    // A temporary result is never written durably, so neither are its values.
    node.persist != tl_graph::PersistMode::Ephemeral
        && node.actors.is_empty()
        && node.secret_names().is_empty()
        && tl_catalog::Observations::closed(node).is_none()
        && !volatile_sql(node)
        // A ready-order call observes completion order, which values cannot replay.
        && !matches!(&node.kind, OpKind::Compute { call, .. } if call.order == tl_graph::InputOrder::Ready)
}

pub(crate) fn reuse(
    node: &OpNode,
    graph: &tl_graph::DesiredGraph,
    policy: tl_work::ValuePolicy,
) -> tl_core::Result<Option<tl_work::ValuePolicy>> {
    use tl_graph::TypeSpec;
    use tl_work::ValueMode::{Force, Off};
    if policy.probe == Off && policy.fill != Force {
        return Ok(None);
    }
    let unsupported = || {
        if policy.probe == Force || policy.fill == Force {
            Err(tl_core::invalid(
                "forced value reuse requires a pure input-ordered row map, expansion or routed alternative",
            ))
        } else {
            Ok(None)
        }
    };
    if !node.value_dedup_eligible() || node.inputs.len() < 2 {
        return unsupported();
    }
    for source in node.inputs.values() {
        let Some(i) = source.column else { continue };
        let Some(field) = graph
            .nodes
            .get(&source.node)
            .and_then(|parent| parent.outputs.get(source.port.as_deref().unwrap_or_default()))
            .and_then(|schema| schema.get(i))
        else {
            return unsupported();
        };
        let ty = match &field.ty {
            TypeSpec::Nullable(t) => t.as_ref(),
            t => t,
        };
        if matches!(ty, TypeSpec::Named(_)) {
            return unsupported();
        }
    }
    Ok(Some(policy))
}
