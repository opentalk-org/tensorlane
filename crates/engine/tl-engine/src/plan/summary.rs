//! A plan as clients see it.
use tl_api::{PlanNode, PlanOrigin, PlanStage, PlanSummary, Volume};
use tl_core::Map;
use tl_graph::{NodeId, PortId};
use tl_plan::{HistoricalInput, NodePlanState, Plan, Pricing, Reason, ResolvedTable};
use tl_run::StoreId;
use tl_types::{WorkKind, WorkVolume};

use super::head::{Head, key};
use super::targets::Names;
use super::{Prepared, label};

fn reason(reason: &Reason) -> String {
    match reason {
        Reason::OpCodeChanged => "code changed",
        Reason::ArgsOrSqlChanged => "arguments or SQL changed",
        Reason::UpstreamChanged => "upstream changed",
        Reason::NewInputChunks => "new input",
        Reason::RefreshSlice => "refresh",
        Reason::PriorFailures => "earlier failures",
        Reason::NonDeterministicActor => "nondeterministic actor",
        Reason::VolatileSql => "volatile SQL",
        Reason::Evicted => "evicted",
        Reason::RuntimeSecret => "secret",
    }
    .into()
}

fn state(state: &NodePlanState) -> (&'static str, Vec<String>) {
    match state {
        NodePlanState::Cached => ("cached", Vec::new()),
        NodePlanState::Completed => ("completed", Vec::new()),
        NodePlanState::New => ("new", Vec::new()),
        NodePlanState::Partial(reasons) => ("partial", reasons.iter().map(reason).collect()),
        NodePlanState::Stale(reasons) => ("stale", reasons.iter().map(reason).collect()),
    }
}

fn work(kind: &WorkKind) -> &'static str {
    match kind {
        WorkKind::Chunk { .. } | WorkKind::Blocks(_) => "rows",
        WorkKind::Dynamic => "dynamic",
        WorkKind::Source => "source",
        WorkKind::Bucketed => "groups",
        WorkKind::Loop => "loop",
        WorkKind::Actor(_) => "actor",
    }
}

impl Prepared {
    pub(crate) fn label(&self, id: &NodeId) -> String {
        let ports = self.plan.resolved().nodes.get(id).into_iter().flat_map(|node| node.tables.keys());
        label(&self.names, id, ports.cloned())
    }

    pub(super) fn summary(&self, branch: &str) -> PlanSummary {
        let shown = Shown {
            head: &self.head,
            plan: &self.plan,
            names: &Names::new(&self.names),
            upstream: &self.given.upstream,
            pricing: &self.pricing,
            store: &self.store,
        };
        shown.summary(branch)
    }
}

/// Everything that clients see of a plan.
pub(super) struct Shown<'a> {
    pub head: &'a Head,
    pub plan: &'a Plan,
    /// Names after KEEP.
    pub names: &'a Names,
    pub upstream: &'a Map<NodeId, StoreId>,
    pub pricing: &'a Pricing,
    pub store: &'a StoreId,
}

impl Shown<'_> {
    fn label(&self, id: &NodeId) -> String {
        let mut ports = self.plan.resolved().nodes.get(id).into_iter().flat_map(|node| node.tables.keys());
        ports.find_map(|port| self.names.get(&key(id, port))).cloned().unwrap_or_else(|| id.0.clone())
    }

    /// The version of a table that the source names, and the store behind it.
    fn origin(
        &self,
        id: &NodeId,
        version: &HistoricalInput,
        tables: &Map<PortId, ResolvedTable>,
    ) -> PlanOrigin {
        let fields = |table: &ResolvedTable| table.schema.iter().map(|field| field.name.clone()).collect();
        PlanOrigin {
            store: self.upstream.get(id).unwrap_or(self.store).clone(),
            commit: version.commit.clone(),
            ports: tables.iter().map(|(port, table)| (port.clone(), fields(table))).collect(),
        }
    }

    /// The money that the plan is expected to cost. The planner takes the time of a worker without a price for free.
    fn est_usd(&self) -> Option<f64> {
        let nodes = &self.plan.graph().nodes;
        let unpriced = self.plan.stages().iter().filter_map(|stage| nodes.get(&stage.node_id)).any(|node| {
            let measured = self.pricing.history.get(&node.op_hash);
            !node.hints.contains_key("cost_per_1k_rows") && measured.is_some_and(|cost| cost.sample.usd <= 0.)
        });
        let priced = self.pricing.store_pricing.is_some() || !unpriced;
        self.plan.report().est_usd.filter(|_| priced)
    }

    pub(super) fn summary(&self, branch: &str) -> PlanSummary {
        let (plan, report) = (self.plan, self.plan.report());
        let nodes = plan.graph().nodes.iter().filter_map(|(id, node)| {
            let resolved = plan.resolved().nodes.get(id)?;
            let (state, reasons) = state(&resolved.state);
            Some(PlanNode {
                origin: resolved.version.as_ref().map(|version| self.origin(id, version, &resolved.tables)),
                name: self.label(id),
                outputs: node.outputs.keys().cloned().collect(),
                state: state.into(),
                reasons,
                pending: report.pending.contains(id),
                pruned: report.pruned.contains(id),
                persistence: node.persist.as_str().into(),
            })
        });
        let stages = plan.stages().iter().map(|stage| PlanStage {
            name: self.label(&stage.node_id),
            work: work(&stage.work).into(),
            volume: match &stage.volume {
                WorkVolume::Exact { chunks, rows_upper_bound } => {
                    Volume::Exact { chunks: *chunks, rows_upper_bound: *rows_upper_bound }
                }
                WorkVolume::Dynamic { blocked_by } => {
                    Volume::Dynamic { blocked_by: blocked_by.iter().map(|id| self.label(id)).collect() }
                }
            },
        });
        let targets = plan
            .targets()
            .iter()
            .map(|target| self.names.get(&target.into()).cloned().unwrap_or_else(|| target.node.0.clone()));
        PlanSummary {
            plan_hash: plan.plan_hash().clone(),
            branch: branch.to_owned(),
            seed: self.head.id.clone(),
            destination: self.head.latest().id.clone(),
            generation: self.head.state.generation,
            cached: report.cached,
            targets: targets.collect(),
            nodes: nodes.collect(),
            stages: stages.collect(),
            warnings: report.warnings.clone(),
            refused: report.refused.clone(),
            est_worker_s: report.est_worker_s,
            est_usd: self.est_usd(),
        }
    }
}
