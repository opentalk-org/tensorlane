//! A plan as clients see it.
use tl_api::{PlanNode, PlanStage, PlanSummary, Volume};
use tl_graph::NodeId;
use tl_plan::{NodePlanState, Reason};
use tl_types::{WorkKind, WorkVolume};

use super::{Prepared, label, name};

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
        let (plan, report) = (&self.plan, self.plan.report());
        let nodes = plan.graph().nodes.iter().filter_map(|(id, node)| {
            let resolved = plan.resolved().nodes.get(id)?;
            let (state, reasons) = state(&resolved.state);
            Some(PlanNode {
                origin: None,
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
        let targets = plan.targets().iter().map(|target| {
            let key = target.into();
            name(&self.names, &key).unwrap_or_else(|| target.node.0.clone())
        });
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
            est_usd: report.est_usd,
        }
    }
}
