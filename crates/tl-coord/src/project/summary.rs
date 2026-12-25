//! Translate anonymous planner decisions to public labels once at the owner.
//! Neither work masks nor executable graph records leave the project.
use tl_api::{PlanNode, PlanStage, PlanSummary, Volume};
use tl_catalog::{NodePlanState, Reason};
use tl_core::{Error, Map, Set};
use tl_graph::{NodeId, PersistMode, SourceMap};
use tl_plan::ExecutionPlan;
use tl_store::Head;
use tl_work::{WorkKind, WorkVolume};

fn labels(names: &SourceMap) -> Map<&NodeId, Set<String>> {
    let mut paths: Map<&NodeId, Set<String>> = Map::new();
    for (name, table) in &names.tables {
        if names.unresolved.contains(name) {
            continue;
        }
        paths.entry(&table.row.node).or_default().insert(name.clone());
        for (field, input) in &table.columns {
            if input.node != table.row.node && !names.unresolved.contains(&format!("{name}.{field}")) {
                paths.entry(&input.node).or_default().insert(format!("{name}.{field}"));
            }
        }
    }
    paths
}

pub(super) fn diagnostic(mut error: Error, names: &SourceMap) -> Error {
    let message = match &mut error {
        Error::Planning(message) | Error::VersionGone(message) | Error::Definition(message) => message,
        _ => return error,
    };
    for (id, paths) in labels(names) {
        if let Some(name) = paths.first() {
            *message = message.replace(&id.0, name);
        }
    }
    error
}

fn state(state: &NodePlanState) -> (&'static str, &[Reason]) {
    match state {
        NodePlanState::Cached | NodePlanState::Completed => ("Cached", &[]),
        NodePlanState::New => ("New", &[]),
        NodePlanState::Partial(reasons) => ("Partial", reasons),
        NodePlanState::Stale(reasons) => ("Stale", reasons),
    }
}

fn reason(code: &Reason) -> String {
    match code {
        Reason::OpCodeChanged => "OpCodeChanged",
        Reason::ArgsOrSqlChanged => "ArgsOrSqlChanged",
        Reason::UpstreamChanged => "UpstreamChanged",
        Reason::NewInputChunks => "NewInputChunks",
        Reason::RefreshSlice => "RefreshSlice",
        Reason::PriorFailures => "PriorFailures",
        Reason::NonDeterministicActor => "NonDeterministicActor",
        Reason::VolatileSql => "VolatileSql",
        Reason::RuntimeSecret => "RuntimeSecret",
        Reason::Evicted => "Evicted",
    }
    .into()
}

pub(super) fn render(
    plan: ExecutionPlan,
    names: &SourceMap,
    paths: &[String],
    head: Head,
    seed: &str,
) -> PlanSummary {
    let mut labels = labels(names);
    for path in paths {
        if let Some(mut references) = names.target(path)
            && let Some(input) = references.next()
        {
            labels.entry(&input.node).or_default().insert(path.clone());
        }
    }
    let mut index = Map::new();
    let mut nodes = Vec::new();
    for id in plan.graph.nodes.keys() {
        let mut aliases = labels.remove(id).unwrap_or_default();
        let name = paths
            .iter()
            .find_map(|p| aliases.take(p))
            .or_else(|| aliases.pop_first())
            .unwrap_or_else(|| format!("intermediate {}", nodes.len() + 1));
        index.insert(id, name.clone());
        let (state, reasons) =
            plan.resolved.nodes.get(id).map_or(("Pruned", &[][..]), |resolved| state(&resolved.state));
        let persistence = match plan.graph.nodes[id].persist {
            PersistMode::Disk => "disk",
            PersistMode::Stored => "stored",
            PersistMode::Auto => "auto",
            PersistMode::Ephemeral => "temporary",
        };
        let origin = plan.resolved.nodes.get(id).and_then(|node| {
            let origin = node.origin.as_ref()?;
            let ports = node
                .tables
                .iter()
                .map(|(port, table)| {
                    let schema = table
                        .schema
                        .iter()
                        .map(|f| {
                            let key = if f.key { "key " } else { "" };
                            format!("{key}{}:{}", f.name, f.ty)
                        })
                        .collect();
                    (port.clone(), schema)
                })
                .collect();
            Some(tl_api::PlanOrigin { store: origin.store.clone(), commit: origin.commit.clone(), ports })
        });
        nodes.push(PlanNode {
            origin,
            name,
            outputs: aliases.into_iter().collect(),
            state: state.into(),
            reasons: reasons.iter().map(reason).collect(),
            persistence: persistence.into(),
            pending: plan.report.pending.contains(id),
            pruned: plan.report.pruned.contains(id),
        });
    }
    nodes.sort_by(|a, b| a.name.cmp(&b.name));
    let stages = plan
        .stages
        .iter()
        .map(|stage| {
            let work = match &stage.work {
                WorkKind::Actor(_) => "Actor",
                WorkKind::Source => "Source",
                WorkKind::Loop => "Loop",
                WorkKind::Dynamic => "Dynamic",
                WorkKind::Bucketed => "Bucketed",
                WorkKind::Chunked(_) => "Chunked",
                WorkKind::Selected => "Selected",
                WorkKind::Blocks(_) => "Blocks",
            };
            let volume = match &stage.volume {
                WorkVolume::Exact { chunks, rows_upper_bound } => {
                    Volume::Exact { chunks: *chunks, rows_upper_bound: *rows_upper_bound }
                }
                WorkVolume::Dynamic { blocked_by } => {
                    Volume::Dynamic { blocked_by: blocked_by.iter().map(|id| index[id].clone()).collect() }
                }
            };
            PlanStage { name: index[&stage.node_id].clone(), work: work.into(), volume }
        })
        .collect();
    let mut warnings = plan.report.warnings;
    for warning in &mut warnings {
        for (id, name) in &index {
            if warning.contains(&id.0) {
                *warning = warning.replace(&id.0, name);
            }
        }
    }
    PlanSummary {
        plan_hash: plan.plan_hash,
        targets: paths.to_vec(),
        branch: head.branch,
        seed: (!seed.is_empty()).then(|| seed.to_owned()),
        destination: head.expected,
        generation: head.generation,
        cached: plan.report.cached,
        nodes,
        stages,
        warnings,
        refused: plan.report.refused,
        est_worker_s: plan.report.est_worker_s,
        est_usd: plan.report.est_usd,
    }
}

/// Report pending physical reads only. An offline projection retains its
/// upstream provenance even after all the data is in the destination.
pub(super) fn egress<S>(
    store: &tl_store::Store<S>,
    base: &tl_store::PlanningBase,
    plan: &mut ExecutionPlan,
) -> tl_core::Result<()> {
    let dst = store.zone();
    let mut reads = Set::new();
    for origin in base.downloads.values() {
        reads.insert(store.history().tracked_zone(origin)?.unwrap_or_else(|| "remote".into()));
    }
    if base.manifest.status == "tracked" {
        let origin = base.manifest.offline.as_ref().ok_or(Error::PlanStale)?;
        reads.insert(store.history().tracked_zone(origin)?.unwrap_or_else(|| "remote".into()));
    }
    for stage in &plan.stages {
        let tl_graph::OpKind::Input(tl_graph::InputSpec::External { uri, .. }) =
            &plan.graph.nodes[&stage.node_id].kind
        else {
            continue;
        };
        if let Some((scheme, _)) = uri.split_once("://") {
            match scheme {
                "s3" => {
                    reads.insert("s3 (unknown region)".into());
                }
                "http" | "https" | "hf" => {
                    reads.insert("external network".into());
                }
                _ => {}
            }
        }
    }
    for src in reads {
        if src != dst || src == "remote" {
            plan.report.warnings.push(format!("Possible data egress from {src} to {dst}"));
        }
    }
    Ok(())
}
