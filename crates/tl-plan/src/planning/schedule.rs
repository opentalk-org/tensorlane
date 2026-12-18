//! Materialize only selected work. A predicted result has no execution proof.
use super::decisions::{self, Decision, Facts};
use super::domains::Progress;
use super::{Propagation, fingerprint};
use crate::{DerivedKeys, ExecutionPlan, work};
use tl_catalog::{
    Completion, InputSnapshots, NodePlanState, Pricing, ProbeResult, Reason, ResolvedNode, ResolvedTable,
};
use tl_core::{Error, Map, Result, Set};
use tl_work::{StageWork, WorkKind};

pub(crate) fn schedule(
    keys: DerivedKeys<'_>,
    probe: &ProbeResult,
    inputs: &InputSnapshots,
    pricing: &Pricing,
) -> Result<ExecutionPlan> {
    let mut observations = Map::new();
    for id in &keys.order {
        if let Some(observed) = probe.observations.get(id) {
            if !observed.files.is_empty() {
                return Err(tl_core::invalid("unexpected nested file observations"));
            }
            observations.insert(id.clone(), observed.clone());
        }
        let node = &keys.req.graph.nodes[id];
        if matches!(node.kind, tl_graph::OpKind::Loop { .. }) {
            super::files(node, &mut |file, _, _| {
                let hash = probe
                    .external_versions
                    .get(&file.id)
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| Error::VersionGone("missing loop file version".into()))?;
                observations.entry(id.clone()).or_default().files.insert(file.id.clone(), hash.clone());
                Ok(())
            })?;
        }
    }
    let facts = Facts { keys: &keys, probe, inputs, observations: &observations };
    let mut decisions = facts.analyze()?;
    let wanted = decisions::demand(&keys, &decisions);
    let mut report = keys.report.clone();
    report.warnings.extend(pricing.cross_region.clone());
    let mut estimates = work::Estimates::default();
    let mut progress = Progress::default();
    let mut propagation = Propagation::new(probe.epoch);
    let mut stages = Vec::new();
    let mut actors = Set::new();
    let mut reuse = Map::new();

    for id in &keys.order {
        let node = &keys.req.graph.nodes[id];
        let step = decisions.remove(id).expect("one decision per selected node");
        let canonical = keys.keep.get(&node.op_hash).unwrap_or(&node.op_hash);
        let demand = wanted.get(id);
        let hit = match demand {
            Some(ports) => step.hit(ports),
            None => {
                report.pruned.insert(id.clone());
                step.immutable.is_some() || step.seal.is_some_and(|p| !p.available.is_empty())
            }
        };
        if step.pending {
            report.pending.insert(id.clone());
        }
        let mut state = if hit {
            report.cached += 1;
            if let Some(seal) = step.seal {
                reuse.insert(id.clone(), seal.clone());
                retained(step.snapshot, seal)
            } else {
                let mut state = step.immutable.expect("hit requires a pinned version or seal");
                state.state = NodePlanState::Cached;
                state
            }
        } else if demand.is_some() {
            if let Some(previous) = step.reuse {
                reuse.insert(id.clone(), previous.clone());
            }
            let (kind, volume) = progress.assign(node, &step)?;
            let mut state = pending(&step);
            state.canonical_op_hash.clone_from(canonical);
            let mut stage = work::stage_for(keys.req.retry.as_ref(), node, &state, step.mask, kind, volume);
            if keys.req.cache.is_empty()
                && keys.req.retry.is_none()
                && !step.whole_refresh
                && matches!(stage.mask, tl_work::MaskSpec::None | tl_work::MaskSpec::Pages(_))
                && canonical == &node.op_hash
                && let Some(policy) = pricing.policy(node).and_then(|p| p.reuse)
            {
                stage.value_policy = work::reuse(node, &keys.req.graph, policy)?;
            }
            estimates.add(&stage, node, pricing);
            for actor in work::required_actors(node) {
                if actors.insert(actor.clone()) {
                    stages.push(StageWork { work: WorkKind::Actor(actor), ..stage.clone() });
                }
            }
            if step.whole_refresh {
                propagation.whole_refresh.insert(stages.len());
            }
            propagation.register(stages.len(), &stage.volume, node, &progress.resolved);
            stages.push(stage);
            state
        } else if let Some(seal) = step.seal {
            // A retained descendant still needs this projected version
            // when the owner verifies the manifest. No payload is reusable.
            retained(step.snapshot, seal)
        } else {
            continue;
        };
        state.lineage_hash.clone_from(&id.0);
        state.canonical_op_hash.clone_from(canonical);
        for (port, schema) in &node.outputs {
            state.tables.entry(port.clone()).or_default().schema.clone_from(schema);
        }
        progress.resolved.nodes.insert(id.clone(), state);
    }
    estimates.report(&mut report);
    drop(decisions);
    let mut graph = keys.req.graph;
    graph.actors.retain(|id, _| actors.contains(id));
    let mut plan = ExecutionPlan {
        propagation,
        graph,
        active: keys.active,
        targets: keys.req.targets,
        cache: keys.req.cache,
        keep_map: keys.keep,
        resolved: progress.resolved,
        reuse,
        observations,
        stages,
        report,
        plan_hash: String::new(),
    };
    super::retention::apply(&mut plan, pricing)?;
    plan.plan_hash = fingerprint::plan(&keys.binding, &plan, probe);
    if keys.req.expected_plan_hash.is_some_and(|expected| expected != plan.plan_hash) {
        return Err(Error::PlanStale);
    }
    Ok(plan)
}

fn retained(snapshot_hash: String, proof: &Completion) -> ResolvedNode {
    let tables = proof
        .ports
        .iter()
        .map(|(port, root)| (port.clone(), ResolvedTable { root: Some(root.clone()), ..Default::default() }))
        .collect();
    ResolvedNode {
        snapshot_hash,
        execution: Some(proof.execution.clone()),
        overrides: proof.overrides,
        state: NodePlanState::Cached,
        tables,
        ..Default::default()
    }
}

fn pending(step: &Decision<'_>) -> ResolvedNode {
    let mut reasons = step.reasons.clone();
    if step.previous.is_some() && reasons.is_empty() {
        reasons.push(Reason::Evicted);
    }
    let state = if reasons.contains(&Reason::PriorFailures) {
        NodePlanState::Partial(reasons)
    } else if reasons.is_empty() {
        NodePlanState::New
    } else {
        NodePlanState::Stale(reasons)
    };
    let mut result = ResolvedNode {
        state,
        snapshot_hash: step.snapshot.clone(),
        execution: step.recovery.map(|s| s.execution.clone()),
        ..Default::default()
    };
    if let Some(root) = &step.source {
        result.tables.entry(String::new()).or_default().root = Some(root.clone());
    }
    result
}
