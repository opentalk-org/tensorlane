//! Materialize only selected work. A predicted result has no execution proof.
use super::decisions::{Decision, Decisions, Facts};
use super::domains::Progress;
use super::{Propagation, fingerprint};
use crate::{DerivedKeys, ExecutionPlan, work};
use tl_catalog::{
    Completion, InputSnapshots, NodePlanState, Pricing, ProbeResult, Reason, ResolvedNode, ResolvedTable,
};
use tl_core::{Error, Map, Result, Set};
use tl_work::{MaskSpec, SliceAction, StageWork, WorkKind};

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
    }
    let mut facts = Facts { keys: &keys, probe, inputs, observations: &observations, repeated: Set::new() };
    let (mut decisions, mut loops, dropped, wanted) = loop {
        let decisions = facts.analyze()?;
        // A planned iteration after an unknown or stopping decision is dropped;
        // the owner adds it again once the decision continues.
        let mut loops = keys.loops.clone();
        let stops = |id: &tl_graph::NodeId| {
            let step = decisions.get(id)?;
            step.hit(&Set::from([""])).then(|| step.projection("").root.is_some_and(|r| r.rows != 0))
        };
        let dropped = crate::loops::beyond(&mut loops, stops);
        let wanted = demand(&keys, &decisions, &loops);
        // Only the demand shows which results have to be made again.
        let graph = &keys.req.graph;
        let again = keys.order.iter().filter(|id| {
            let node = &graph.nodes[*id];
            wanted.contains_key(id)
                && decisions[id].seal.is_some_and(|proof| proof.available.is_empty())
                && (matches!(node.kind, tl_graph::OpKind::Union) && node.persist.durable()
                    || trusted(id, &keys, &decisions))
        });
        let again = again.cloned().collect::<Vec<_>>();
        if again.is_empty() {
            break (decisions, loops, dropped, wanted);
        }
        facts.repeated.extend(again);
    };
    let mut report = keys.report.clone();
    report.warnings.extend(pricing.cross_region.clone());
    let mut estimates = work::Estimates::default();
    let mut progress = Progress::default();
    let mut propagation = Propagation::new(probe.epoch);
    let mut stages = Vec::new();
    let mut actors = Set::new();
    let mut reuse = Map::new();
    let mut waiting = Map::new();
    let mut answers = keys.base.answers.clone();

    for id in &keys.order {
        let node = &keys.req.graph.nodes[id];
        let mut step = decisions.remove(id).expect("one decision per selected node");
        if dropped.contains(id) {
            waiting.insert(id.clone(), step.answers);
            continue;
        }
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
            let explicit = pricing.policy(node).and_then(|p| p.reuse);
            super::reuse::assign(&keys, node, explicit, step.whole_refresh, &mut step.answers, &mut stage)?;
            // Only unforced, stored SQL on stored materialized snapshots.
            // Workers prove each key's complete ordered input separately,
            // including N-way key joins, and fall back when unproven.
            stage.sql_partitions = matches!(&node.kind, tl_graph::OpKind::Sql(spec)
                // A global two-input view may be a broadcast CROSS JOIN. The
                // worker proves that exact shape or evaluates the full snapshot.
                if (spec.incremental || spec.columns.len() == 2) && !spec.volatile && !spec.aligned && !spec.filtered()
                && spec.system_inputs.is_empty() && !spec.columns.is_empty())
                && !work::cache_targets_node(&keys.req.cache, node)
                && keys.req.retry.is_none()
                && !step.forced
                && !step.whole_refresh
                && canonical == &node.op_hash
                && matches!(stage.mask, MaskSpec::None)
                && node.persist != tl_graph::PersistMode::Ephemeral
                && node.inputs.values().all(|slot| {
                    let parent = &keys.req.graph.nodes[&slot.node];
                    parent.persist != tl_graph::PersistMode::Ephemeral
                        && matches!(
                            &parent.kind,
                            tl_graph::OpKind::Input(
                                tl_graph::InputSpec::Editable
                                    | tl_graph::InputSpec::Inline(_)
                                    | tl_graph::InputSpec::External { .. }
                                    | tl_graph::InputSpec::Version { .. }
                                    | tl_graph::InputSpec::PinnedVersion { .. }
                            ) | tl_graph::OpKind::Compute { .. }
                                | tl_graph::OpKind::Sql(_)
                                | tl_graph::OpKind::Union
                        )
                });
            estimates.add(&stage, node, pricing);
            for actor in work::required_actors(node) {
                if actors.insert(actor.clone()) {
                    stages.push(StageWork { work: WorkKind::Actor(actor), ..stage.clone() });
                }
            }
            if step.whole_refresh {
                propagation.whole_refresh.insert(stages.len());
            }
            if let Some(before) = step.replaces {
                propagation.replaces.insert(stages.len(), before.clone());
            }
            propagation.register(stages.len(), &stage.volume, node, &progress.resolved);
            if let Some(run) = loops.get_mut(id) {
                run.stage = Some(stages.len());
            }
            stages.push(stage);
            // Only a REFRESH, its undo or a repeated run changes the marks.
            let earlier = step.previous.map(|prior| &prior.answers.marks);
            if earlier.map_or(step.answers.renewed(), |marks| *marks != step.answers.marks) {
                answers.insert(node.op_hash.clone(), step.answers.marks.clone());
            }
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
        state.answers = step.answers;
        for (port, schema) in &node.outputs {
            state.tables.entry(port.clone()).or_default().schema.clone_from(schema);
        }
        progress.resolved.nodes.insert(id.clone(), state);
    }
    let mut blocked_parents = Set::new();
    let mut blocked_consumers = Set::new();
    for stage in &stages {
        let node = &keys.req.graph.nodes[&stage.node_id];
        if matches!(stage.volume, tl_work::WorkVolume::Dynamic { .. }) {
            blocked_consumers.insert(stage.node_id.clone());
            blocked_parents.extend(node.inputs.values().map(|r| r.node.clone()));
        }
    }
    if !blocked_consumers.is_empty() {
        let deltas = &mut propagation.deltas;
        deltas.epoch = probe.epoch;
        for id in &blocked_consumers {
            if let Some(v) = probe.accumulated.get(id) {
                deltas.accumulated.insert(id.clone(), v.clone());
            }
            if let Some(v) = probe.accumulated_buckets.get(id) {
                deltas.accumulated_buckets.insert(id.clone(), v.clone());
            }
        }
        for id in &blocked_parents {
            macro_rules! copy {
                ($f:ident) => {
                    if let Some(v) = probe.$f.get(id) {
                        deltas.$f.insert(id.clone(), v.clone());
                    }
                };
            }
            copy!(previous_sources);
            copy!(changes);
            copy!(buckets);
            copy!(projected_buckets);
        }
    }
    estimates.report(&mut report);
    drop(decisions);
    let mut graph = keys.req.graph;
    graph.actors.retain(|id, _| actors.contains(id));
    graph.nodes.retain(|id, _| !dropped.contains(id));
    let mut active = keys.active;
    active.retain(|id| !dropped.contains(id));
    // Nothing runs a reused loop.
    loops.retain(|_, run| run.stage.is_some());
    let mut plan = ExecutionPlan {
        propagation,
        graph,
        active,
        loops,
        waiting,
        answers,
        hidden: Set::new(),
        targets: keys.req.targets,
        cache: keys.req.cache,
        keep_map: keys.keep,
        resolved: progress.resolved,
        reuse,
        observations,
        stages,
        report,
        auto_pricing: Map::new(),
        plan_hash: String::new(),
    };
    super::retention::apply(&mut plan, pricing)?;
    plan.advance_loops()?;
    plan.plan_hash = fingerprint::plan(&keys.binding, &plan, probe);
    if keys.req.expected_plan_hash.is_some_and(|expected| expected != plan.plan_hash) {
        return Err(Error::PlanStale);
    }
    Ok(plan)
}

/// Whether a finished reader relies on the old rows of `id`. A selection has to
/// find its starting view by those rows, so its parent stays as it was.
fn trusted(id: &tl_graph::NodeId, keys: &DerivedKeys<'_>, decisions: &Decisions<'_>) -> bool {
    let graph = &keys.req.graph;
    let readers =
        keys.order.iter().filter(|reader| graph.nodes[*reader].inputs.values().any(|r| r.node == *id));
    let steps = readers.map(|reader| &decisions[reader]).collect::<Vec<_>>();
    steps.iter().any(|step| step.seal.is_some())
        && steps.iter().all(|step| matches!(step.mask, MaskSpec::None))
}

fn retained(snapshot_hash: String, proof: &Completion) -> ResolvedNode {
    let tables = proof
        .ports
        .iter()
        .map(|(port, root)| {
            (
                port.clone(),
                ResolvedTable {
                    ready: proof.coverage.ready.clone(),
                    root: Some(root.clone()),
                    ..Default::default()
                },
            )
        })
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

type Demand<'a> = Map<&'a tl_graph::NodeId, Set<&'a str>>;

/// A missing intermediate is work only if another live demand reaches it.
/// Every consumer is visited before its producers, including shared fan-in.
fn demand<'a>(
    keys: &'a DerivedKeys<'_>,
    decisions: &Decisions<'_>,
    loops: &Map<tl_graph::NodeId, crate::loops::LoopRun>,
) -> Demand<'a> {
    let mut wanted = Demand::new();
    for target in &keys.req.targets {
        wanted.entry(&target.node).or_default().insert(target.port.as_deref().unwrap_or_default());
    }
    for id in keys.order.iter().rev() {
        let step = &decisions[id];
        let node = &keys.req.graph.nodes[id];
        // A retry can reuse a sealed child before its initial editable
        // parent was published. Admission must bind that source proof
        // even though the retained child needs no payload from it.
        let initial = step.seal.is_none()
            && matches!(node.kind, tl_graph::OpKind::Input(tl_graph::InputSpec::Editable));
        if initial
            || step.forced
            || node.hints.get("persist").is_some_and(|s| matches!(s.as_str(), "store" | "disk"))
        {
            wanted.entry(id).or_default().extend(node.outputs.keys().map(String::as_str));
        }
        let Some(ports) = wanted.get(id) else { continue };
        if step.hit(ports) {
            continue;
        }
        // A loop that executes runs every operation of every iteration.
        for instance in loops.get(id).into_iter().flat_map(crate::loops::instances) {
            let (instance, node) = keys.req.graph.nodes.get_key_value(instance).expect("planned instance");
            wanted.entry(instance).or_default().extend(node.outputs.keys().map(String::as_str));
        }
        // An undo reads only the protected original. A temporary
        // parent with a current seal can supply its domain metadata
        // without replaying payloads for a selection of zero rows.
        let restore = step.reuse.is_some_and(|p| p.dependencies == step.snapshot)
            && matches!(&step.mask,MaskSpec::PushdownSql(actions)
                if actions.iter().all(SliceAction::undo));
        for (slot, r) in &node.inputs {
            if restore
                && keys.req.graph.nodes[&r.node].persist == tl_graph::PersistMode::Ephemeral
                && decisions[&r.node].seal.is_some()
            {
                continue;
            }
            // Every retained output protects the state journal. A state
            // edge requires a seal, but has no corresponding table port.
            let ports = wanted.entry(&r.node).or_default();
            if !tl_graph::is_actor_slot(slot) {
                ports.insert(r.port.as_deref().unwrap_or_default());
            }
        }
    }
    wanted
}
