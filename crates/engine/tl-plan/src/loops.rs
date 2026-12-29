//! Loops execute as ordinary stages, one set per iteration (docs/language.md,
//! "Loops and feedback"). The compiled loop keeps its body and identity in the
//! graph and stays the cache unit for its consumers. Planning adds each
//! iteration's operations beside it (`tl_graph::iteration`).
//!
//! The loop's own stage is held until the stop rule has chosen the last
//! iteration and that iteration's exports and actor positions are sealed.
//! The engine then binds the loop's ports to those exports without dispatching work.
//! Every decision here is pure: it reads sealed row counts only.
mod advance;
use crate::{BaseSnapshot, ResolvedNode};
use std::sync::Arc;
use tl_core::{Error, Hash, Map, Result, Set, invalid};
use tl_graph::{DesiredGraph, Iteration, NodeId, OpKind, OpNode};

#[derive(Clone, Debug)]
pub struct LoopRun {
    iterations: Vec<Iteration>,
    /// The last iteration, once the stop rule has decided.
    last: Option<u32>,
    /// The loop's own stage, held until the last iteration is sealed.
    pub(crate) stage: Option<usize>,
    /// Exports and actor positions of the last iteration not sealed yet.
    blockers: Set<NodeId>,
    /// Operations the plan selects without this loop. Identities depend on
    /// content only, so an iteration can contain some of them as well. They
    /// never wait for the loop and stay when it stops early.
    outside: Arc<Set<NodeId>>,
}

impl LoopRun {
    fn new(iterations: Vec<Iteration>, outside: Arc<Set<NodeId>>) -> Self {
        Self { iterations, last: None, stage: None, blockers: Set::new(), outside }
    }

    /// Planned iterations, from the first.
    pub fn iterations(&self) -> &[Iteration] {
        &self.iterations
    }

    /// The decided last iteration's number.
    pub fn last(&self) -> Option<u32> {
        self.last
    }
}

/// Instances planned before execution, in dependency order.
#[derive(Default)]
pub(crate) struct Unrolled {
    pub nodes: Map<NodeId, OpNode>,
    pub order: Vec<NodeId>,
    pub loops: Map<NodeId, LoopRun>,
    /// The first unplanned iteration of an `until` loop, by operation hash.
    /// The engine looks up its records, and a retry the failed run's seals:
    /// a recorded iteration is planned ahead.
    pub probes: Map<NodeId, Hash>,
}

/// Iterations whose records one lookup round asks for when a loop's plan
/// ends at an unrecorded iteration.
const PROBE_AHEAD: u32 = 32;

/// What planning knows of recorded operations.
pub(crate) struct Records<'a> {
    /// A record exists (or a retried run sealed the operation).
    pub known: &'a dyn Fn(&NodeId) -> bool,
    /// A recorded stop decision: whether it stopped.
    pub decided: &'a dyn Fn(&NodeId) -> Option<bool>,
}

/// Place each selected loop's planned iterations before it. A bounded loop
/// without `until` plans every iteration. With `until`, an iteration is
/// planned ahead after a recorded decision to continue or when its own
/// operations are recorded; the engine adds the rest as decisions seal.
pub(crate) fn unroll(
    graph: &DesiredGraph,
    order: &[NodeId],
    records: &Records<'_>,
    imported: &dyn Fn(&NodeId) -> bool,
) -> Result<Unrolled> {
    let mut out = Unrolled::default();
    let is_loop = |id: &&NodeId| matches!(graph.nodes[*id].kind, OpKind::Loop { .. });
    let outside: Arc<Set<_>> = Arc::new(match order.iter().find(is_loop) {
        Some(_) => order.iter().cloned().collect(),
        None => Set::new(),
    });
    let mut placed = Set::new();
    for id in order {
        let node = &graph.nodes[id];
        if !imported(id) && node.loop_stage().is_none() && matches!(node.kind, OpKind::Loop { .. }) {
            expand(node, records, &mut out)?;
        }
        out.order.push(id.clone());
    }
    // An iteration and the graph around it can contain the same operation.
    out.order.retain(|id| placed.insert(id.clone()));
    for run in out.loops.values_mut() {
        run.outside = outside.clone();
    }
    Ok(out)
}

fn expand(op: &OpNode, records: &Records<'_>, out: &mut Unrolled) -> Result<()> {
    let OpKind::Loop { stop_cond, max_iters, .. } = &op.kind else { return Err(Error::PlanStale) };
    if stop_cond.is_none() && max_iters.is_none() {
        return Err(invalid("a loop requires max_iters or until"));
    }
    let known = records.known;
    // Walk what is recorded. Stop decisions gate execution, never
    // identities, so a changed `until` still finds the recorded iterations.
    let mut walked = vec![tl_graph::iteration(op, None)?];
    loop {
        let it = walked.last().ok_or(Error::PlanStale)?;
        let decision = it.until.as_ref().map(|u| (records.decided)(&u.id));
        if *max_iters == Some(it.number) || decision == Some(Some(true)) {
            break;
        }
        let ahead = tl_graph::iteration(op, Some(it))?;
        let recorded = ahead.order.iter().all(known)
            && (!ahead.order.is_empty() || ahead.until.as_ref().is_some_and(|u| known(&u.id)));
        if decision.is_none() || decision == Some(Some(false)) || recorded {
            walked.push(ahead);
            continue;
        }
        // Ask for the next iterations' records at once: identities never
        // depend on records, and one round each would serialize lookups.
        let mut probe = Some(ahead);
        for _ in 0..PROBE_AHEAD {
            let Some(it) = probe.take() else { break };
            let ops = it.order.iter().map(|id| &it.nodes[id]).chain(&it.until);
            out.probes.extend(ops.map(|n| (n.id.clone(), n.op_hash.clone())));
            if *max_iters != Some(it.number) {
                probe = Some(tl_graph::iteration(op, Some(&it))?);
            }
        }
        break;
    }
    for node in walked.iter().flat_map(|it| it.order.iter().map(|id| &it.nodes[id]).chain(&it.until)) {
        if out.nodes.insert(node.id.clone(), node.clone()).is_none() {
            out.order.push(node.id.clone());
        }
    }
    out.loops.insert(op.id.clone(), LoopRun::new(walked, Default::default()));
    Ok(())
}

/// Records to load before planning: see `PlanRequest::additional_nodes`.
pub(crate) fn additional(request: &crate::PlanRequest, base: &BaseSnapshot<'_>) -> Result<Set<NodeId>> {
    let aliases = crate::keys::apply_keep(request, base, &mut crate::PlanReport::default())?;
    let selected = crate::planning::closure(&request.graph, &request.targets)?;
    let mut wanted = Set::new();
    let rekeyed;
    let (graph, order) = if aliases.is_empty() {
        (&request.graph, selected)
    } else {
        let (graph, ids) = crate::keys::selected(request, &aliases, &selected.iter().cloned().collect())?;
        let order: Vec<NodeId> = selected.iter().map(|id| ids[id].clone()).collect();
        wanted.extend(order.iter().filter(|id| !base.nodes.contains_key(*id)).cloned());
        rekeyed = graph;
        (&rekeyed, order)
    };
    // A loop with its own record is usually reused whole: a cached run loads
    // nothing more. A stale one then plans its iterations without records.
    let known = |id: &NodeId| base.nodes.contains_key(id) || retried(request, id);
    let decided = |id: &NodeId| decision(base.nodes.get(id));
    let records = Records { known: &known, decided: &decided };
    let unrolled = unroll(graph, &order, &records, &|id| base.nodes.contains_key(id))?;
    let unknown = |id: &NodeId| !base.nodes.contains_key(id);
    wanted.extend(unrolled.nodes.into_keys().chain(unrolled.probes.into_keys()).filter(unknown));
    Ok(wanted)
}

/// An operation a failed run sealed, during its retry.
pub(crate) fn retried(request: &crate::PlanRequest, id: &NodeId) -> bool {
    request.retry.as_ref().is_some_and(|retry| retry.accepted.contains(id))
}

/// A sealed stop decision: one row stops after the iteration, none continues.
pub(crate) fn decision(record: Option<&ResolvedNode>) -> Option<bool> {
    match record?.tables.get("")?.root.as_ref()?.rows {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

/// Operations of iterations after a recorded decision to stop. Later
/// iterations stay planned behind an unknown decision; `gate` holds them.
pub(crate) fn beyond(
    loops: &mut Map<NodeId, LoopRun>,
    stops: impl Fn(&NodeId) -> Option<bool>,
) -> Set<NodeId> {
    let mut later = Vec::new();
    for run in loops.values_mut() {
        let stop = |it: &Iteration| it.until.as_ref().is_some_and(|u| stops(&u.id) == Some(true));
        if let Some(at) = run.iterations.iter().position(stop) {
            later.extend(run.iterations.drain(at + 1..));
        }
    }
    discard(loops, later)
}

/// The operations of iterations that no loop holds anymore, except those that
/// something else needs.
fn discard(loops: &Map<NodeId, LoopRun>, iterations: Vec<Iteration>) -> Set<NodeId> {
    let ids = iterations.into_iter().flat_map(|it| {
        let exports = it.exports.into_values().map(|export| export.row.node);
        it.order.into_iter().chain(it.until.map(|u| u.id)).chain(exports)
    });
    ids.filter(|id| !needed(loops, id)).collect()
}

/// Whether an operation runs for the graph around a loop or for an iteration
/// that is still planned, of this loop or of another one.
fn needed(loops: &Map<NodeId, LoopRun>, id: &NodeId) -> bool {
    loops.values().any(|run| {
        run.outside.contains(id)
            || instances(run).any(|instance| instance == id)
            || run.iterations.iter().flat_map(|it| it.exports.values()).any(|export| export.row.node == *id)
    })
}

/// What the loops' ports can be bound to. A loop holds each of its results as a
/// stored table, whichever iteration turns out to be the last.
pub(crate) fn exported(loops: &Map<NodeId, LoopRun>) -> impl Iterator<Item = &NodeId> {
    let exports = loops.values().flat_map(|run| &run.iterations).flat_map(|it| it.exports.values());
    exports.flat_map(|export| std::iter::once(&export.row).chain(&export.columns)).map(|r| &r.node)
}

/// Instances a later iteration reads. Feedback must be durable, like captures:
/// a resumed loop restarts from it. With `until`, an iteration joins the plan
/// after the operations that do not depend on the loop have sealed, so it
/// reads these from storage too.
pub(crate) fn read_later(graph: &DesiredGraph, loops: &Map<NodeId, LoopRun>) -> Result<Vec<NodeId>> {
    let mut sources = Vec::new();
    for (id, run) in loops {
        let Some(node) = graph.nodes.get(id) else { continue };
        let OpKind::Loop { bindings, stop_cond, max_iters, .. } = &node.kind else { continue };
        for it in &run.iterations {
            sources.extend(bindings.states().filter_map(|r| it.ids.get(&r.node)).cloned());
        }
        if let Some(last) =
            run.iterations.last().filter(|it| stop_cond.is_some() && *max_iters != Some(it.number))
        {
            let next = tl_graph::iteration(node, Some(last))?;
            let inputs = next.nodes.values().chain(&next.until).flat_map(|node| node.inputs.values());
            let planned = |id: &NodeId| run.iterations.iter().any(|it| it.nodes.contains_key(id));
            sources.extend(inputs.map(|input| input.node.clone()).filter(planned));
        }
    }
    Ok(sources)
}

/// Every instance of a loop that must execute when the loop itself is not reusable.
pub(crate) fn instances(run: &LoopRun) -> impl Iterator<Item = &NodeId> {
    run.iterations.iter().flat_map(|it| it.order.iter().chain(it.until.as_ref().map(|u| &u.id)))
}
