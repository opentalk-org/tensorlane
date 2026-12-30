//! One iteration of a loop as ordinary operations.
//!
//! A body operation keeps its executable; only its inputs are rebound to the
//! seed, the previous iteration or its actor's previous call. Its identity
//! is then content addressed like any operation, so an operation that does
//! not read feedback keeps its compiled identity (history, KEEP and display
//! resolve the source node) and runs once, while each iteration of a
//! feedback chain gets its own. Stop criteria never enter an instance
//! identity: a changed `until` or bound reuses every sealed iteration.
use super::*;

/// The single column of an iteration's stop decision. Its port holds one
/// `true` row when the loop stops after the iteration and no row otherwise,
/// so the owner decides from the sealed row count without reading payload.
pub const UNTIL_COLUMN: &str = "until";

/// The role of a planned loop operation that is not a compiled loop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoopStage {
    /// Evaluate `until` over one iteration's stop inputs.
    Until,
}

#[derive(Clone, Debug)]
pub struct Iteration {
    pub number: u32,
    /// Body operation → its identity in this iteration. Feedback
    /// placeholders have no operation of their own.
    pub ids: Map<NodeId, NodeId>,
    /// Operations first introduced by this iteration.
    pub nodes: Map<NodeId, OpNode>,
    /// The same operations in dependency order.
    pub order: Vec<NodeId>,
    pub exports: Map<PortId, LoopExport>,
    /// The stop decision. Absent without `until`.
    pub until: Option<OpNode>,
}

impl OpNode {
    /// A compiled loop always exports a table. A stop decision exports
    /// nothing and has neither body nor bound.
    pub fn loop_stage(&self) -> Option<LoopStage> {
        let OpKind::Loop { body, bindings, stop_cond, max_iters } = &self.kind else { return None };
        (body.nodes.is_empty() && bindings.exports.is_empty() && stop_cond.is_some() && max_iters.is_none())
            .then_some(LoopStage::Until)
    }
}

fn invalid_loop() -> Error {
    tl_core::invalid("expected a loop operation")
}

/// Body operations in dependency order. Feedback placeholders come first:
/// their only inputs are outer seeds.
fn ordered(body: &DesiredGraph) -> Result<Vec<&OpNode>> {
    let mut order = Vec::with_capacity(body.nodes.len());
    let mut placed = Set::new();
    while order.len() < body.nodes.len() {
        let before = order.len();
        for node in body.nodes.values() {
            if !placed.contains(&node.id)
                && node.inputs.values().all(|r| !body.nodes.contains_key(&r.node) || placed.contains(&r.node))
            {
                placed.insert(node.id.clone());
                order.push(node);
            }
        }
        if order.len() == before {
            return Err(tl_core::invalid("cyclic loop body"));
        }
    }
    Ok(order)
}

/// The last body call site of each actor, which the next iteration's first
/// call site continues from.
pub fn last_calls(body: &DesiredGraph) -> Map<ActorId, NodeId> {
    let mut last = Map::new();
    for node in body.nodes.values() {
        for actor in &node.actors {
            if !body.nodes.values().any(|n| actor_slot(n, actor).is_some_and(|s| n.inputs[s].node == node.id))
            {
                last.insert(actor.clone(), node.id.clone());
            }
        }
    }
    last
}

/// The input slot carrying the preceding state of `actor`, when present.
fn actor_slot<'a>(node: &'a OpNode, actor: &ActorId) -> Option<&'a SlotKey> {
    node.inputs.keys().find(|slot| node.actor_input(slot) == Some(actor))
}

/// The actor whose first call in `body` is made by `node`.
fn entered<'a>(node: &'a OpNode, body: &DesiredGraph) -> Option<&'a ActorId> {
    node.actors.first().filter(|actor| {
        actor_slot(node, actor).is_none_or(|s| !body.nodes.contains_key(&node.inputs[s].node))
    })
}

struct Binder<'a> {
    body: &'a DesiredGraph,
    bindings: &'a LoopBindings,
    previous: Option<&'a Iteration>,
    ids: Map<NodeId, NodeId>,
    /// Identities that differ from iteration 1 in this iteration.
    varying: Set<NodeId>,
}

impl Binder<'_> {
    /// Rebind one reference. Returns whether it depends on the iteration.
    fn bind(&self, r: &InputRef) -> Result<(InputRef, bool)> {
        if let Some(node) = self.body.nodes.get(&r.node) {
            if let OpKind::Input(InputSpec::Feedback(i)) = node.kind {
                return self.feedback(node, i, r.column);
            }
            let id = self.ids.get(&r.node).ok_or_else(|| tl_core::invalid("unordered loop body"))?;
            return Ok((InputRef { node: id.clone(), ..r.clone() }, self.varying.contains(id)));
        }
        Ok((r.clone(), false))
    }

    /// The seed in the first iteration, then the previous iteration's
    /// sealed binding with the same columns.
    fn feedback(&self, placeholder: &OpNode, i: usize, column: Option<usize>) -> Result<(InputRef, bool)> {
        let Some(previous) = self.previous else {
            let slot = column.map_or_else(|| "seed".to_owned(), |c| format!("seed.{c}"));
            let seed = placeholder.inputs.get(&slot).ok_or_else(|| tl_core::invalid("unseeded feedback"))?;
            return Ok((seed.clone(), false));
        };
        let port = self.bindings.feedback.get(i).ok_or_else(|| tl_core::invalid("unbound feedback"))?;
        let sealed = previous.exports.get(port).ok_or(Error::PlanStale)?;
        let r = match column {
            Some(c) => sealed.columns.get(c).ok_or_else(|| tl_core::invalid("feedback column"))?,
            None => &sealed.row,
        };
        Ok((r.clone(), true))
    }

    fn inputs(&self, inputs: &Map<SlotKey, InputRef>) -> Result<(Map<SlotKey, InputRef>, bool)> {
        let mut varies = false;
        let mut bound = Map::new();
        for (slot, r) in inputs {
            let (r, v) = self.bind(r)?;
            varies |= v;
            bound.insert(slot.clone(), r);
        }
        Ok((bound, varies))
    }

    fn export(&self, export: &LoopExport) -> Result<LoopExport> {
        Ok(LoopExport {
            row: self.bind(&export.row)?.0,
            columns: export.columns.iter().map(|c| Ok(self.bind(c)?.0)).collect::<Result<_>>()?,
        })
    }
}

/// Instantiate the iteration after `previous`, or the first iteration.
pub fn iteration(op: &OpNode, previous: Option<&Iteration>) -> Result<Iteration> {
    let OpKind::Loop { body, bindings, stop_cond, .. } = &op.kind else { return Err(invalid_loop()) };
    let number = previous.map_or(Some(1), |p| p.number.checked_add(1)).ok_or(Error::PlanStale)?;
    let last = last_calls(body);
    let mut binder = Binder { body, bindings, previous, ids: Map::new(), varying: Set::new() };
    let mut nodes = Map::new();
    let mut order = Vec::new();
    for template in ordered(body)? {
        if matches!(template.kind, OpKind::Input(InputSpec::Feedback(_))) {
            continue;
        }
        let (inputs, mut varies) = binder.inputs(&template.inputs)?;
        let mut node = OpNode { inputs, ..template.clone() };
        // The first call site of an actor continues from the previous
        // iteration's last one. Iteration 1 continues from the outer chain.
        if let Some((previous, actor)) = previous.zip(entered(template, body)) {
            let prior = last.get(actor).and_then(|id| previous.ids.get(id)).ok_or(Error::PlanStale)?;
            let state = InputRef { node: prior.clone(), port: None, column: None };
            node.inputs.insert(ACTOR_STATE.to_owned(), state);
            varies = true;
        }
        let fresh = previous.is_some() && varies;
        // Content addressed like every operation: a worker verifies the
        // identity from the executable and its rebound inputs.
        node.id = lineage(&node.op_hash, &node.inputs);
        if fresh {
            binder.varying.insert(node.id.clone());
        }
        binder.ids.insert(template.id.clone(), node.id.clone());
        if previous.is_none() || fresh {
            order.push(node.id.clone());
            nodes.insert(node.id.clone(), node);
        }
    }
    let exports = bindings
        .exports
        .iter()
        .map(|(port, export)| Ok((port.clone(), binder.export(export)?)))
        .collect::<Result<Map<_, _>>>()?;
    let until = match stop_cond {
        Some(condition) => Some(until(condition, &binder)?),
        None => None,
    };
    Ok(Iteration { number, ids: binder.ids, nodes, order, exports, until })
}

/// The hash of the operation that decides whether another iteration follows.
pub fn until_hash(condition: &str) -> Hash {
    digest("loop-until", [condition])
}

fn until(condition: &str, binder: &Binder<'_>) -> Result<OpNode> {
    let mut stop = Map::new();
    for (slot, r) in &binder.bindings.stop_inputs {
        stop.insert(slot.clone(), binder.bind(r)?.0);
    }
    let op_hash = until_hash(condition);
    let id = lineage(&op_hash, &stop);
    Ok(OpNode {
        id,
        kind: OpKind::Loop {
            body: Box::default(),
            stop_cond: Some(condition.to_owned()),
            max_iters: None,
            bindings: LoopBindings { stop_inputs: stop.clone(), ..Default::default() },
        },
        inputs: stop,
        actors: Vec::new(),
        outputs: Map::from([(String::new(), vec![Field::new(UNTIL_COLUMN, TypeSpec::Bool)])]),
        op_hash,
        persist: PersistMode::Stored,
        hints: TuneHints::new(),
    })
}

#[cfg(test)]
#[path = "iteration/tests.rs"]
mod tests;
