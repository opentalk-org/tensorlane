//! Walk the actual producer/reader edges of one subscription, even if a
//! second producer feeds just one of several readers of the first.
use super::*;
use tl_graph::PersistMode::Ephemeral;

#[derive(Default)]
struct Frontier {
    bound: Map<usize, Set<NodeId>>,
    waiting: Map<usize, usize>,
}

impl Schedule {
    // A replacement emits only the selected parents. New readers must
    // wait for its complete table, including the reused rows.
    fn producer(&self, plan: &ExecutionPlan, index: usize) -> bool {
        let stage = &plan.stages[index];
        let op = &plan.graph.nodes[&stage.node_id];
        if self.recovering.contains(&op.id)
            || !matches!(stage.mask, MaskSpec::None)
            || !op.actors.is_empty() && op.persist != Ephemeral
            || matches!(plan.resolved.nodes[&op.id].state, NodePlanState::Cached)
        {
            return false;
        }
        let Some(readers) = self.children.get(&op.id) else {
            return false;
        };
        let child = |i: &usize| &plan.graph.nodes[&plan.stages[*i].node_id];
        let side = || readers.iter().any(|i| child(i).has_side_inputs());
        match &op.kind {
            OpKind::Input(InputSpec::Inline(_)) => {
                op.persist == Ephemeral
                    || side()
                    || readers.iter().any(|i| matches!(child(i).kind, OpKind::Union))
            }
            OpKind::Compute { call, shape, .. } => {
                op.persist == Ephemeral
                    || matches!(shape, ComputeShape::Map1To1 | ComputeShape::Expand1ToN)
                    || call.output == tl_graph::OutputDelivery::Iterator
                    || side()
                    // A loop hands an iteration's result to the next one
                    // live, as one admission: no stored round trip between.
                    || plan.feeds_iteration(&op.id)
            }
            // Even a blocking query produces a stream of result pages.
            // A temporary query can only hand them to attached readers.
            OpKind::Sql(spec) => op.persist == Ephemeral || spec.streams_rows() || side(),
            OpKind::Input(InputSpec::External { .. }) | OpKind::Union => true,
            _ => false,
        }
    }

    // Follow outstanding input dependencies. The optional links record
    // ready producers waiting to share an admission with another branch.
    fn depends_on(
        &self,
        plan: &ExecutionPlan,
        stage: usize,
        root: usize,
        parked: &Map<usize, usize>,
    ) -> bool {
        let mut visited = Set::new();
        let mut stack = vec![stage];
        while let Some(i) = stack.pop() {
            if i == root {
                return true;
            }
            if !visited.insert(i) {
                continue;
            }
            if let Some(&next) = parked.get(&i) {
                stack.push(next);
            } else if self.waiting.contains_key(&i) {
                let op = &plan.graph.nodes[&plan.stages[i].node_id];
                stack.extend(op.inputs.values().filter_map(|input| self.by_node.get(&input.node)));
            }
        }
        false
    }

    /// An operation that must finish before every reader of this temporary
    /// output can attach to it. A temporary reader passes the rows on at once,
    /// so its own readers count too.
    ///
    /// A ready-order reader may need a sealed completion trace even when the
    /// producing map itself can start. Attach temporary peers after that
    /// barrier, without parking them behind each other. The state of an
    /// earlier actor call is such a barrier even when that call's rows are
    /// temporary.
    fn barrier(&self, plan: &ExecutionPlan, index: usize, seen: &mut Set<usize>) -> Option<usize> {
        if !seen.insert(index) {
            return None;
        }
        for &i in self.children.get(&plan.stages[index].node_id)? {
            let child = &plan.graph.nodes[&plan.stages[i].node_id];
            if self.waiting.get(&i).is_some_and(|n| *n >= 2)
                && plan.stream_stage(i).is_none()
                && let Some(p) = child.inputs.iter().find_map(|(slot, input)| {
                    let &p = self.by_node.get(&input.node)?;
                    (self.children.contains_key(&input.node)
                        && (tl_graph::is_actor_slot(slot)
                            || plan.graph.nodes[&input.node].persist != Ephemeral)
                        && !self.depends_on(plan, p, index, &Map::new()))
                    .then_some(p)
                })
            {
                return Some(p);
            }
            if child.persist == Ephemeral
                && let Some(p) = self.barrier(plan, i, seen)
            {
                return Some(p);
            }
        }
        None
    }

    pub(super) fn peer_wait(&self, plan: &ExecutionPlan, index: usize) -> Option<usize> {
        let id = &plan.stages[index].node_id;
        let children = self.children.get(id)?;
        if !self.producer(plan, index) {
            return None;
        }
        let op = &plan.graph.nodes[id];
        if op.persist == Ephemeral
            && let Some(p) = self.barrier(plan, index, &mut Set::new())
            && !self.depends_on(plan, p, index, &Map::new())
        {
            return Some(p);
        }
        for i in children {
            if self.waiting.get(i).is_none_or(|n| *n < 2) {
                continue;
            }
            let child = &plan.graph.nodes[&plan.stages[*i].node_id];
            // The next call of an actor needs the final state, not the rows.
            if child.inputs.iter().all(|(s, input)| input.node != *id || tl_graph::is_actor_slot(s)) {
                continue;
            }
            let iterator = matches!(&op.kind,OpKind::Compute{call,..}
                    if call.output == tl_graph::OutputDelivery::Iterator && child.stream_driver().is_none());
            let driver = child.has_side_inputs()
                && child.inputs.iter().any(|(s, input)| input.node == *id && !child.side_slot(s));
            // This branch may subscribe now, even when the child's only
            // other source is waiting on a different operation.
            if op.persist != Ephemeral && !iterator && !driver || child.pulls_from(std::slice::from_ref(id)) {
                continue;
            }
            for input in child.inputs.values() {
                if input.node != *id
                    && self.children.contains_key(&input.node)
                    && let Some(&p) = self.by_node.get(&input.node)
                    && (!self.ready.contains(&p) || !self.producer(plan, p))
                    && !self.depends_on(plan, p, index, &Map::new())
                {
                    // A stored barrier cannot start until all parents seal.
                    // It need not park an independent, streamable sibling.
                    if op.persist != Ephemeral && plan.stream_stage(*i).is_none() {
                        break;
                    }
                    return Some(p);
                }
            }
        }
        None
    }

    /// A stage found unchanged still counts as open for its readers. They
    /// attach to a temporary sibling only once it is released.
    pub(super) fn release_cached<T>(
        &mut self,
        plan: &ExecutionPlan,
        deferred: &mut Map<usize, T>,
    ) -> Result<()> {
        let cached =
            |i: &usize| matches!(plan.resolved.nodes[&plan.stages[*i].node_id].state, NodePlanState::Cached);
        while let Some(i) = self.ready.iter().copied().find(cached) {
            self.ready.remove(&i);
            deferred.remove(&i);
            self.finished(&plan.stages[i].node_id)?;
        }
        Ok(())
    }

    pub(super) fn next_root(&self, plan: &ExecutionPlan) -> Option<usize> {
        let mut parked = Map::new();
        for &i in &self.ready {
            let Some(peer) = self.peer_wait(plan, i) else { return Some(i) };
            parked.insert(i, peer);
        }
        // Opposite branches can each need a map of the other producer.
        // Only break a cycle of scheduling preferences, never a data edge.
        parked.iter().find_map(|(&i, &peer)| {
            let op = &plan.graph.nodes[&plan.stages[i].node_id];
            (op.persist != Ephemeral && self.depends_on(plan, peer, i, &parked)).then_some(i)
        })
    }

    pub(super) fn streams(&self, plan: &ExecutionPlan, root: usize, slots: usize) -> Vec<Stream> {
        let mut remaining = slots.saturating_sub(1);
        let mut streams = Vec::new();
        let mut selected = Frontier::default();
        // One frontier per admission. Visit every branch with capacity and
        // bind joins to the selected producers, never to unrelated readers.
        let mut pending = Set::from([root]);
        while let Some(stream) = pending.iter().find_map(|&i| self.stream(plan, i, &pending, &selected)) {
            for i in &stream.parents {
                pending.remove(i);
            }
            let needed = stream.needed();
            if needed <= remaining {
                remaining -= needed;
                pending.extend(stream.eager.iter().copied());
                selected.waiting.extend(stream.delayed.iter().map(|(i, d)| (*i, d.waiting)));
            } else if !stream.temporary && !stream.can_queue(slots) {
                continue;
            }
            // Buffered readers can be attached without slots. Their
            // descendants are considered when they become ready.
            for (&i, work) in &stream.consumers {
                if let WorkVolume::Dynamic { blocked_by } = &work.volume {
                    selected.bound.entry(i).or_default().extend(blocked_by.iter().cloned());
                }
            }
            streams.push(stream);
        }
        streams
    }

    fn stream(
        &self,
        plan: &ExecutionPlan,
        stage: usize,
        pending: &Set<usize>,
        selected: &Frontier,
    ) -> Option<Stream> {
        let mut parents = Vec::new();
        let mut siblings = Vec::new();
        let mut temporary = false;
        let mut eager = Set::new();
        let mut delayed = Map::new();
        let mut consumers = Map::new();
        let mut visited = Set::new();
        let mut stack = vec![stage];
        while let Some(index) = stack.pop() {
            if !visited.insert(index) {
                continue;
            }
            if !self.producer(plan, index) {
                return None;
            }
            let id = &plan.stages[index].node_id;
            let op = &plan.graph.nodes[id];
            let readers = self.children.get(id)?;
            temporary |= op.persist == Ephemeral;
            if pending.contains(&index) {
                parents.push(index);
            } else if self.ready.contains(&index) {
                siblings.push(index);
            } else {
                return None;
            }
            for &i in readers {
                let prior = [self.bound.get(&i), selected.bound.get(&i)];
                let bound = |node: &NodeId| prior.into_iter().flatten().any(|parents| parents.contains(node));
                if consumers.contains_key(&i) || bound(id) {
                    continue;
                }
                // A temporary reader whose own reader still waits for another
                // operation starts later, from this one's stored rows.
                if op.persist != Ephemeral
                    && plan.graph.nodes[&plan.stages[i].node_id].persist == Ephemeral
                    && self.barrier(plan, i, &mut Set::new()).is_some()
                {
                    continue;
                }
                // The next call of an actor waits for this one's final state.
                if plan.graph.nodes[&plan.stages[i].node_id]
                    .inputs
                    .iter()
                    .all(|(slot, input)| input.node != *id || tl_graph::is_actor_slot(slot))
                {
                    continue;
                }
                let Some(mut work) = plan.stream_stage(i) else {
                    // A stored barrier keeps its wait edge. It cannot take
                    // away another reader's right to see the first frame.
                    if op.persist != Ephemeral {
                        continue;
                    }
                    return None;
                };
                let WorkVolume::Dynamic { blocked_by } = &mut work.volume else { return None };
                let open = blocked_by.len();
                blocked_by.retain(|p| !bound(p));
                let unbound = blocked_by.len();
                let waits = *selected.waiting.get(&i).or_else(|| self.waiting.get(&i))?;
                if !(unbound..=open).contains(&waits) || !blocked_by.contains(id) {
                    return None;
                }
                let child = &plan.graph.nodes[&work.node_id];
                if unbound > 1 && child.pulls_from(std::slice::from_ref(id)) {
                    // Account for all ready publishers of this reader. Some
                    // may also have been selected by a different subscriber.
                    blocked_by.retain(|p| {
                        p == id
                            || self.by_node.get(p).is_some_and(|j| {
                                (pending.contains(j) || self.ready.contains(j)) && self.producer(plan, *j)
                            })
                    });
                }
                let mut live = Set::new();
                for id in blocked_by.iter() {
                    let parent = *self.by_node.get(id)?;
                    stack.push(parent);
                    if !child.samples(id) {
                        live.insert(parent);
                    }
                }
                // A latest reader cannot use its sample until the owner
                // accepts that producer. Other readers may start immediately.
                if !plan.reuse.contains_key(&work.node_id) {
                    if live.len() == waits {
                        eager.insert(i);
                    } else {
                        delayed.insert(i, Delay { waiting: waits - live.len(), live });
                    }
                }
                consumers.insert(i, work);
            }
        }
        if consumers.is_empty() {
            return None;
        }
        Some(Stream { consumers, siblings, parents, temporary, eager, delayed })
    }

    pub(in crate::project) fn attach(&mut self, i: usize, producers: impl Iterator<Item = NodeId>) {
        self.bound.entry(i).or_default().extend(producers);
    }

    // A previous edge might have fallen back to deferred delivery after
    // losing the slot reservation. Its wait must survive a later extension.
    pub(in crate::project) fn can_claim(&self, stream: &Stream) -> bool {
        stream.eager.iter().chain(stream.delayed.keys()).all(|i| {
            let WorkVolume::Dynamic { blocked_by } = &stream.consumers[i].volume else { return false };
            let expected = stream.delayed.get(i).map_or(blocked_by.len(), |d| d.waiting + d.live.len());
            self.waiting.get(i) == Some(&expected)
        })
    }

    pub(in crate::project) fn claim(&mut self, plan: &ExecutionPlan, stream: &Stream) {
        for i in &stream.eager {
            self.waiting.remove(i);
            self.bound.remove(i);
        }
        self.waiting.extend(stream.delayed.iter().map(|(i, d)| (*i, d.waiting)));
        for index in stream.parents.iter().chain(&stream.siblings) {
            let id = &plan.stages[*index].node_id;
            if let Some(readers) = self.children.get_mut(id) {
                readers.retain(|i| {
                    !stream.eager.contains(i) && stream.delayed.get(i).is_none_or(|d| !d.live.contains(index))
                });
                if readers.is_empty() {
                    self.children.remove(id);
                }
            }
        }
        for index in &stream.siblings {
            self.ready.remove(index);
        }
    }
}
