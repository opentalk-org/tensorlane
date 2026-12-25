//! A live chain needs one independently dispatchable slot per endpoint.
//! Assign a reader only when its input is ready immediately.
use super::*;
use std::task::{Context, Poll, Waker};
use tokio::sync::AcquireError;

/// A slot can run an op if its node is alive and offers the op's profile.
/// Unprofiled local slots run every op.
pub(super) fn serves<S>(slot: &ComputeSlot<S>, op: &tl_graph::OpNode) -> bool {
    let profile = op.hints.get("profile");
    !slot.lost() && slot.profiles.as_ref().is_none_or(|ps| profile.is_none_or(|p| ps.contains_key(p)))
}

/// The least busy slot of `worker` that can run `op`. A job is prepared for
/// one worker: its lease, GPU count and launch must all name that node.
pub(super) fn slot_of<'a, S>(
    slots: &'a [ComputeSlot<S>],
    worker: &str,
    op: &tl_graph::OpNode,
) -> Option<&'a ComputeSlot<S>> {
    slots.iter().filter(|s| s.worker == worker && serves(s, op)).min_by_key(|s| Arc::strong_count(&s.execute))
}

/// An actor call continues from its predecessors' final states. Its rows may
/// still arrive live from a temporary producer.
pub(super) fn actor_base<'a>(work: &'a tl_job::Execution, upstream: Option<Inputs>) -> Result<JobBase<'a>> {
    let states = work.inputs.iter().filter_map(|(slot, input)| match input {
        tl_job::JobInput::Actor { execution } => Some((slot.clone(), execution)),
        _ => None,
    });
    let live = match upstream {
        None => None,
        Some((_, JobBase::Peer(peer, None))) => Some(peer),
        Some(_) => return Err(Error::PlanStale),
    };
    Ok(JobBase::Actors(states.collect(), live))
}

impl<S> Admitted<S> {
    /// Keep a co-scheduled stage beside `worker` when that node offers its
    /// profile. Otherwise place it like any other stage.
    pub(super) fn host(&self, worker: &str, id: &tl_graph::NodeId) -> Result<String> {
        if slot_of(&self.launch, worker, &self.plan.graph.nodes[id]).is_some() {
            return Ok(worker.into());
        }
        Ok(self.choose(id)?.worker.clone())
    }

    // Replicas share a single assignment and one staged checkout. Only
    // credits at the selected node can increase its process count.
    pub(super) fn width(&self, worker: &str) -> usize {
        if self.launch[0].profiles.is_none() {
            self.peer_slots
        } else {
            self.launch.iter().filter(|s| s.worker == worker).count()
        }
    }

    pub(super) fn gpus(&self, worker: &str, op: &tl_graph::OpNode) -> Result<u32> {
        let Some(profile) = op.hints.get("profile") else { return Ok(0) };
        let slot = self.launch.iter().find(|s| s.worker == worker).ok_or(Error::PlanStale)?;
        match &slot.profiles {
            Some(profiles) => profiles.get(profile).copied().ok_or(Error::PlanStale),
            None => Ok(u32::from(profile == "gpu")),
        }
    }

    /// The slot for a job without a reserved lane: the root's slot, or a
    /// slot of the node its lease names when a co-scheduled stage moved.
    pub(super) fn launcher(
        &self,
        job: &Pending<S>,
        root: (&String, &Endpoint<S>),
    ) -> Result<(String, Endpoint<S>)> {
        let assigned = &job.active.assignment.lease.worker.0;
        if assigned == root.0 {
            return Ok((root.0.clone(), root.1.clone()));
        }
        let op = &self.plan.graph.nodes[&self.plan.stages[job.stage].node_id];
        let slot = slot_of(&self.launch, assigned, op).ok_or(Error::PlanStale)?;
        Ok((assigned.clone(), slot.execute.clone()))
    }

    pub(super) fn choose(&self, id: &tl_graph::NodeId) -> Result<&ComputeSlot<S>> {
        use std::cmp::Reverse;
        let op = &self.plan.graph.nodes[id];
        let inputs = op
            .inputs
            .values()
            .filter_map(|input| {
                let table = self
                    .plan
                    .resolved
                    .nodes
                    .get(&input.node)?
                    .tables
                    .get(input.port.as_deref().unwrap_or(""))?;
                Some(tl_run::ArtifactId(table.root.as_ref()?.content.clone()))
            })
            .collect::<tl_core::Set<_>>();
        self.launch
            .iter()
            .filter(|s| serves(s, op))
            .min_by_key(|s| {
                let busy = Arc::strong_count(&s.execute);
                let Some(pulse) = &s.heartbeat else { return (false, Reverse(0), false, Reverse(0), busy) };
                let worker = pulse.borrow();
                let local = inputs.intersection(&worker.warm_artifacts).count();
                (
                    busy > 1,
                    Reverse(local),
                    !worker.warm_ops.contains(&op.op_hash),
                    Reverse(worker.free.compute_slots()),
                    busy,
                )
            })
            .ok_or(Error::PlanStale)
    }
    fn live_reader(&self, stream: &schedule::Stream, worker: &str) -> Option<(usize, (String, Endpoint<S>))> {
        let [parent] = stream.parents.as_slice() else { return None };
        if !stream.siblings.is_empty() || stream.eager.len() != 1 || stream.consumers.len() != 1 {
            return None;
        }
        let stage = *stream.eager.first()?;
        if self.deferred.contains_key(&stage) {
            return None;
        }
        let source = &self.plan.graph.nodes[&self.plan.stages[*parent].node_id];
        let op = &self.plan.graph.nodes[&self.plan.stages[stage].node_id];
        let scalar = |op: &tl_graph::OpNode| op.outputs.len() == 1 && op.outputs.contains_key("");
        // A single projected group has independent credit. A second
        // iterator may stop draining while its sibling is still active.
        let grouped = matches!(&op.kind,OpKind::Compute{call,..}
            if call.participants().count()==1 && matches!(call.scope,
                tl_graph::InvocationScope::Global
                | tl_graph::InvocationScope::Window{..}
                | tl_graph::InvocationScope::Keyed{..}
                | tl_graph::InvocationScope::Ranks{..}));
        if Capacity::for_stage(op, None, 1).is_err()
            || !scalar(op)
            || !scalar(source)
            || !source.actors.is_empty()
            || !matches!(
                source.kind,
                OpKind::Input(_)
                    | OpKind::Compute {
                        shape: tl_graph::ComputeShape::Source
                            | tl_graph::ComputeShape::Map1To1
                            | tl_graph::ComputeShape::Once,
                        ..
                    }
            )
            || op.has_side_inputs()
            || op.inputs.values().any(|r| r.node != source.id)
            || (!grouped && op.stream_driver().is_none())
        {
            return None;
        }
        let profile = op.hints.get("profile");
        let slot = self
            .launch
            .iter()
            .filter(|slot| {
                Arc::strong_count(&slot.execute) == 1
                    && !slot.lost()
                    && slot.profiles.as_ref().is_some_and(|ps| profile.is_none_or(|p| ps.contains_key(p)))
            })
            .min_by_key(|s| s.worker != worker)?;
        Some((stage, (slot.worker.clone(), slot.execute.clone())))
    }
    pub(super) fn reserve(
        &self,
        stream: &schedule::Stream,
        current: &Running<S>,
        active: usize,
        worker: &str,
        lanes: &mut Map<usize, (String, Endpoint<S>)>,
    ) -> Result<Option<Reservation>> {
        let needed = stream.needed();
        // Keep GPU leases closed when the reader could need the same
        // physical device. Otherwise a blocked publisher can hold it forever.
        if current.pending.active.assignment.resources.gpu_millis != 0
            || stream.consumers.values().any(|stage| {
                let op = &self.plan.graph.nodes[&stage.node_id];
                self.launch.iter().any(|slot| self.gpus(&slot.worker, op).is_ok_and(|n| n > 0))
            })
        {
            return Ok(stream.temporary.then_some(Reservation::Deferred));
        }
        if self.launch[0].profiles.is_some() {
            if current.permit.is_some() && active < self.worker_limit
                && let Some((stage,slot))=self.live_reader(stream,worker)
                // A node has one peer lane. Longer live chains must remain
                // local until the cross-node edge releases that lane.
                && (lanes.is_empty() || (slot.0==worker && lanes.values().all(|(id,_)|id==worker)))
                && let Ok(credit)=self.slots.clone().try_acquire_owned()
            {
                lanes.insert(stage, slot);
                return Ok(Some(Reservation::Live(credit)));
            }
            return Ok(stream.temporary.then_some(Reservation::Deferred));
        }
        // Each live endpoint needs its full RAM reservation before any
        // producer starts. A larger memory hint may consume several slots.
        let mut permits = 0u32;
        for &stage in stream.siblings.iter().chain(&stream.eager) {
            let op = &self.plan.graph.nodes[&self.plan.stages[stage].node_id];
            let width = self.budget.permits(&Capacity::for_stage(op, self.budget.node(), 1)?)?;
            permits = permits.checked_add(width).ok_or(Error::PlanStale)?;
        }
        if (needed != 0 || !stream.delayed.is_empty())
            && current.permit.is_some()
            && active + needed <= self.worker_limit
            && let Ok(credit) = self.slots.clone().try_acquire_many_owned(permits)
        {
            return Ok(Some(Reservation::Live(credit)));
        }
        // The writers are running. Attach their ready readers now so they
        // can take the next free slot without waiting for a writer to close.
        if stream.can_queue(self.worker_limit) {
            return Ok(Some(Reservation::Queued));
        }
        Ok(stream.temporary.then_some(Reservation::Deferred))
    }

    pub(super) fn authorize_auto_drops(&self, cohort: &mut [Running<S>]) -> Result<()> {
        for producer in cohort {
            let id = &self.plan.stages[producer.pending.stage].node_id;
            if let Some(price) = self.plan.auto_pricing.get(id)
                && producer.pending.access.has_live_subscriber()
            {
                let assigned =
                    Arc::get_mut(&mut producer.pending.active.assignment).ok_or(Error::PlanStale)?;
                let worker = assigned.lease.worker.0.clone();
                let JobTask::Execute(work) = &mut assigned.task else { return Err(Error::PlanStale) };
                let profile = work.operation.hints.get("profile").map(String::as_str);
                let resolved = price.resolve(profile, &Map::from([(worker, (1, 1.0))]));
                work.auto_pricing = Some(resolved.clone());
                producer.pending.access.enable_auto_drop(&mut producer.pending.grant, resolved);
            }
        }
        Ok(())
    }
}

type Acquire = Pin<Box<dyn Future<Output = std::result::Result<OwnedSemaphorePermit, AcquireError>> + Send>>;

/// A job's place in the line for its permits, taken before its task starts.
/// A queued reader is admitted right after its writer. If the writer only
/// joined the line once its task ran, a small reader could take permits first
/// and wait for rows of a writer that needs those same permits.
pub(super) enum Place {
    Held(Option<OwnedSemaphorePermit>),
    Line(Acquire),
}

impl Place {
    pub(super) fn take(slots: &Arc<Semaphore>, permit: Option<OwnedSemaphorePermit>, width: u32) -> Self {
        if permit.is_some() {
            return Self::Held(permit);
        }
        // The first poll joins the first-in, first-out line. Outside a
        // task's cooperative budget it can not return before doing so.
        let mut line: Acquire = Box::pin(tokio::task::unconstrained(slots.clone().acquire_many_owned(width)));
        match line.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Ok(permit)) => Self::Held(Some(permit)),
            _ => Self::Line(line),
        }
    }

    pub(super) async fn held(self) -> Result<OwnedSemaphorePermit> {
        match self {
            Self::Held(permit) => permit.ok_or(Error::PlanStale),
            Self::Line(line) => line.await.map_err(runtime),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Two of three permits are free. The writer needs all three, its reader one.
    #[tokio::test]
    async fn a_small_reader_waits_behind_its_queued_writer() {
        let slots = Arc::new(Semaphore::new(3));
        let first = slots.clone().try_acquire_owned().unwrap();
        let writer = Place::take(&slots, None, 3);
        assert!(slots.clone().try_acquire_owned().is_err());
        let reader = Place::take(&slots, None, 1);
        assert!(matches!((&writer, &reader), (Place::Line(_), Place::Line(_))));
        drop(first);
        let held = writer.held().await.unwrap();
        assert_eq!(held.num_permits(), 3);
        drop(held);
        assert_eq!(reader.held().await.unwrap().num_permits(), 1);
    }

    fn slot(worker: &str, profile: &str) -> (ComputeSlot<()>, watch::Sender<tl_job::Heartbeat>) {
        let (pulse, heartbeat) = watch::channel(tl_job::Heartbeat {
            worker: WorkerId(worker.into()),
            region: String::new(),
            labels: Default::default(),
            abi: String::new(),
            free: Capacity::default(),
            warm_ops: Default::default(),
            warm_artifacts: Default::default(),
            peer_addr: String::new(),
            can_build_rust: false,
        });
        let execute: Endpoint<()> = Arc::new(|_, _, _, _, _| Box::pin(async { Ok(()) }));
        let profiles = Some(Map::from([(profile.to_owned(), 0)]));
        (ComputeSlot { heartbeat: Some(heartbeat), worker: worker.into(), profiles, execute }, pulse)
    }

    fn op(profile: &str) -> tl_graph::OpNode {
        let mut op = tl_graph::OpNode {
            id: Default::default(),
            kind: OpKind::Union,
            inputs: Map::new(),
            actors: vec![],
            outputs: Map::new(),
            op_hash: String::new(),
            persist: tl_graph::PersistMode::Stored,
            hints: Map::new(),
        };
        op.hints.insert("profile".into(), profile.into());
        op
    }

    // `mapped` runs on the source node and `consumed` on the consumer node.
    // A reader without its own lane must never inherit its parent's node.
    #[test]
    fn a_reader_runs_only_on_a_node_with_its_profile() {
        let (source, _a) = slot("second", "source");
        let (consumer, lost) = slot("first", "consumer");
        let slots = [source, consumer];
        let (mapped, consumed) = (op("source"), op("consumer"));
        assert!(slot_of(&slots, "second", &mapped).is_some());
        assert!(slot_of(&slots, "second", &consumed).is_none());
        assert_eq!(slot_of(&slots, "first", &consumed).map(|s| s.worker.as_str()), Some("first"));
        assert!(slot_of(&slots, "first", &mapped).is_none());
        // An op without a profile runs anywhere. A lost node runs nothing.
        let mut plain = op("source");
        plain.hints.clear();
        assert!(slots.iter().all(|s| serves(s, &plain)));
        drop(lost);
        assert!(slot_of(&slots, "first", &consumed).is_none());
    }
}
