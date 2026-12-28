//! Reserve capacity for each group before opening its streams. The producer
//! and consumer run independently, but only a verified parent can release
//! the child's terminal for acceptance.
mod placement;
use super::*;
use tl_job::Lease;
use tl_work::{StageWork, WorkVolume};
use tokio::sync::OwnedSemaphorePermit;

async fn receive(mut events: mpsc::Receiver<JobEvent>) -> Result<Vec<JobEvent>> {
    let mut pending = Vec::with_capacity(3);
    while let Some(event) = events.recv().await {
        if pending.len() == 3 {
            return Err(invalid("unexpected event after dense terminal"));
        }
        pending.push(event);
    }
    Ok(pending)
}

enum Reservation {
    Live(OwnedSemaphorePermit),
    Queued,
    Deferred,
}

struct Running<S> {
    pending: Pending<S>,
    permit: Option<OwnedSemaphorePermit>,
}

impl<S> Running<S> {
    fn upstream(&self) -> (tl_graph::NodeId, Lease) {
        let job = &self.pending.active.assignment;
        let JobTask::Execute(work) = &job.task else { unreachable!() };
        (work.operation.id.clone(), job.lease.clone())
    }
}

type Inputs = (Map<tl_graph::NodeId, Lease>, JobBase<'static>);

pub(super) enum Deferred<S> {
    // A sibling writer already owns its attached readers.
    Producer(Box<Pending<S>>),
    // A reader may still be absorbed when its parent closes. Attaching
    // input queues must never issue an outstanding write for a cache hit.
    Reader { work: Box<StageWork>, inputs: Inputs },
}

pub(super) struct Pending<S> {
    streaming: bool,
    active: ActiveJob,
    grant: JobGrant,
    access: JobAccess<S>,
    stage: usize,
    more: Option<crate::ranges::WorkCursor>,
}

impl<S: Send + Sync + 'static> Admitted<S>
where
    Store<S>: PublicationStore + Clone + Send + Sync + 'static,
{
    fn prepare_job(
        &self,
        worker: &str,
        stage: usize,
        mut page: selection::Page,
        binaries: Option<Map<String, tl_run::ArtifactId>>,
        upstream: Option<Inputs>,
        workers: usize,
    ) -> Result<Pending<S>> {
        // Reserve a second CPU for page-parallel SQL on complete inputs.
        // A live successor has one slot already reserved by its parent.
        // Never block a provisional chain waiting for additional slots.
        let op = &self.plan.graph.nodes[&page.stage.node_id];
        self.bind_provenance(op, &mut page.stage)?;
        let streaming = upstream.is_some();
        let workers = if matches!(op.kind, OpKind::Sql(_)) && !matches!(page.stage.mask, MaskSpec::None) {
            1
        } else {
            workers
        };
        let mut resources = Capacity::for_stage(op, self.budget.node(), workers)?;
        // A worker profile with GPUs reserves them unless `gpus` is tuned.
        if !op.hints.contains_key("gpus") {
            resources.gpu_millis = self.gpus(worker, op)?.saturating_mul(1000);
        }

        let active = schedule::assign(
            &self.plan,
            &self.scope,
            page.stage,
            (WorkerId(worker.into()), 1 + self.replaced.get(&stage).copied().unwrap_or_default()),
            resources,
            binaries.unwrap_or_default(),
            upstream.as_ref().map(|(lease, _)| lease),
        )?;
        let job = active.assignment.clone();
        let JobTask::Execute(work) = &job.task else { return Err(Error::PlanStale) };
        let op = &work.operation;
        let input = |slot: &str| {
            let input = op.inputs.get(slot)?;
            self.plan.resolved.nodes.get(&input.node)?.tables.get(input.port.as_deref().unwrap_or(""))
        };
        // Rows of other inputs, which came out different this time, are of no use.
        let saved = self.saved.get(&op.id).filter(|saved| saved.dependencies == work.dependencies);
        let base = match (&op.kind, &work.stage.mask) {
            (_, MaskSpec::None)
                if op.actors.is_empty()
                    && (op.one_row_scope() || op.stream_driver() == Some("row"))
                    && matches!(self.plan.stages[stage].mask, MaskSpec::PushdownSql(_)) =>
            {
                let prior = self.plan.reuse.get(&op.id).filter(|p| p.dependencies == work.dependencies);
                // A forced full replacement preserves the same undo base
                // whether the parent is streamed or read from storage.
                match upstream {
                    Some((_, JobBase::Peer(peer, None))) => Some(JobBase::Peer(peer, prior)),
                    None => prior.map(|p| JobBase::Refresh(p, &[], &self.predicates)),
                    _ => return Err(Error::PlanStale),
                }
            }
            (_, MaskSpec::None) if op.inputs.keys().any(|slot| tl_graph::is_actor_slot(slot)) => {
                Some(placement::actor_base(work, upstream)?)
            }
            _ if upstream.is_some() => upstream.map(|(_, base)| base),
            (OpKind::Input(InputSpec::Inline(_)), MaskSpec::None) => {
                self.plan.resolved.nodes[&op.id].tables[""].root.clone().map(JobBase::Literal)
            }

            (_, MaskSpec::PushdownSql(actions)) => Some(JobBase::Refresh(
                self.plan.reuse.get(&op.id).ok_or(Error::PlanStale)?,
                actions,
                &self.predicates,
            )),
            (_, MaskSpec::Changes(_)) => Some(JobBase::Selected(
                page.step.ok_or(Error::PlanStale)?,
                self.plan.reuse.get(&op.id).ok_or(Error::PlanStale)?,
            )),
            _ => None,
        };
        let base = match saved.and_then(|saved| saved.part(&work.stage.mask)) {
            Some(_) if streaming => return Err(Error::PlanStale),
            // The rows complete the same edit or refresh of the same result.
            Some(saved) => {
                let base = base.filter(|b| matches!(b, JobBase::Selected(..) | JobBase::Refresh(..)));
                Some(JobBase::Recover(saved, base.map(Box::new)))
            }
            None => base,
        };
        let (mut grant, mut access) = self.store.grant_job(
            &self.scope.head,
            &self.info.progress.run,
            op,
            work.units.first().ok_or(Error::PlanStale)?,
            input,
            base,
        )?;
        grant.replaces = self.plan.replaces(stage);
        access.pin_disk_inputs(op, |id| self.plan.graph.nodes.get(id).map(|n| n.persist));

        if !streaming && saved.is_none() {
            self.keep_scopes(stage, op, &mut grant, &mut access)?;
        }
        Ok(Pending { active, grant, access, stage, more: page.more, streaming })
    }

    pub(super) fn compute(
        &mut self,
        chain: schedule::Chain,
        schedule: &mut Schedule,
        jobs: &mut JoinSet<Result<Completed<S>>>,
        stop: watch::Receiver<bool>,
    ) -> Result<()> {
        let id = &self.plan.stages[chain.stage].node_id;
        // A deferred producer was prepared for one node. Launch it there.
        let slot = match self.deferred.get(&chain.stage) {
            Some(Deferred::Producer(job)) => {
                let node = &job.active.assignment.lease.worker.0;
                placement::slot_of(&self.launch, node, &self.plan.graph.nodes[id]).ok_or(Error::PlanStale)?
            }
            _ => self.choose(id)?,
        };
        let worker = slot.worker.clone();
        let launch = slot.execute.clone();
        let schedule::Chain { stage, mut binaries, streams } = chain;
        let pending = self.take_job(
            &worker,
            stage,
            binaries.remove(&stage),
            if streams.is_empty() {
                schedule
                    .parallelism(self.worker_limit.saturating_sub(jobs.len() + self.extra_workers))
                    .min(self.width(&worker))
            } else {
                1
            },
        )?;
        let width = self.budget.permits(&pending.active.assignment.resources)?;
        let permit = self.slots.clone().try_acquire_many_owned(width).ok();
        let root = Running { pending, permit };
        // Build every selected subscription before spawning a job. Workers
        // cannot observe a partial set of readers if a later grant fails.
        let mut selected = Map::from([(stage, root)]);
        let mut lanes = Map::new();
        for mut stream in streams {
            let running = |i: &usize| selected.get(i).is_some_and(|job| job.pending.more.is_none());
            if !stream.parents.iter().all(running) && !stream.narrow(&self.plan, running) {
                continue;
            }
            let active = jobs.len() + self.extra_workers + selected.len();
            let reservation = if schedule.can_claim(&stream) {
                self.reserve(&stream, &selected[&stream.parents[0]], active, &worker, &mut lanes)?
            } else {
                stream.temporary.then_some(Reservation::Deferred)
            };
            let Some(reservation) = reservation else { continue };
            let mut cohort = stream
                .parents
                .iter()
                .map(|i| selected.remove(i).ok_or(Error::PlanStale))
                .collect::<Result<Vec<_>>>()?;
            let mut successors = Vec::new();
            let queued = matches!(reservation, Reservation::Queued);
            let mut reserved = match reservation {
                Reservation::Live(permit) => {
                    schedule.claim(&self.plan, &stream);
                    Some(permit)
                }
                Reservation::Queued => {
                    schedule.claim(&self.plan, &stream);
                    None
                }
                Reservation::Deferred => None,
            };
            for i in stream.siblings {
                let host = self.host(&worker, &self.plan.stages[i].node_id)?;
                let pending = self.take_job(&host, i, binaries.remove(&i), 1)?;
                let width = self.budget.permits(&pending.active.assignment.resources)? as usize;
                let permit = reserved.as_mut().map(|r| r.split(width).ok_or(Error::PlanStale)).transpose()?;
                cohort.push(Running { pending, permit });
            }
            let children = stream
                .consumers
                .values()
                .map(|work| &self.plan.graph.nodes[&work.node_id])
                .collect::<Vec<_>>();
            let mut sources = cohort
                .iter_mut()
                .map(|job| (&mut job.pending.access, &job.pending.grant))
                .collect::<Vec<_>>();
            let buffered = reserved.is_none() || stream.eager.len() < children.len();
            let expected_children = children.len();
            let bases = JobAccess::subscribe(&mut sources, &children, buffered)?;
            for ((stage, mut work), mut base) in stream.consumers.into_iter().zip(bases) {
                let WorkVolume::Dynamic { blocked_by } = &mut work.volume else {
                    return Err(Error::PlanStale);
                };
                // Without a reserved lane a reader runs beside its parent. If
                // that node lacks its profile, it waits for a compatible slot.
                let fresh = stream.eager.contains(&stage)
                    && (lanes.contains_key(&stage)
                        || placement::slot_of(&self.launch, &worker, &self.plan.graph.nodes[&work.node_id])
                            .is_some());
                if lanes.contains_key(&stage) {
                    base.live_pipe()?;
                }
                let mut leases = Map::new();
                for running in &cohort {
                    let parent = &self.plan.stages[running.pending.stage].node_id;
                    if blocked_by.binary_search(parent).is_err() {
                        continue;
                    }
                    let (id, lease) = running.upstream();
                    leases.insert(id, lease);
                }
                if let Some(earlier) = self.deferred.remove(&stage) {
                    let Deferred::Reader { inputs: (prior, source), .. } = earlier else {
                        return Err(Error::PlanStale);
                    };
                    base = source.merge_peers(base)?;
                    leases.extend(prior);
                    *blocked_by = leases.keys().cloned().collect();
                }
                let inputs = (leases, base);
                if reserved.is_none() || !fresh {
                    if queued && fresh {
                        schedule.resume(stage);
                    } else {
                        schedule.attach(stage, blocked_by.iter().cloned());
                    }
                    let child = Deferred::Reader { work: Box::new(work), inputs };
                    if self.deferred.insert(stage, child).is_some() {
                        return Err(Error::PlanStale);
                    }
                    continue;
                }
                let pending = self.prepare_job(
                    lanes.get(&stage).map_or(worker.as_str(), |(id, _)| id.as_str()),
                    stage,
                    selection::Page { stage: work, step: None, more: None },
                    binaries.remove(&stage),
                    Some(inputs),
                    1,
                )?;
                let width = self.budget.permits(&pending.active.assignment.resources)? as usize;
                let permit = reserved.as_mut().map(|r| r.split(width).ok_or(Error::PlanStale)).transpose()?;
                successors.push(Running { pending, permit });
            }
            if reserved.is_some() && !buffered && successors.len() == expected_children {
                self.authorize_auto_drops(&mut cohort)?;
            }
            if reserved.is_none() {
                for next in cohort.drain(stream.parents.len()..) {
                    let stage = next.pending.stage;
                    let job = Deferred::Producer(Box::new(next.pending));
                    if self.deferred.insert(stage, job).is_some() {
                        return Err(Error::PlanStale);
                    }
                }
            }
            for running in cohort.into_iter().chain(successors) {
                if selected.insert(running.pending.stage, running).is_some() {
                    return Err(Error::PlanStale);
                }
            }
        }
        for running in selected.into_values() {
            let (name, launch) = match lanes.remove(&running.pending.stage) {
                Some(lane) => lane,
                None => self.launcher(&running.pending, (&worker, &launch))?,
            };
            let source = self.source.clone();
            let width = running.pending.active.assignment.resources.processes;
            self.extra_workers += width.saturating_sub(1) as usize;
            let permits = self.budget.permits(&running.pending.active.assignment.resources)?;
            self.assigned(&name, Some(running.pending.stage));
            let cancel = stop.clone();
            let Running { pending, permit } = running;
            let place = placement::Place::take(&self.slots, permit, permits);
            let crowd = self.crowd.clone();
            jobs.spawn(async move {
                let Pending { active, grant, mut access, stage, more, streaming } = pending;
                let held = crowd.wait(place.held()).await?;
                let (events, rx) = mpsc::channel(4);
                let dispatch = launch(active.assignment.clone(), source, &mut access, cancel, events);
                let result = tokio::try_join!(dispatch, receive(rx));
                let events = match result {
                    Ok(((), events)) => events,
                    Err(error) => {
                        return Ok(Completed::Failed {
                            stage,
                            error,
                            job: active.assignment,
                            more,
                            _writer: Box::new(access),
                        });
                    }
                };
                drop(access);
                drop(held);
                Ok(Completed::Output(Box::new(Finished {
                    stage,
                    grant,
                    worker: Some(name),
                    active,
                    events,
                    more,
                    checked: 0,
                    streaming,
                })))
            });
        }
        Ok(())
    }

    fn take_job(
        &mut self,
        worker: &str,
        stage: usize,
        binaries: Option<Map<String, tl_run::ArtifactId>>,
        workers: usize,
    ) -> Result<Pending<S>> {
        if let Some(next) = self.deferred.remove(&stage) {
            return match next {
                Deferred::Producer(job) => Ok(*job),
                Deferred::Reader { work, inputs } => {
                    let page = selection::Page { stage: *work, step: None, more: None };
                    self.prepare_job(worker, stage, page, binaries, Some(inputs), 1)
                }
            };
        }
        let prefix = self.prefixes.remove(&stage);
        let failed = self.saved.get(&self.plan.stages[stage].node_id).map(|saved| &**saved);
        let from = (failed, self.info.progress.run.as_str());
        let page = selection::next(&self.plan, &self.store, stage, prefix, from)?;
        self.prepare_job(worker, stage, page, binaries, None, workers)
    }
}
