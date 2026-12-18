//! Reserve capacity for each group before opening its streams. The producer
//! and consumer run independently, but only a verified parent can release
//! the child's terminal for acceptance.
use super::*;
use tl_job::Lease;
use tokio::sync::{OwnedSemaphorePermit, oneshot};

enum Reservation {
    Live(OwnedSemaphorePermit),
    Deferred,
}

struct Running<S> {
    pending: Pending<S>,
    permit: Option<OwnedSemaphorePermit>,
    predecessors: Vec<oneshot::Receiver<()>>,
    release: Vec<oneshot::Sender<()>>,
}

impl<S> Running<S> {
    fn upstream(&self) -> (tl_graph::NodeId, Lease) {
        let job = &self.pending.active.assignment;
        let JobTask::Execute(work) = &job.task else { unreachable!() };
        (work.operation.id.clone(), job.lease.clone())
    }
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
        page: selection::Page,
        binaries: Option<Map<String, tl_run::ArtifactId>>,
        upstream: Option<(Map<tl_graph::NodeId, Lease>, JobBase<'static>)>,
    ) -> Result<Pending<S>> {
        // Reserve a second CPU for page-parallel SQL on complete inputs.
        // A live successor has one slot already reserved by its parent.
        // Never block a provisional chain waiting for additional slots.
        let op = &self.plan.graph.nodes[&page.stage.node_id];
        let streaming = upstream.is_some();
        let parallel =
            !streaming && matches!(op.kind, OpKind::Sql(_)) && matches!(page.stage.mask, MaskSpec::None);
        let resources = Capacity {
            cpu_millis: if parallel { 2000 } else { 1000 },
            ram_bytes: 512 << 20,
            disk_bytes: 512 << 20,
            gpus: 0,
        };

        let active = schedule::assign(
            &self.plan,
            &self.scope,
            page.stage,
            WorkerId(worker.into()),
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
        let base = match (&op.kind, &work.stage.mask) {
            _ if upstream.is_some() => upstream.map(|(_, base)| base),
            (_, MaskSpec::None) if op.actor_parent().is_some() => {
                let Some(tl_job::JobInput::Actor { execution }) = work.inputs.get(tl_graph::ACTOR_STATE)
                else {
                    return Err(Error::PlanStale);
                };
                Some(JobBase::Actor(execution))
            }
            (OpKind::Input(InputSpec::Inline(_)), _) => {
                self.plan.resolved.nodes[&op.id].tables[""].root.clone().map(JobBase::Literal)
            }

            (_, MaskSpec::PushdownSql(actions)) => {
                Some(JobBase::Refresh(self.plan.reuse.get(&op.id).ok_or(Error::PlanStale)?, actions))
            }
            (OpKind::Compute { shape: tl_graph::ComputeShape::Map1To1, .. }, MaskSpec::None)
                if op.outputs.len() == 1
                    && op.outputs.contains_key("")
                    && matches!(self.plan.stages[stage].mask, MaskSpec::PushdownSql(_)) =>
            {
                self.plan
                    .reuse
                    .get(&op.id)
                    .filter(|p| p.dependencies == work.dependencies && p.ports[""].blocks <= 1)
                    .map(|p| JobBase::Refresh(p, &[]))
            }
            (_, MaskSpec::Changes(_)) => Some(JobBase::Selected(
                page.step.ok_or(Error::PlanStale)?,
                self.plan.reuse.get(&op.id).ok_or(Error::PlanStale)?,
            )),
            _ => None,
        };
        let (grant, access) = self.store.grant_job(
            &self.scope.head,
            &self.info.progress.run,
            op,
            work.units.first().ok_or(Error::PlanStale)?,
            input,
            base,
        )?;

        Ok(Pending { active, grant, access, stage, more: page.more, streaming })
    }

    fn reserve(
        &self,
        stream: &schedule::Stream,
        current: &Running<S>,
        active: usize,
    ) -> Result<Option<Reservation>> {
        let needed = stream.needed();
        if current.permit.is_some()
            && active + needed <= self.worker_limit
            && let Ok(credit) =
                self.slots.clone().try_acquire_many_owned(u32::try_from(needed).map_err(runtime)?)
        {
            return Ok(Some(Reservation::Live(credit)));
        }
        Ok(stream.temporary.then_some(Reservation::Deferred))
    }

    pub(super) fn compute(
        &mut self,
        chain: schedule::Chain,
        worker: String,
        schedule: &mut Schedule,
        jobs: &mut JoinSet<Result<Completed>>,
        stop: watch::Receiver<bool>,
    ) -> Result<()> {
        let schedule::Chain { stage, mut binaries, streams } = chain;
        let pending = self.take_job(&worker, stage, binaries.remove(&stage))?;
        let launch = self.launch.ok_or_else(|| runtime("no execution node joined"))?;
        let width = pending.active.assignment.resources.cpu_millis / 1000;
        let permit = self.slots.clone().try_acquire_many_owned(width).ok();
        let root = Running { pending, permit, predecessors: Vec::new(), release: Vec::new() };
        // Build every selected subscription before spawning a job. Workers
        // cannot observe a partial set of readers if a later grant fails.
        let mut selected = Map::from([(stage, root)]);
        for stream in streams {
            if stream.parents.iter().any(|i| selected.get(i).is_none_or(|j| j.pending.more.is_some()))
                || stream.consumers.iter().any(|(i, _)| self.deferred.contains_key(i))
            {
                continue;
            }
            let active = jobs.len() + selected.len();
            let Some(reservation) = self.reserve(&stream, &selected[&stream.parents[0]], active)? else {
                continue;
            };
            let mut cohort = stream
                .parents
                .iter()
                .map(|i| selected.remove(i).ok_or(Error::PlanStale))
                .collect::<Result<Vec<_>>>()?;
            let mut successors = Vec::new();
            let mut reserved = match reservation {
                Reservation::Live(permit) => {
                    schedule.claim(&stream);
                    Some(permit)
                }
                Reservation::Deferred => None,
            };
            for i in stream.siblings {
                let pending = self.take_job(&worker, i, binaries.remove(&i))?;
                cohort.push(Running {
                    pending,
                    permit: reserved.as_mut().map(|r| r.split(1).ok_or(Error::PlanStale)).transpose()?,
                    predecessors: Vec::new(),
                    release: Vec::new(),
                });
            }
            let children = stream
                .consumers
                .iter()
                .map(|(_, work)| &self.plan.graph.nodes[&work.node_id])
                .collect::<Vec<_>>();
            let mut sources = cohort
                .iter_mut()
                .map(|job| (&mut job.pending.access, &job.pending.grant))
                .collect::<Vec<_>>();
            let bases = JobAccess::subscribe(&mut sources, &children, reserved.is_none())?;
            for ((stage, work), base) in stream.consumers.into_iter().zip(bases) {
                let leases = cohort.iter().map(Running::upstream).collect();
                let pending = self.prepare_job(
                    &worker,
                    stage,
                    selection::Page { stage: work, step: None, more: None },
                    binaries.remove(&stage),
                    Some((leases, base)),
                )?;
                let permit = reserved.as_mut().map(|r| r.split(1).ok_or(Error::PlanStale)).transpose()?;
                successors.push(Running {
                    pending,
                    permit,
                    predecessors: Vec::with_capacity(cohort.len()),
                    release: Vec::new(),
                });
            }
            if reserved.is_none() {
                // Prepared children become ready after the last verified seal.
                for next in cohort.drain(stream.parents.len()..).chain(successors.drain(..)) {
                    if self.deferred.insert(next.pending.stage, next.pending).is_some() {
                        return Err(Error::PlanStale);
                    }
                }
            }
            for running in &mut cohort {
                running.release = successors
                    .iter_mut()
                    .map(|next| {
                        let (tx, rx) = oneshot::channel();
                        next.predecessors.push(rx);
                        tx
                    })
                    .collect();
            }
            for running in cohort.into_iter().chain(successors) {
                if selected.insert(running.pending.stage, running).is_some() {
                    return Err(Error::PlanStale);
                }
            }
        }
        for running in selected.into_values() {
            let source = self.source.clone();
            let slots = self.slots.clone();
            self.assigned(&worker);
            let name = worker.clone();
            let cancel = stop.clone();
            jobs.spawn(async move {
                let Running { pending, permit, predecessors, release } = running;
                let Pending { active, grant, access, stage, more, streaming } = pending;
                let held = match permit {
                    Some(permit) => permit,
                    None => slots
                        .acquire_many_owned(active.assignment.resources.cpu_millis / 1000)
                        .await
                        .map_err(runtime)?,
                };
                let (events, rx) = mpsc::channel(4);
                let dispatch = launch(active.assignment.clone(), source, access, cancel, events);
                let events = match tokio::try_join!(dispatch, receive(rx)) {
                    Ok(((), events)) => events,
                    Err(error) => return Ok(Completed::Failed(stage, error)),
                };
                drop(held);
                for wait in predecessors {
                    if wait.await.is_err() {
                        // The producer reports the original failure. A
                        // provisional child cannot mask it or publish.
                        return Ok(Completed::Abandoned);
                    }
                }
                Ok(Completed::Output(Box::new(Finished {
                    stage,
                    grant,
                    worker: name,
                    active,
                    events,
                    more,
                    release,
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
    ) -> Result<Pending<S>> {
        if let Some(job) = self.deferred.remove(&stage) {
            return Ok(job);
        }
        let page = selection::next(&self.plan, &self.store, stage, self.prefixes.remove(&stage))?;
        self.prepare_job(worker, stage, page, binaries, None)
    }
}
