//! Admission and orchestration. The planner owns the continuation, the node
//! handles batches and the store validates immutable output receipts.
mod admit;
mod compute;
mod finish;
mod selection;
use super::{
    build::{self, Build, Ready},
    observation::{Recording, terminal},
    schedule::{self, Schedule},
};
use crate::{ActiveJob, Outcome, RunScope};
use selection::Prefix;
use std::{pin::Pin, sync::Arc};
use tl_api::{RunInfo, RunState};
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_graph::{InputSpec, OpKind};
use tl_job::{Capacity, JobAssignment, JobEvent, JobTask, JobUpdate, WorkerId};
use tl_plan::{ExecutionPlan, StageCompletion};
use tl_repo::GitVfs;
use tl_store::{JobAccess, JobBase, JobGrant, PublicationStore, Store};
use tl_work::{MaskSpec, TelemetrySnapshot, UnitReceipt};
use tokio::{
    sync::{Semaphore, mpsc, watch},
    task::JoinSet,
};

/// The launcher supplies the local node. It has only the assigned slots and
/// output grant, never a project, catalog or publication handle.
pub type Launch<S> = fn(
    Arc<JobAssignment>,
    Arc<GitVfs>,
    JobAccess<S>,
    watch::Receiver<bool>,
    mpsc::Sender<JobEvent>,
) -> Pin<Box<dyn Future<Output = Result<()>> + Send>>;

struct Admitted<S> {
    scope: RunScope,
    seed: Option<String>,
    version_limits: Map<u64, tl_core::Set<usize>>,
    plan: ExecutionPlan,
    source: Arc<GitVfs>,
    store: Store<S>,
    launch: Option<Launch<S>>,
    build: Option<Build>,
    slots: Arc<Semaphore>,
    info: RunInfo,
    recording: Recording,
    metrics: Map<tl_graph::NodeId, TelemetrySnapshot>,
    prefixes: Map<usize, Prefix>,
    deferred: Map<usize, compute::Pending<S>>,
    worker_limit: usize,
    failed_assignment: Option<tl_catalog::FailedAssignment>,
}

enum Completed {
    Abandoned,
    Built(String, tl_run::ArtifactId, String),
    Output(Box<Finished>),
    Failed(usize, Error),
}
struct Finished {
    streaming: bool,
    release: Vec<tokio::sync::oneshot::Sender<()>>,
    more: Option<crate::ranges::WorkCursor>,
    stage: usize,
    grant: JobGrant,
    worker: String,
    active: ActiveJob,
    events: Vec<JobEvent>,
}

async fn receive(mut events: mpsc::Receiver<JobEvent>) -> Result<Vec<JobEvent>> {
    let mut pending = Vec::with_capacity(2);
    while let Some(event) = events.recv().await {
        if pending.len() == 2 {
            return Err(invalid("unexpected event after dense terminal"));
        }
        pending.push(event);
    }
    Ok(pending)
}

impl<S: Send + Sync + 'static> Admitted<S>
where
    Store<S>: PublicationStore + Clone + Send + Sync + 'static,
{
    fn start(
        &mut self,
        next: Ready<schedule::Chain>,
        schedule: &mut Schedule,
        jobs: &mut JoinSet<Result<Completed>>,
        stop: watch::Receiver<bool>,
    ) -> Result<()> {
        let worker = format!("local-{}", self.scope.store.0);
        let chain = match next {
            Ready::Build(target) => {
                let launch = self.build.ok_or_else(|| runtime("no Rust build node joined"))?;
                let future = build::build(
                    launch,
                    self.scope.clone(),
                    self.source.clone(),
                    self.store.grant_build(&self.scope.head, &self.info.progress.run)?,
                    stop,
                    WorkerId(worker.clone()),
                    target,
                );
                let slots = self.slots.clone();
                self.assigned(&worker);
                jobs.spawn(async move {
                    let _slot = slots.acquire_owned().await.map_err(runtime)?;
                    let (entry, binary) = future.await?;
                    Ok(Completed::Built(entry, binary, worker))
                });
                return Ok(());
            }
            Ready::Execute(chain) => chain,
        };
        self.compute(chain, worker, schedule, jobs, stop)
    }

    fn assigned(&mut self, worker: &str) {
        *self.info.workers.entry(worker.to_owned()).or_default() += 1;
        self.info.leases += 1;
        self.changed();
    }

    fn released(&mut self, worker: &str) -> Result<()> {
        let active = self.info.workers.get_mut(worker).ok_or(Error::PlanStale)?;
        *active -= 1;
        if *active == 0 {
            self.info.workers.remove(worker);
        }
        self.changed();
        Ok(())
    }

    fn changed(&mut self) {
        self.info.progress.sequence += 1;
        self.recording.notify(&self.info);
    }

    async fn execute(&mut self) -> Result<()> {
        self.info.progress.state = RunState::Running;
        let mut jobs = JoinSet::new();
        let result = self.drive(&mut jobs).await;
        // Dropping a JoinSet only requests cancellation. Wait until local
        // uploads and their grants have actually dropped before publishing.
        if !jobs.is_empty() {
            jobs.shutdown().await;
        }
        result
    }

    async fn drive(&mut self, jobs: &mut JoinSet<Result<Completed>>) -> Result<()> {
        let mut cancelled = self.recording.stop.clone();
        let mut schedule = Schedule::new(&self.plan);
        loop {
            while jobs.len() < self.worker_limit && !*cancelled.borrow() {
                let slots = self.slots.available_permits().min(self.worker_limit - jobs.len());
                let Some(i) = schedule.next(&self.plan, slots, self.deferred.keys().copied())? else { break };
                self.start(i, &mut schedule, jobs, cancelled.clone())?;
            }
            let next = tokio::select! {
                biased;
                _ = cancelled.wait_for(|v| *v) => return Ok(()),
                next = jobs.join_next() => next,
            };
            let Some(result) = next else { break };
            let Finished { streaming, release, stage, mut grant, mut active, events, worker, more } =
                match result.map_err(runtime)?? {
                    Completed::Built(entry, binary, worker) => {
                        schedule.built(entry, binary)?;
                        self.released(&worker)?;
                        continue;
                    }
                    Completed::Abandoned => continue,
                    Completed::Failed(stage, error) => {
                        let assignment = &self.plan.stages[stage];
                        if matches!(assignment.mask, MaskSpec::None) {
                            let id = &assignment.node_id;
                            self.failed_assignment = Some(tl_catalog::FailedAssignment {
                                node: id.clone(),
                                operation: self.plan.graph.nodes[id].op_hash.clone(),
                                dependencies: self.plan.resolved.nodes[id].snapshot_hash.clone(),
                            });
                        }
                        return Err(error);
                    }
                    Completed::Output(output) => *output,
                };
            let node = self.plan.stages[stage].node_id.clone();
            let operation = &self.plan.graph.nodes[&node];
            let closed = if streaming {
                let assigned = Arc::get_mut(&mut active.assignment).ok_or(Error::PlanStale)?;
                let JobTask::Execute(work) = &mut assigned.task else { return Err(Error::PlanStale) };
                let tl_work::WorkVolume::Dynamic { blocked_by } = &work.stage.volume else {
                    return Err(Error::PlanStale);
                };
                if !blocked_by.iter().all(|id| {
                    matches!(self.plan.resolved.nodes[id].state, tl_catalog::NodePlanState::Completed)
                }) {
                    return Err(Error::PlanStale);
                }
                // Only verified parents can close the child's provisional scope.
                let dependencies = &self.plan.resolved.nodes[&node].snapshot_hash;
                let mut resolved = self.plan.assignment_stage(stage)?;
                let (unit, execution) = schedule::identity(operation, &mut resolved, dependencies, false)?;
                let open = work.units.first().ok_or(Error::PlanStale)?;
                grant.bind_parents(blocked_by, dependencies, open, &unit)?;
                work.stage.volume = resolved.volume;
                Some((unit, execution, dependencies))
            } else {
                None
            };
            let mut metrics = None;
            let result = self.store.seal_job(operation, grant, |epoch| {
                let mut receipt: Option<UnitReceipt> = None;
                for event in events {
                    let accepted = active.accept(epoch, event)?;
                    match accepted.0.update {
                        JobUpdate::Committed(bundle) => receipt = Some(bundle),
                        JobUpdate::Finished { metrics: result, failed_rows: 0, segments_root: None } => {
                            metrics = Some(result)
                        }
                        JobUpdate::Failed(e) => return Err(e),
                        _ => return Err(invalid("unexpected event for dense output")),
                    }
                }
                let mut receipt = receipt.ok_or_else(|| invalid("missing output receipt"))?;
                let count = metrics.as_ref().ok_or_else(|| invalid("missing job terminal"))?.rows;
                if receipt.ports.values().try_fold(0u64, |n, p| n.checked_add(p.rows)) != Some(count) {
                    return Err(invalid("reported row count differs from the accepted output"));
                }
                // Keep the worker's lease identity through event validation.
                // Only an accepted bundle can take the closed domain identity.
                if let Some((unit, execution, dependencies)) = closed {
                    receipt.unit = unit;
                    receipt.execution = execution;
                    receipt.dependencies.clone_from(dependencies);
                }
                Ok(receipt)
            })?;
            let metrics = metrics.ok_or(Error::PlanStale)?;
            match (result, more) {
                (tl_store::JobResult::Complete(proof, changes), None) => {
                    self.plan.complete_stage(StageCompletion {
                        stage,
                        plan_hash: self.plan.plan_hash.clone(),
                        proof: *proof,
                        changes,
                    })?;
                    schedule.finished(&node)?;
                    for tx in release {
                        let _ = tx.send(());
                    }
                }
                (tl_store::JobResult::Continue(progress), Some(cursor)) => {
                    self.prefixes.insert(stage, Prefix { cursor, progress });
                    schedule.resume(stage);
                }
                _ => return Err(Error::PlanStale),
            }
            self.info.progress.completed_rows += metrics.rows;
            let stats = self.metrics.entry(node).or_default();
            stats.rows += metrics.rows;
            stats.worker_s += metrics.worker_s;
            stats.bytes += metrics.bytes;
            stats.usd += metrics.usd;
            self.released(&worker)?;
        }
        if !schedule.closed() || !self.prefixes.is_empty() || !self.deferred.is_empty() {
            return Err(invalid("incomplete execution graph"));
        }
        Ok(())
    }
}
