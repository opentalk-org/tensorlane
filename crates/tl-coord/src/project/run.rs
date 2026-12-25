//! Admission and orchestration. The planner owns the continuation, the node
//! handles batches and the store validates immutable output receipts.
mod admit;
pub(super) mod budget;
pub(super) use admit::ADMISSIONS;
pub use admit::Admission;
mod calls;
mod compute;
mod failure;
mod finish;
mod finished;
mod progress;
mod selection;
mod trial;
mod value;
mod workbench;
use super::{
    build::{self, Build, Ready},
    observation::{Recording, terminal},
    schedule::{self, Schedule},
};
use crate::{ActiveJob, Outcome, RunScope};
use finished::Finished;
use selection::{Prefix, Progress};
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
pub use workbench::LocalChanges;
pub(in crate::project) use workbench::Proposed;

/// The launcher supplies the local node. It has only the assigned slots and
/// output grant, never a project, catalog or publication handle.
pub type Launch<S> = fn(&tl_core::Set<&str>) -> Result<Endpoint<S>>;
pub type Endpoint<S> = Arc<
    dyn for<'a> Fn(
            Arc<JobAssignment>,
            Arc<GitVfs>,
            &'a mut JobAccess<S>,
            watch::Receiver<bool>,
            mpsc::Sender<JobEvent>,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>
        + Send
        + Sync,
>;
pub struct ComputeSlot<S> {
    pub heartbeat: Option<watch::Receiver<tl_job::Heartbeat>>,
    pub worker: String,
    pub profiles: Option<tl_core::Map<String, u32>>,
    pub execute: Endpoint<S>,
}
impl<S> ComputeSlot<S> {
    /// The placement drops a node's heartbeat sender when it disconnects.
    fn lost(&self) -> bool {
        self.heartbeat.as_ref().is_some_and(|pulse| pulse.has_changed().is_err())
    }
}
pub(super) type Placed<S> = (Vec<ComputeSlot<S>>, Option<(build::Builder, u32)>);
pub(super) type Placement<S> = Arc<
    dyn Fn(&tl_run::Caller, &tl_core::Set<&str>, &tl_core::Set<&str>, bool) -> Result<Option<Placed<S>>>
        + Send
        + Sync,
>;

struct Admitted<S> {
    /// Recorded with the run, so that a repeat finds it.
    once: Option<tl_run::Once>,
    scope: RunScope,
    submitted_at: i64,
    options: String,
    seed: Option<String>,
    predicates: tl_store::Predicates,
    version_limits: Map<u64, tl_core::Set<usize>>,
    overrides: Map<String, tl_run::Preview>,
    plan: ExecutionPlan,
    names: Option<tl_graph::SourceMap>,
    source: Arc<GitVfs>,
    store: Store<S>,
    launch: Vec<ComputeSlot<S>>,
    peer_slots: usize,
    extra_workers: usize,
    build: Option<(build::Builder, u32)>,
    slots: Arc<Semaphore>,
    crowd: crate::Crowd,
    budget: budget::Budget,
    info: RunInfo,
    recording: Recording,
    clock: progress::Clock,
    metrics: Map<tl_graph::NodeId, TelemetrySnapshot>,
    logged: usize,
    call_history: tl_store::CallHistory,
    placements: Map<String, u64>,
    prefixes: Map<usize, Prefix>,
    deferred: Map<usize, compute::Deferred<S>>,
    worker_limit: usize,
    failures: Map<tl_graph::NodeId, tl_catalog::FailedAssignment>,
    saved: Map<tl_graph::NodeId, Box<tl_catalog::FailedAssignment>>,
    /// Assignments re-issued after their node was lost, by stage.
    replaced: Map<usize, u64>,
    streaming: super::streaming::StreamingState,
    online: super::online::OnlineState,
}

enum Completed<S> {
    Built(String, tl_run::ArtifactId, String),
    Output(Box<Finished>),
    // Retain the failed writer until the owner observes its error. Dropping
    // its channels earlier lets a reader report an interruption first and
    // records the wrong failed assignment for retry.
    Failed {
        stage: usize,
        error: Error,
        job: Arc<JobAssignment>,
        more: Option<crate::ranges::WorkCursor>,
        _writer: Box<JobAccess<S>>,
    },
}

impl<S: Send + Sync + 'static> Admitted<S>
where
    Store<S>: PublicationStore + Clone + Send + Sync + 'static,
{
    fn start(
        &mut self,
        next: Ready<schedule::Chain>,
        schedule: &mut Schedule,
        jobs: &mut JoinSet<Result<Completed<S>>>,
        stop: watch::Receiver<bool>,
    ) -> Result<()> {
        let chain = match next {
            Ready::Build(target) => {
                let worker = self.launch.first().ok_or(Error::PlanStale)?.worker.clone();
                let (launch, permits) =
                    self.build.clone().ok_or_else(|| runtime("no Rust build node joined"))?;
                let future = build::build(
                    launch,
                    self.scope.clone(),
                    self.source.clone(),
                    self.store.grant_build(&self.scope.head, &self.info.progress.run)?,
                    stop,
                    WorkerId(worker.clone()),
                    target,
                );
                let (slots, crowd) = (self.slots.clone(), self.crowd.clone());
                self.assigned(&worker, None);
                jobs.spawn(async move {
                    let _slot = crowd.wait(slots.acquire_many_owned(permits)).await.map_err(runtime)?;
                    let (entry, binary) = future.await?;
                    Ok(Completed::Built(entry, binary, worker))
                });
                return Ok(());
            }
            Ready::Execute(chain) => chain,
            Ready::Reused(..) | Ready::Loop(_) => return Err(Error::PlanStale),
        };
        self.compute(chain, schedule, jobs, stop)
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

    async fn drive(&mut self, jobs: &mut JoinSet<Result<Completed<S>>>) -> Result<()> {
        let mut cancelled = self.recording.stop.clone();
        let mut schedule = Schedule::new(&self.plan);
        schedule.recovering.extend(self.saved.keys().cloned());
        let omitted =
            self.failures.keys().try_fold(0, |n, id| schedule.omit(&self.plan, id).map(|k| n + k))?;
        self.info.progress.failed_rows =
            self.failures.values().map(tl_catalog::FailedAssignment::count).sum();
        let live = self.info.live.as_mut().ok_or(Error::PlanStale)?;
        live.pending_stages = live.pending_stages.saturating_sub(omitted);
        let mut waiting = Map::<tl_graph::NodeId, Vec<Finished>>::new();
        let mut ready = Vec::new();
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(5));
        tick.reset();
        loop {
            if *cancelled.borrow() {
                return Ok(());
            }
            while ready.is_empty()
                && jobs.len() + self.extra_workers < self.worker_limit
                && !*cancelled.borrow()
            {
                let (plan, store, run, saved) =
                    (&self.plan, &self.store, &self.info.progress.run, &self.saved);
                let reuse = |stage| value::reuse(plan, store, run, saved, stage);
                let Some(i) = schedule.next(&self.plan, self.worker_limit, &mut self.deferred, reuse)? else {
                    break;
                };
                if let Ready::Loop(stage) = i {
                    let node = self.bind_loop(stage).await?;
                    schedule.finished(&node)?;
                    schedule.sync(&self.plan);
                    if let Some(mut pending) = waiting.remove(&node) {
                        ready.append(&mut pending);
                    }
                    self.changed();
                    continue;
                }
                if let Ready::Reused(stage, proof) = i {
                    let node = self.reused(stage, *proof)?;
                    schedule.finished(&node)?;
                    schedule.sync(&self.plan);
                    if let Some(mut pending) = waiting.remove(&node) {
                        ready.append(&mut pending);
                    }
                    self.changed();
                    continue;
                }
                self.start(i, &mut schedule, jobs, cancelled.clone())?;
            }
            let mut output = if let Some(output) = ready.pop() {
                output
            } else {
                let next = tokio::select! {
                    biased;
                    _ = cancelled.wait_for(|v| *v) => return Ok(()),
                    next = jobs.join_next() => next,
                    _ = tick.tick() => { self.changed(); continue; },
                };
                let Some(result) = next else { break };
                let complete = result.map_err(runtime)??;
                let width = match &complete {
                    Completed::Built(..) => 1,
                    Completed::Failed { job, .. } => job.resources.processes,
                    Completed::Output(output) => output.active.assignment.resources.processes,
                };
                self.extra_workers -= width.saturating_sub(1) as usize;
                match complete {
                    Completed::Built(entry, binary, worker) => {
                        schedule.built(entry, binary)?;
                        self.released(&worker)?;
                        continue;
                    }
                    Completed::Failed { stage, error, job, more, _writer } => {
                        if self.replace(stage, &error, &job, &_writer) {
                            // Drop the lost grant before issuing its replacement.
                            drop(_writer);
                            self.released(&job.lease.worker.0)?;
                            schedule.resume(stage);
                            continue;
                        }
                        let call = calls::observe(&self.plan, &job, Some(&error))?;
                        self.log_failure(stage, &_writer, &call.worker)?;
                        let go_on = if _writer.holds_rows() {
                            self.held(stage, error, &_writer, &call.worker)?
                        } else {
                            self.failed(&mut schedule, stage, error, &_writer, call)?;
                            true
                        };
                        if go_on {
                            self.hold(&mut schedule, stage, more, &_writer);
                        }
                        self.released(&job.lease.worker.0)?;
                        continue;
                    }
                    Completed::Output(output) => *output,
                }
            };
            if let Some(id) = output.waiting_on(&self.plan)? {
                if let Some(worker) = output.worker.take() {
                    self.released(&worker)?;
                }
                waiting.entry(id).or_default().push(output);
                continue;
            }
            let Finished { streaming, stage, mut grant, mut active, events, worker, more, .. } = output;
            let node = self.plan.stages[stage].node_id.clone();
            let operation = &self.plan.graph.nodes[&node];
            let closed = if streaming {
                let assigned = Arc::get_mut(&mut active.assignment).ok_or(Error::PlanStale)?;
                let JobTask::Execute(work) = &mut assigned.task else { return Err(Error::PlanStale) };
                let tl_work::WorkVolume::Dynamic { blocked_by } = &work.stage.volume else {
                    return Err(Error::PlanStale);
                };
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
            // Every parent is verified by now, so the consumed roots are final.
            // A recovered scope is a continuation, never a fresh value.
            // Neither is one that kept groups of an earlier result.
            let kept = matches!(grant.replaces, Some((_, false)));
            let value =
                if kept || self.saved.contains_key(&node) { None } else { self.plan.value_key(stage)? };
            grant.sources = self.plan.collected_tables(stage);
            let mut metrics = None;
            let mut persisted = None;
            let started = tokio::time::Instant::now();
            let result = self.store.seal_job_persisted(operation, grant, value, |epoch| {
                let mut receipt: Option<UnitReceipt> = None;
                for event in events {
                    let accepted = active.accept(epoch, event)?;
                    match accepted.0.update {
                        JobUpdate::Persistence(mode) => persisted = Some(mode),
                        JobUpdate::Committed(bundle) => receipt = Some(bundle),
                        JobUpdate::Finished { metrics: result, failed_rows: 0, segments_root: None } => {
                            let policy = &self.plan.stages[stage];
                            if result.rows_cached > result.rows
                                || (result.rows_cached != 0
                                    && !policy.sql_partitions
                                    && policy.value_policy.is_none()
                                    && !kept)
                            {
                                return Err(invalid("unexpected restored row count"));
                            }
                            calls::validate_logs(&result.logs)?;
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
                if let Some((unit, execution, dependencies)) = closed {
                    receipt.unit = unit;
                    receipt.execution = execution;
                    receipt.dependencies.clone_from(dependencies);
                }
                Ok((receipt, persisted))
            })?;
            if persisted == Some(tl_graph::PersistMode::Ephemeral)
                && self.plan.graph.nodes[&node].persist == tl_graph::PersistMode::Auto
            {
                let op_hash = self.plan.graph.nodes[&node].op_hash.clone();
                self.plan.report.auto_drops.insert(node.clone(), op_hash);
                self.plan.graph.nodes.get_mut(&node).ok_or(Error::PlanStale)?.persist =
                    tl_graph::PersistMode::Ephemeral;
            }
            let metrics = metrics.ok_or(Error::PlanStale)?;
            let live = self.info.live.as_mut().ok_or(Error::PlanStale)?;
            self.clock.sealed(live, started.elapsed());
            match (result, more) {
                (tl_store::JobResult::Complete(proof, changes), None) => {
                    self.plan.complete_stage(StageCompletion {
                        stage,
                        plan_hash: self.plan.plan_hash.clone(),
                        proof: *proof,
                        changes,
                    })?;
                    live.completed_stages += 1;
                    live.pending_stages = live.pending_stages.saturating_sub(1);
                    live.ops.entry(node.0.clone()).or_default().state = tl_api::OpState::Done;
                    schedule.finished(&node)?;
                    schedule.sync(&self.plan);
                    if let Some(mut pending) = waiting.remove(&node) {
                        ready.append(&mut pending);
                    }
                }
                (tl_store::JobResult::Continue(progress), Some(cursor)) => {
                    self.prefixes.insert(stage, Prefix { cursor, progress: Progress::Sealed(progress) });
                    schedule.resume(stage);
                }
                _ => return Err(Error::PlanStale),
            }
            self.record_metrics(&node, &active.assignment, metrics)?;
            if let Some(worker) = worker {
                self.released(&worker)?;
            } else {
                self.changed();
            }
        }
        if !waiting.is_empty() || !schedule.closed() || !self.prefixes.is_empty() || !self.deferred.is_empty()
        {
            return Err(invalid("incomplete execution graph"));
        }
        Ok(())
    }
}
