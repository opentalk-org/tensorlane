use crate::{
    AcceptedEvent, ActiveJob, Coordinator, Decision, Dispatch, GcResult, PlanSummary, RunRequest, RunScope,
    Scheduler, StartedRun,
};
use arrow_array::RecordBatch;
use futures_core::Stream;
use std::sync::Arc;
use tl_catalog::{Catalog, CatalogView, Head, PlanningBase, Query};
use tl_core::{Error, Result, invalid};
use tl_job::{Capacity, JobAssignment, JobEvent, JobId, JobTask, JobUpdate, Lease, WorkerId};
use tl_plan::{ExecutionPlan, PlanRequest};
use tl_run::{Caller, GcPlan, GitRevision, LiveObjectGraph, Reclaimed, StoreId};

impl<C: Catalog, D: Dispatch> Coordinator<C, D> {
    pub fn new(store: StoreId, catalog: C, workers: D) -> Self {
        Self { store, catalog, workers: Arc::new(workers) }
    }

    pub fn store(&self) -> &StoreId {
        &self.store
    }

    fn check_store(&self, caller: &Caller, provider: &StoreId) -> Result<()> {
        if caller.store != self.store || provider != &self.store {
            return Err(Error::PermissionDenied("wrong store".into()));
        }
        Ok(())
    }

    /// The host binds a reader and the authorized catalog views. No SQL
    /// session or stream contents are retained by the coordinator.
    pub async fn query<B>(
        &self,
        caller: &Caller,
        provider: &StoreId,
        query: Query,
        views: &[CatalogView<'_>],
        run: impl AsyncFnOnce(Query, &[CatalogView<'_>]) -> Result<B>,
    ) -> Result<B>
    where
        B: Stream<Item = Result<RecordBatch>> + Send,
    {
        self.check_store(caller, provider)?;
        if views.iter().any(|view| view.store != &self.store) {
            return Err(Error::PermissionDenied("query view outside authorized store".into()));
        }
        run(query, views).await
    }

    /// Only the host holds storage capabilities. The decision sees only
    /// logical inventory. Dry runs stop before requesting exclusive access.
    pub async fn collect(
        &self,
        caller: &Caller,
        provider: &StoreId,
        dry_run: bool,
        inventory: impl AsyncFnOnce() -> Result<LiveObjectGraph>,
        decide: impl FnOnce(&LiveObjectGraph) -> Result<GcPlan>,
        apply: impl AsyncFnOnce(GcPlan) -> Result<Reclaimed>,
    ) -> Result<GcResult> {
        self.check_store(caller, provider)?;
        let graph = inventory().await?;
        let plan = decide(&graph)?;
        if plan.expected_epoch != graph.epoch {
            return Err(invalid("retention decision has a different inventory epoch"));
        }
        if dry_run {
            return Ok(GcResult::Preview(plan));
        }
        apply(plan).await.map(GcResult::Applied)
    }

    /// The only path from a compiled request to a plan, for both commands.
    async fn prepare(
        &self,
        caller: &Caller,
        request: &PlanRequest,
    ) -> Result<(ExecutionPlan, Head, PlanningBase)> {
        self.check_store(caller, self.catalog.store())?;
        let branch = request
            .branch
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| invalid("resolve the project branch before planning"))?;
        let retry = request.retry.as_ref().map(|r| &r.run_id);
        let base = self.catalog.base(branch, request.from_ref.as_deref(), retry).await?;
        let (keys, spec) = tl_plan::derive_keys(request, &base.snapshot())?;
        let (probe, inputs) = self.catalog.probe(&base, &spec).await?;
        let plan = tl_plan::finalize_plan(keys, &probe, &inputs, &base.pricing)?;
        let head =
            Head { branch: branch.into(), expected: base.destination.clone(), eviction_epoch: probe.epoch };
        Ok((plan, head, base))
    }

    pub async fn plan(&self, caller: &Caller, request: &PlanRequest) -> Result<PlanSummary> {
        let (plan, _, _) = self.prepare(caller, request).await?;
        Ok(plan.into())
    }

    /// Start directly from the captured run. No client-side plan round trip.
    /// No lease is issued if planning fails or the expected hash has drifted.
    pub async fn start_run<S: Scheduler>(
        &self,
        caller: &Caller,
        request: RunRequest,
        created_at_s: u64,
    ) -> Result<(StartedRun<S, D>, Vec<Decision>)> {
        if request.source.run_id.is_empty() {
            return Err(invalid("missing run identity"));
        }
        GitRevision::parse(&request.source.git_sha)?;
        let (plan, head, base) = self.prepare(caller, &request.plan).await?;
        let scope = RunScope { store: self.store.clone(), head, source: request.source, created_at_s };
        let (scheduler, decisions) = S::start(plan, &scope)?;
        let run = StartedRun { scope, base, scheduler, workers: Arc::clone(&self.workers) };
        Ok((run, decisions))
    }
}

impl<S, D: Dispatch> StartedRun<S, D> {
    pub fn scope(&self) -> &RunScope {
        &self.scope
    }

    /// Complete on admission. Job completion arrives independently as a fact.
    pub async fn dispatch(&self, job: JobAssignment) -> Result<()> {
        self.scope.check_assignment(&job)?;
        self.workers.assign(job).await
    }

    pub async fn cancel(&self, lease: &Lease) -> Result<()> {
        self.scope.check_lease(lease)?;
        self.workers.cancel(lease).await
    }
}

impl From<ExecutionPlan> for PlanSummary {
    fn from(plan: ExecutionPlan) -> Self {
        Self {
            plan_hash: plan.plan_hash,
            report: plan.report,
            states: plan.resolved.nodes.into_iter().map(|(id, n)| (id, n.state)).collect(),
            volumes: plan
                .stages
                .into_iter()
                .filter(|s| !matches!(s.work, tl_work::WorkKind::Actor(_)))
                .map(|s| (s.node_id, s.volume))
                .collect(),
        }
    }
}

impl RunScope {
    pub fn assign(
        &self,
        job: JobId,
        worker: WorkerId,
        generation: u64,
        resources: Capacity,
        task: JobTask,
    ) -> Result<JobAssignment> {
        let lease = Lease {
            store: self.store.clone(),
            run: self.source.run_id.clone(),
            job,
            worker,
            generation,
            eviction_epoch: self.head.eviction_epoch,
        };
        JobAssignment::for_run(&self.source, lease, resources, task)
    }

    fn check_lease(&self, lease: &Lease) -> Result<()> {
        if lease.store != self.store
            || lease.run != self.source.run_id
            || lease.eviction_epoch != self.head.eviction_epoch
        {
            return Err(Error::PermissionDenied("lease outside admitted run".into()));
        }
        Ok(())
    }

    fn check_assignment(&self, job: &JobAssignment) -> Result<()> {
        self.check_lease(&job.lease)?;
        if !job.git_sha.as_str().eq_ignore_ascii_case(&self.source.git_sha) {
            return Err(Error::PermissionDenied("wrong source revision".into()));
        }
        Ok(())
    }

    /// The scheduler registers one entry per new lease, starting at sequence zero.
    pub fn track(&self, assignment: JobAssignment) -> Result<ActiveJob> {
        self.check_assignment(&assignment)?;
        Ok(ActiveJob { assignment, next_sequence: Some(0) })
    }
}

impl ActiveJob {
    pub fn revoke(&mut self) {
        self.next_sequence = None;
    }

    /// Reserve each sequence once, including while its journal write is in flight.
    /// Retry a failed write with the same accepted batch. Acknowledge only on success.
    pub fn accept(&mut self, live_epoch: u64, event: JobEvent) -> Result<AcceptedEvent> {
        let next = self.next_sequence.ok_or_else(|| invalid("inactive lease"))?;
        if !self.assignment.accepts(&event, live_epoch, next) {
            return Err(invalid("unexpected job event"));
        }
        self.next_sequence = match event.update {
            JobUpdate::Finished { .. } | JobUpdate::Failed(_) | JobUpdate::LeaseLost => None,
            _ => next.checked_add(1),
        };
        Ok(AcceptedEvent(event))
    }
}
