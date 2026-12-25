//! Store authorization, shared preparation and lease validation.
use super::{AcceptedEvent, ActiveJob, Coordinator, Dispatch, PlanSummary, RunRequest, RunScope};
use tl_core::{Error, Result, Set, invalid};
use tl_job::{JobAssignment, JobEvent, JobId, JobUpdate, Lease, WorkerId};
use tl_plan::{ExecutionPlan, PlanRequest};
use tl_run::{Caller, GitRevision, StoreId};
use tl_store::{Catalog, Head, PlanningBase};

impl<C: Catalog, D: Dispatch> Coordinator<C, D> {
    pub(super) fn check_store(&self, caller: &Caller, provider: &StoreId) -> Result<()> {
        if caller.store != self.store || provider != &self.store {
            return Err(Error::PermissionDenied("wrong store".into()));
        }
        Ok(())
    }

    /// The only path from a compiled request to a plan, for both commands.
    pub(super) async fn prepare(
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
        if retry.is_some_and(|id| id.is_empty() || request.from_ref.is_some()) {
            return Err(invalid("retry requires a run ID and uses its original seed"));
        }
        if request.from_ref.as_deref().is_some_and(|s| s.trim().is_empty()) {
            return Err(invalid("empty seed reference"));
        }
        let base = self
            .catalog
            .base(caller, branch, request.from_ref.as_deref(), retry, &request.base_nodes()?)
            .await?;
        if base.manifest.status == "tracked" {
            return Err(Error::VersionGone("seed is available only for preview".into()));
        }
        finish(&self.catalog, request, base, None).await
    }
}

/// A bound request and the snapshot used to bind it stay together through
/// the only metadata probe. Neither preparation nor preview requires dispatch.
pub(super) async fn finish(
    catalog: &impl Catalog,
    request: &PlanRequest,
    mut base: PlanningBase,
    mut bindings: Option<crate::project::inputs::Bindings<'_>>,
) -> Result<(ExecutionPlan, Head, PlanningBase)> {
    let branch = request.branch.as_ref().ok_or_else(|| invalid("missing branch"))?;
    if request.retry.is_none() {
        validate_seed(&base, request.from_ref.is_some())?;
    }
    // Each round can name a loop's next iteration after a loaded decision.
    // A retry also plans an `until` loop ahead over the iterations the
    // failed run sealed, which only its probe finds.
    let mut retried;
    let mut request = request;
    let mut requested = Set::new();
    let (keys, spec, mut probe, inputs) = loop {
        let additional: Set<_> = request
            .additional_nodes(&base.snapshot())?
            .into_iter()
            .filter(|id| requested.insert(id.clone()))
            .collect();
        if !additional.is_empty() {
            catalog.load_selected(&mut base, &additional).await?;
            continue;
        }
        let (keys, mut spec) = tl_plan::derive_keys(request, &base.snapshot())?;
        if let Some(context) = bindings.as_mut() {
            keys.resolve_names(&request.graph, context.names)?;
            spec.nodes.extend(context.lookups.iter().map(|(node, _)| node.clone()));
        }
        let (probe, inputs) = catalog.probe(&base, &spec).await?;
        if probe.epoch != base.eviction_epoch {
            return Err(Error::PlanStale);
        }
        let Some(retry) = request.retry.as_ref().filter(|_| request.has_loops()) else {
            break (keys, spec, probe, inputs);
        };
        let sealed: Set<_> =
            probe.accepted.keys().filter(|id| !retry.accepted.contains(*id)).cloned().collect();
        if sealed.is_empty() {
            break (keys, spec, probe, inputs);
        }
        let mut next = request.clone();
        next.retry.as_mut().ok_or(Error::PlanStale)?.accepted.extend(sealed);
        retried = next;
        request = &retried;
    };
    check_sources(request, &base)?;
    if let Some(context) = bindings {
        context.verify(&spec, &mut probe).await?;
        // Project's scheduler starts a consumer only after every input seals.
        keys.bind_closed_inputs(&mut probe)?;
    }
    let plan = tl_plan::finalize_plan(keys, &probe, &inputs, &base.pricing)?;
    plan.check_selections()?;
    let head = base.head(branch.clone());
    Ok((plan, head, base))
}

/// The planner accepts a widened source, but no reader converts its rows yet.
fn check_sources(request: &PlanRequest, base: &PlanningBase) -> Result<()> {
    let snapshot = base.snapshot();
    for (id, node) in &request.graph.nodes {
        if matches!(node.kind, tl_graph::OpKind::Input(tl_graph::InputSpec::Editable))
            && let Some(table) = snapshot.nodes.get(id).and_then(|old| old.tables.get(""))
            && let Some(schema) = node.outputs.get("").filter(|schema| !schema.is_empty())
        {
            tl_graph::check_stored(&table.schema, schema)?;
        }
    }
    Ok(())
}

fn validate_seed(base: &PlanningBase, explicit: bool) -> Result<()> {
    let seed = &base.manifest;
    let valid = if explicit {
        !seed.id.is_empty()
    } else if let Some(head) = &base.destination {
        !head.is_empty() && *head == seed.id
    } else {
        seed.id.is_empty() && seed.nodes.is_empty() && seed.ops.is_empty() && seed.keep_map.is_empty()
    };
    if valid { Ok(()) } else { Err(Error::PlanStale) }
}

impl From<ExecutionPlan> for PlanSummary {
    fn from(plan: ExecutionPlan) -> Self {
        PlanSummary {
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

impl RunRequest {
    pub(super) fn validate(&self) -> Result<()> {
        if self.source.run_id.is_empty() {
            return Err(invalid("missing run identity"));
        }
        if self.plan.retry.as_ref().is_some_and(|r| r.run_id == self.source.run_id) {
            return Err(invalid("a linked retry requires a fresh run ID"));
        }
        GitRevision::parse(&self.source.git_sha)?;
        Ok(())
    }
}

impl RunScope {
    pub(super) fn lease(&self, job: JobId, worker: WorkerId, generation: u64) -> Lease {
        Lease {
            store: self.store.clone(),
            run: self.source.run_id.clone(),
            job,
            worker,
            generation,
            owner_term: self.head.owner_term,
            authorization: self.head.authorization.clone(),
            eviction_epoch: self.head.eviction_epoch,
        }
    }

    pub(super) fn check_lease(&self, lease: &Lease) -> Result<()> {
        if lease.store != self.store
            || lease.owner_term != self.head.owner_term
            || lease.authorization != self.head.authorization
            || lease.run != self.source.run_id
            || lease.eviction_epoch != self.head.eviction_epoch
        {
            return Err(Error::PermissionDenied("lease outside admitted run".into()));
        }
        Ok(())
    }

    pub(super) fn check_assignment(&self, job: &JobAssignment) -> Result<()> {
        self.check_lease(&job.lease)?;
        job.validate()?;
        if !job.git_sha.as_str().eq_ignore_ascii_case(&self.source.git_sha) {
            return Err(Error::PermissionDenied("wrong source revision".into()));
        }
        Ok(())
    }
}

impl ActiveJob {
    pub(super) fn new(assignment: JobAssignment) -> Self {
        let checkpoints = match &assignment.task {
            tl_job::JobTask::Execute(work) => work.stage.checkpoints.clone(),
            _ => Default::default(),
        };
        Self {
            assignment: std::sync::Arc::new(assignment),
            next_sequence: Some(0),
            built: false,
            committed: Default::default(),
            persisted: None,
            checkpoints,
        }
    }

    pub(super) fn admit(&mut self, live_epoch: u64, event: JobEvent) -> Result<AcceptedEvent> {
        let next = self.next_sequence.ok_or_else(|| invalid("inactive lease"))?;
        if !self.assignment.accepts(&event, live_epoch, next) {
            return Err(invalid("unexpected job event"));
        }
        match &event.update {
            JobUpdate::Persistence(mode) => {
                if self.persisted.is_some() || !self.committed.is_empty() {
                    return Err(invalid("duplicate or late persistence event"));
                }
                self.persisted = Some(*mode);
            }
            JobUpdate::Committed(bundle) => {
                if !self.committed.insert(bundle.unit.clone()) {
                    return Err(invalid("unit already committed on this lease"));
                }
            }
            JobUpdate::Built { .. } => {
                if self.built {
                    return Err(invalid("build already produced a binary"));
                }
                self.built = true;
            }
            JobUpdate::Finished { failed_rows: 0, .. } => {
                if matches!(self.assignment.task, tl_job::JobTask::Build { .. }) && !self.built {
                    return Err(invalid("build finished without a binary"));
                }
                if let tl_job::JobTask::Execute(work) = &self.assignment.task
                    && self.persisted.unwrap_or(work.operation.persist) != tl_graph::PersistMode::Ephemeral
                    && self.committed.len() != work.units.len()
                {
                    return Err(invalid("stored job finished without receipts for all assigned units"));
                }
            }
            JobUpdate::Checkpoint { bucket, checkpoint } => {
                if self.committed.iter().any(|unit| unit.key() == bucket)
                    || self.checkpoints.get(bucket).is_some_and(|prior| !checkpoint.advances(prior))
                {
                    return Err(invalid("checkpoint does not extend accepted progress"));
                }
                self.checkpoints.insert(bucket.clone(), checkpoint.clone());
            }
            _ => {}
        }
        self.next_sequence = match event.update {
            JobUpdate::Finished { .. } | JobUpdate::Failed(_) | JobUpdate::LeaseLost => None,
            _ => next.checked_add(1),
        };
        Ok(AcceptedEvent(event))
    }
}

pub(super) fn published(outcome: &super::Outcome, result: tl_store::Publication) -> Result<super::RunState> {
    use super::{Outcome, RunState};
    use tl_store::Publication::{Advanced, FailedRef};
    match (outcome, result) {
        (Outcome::Complete, Advanced(commit)) if !commit.is_empty() => Ok(RunState::Succeeded(commit)),
        (_, Advanced(_)) => Err(invalid("invalid branch advance for run outcome")),
        (Outcome::Cancelled, FailedRef { head_changed: false, .. }) => Ok(RunState::Cancelled),
        (Outcome::Partial, FailedRef { commit, head_changed: false, .. }) if !commit.is_empty() => {
            Ok(RunState::Partial(commit))
        }
        (_, FailedRef { .. }) => Ok(RunState::Failed),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tl_store::CommitManifest;

    #[test]
    fn default_seed_comes_from_the_fenced_destination() {
        let mut base = PlanningBase {
            local_origins: Default::default(),
            manifest: Default::default(),
            authorization: "user".into(),
            destination: None,
            generation: 1,
            owner_term: 1,
            eviction_epoch: 0,
            downloads: Default::default(),
            imports: Default::default(),
            pricing: Default::default(),
        };
        assert!(validate_seed(&base, false).is_ok());
        assert!(validate_seed(&base, true).is_err());
        base.manifest = CommitManifest { id: "original".into(), ..Default::default() }.into();
        assert!(validate_seed(&base, false).is_err());
        assert!(validate_seed(&base, true).is_ok());
        base.destination = Some("original".into());
        assert!(validate_seed(&base, false).is_ok());
        base.destination = Some("advanced".into());
        assert!(validate_seed(&base, false).is_err());
        assert!(validate_seed(&base, true).is_ok());
    }
}

#[test]
fn branch_conflict_wins_over_concurrent_cancellation() {
    use crate::{Outcome, RunState};
    for head_changed in [false, true] {
        let reply =
            tl_store::Publication::FailedRef { commit: "kept".into(), run: "cancelled".into(), head_changed };
        let observed = Outcome::Cancelled.published(reply).unwrap();
        assert_eq!(observed, if head_changed { RunState::Failed } else { RunState::Cancelled });
    }
}
