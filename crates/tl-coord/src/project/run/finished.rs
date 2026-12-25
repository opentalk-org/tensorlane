//! An assignment whose events have all arrived, before its result is sealed.
use super::*;

pub(super) struct Finished {
    pub(super) streaming: bool,
    pub(super) checked: usize,
    pub(super) more: Option<crate::ranges::WorkCursor>,
    pub(super) stage: usize,
    pub(super) grant: JobGrant,
    pub(super) worker: Option<String>,
    pub(super) active: ActiveJob,
    pub(super) events: Vec<JobEvent>,
}

impl Finished {
    // The verified prefix is monotone. Hold each provisional result only
    // under its next incomplete dependency, with no worker or waiter task.
    pub(super) fn waiting_on(&mut self, plan: &ExecutionPlan) -> Result<Option<tl_graph::NodeId>> {
        if !self.streaming {
            return Ok(None);
        }
        let JobTask::Execute(work) = &self.active.assignment.task else { return Err(Error::PlanStale) };
        let tl_work::WorkVolume::Dynamic { blocked_by } = &work.stage.volume else {
            return Err(Error::PlanStale);
        };
        while let Some(id) = blocked_by.get(self.checked) {
            if !matches!(plan.resolved.nodes[id].state, tl_catalog::NodePlanState::Completed) {
                return Ok(Some(id.clone()));
            }
            self.checked += 1;
        }
        Ok(None)
    }
}
