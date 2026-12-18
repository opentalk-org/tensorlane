//! A selected map has at most one in-flight write against its private
//! prefix. Other stages are independently eligible throughout.
use crate::ranges::WorkCursor;
use tl_core::{Error, Result};
use tl_plan::ExecutionPlan;
use tl_store::{MapPrefix, MapStep, Store};
use tl_work::{MaskSpec, StageWork};

pub(super) struct Prefix {
    pub cursor: WorkCursor,
    pub progress: Box<MapPrefix>,
}

pub(super) struct Page {
    pub stage: StageWork,
    pub step: Option<Box<MapStep>>,
    pub more: Option<WorkCursor>,
}

pub(super) fn next<S>(
    plan: &ExecutionPlan,
    store: &Store<S>,
    stage: usize,
    prefix: Option<Prefix>,
) -> Result<Page> {
    let assigned = plan.assignment_stage(stage)?;
    let MaskSpec::Pages(index) = &assigned.mask else {
        if prefix.is_some() {
            return Err(Error::PlanStale);
        }
        return Ok(Page { stage: assigned, step: None, more: None });
    };
    let (mut cursor, previous) = match prefix {
        Some(Prefix { cursor, progress }) => (cursor, Some(progress)),
        None => (WorkCursor::open(plan, stage, 1, 4096)?, None),
    };
    let token = cursor.next_request().ok_or(Error::PlanStale)?.0.to_owned();
    let step = Box::new(store.map_step(index, previous)?);
    let stage = cursor.accept(plan, &token, [(step.change().clone(), None)])?;
    let more = cursor.next_request().is_some().then_some(cursor);
    Ok(Page { stage, step: Some(step), more })
}
