//! A selected map has at most one in-flight write against its private
//! prefix. Other stages are independently eligible throughout.
use crate::ranges::WorkCursor;
use tl_catalog::FailedAssignment;
use tl_core::{Error, Result};
use tl_plan::ExecutionPlan;
use tl_store::{MapPrefix, MapStep, Store};
use tl_work::{MaskSpec, StageWork};

pub(super) struct Prefix {
    pub cursor: WorkCursor,
    pub progress: Progress,
}

pub(super) enum Progress {
    /// Every block so far is written.
    Sealed(Box<MapPrefix>),
    /// One of these blocks failed. The others still run, to keep their rows.
    Held(u64),
}

/// Go on after the blocks that the failed run had finished.
fn resume<S>(
    plan: &ExecutionPlan,
    store: &Store<S>,
    stage: usize,
    failed: &FailedAssignment,
    run: &str,
) -> Result<Option<Prefix>> {
    let assigned = plan.assignment_stage(stage)?;
    let (Some(saved), MaskSpec::Pages(index)) = (&failed.prefix, &assigned.mask) else { return Ok(None) };
    let op = &plan.graph.nodes[&assigned.node_id];
    let dependencies = &plan.resolved.nodes[&op.id].snapshot_hash;
    let (Some(base), Some(row)) = (plan.reuse.get(&op.id), op.inputs.get("row")) else { return Ok(None) };
    let table = plan.resolved.nodes[&row.node].tables.get(row.port.as_deref().unwrap_or(""));
    let Some(root) = table.and_then(|t| t.root.as_ref()) else { return Ok(None) };
    let same = failed.saved.as_ref().and_then(|s| s.part.as_ref()).is_some_and(|p| p.base == base.execution);
    if !same || failed.dependencies != *dependencies {
        return Ok(None);
    }
    let from = (base, root, dependencies);
    let Some(progress) = store.tables().saved_prefix(index, saved, run, op, from)? else { return Ok(None) };
    const PAGE: usize = 64;
    let mut cursor = WorkCursor::open(plan, stage, PAGE, 64 * 1024)?;
    let mut done = 0;
    while done < saved.consumed {
        let limit = PAGE.min((saved.consumed - done) as usize);
        let page = store.changes(index, done, limit)?;
        if page.is_empty() {
            return Err(Error::PlanStale);
        }
        done += page.len() as u64;
        let token = cursor.next_request().ok_or(Error::PlanStale)?.0.to_owned();
        cursor.accept(plan, &token, page.into_iter().map(|change| (change, None)))?;
    }
    Ok(Some(Prefix { cursor, progress: Progress::Sealed(progress) }))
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
    (failed, run): (Option<&FailedAssignment>, &str),
) -> Result<Page> {
    let assigned = plan.assignment_stage(stage)?;
    let MaskSpec::Pages(index) = &assigned.mask else {
        if prefix.is_some() {
            return Err(Error::PlanStale);
        }
        return Ok(Page { stage: assigned, step: None, more: None });
    };
    let prefix = match (prefix, failed) {
        (None, Some(failed)) => resume(plan, store, stage, failed, run)?,
        (prefix, _) => prefix,
    };
    // If old children can shift, merge consecutive changes in order before
    // publishing the next private prefix. Empty results have no suffix to
    // replay. Preserve per-block durable progress in that case.
    let op = &plan.graph.nodes[&assigned.node_id];
    let limit = if op.selection_slot() == Some("row")
        && op.projection_slot().is_none()
        && !op.splits_rows()
        && assigned.checkpoints.is_empty()
        && plan.reuse.get(&op.id).is_some_and(|p| p.ports.values().any(|root| root.blocks > 0))
    {
        64
    } else {
        1
    };
    let (mut cursor, previous) = match prefix {
        Some(Prefix { cursor, progress }) => (cursor, Some(progress)),
        None => (WorkCursor::open(plan, stage, limit, 64 * 1024)?, None),
    };
    let token = cursor.next_request().ok_or(Error::PlanStale)?.0.to_owned();
    let step = Box::new(match previous {
        Some(Progress::Held(consumed)) => store.tables().held_step(index, consumed)?,
        Some(Progress::Sealed(prefix)) => store.tables().map_step(index, Some(prefix), limit)?,
        None => store.tables().map_step(index, None, limit)?,
    });
    let mut stage = cursor.accept(plan, &token, step.parts().iter().map(|part| (part.clone(), None)))?;
    if step.parts().len() > 1 {
        stage.mask = MaskSpec::Changes(vec![step.change().clone()]);
        stage.volume = tl_work::WorkVolume::Exact { chunks: 1, rows_upper_bound: step.change().rows };
    }
    let more = cursor.next_request().is_some().then_some(cursor);
    Ok(Page { stage, step: Some(step), more })
}
