mod step;
mod stop;
use super::{InputEvent, LoopBody, LoopDriver, OpKind, Result, Task, invalid};
use arrow_array::{Array, BooleanArray};
use futures_core::Stream;
use std::{future::poll_fn, pin::pin};
pub use step::Iteration;
use tl_work::WorkKind;

pub(super) fn start<S>(task: Task<'_>) -> Result<LoopDriver<'_, S>> {
    let OpKind::Loop { stop_cond, max_iters, .. } = &task.operation.kind else {
        return Err(invalid("expected a loop operation"));
    };
    if !matches!(task.stage.work, WorkKind::Loop) || task.stage.node_id != task.operation.id {
        return Err(invalid("loop stage does not match operation"));
    }
    if max_iters == &Some(0) || (max_iters.is_none() && stop_cond.is_none()) {
        return Err(invalid("expected until or a positive loop bound"));
    }
    Ok(LoopDriver { task, completed: 0, previous: None, finished: false })
}

fn check(body: &mut impl LoopBody) -> Result<()> {
    if body.cancelled() {
        return Err(tl_core::runtime("loop cancelled"));
    }
    Ok(())
}

pub(super) async fn run<'d, S: Send + Sync>(
    driver: &'d mut LoopDriver<'_, S>,
    body: &mut impl LoopBody<Snapshot = S>,
) -> Result<&'d S> {
    let task = driver.task;
    while !driver.finished {
        check(body)?;
        let iteration = driver.completed.checked_add(1).ok_or_else(|| invalid("loop iteration overflow"))?;
        let (snapshot, predicate) = body.evaluate(task, iteration, driver.previous.as_ref()).await?;
        let stop = {
            let mut rows = pin!(predicate);
            let mut value = None;
            // Do not advance on the first true value. A later frame can still
            // contain another row or a failure. Keep only the single scalar.
            loop {
                let Some(frame) = poll_fn(|cx| {
                    check(body)?;
                    rows.as_mut().poll_next(cx)
                })
                .await
                else {
                    break;
                };
                let batch = frame?;
                if batch.num_columns() != 1 {
                    return Err(invalid("expected one until column"));
                }
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| invalid("expected boolean until column"))?;
                match column.len() {
                    0 => continue,
                    1 if value.is_none() => value = Some((!column.is_null(0)).then(|| column.value(0))),
                    _ => return Err(invalid("until returned multiple rows")),
                }
            }
            let InputEvent::Iteration { stop, .. } = InputEvent::iteration(task.operation, iteration, value)?
            else {
                unreachable!()
            };
            stop
        };
        check(body)?;
        body.seal(task, iteration, &snapshot, stop).await?;
        driver.previous = Some(snapshot);
        driver.completed = iteration;
        driver.finished = stop;
    }
    Ok(driver.previous.as_ref().expect("finished loop has a sealed snapshot"))
}
