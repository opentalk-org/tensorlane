//! Replay of an iterator, which has no row that could be left out.
use super::*;

/// An opaque iterator starts at the beginning. Its fixed route makes
/// verification independent of page boundaries and storage.
pub(super) async fn replay_iterator(
    driver: &impl Recovery,
    task: Task<'_>,
    worker: &mut impl WorkerCall,
    sink: &mut impl Output,
) -> Result<u64> {
    let (before, prior, expected) = match driver.resume_rows().await? {
        None => (None, None, Vec::new()),
        Some(tl_pack::Replay::Prefix { consumed, prior, parent_offsets }) => {
            (Some(consumed), Some(prior), parent_offsets)
        }
        _ => return Err(Error::PlanStale),
    };
    let mut captured = Capture {
        forward: sink,
        merge: None,
        held: false,
        prior,
        parent_offsets: Vec::new(),
        consumed: Some(None),
        missing: Vec::new(),
        parts: Vec::new(),
        bytes: 0,
        rows: 0,
        max_bytes: driver.capture_budget(),
        max_rows: RETAINED_ROWS,
    };
    let result = tl_exec::execute(task, driver, worker, &mut captured).await;
    let expansion = matches!(task.operation.kind, OpKind::Compute { shape: ComputeShape::Expand1ToN, .. });
    if !expansion {
        captured.parent_offsets.clear();
    }
    let slots = match captured.consumed.flatten() {
        Some(slots) => slots,
        // A replicated row expansion has no iterator inputs. A failure
        // without an acknowledged turn cannot create a new checkpoint.
        None if expansion => {
            result.as_ref().map_err(Clone::clone)?;
            IteratorPositions::new()
        }
        None => return result.and(Err(runtime("worker omitted iterator progress"))),
    };
    // An attempt that failed sooner than the one before is a shorter prefix.
    // It reports its own error, and the older checkpoint stays.
    if captured.prior.is_some() {
        return result.and(Err(runtime("worker replay ended before prior emitted prefix")));
    }
    if let Some((&last, complete)) = expected.split_last() {
        // Every closed parent must produce the same number of children.
        // The last parent may have failed between two nonempty frames.
        let offsets = &captured.parent_offsets;
        let previous = complete.last().copied().unwrap_or_default();
        if !offsets.starts_with(complete)
            || offsets.get(complete.len()).is_none_or(|&n| n < last || (last == previous && n != last))
        {
            return result.and(Err(runtime("worker replay changed an expansion parent boundary")));
        }
    }
    if let Some(before) = before
        && (before.len() != slots.len()
            || before.iter().any(|(slot, &(count, eof))| {
                slots
                    .get(slot)
                    .is_none_or(|&(next, closed)| next < count || (eof && (!closed || next != count)))
            }))
    {
        return result.and(Err(runtime("invalid consumed iterator position")));
    }
    if result.is_err() && !captured.parts.is_empty() && captured.parent_offsets.len() <= 4096 {
        let batch = concat_batches(&captured.parts[0].schema(), &captured.parts).map_err(runtime)?;
        driver.save_rows(tl_pack::Retained::Prefix(slots, captured.parent_offsets), batch).await?;
    }
    result
}
