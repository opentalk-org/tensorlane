//! Overlap the independent calls of a retried or timed map. One concurrent
//! call is the first attempt of each row. Only rows it did not return are
//! retried, each alone with the remaining attempts and its own deadline.
use super::*;
use crate::attempt::budget;
use tl_core::Error;

/// Holds one concurrent attempt. Each row arrives tagged with its position,
/// so the rows that failed, timed out or never ran are known exactly.
struct Overlap {
    rows: Vec<Option<RecordBatch>>,
    missing: Vec<(u32, String)>,
}

impl Output for Overlap {
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        Some(&mut self.missing)
    }
    fn completion_order(&self) -> bool {
        true
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        let slot = item
            .parent
            .and_then(|p| usize::try_from(p).ok())
            .and_then(|p| self.rows.get_mut(p))
            .ok_or_else(|| invalid("untagged concurrent map row"))?;
        if slot.replace(item.batch).is_some() {
            return Err(invalid("repeated concurrent map row"));
        }
        Ok(())
    }
}

/// Rows per concurrent call of a scalar Python map. Other calls stay isolated.
pub(super) fn concurrency(input: &Invocation<'_>) -> Option<usize> {
    let op = input.binding.operation;
    if !op.concurrent_map() || input.width().is_some() {
        return None;
    }
    op.hints.get("concurrency")?.parse::<usize>().ok().map(|n| n.min(64))
}

impl Invocation<'_> {
    /// The caller guarantees a gap-capable sink. Rows reach it in input order.
    pub(super) async fn overlap(
        self,
        worker: &mut impl WorkerCall,
        output: &mut impl Output,
        base: u64,
        width: usize,
    ) -> Result<u64> {
        let rows = self.batches.get("row").map_or(0, RecordBatch::num_rows);
        let attempts = budget(self.binding.operation)?;
        let mut failure = None;
        for start in (0..rows).step_by(width) {
            let count = width.min(rows - start);
            let mut part = self.slice(start, count);
            // The concurrent call is exactly one attempt for all its rows.
            part.spent = u32::MAX;
            let mut held = Overlap { rows: vec![None; count], missing: Vec::new() };
            let detail = match part.invoke_batch(worker, &mut held, 0).await {
                Ok(_) => None,
                Err(Error::Call(detail)) => Some(detail),
                Err(error) => return Err(error),
            };
            for (i, row) in held.rows.into_iter().enumerate() {
                let position = start + i;
                if let Some(batch) = row {
                    output.emit(Emission { batch, parent: None, port: None, group: None }).await?;
                    continue;
                }
                let detail = detail.clone().ok_or_else(|| invalid("missing concurrent map row"))?;
                let previous = output.missing().map_or(0, |m| m.len());
                let result = if attempts > 1 {
                    let mut retry = self.slice(position, 1);
                    retry.spent = 1;
                    let offset =
                        base.checked_add(position as u64).ok_or_else(|| invalid("scope count overflow"))?;
                    retry.invoke_batch(worker, output, offset).await
                } else {
                    // Keep the row's own diagnostic when the worker reported one.
                    let own = held.missing.iter().find(|(p, _)| *p as usize == i).map(|(_, m)| m.clone());
                    let gaps = output.missing().ok_or_else(|| invalid("expected a recovery sink"))?;
                    gaps.push((0, own.unwrap_or_else(|| Error::Call(detail.clone()).to_string())));
                    Err(Error::Call(detail))
                };
                if let Err(error) = super::attempts::failed_rows(output, result, previous, position, Some(1))
                {
                    failure.get_or_insert(error);
                }
            }
        }
        failure.map_or(Ok(rows as u64), Err)
    }
}
