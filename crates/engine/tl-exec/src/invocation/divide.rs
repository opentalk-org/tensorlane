//! Call a page again in smaller parts when it does not fit in memory. Rows
//! that were delivered before the failure stay, and only the rest is called.
use super::{Binding, CheckedOutput, Invocation, settle};
use crate::{Output, WorkerCall, groups::Groups};
use std::sync::atomic::Ordering;
use tl_core::{Error, Result, invalid, runtime};
use tl_graph::{ComputeShape, OutputDelivery};

impl Binding<'_> {
    /// Neither the turns of an actor nor a group, whose members belong to one
    /// call, can be divided.
    pub(super) fn divisible(&self) -> bool {
        matches!(self.shape, ComputeShape::Map1To1 | ComputeShape::Expand1ToN)
            && self.operation.actors.is_empty()
    }

    /// Rows held together by one vector, or by one call that delivers rows
    /// one by one.
    pub(super) fn part(&self, rows: u64) -> u64 {
        rows.min(self.limit.load(Ordering::Relaxed).into()).min(self.width.map_or(u64::MAX, u64::from))
    }

    /// Later pages start at the size that this one needed. Replicas that fail
    /// together at one size agree on its half.
    fn halve(&self, part: u64) {
        let half = u32::try_from(part / 2).unwrap_or(u32::MAX).max(1);
        self.limit.fetch_min(half, Ordering::Relaxed);
    }
}

/// How one physical call ended, unless it stops the assignment.
pub(super) enum Called {
    Complete,
    /// It ran out of memory after its first `rows`. The others have used
    /// `spent` attempts.
    Divided {
        rows: u64,
        spent: u32,
    },
    /// Every row before `next` has its result or its gap.
    Failed {
        error: Error,
        next: u64,
    },
}

impl<O: Output> CheckedOutput<'_, O> {
    /// The call ran out of memory. When true, end it with an error: the driver
    /// calls the undelivered rows again in smaller parts. When false, this is
    /// an ordinary failed attempt of the same rows. `spent` is
    /// `Attempts::spent`: the smaller parts keep what earlier failures used.
    pub fn divide(&mut self, spent: u32) -> bool {
        self.divided = if self.failed || !self.binding.divisible() || self.part <= 1 {
            None
        } else {
            self.delivered().filter(|&rows| rows < self.scopes).map(|rows| (rows, spent))
        };
        self.divided.is_some()
    }

    /// The leading rows whose output is complete, if that is certain.
    fn delivered(&mut self) -> Option<u64> {
        if !self.seen.is_empty() || self.output.missing().is_some_and(|gaps| gaps.len() != self.gaps) {
            return None;
        }
        if self.binding.scoped {
            // The last parent of an expansion could still be open.
            let closed = self.binding.call.output == OutputDelivery::Single;
            return (closed || self.parents == 0).then_some(self.parents);
        }
        let mut rows = self.rows.values().copied();
        let first = rows.next()?;
        rows.all(|n| n == first).then_some(first)
    }
}

impl Invocation<'_> {
    /// Call every row or scope of this invocation, in parts if needed.
    pub(crate) async fn checked(
        self,
        worker: &mut impl WorkerCall,
        output: &mut impl Output,
        base: u64,
        scopes: u64,
        groups: Groups,
    ) -> Result<()> {
        if !self.binding.divisible() {
            return match self.call_once(worker, output, base, scopes, groups).await? {
                Called::Complete => Ok(()),
                Called::Failed { error, .. } => Err(error),
                Called::Divided { .. } => Err(Error::PlanStale),
            };
        }
        let parallelism = worker.parallelism().max(1) as u64;
        let mut failure = None;
        // Attempts used by the rows before each end, the nearest end last.
        let mut used = vec![(scopes, self.spent)];
        let mut start = 0;
        while start < scopes {
            used.retain(|&(end, _)| end > start);
            let &(end, spent) = used.last().ok_or(Error::PlanStale)?;
            let left = end - start;
            // The host already cuts vectors and replicas to `width`.
            let count = match self.binding.width {
                Some(_) => left,
                None => left.min(self.binding.part(left).saturating_mul(parallelism)),
            };
            let offset = base.checked_add(start).ok_or_else(|| invalid("scope count overflow"))?;
            let (from, rows) = (usize::try_from(start), usize::try_from(count));
            let mut part = self.slice(from.map_err(runtime)?, rows.map_err(runtime)?);
            part.spent = spent;
            let previous = output.missing().map_or(0, |gaps| gaps.len());
            let (next, result) = match part.call_once(worker, output, offset, count, Groups::default()).await
            {
                Ok(Called::Complete) => (count, Ok(())),
                Ok(Called::Divided { rows, spent: more }) => {
                    used.push((start + count, spent.max(more)));
                    (rows, Ok(()))
                }
                Ok(Called::Failed { error, next }) => (next, Err(error)),
                Err(error) => (count, Err(error)),
            };
            settle(output, result, previous, start, &mut failure)?;
            start += next;
        }
        failure.map_or(Ok(()), Err)
    }

    /// One physical call.
    async fn call_once(
        self,
        worker: &mut impl WorkerCall,
        output: &mut impl Output,
        base: u64,
        scopes: u64,
        groups: Groups,
    ) -> Result<Called> {
        crate::driver::active(worker)?;
        let mut checked = CheckedOutput::new(self.binding.clone(), output, base, scopes, groups);
        let result = worker.call(self, &mut checked).await;
        crate::driver::active(worker)?;
        if let Some((rows, spent)) = checked.divided {
            // Output or gaps after the request would be delivered twice.
            if result.is_ok() || checked.failed || checked.delivered() != Some(rows) {
                return Err(invalid("worker continued a divided call"));
            }
            checked.binding.halve(checked.part);
            return Ok(Called::Divided { rows, spent });
        }
        match result {
            Ok(()) => checked.finish().map(|()| Called::Complete),
            Err(error) => checked.recover(error, worker.parallelism()),
        }
    }
}
