//! Failed rows of a map. A sink that recovers rows receives one gap for each
//! row without a result, and never one for a row that it already has.
use super::{CheckedOutput, divide::Called};
use crate::Output;
use tl_core::{Error, Result, invalid, runtime};
use tl_graph::ComputeShape;

/// The only decision whether work goes on after an error. It does when the
/// error is a failed call that named its rows after `previous`: those gaps
/// move by `offset` and the first such error is kept in `failure`. Any other
/// error is returned at once, and never as a call error once `failure` is
/// set, because the caller would take the earlier gaps for its account.
pub(crate) fn settle(
    output: &mut impl Output,
    result: Result<()>,
    previous: usize,
    offset: u64,
    failure: &mut Option<Error>,
) -> Result<()> {
    let Err(error) = result else { return Ok(()) };
    let gaps = output.missing().and_then(|gaps| gaps.get_mut(previous..)).filter(|gaps| !gaps.is_empty());
    let (Error::Call(_), Some(gaps)) = (&error, gaps) else {
        return Err(if failure.is_some() { fatal(error) } else { error });
    };
    for (position, _) in gaps {
        *position = offset
            .checked_add(u64::from(*position))
            .and_then(|position| u32::try_from(position).ok())
            .ok_or_else(|| invalid("scope count overflow"))?;
    }
    failure.get_or_insert(error);
    Ok(())
}

fn fatal(error: Error) -> Error {
    if let Error::Call(detail) = error { runtime(detail) } else { error }
}

/// Rows of a failed call that need a gap, and where to go on.
struct Account {
    lost: Vec<u32>,
    next: u64,
}

impl<O: Output> CheckedOutput<'_, O> {
    /// Give every row of a failed map call a result or a gap up to the
    /// position where the next call starts. An error is not recoverable.
    pub(super) fn recover(mut self, error: Error, parallelism: usize) -> Result<Called> {
        let recovers = self.binding.shape == ComputeShape::Map1To1 && self.output.missing().is_some();
        if !recovers || !matches!(error, Error::Call(_)) {
            return Err(error);
        }
        if self.failed {
            // The sink or the checker refused a frame, whatever the worker says.
            return Err(fatal(error));
        }
        let previous = self.gaps;
        let Some(Account { lost, next }) = self.account(parallelism) else {
            let named = self.output.missing().is_some_and(|gaps| gaps.len() != previous);
            return Err(if named { invalid("worker rows and gaps differ from its call") } else { error });
        };
        let gaps = self.output.missing().ok_or(Error::PlanStale)?;
        let message = error.to_string();
        gaps.extend(lost.into_iter().map(|row| (row, message.clone())));
        gaps[previous..].sort_by_key(|(row, _)| *row);
        Ok(Called::Failed { error, next })
    }

    /// `None` if a row has only a part of its output, or if every row has all
    /// of it and yet the call failed.
    fn account(&mut self, parallelism: usize) -> Option<Account> {
        let gaps = self.output.missing()?.get(self.gaps..)?;
        let mut named: Vec<_> = gaps.iter().map(|(row, _)| u64::from(*row)).collect();
        named.sort_unstable();
        if named.windows(2).any(|pair| pair[0] == pair[1]) || named.last().is_some_and(|&n| n >= self.scopes)
        {
            return None;
        }
        let lost = if self.seen.is_empty() { self.rest(&named)? } else { self.unseen(&named)? };
        if lost.is_empty() && named.is_empty() {
            return None;
        }
        let all = Account { lost: lost.clone(), next: self.scopes };
        let Some(&first) = lost.first().filter(|_| self.seen.is_empty() && self.binding.divisible()) else {
            return Some(all);
        };
        let first = u64::from(first);
        if parallelism > 1 {
            // A replica names its own rows. Later replicas may never have run.
            let resumes = named.last().is_some_and(|&last| last < first);
            return Some(if resumes { Account { lost: Vec::new(), next: first } } else { all });
        }
        if named.is_empty() && self.binding.width.is_some() {
            // Vectors run and arrive in order, so the first one without
            // output failed and those after it never started.
            let end = ((first / self.part + 1) * self.part).min(self.scopes);
            return Some(Account {
                lost: lost.into_iter().filter(|&row| u64::from(row) < end).collect(),
                next: end,
            });
        }
        Some(all)
    }

    /// Rows without a result or a name when results came in input order.
    fn rest(&self, named: &[u64]) -> Option<Vec<u32>> {
        let mut emitted = if self.binding.scoped {
            self.parents - self.passed
        } else {
            let mut counts = self.rows.values();
            let first = *counts.next()?;
            counts.all(|&n| n == first).then_some(first)?
        };
        let mut lost = Vec::new();
        for row in 0..self.scopes {
            if named.binary_search(&row).is_ok() {
                continue;
            }
            if emitted > 0 {
                emitted -= 1;
            } else {
                lost.push(u32::try_from(row).ok()?);
            }
        }
        (emitted == 0).then_some(lost)
    }

    /// Rows without a result or a name when results came tagged.
    fn unseen(&self, named: &[u64]) -> Option<Vec<u32>> {
        let mut lost = Vec::new();
        for row in 0..self.scopes {
            let ports = self.seen.values().filter(|seen| seen[row as usize]).count();
            match (ports, named.binary_search(&row).is_ok()) {
                (0, true) => {}
                (0, false) => lost.push(u32::try_from(row).ok()?),
                (n, false) if n == self.rows.len() => {}
                _ => return None,
            }
        }
        Some(lost)
    }

    /// Step over parents that the worker already named as failed.
    pub(super) fn pass_gaps(&mut self) {
        let Some(gaps) = self.output.missing().and_then(|gaps| gaps.get(self.gaps..)) else { return };
        while gaps.iter().any(|(row, _)| u64::from(*row) == self.parents) {
            self.parents += 1;
            self.passed += 1;
        }
    }
}
