//! How many rows each call of a stage has. Most calls of a map have one, so equal neighbors are kept together.
use std::ops::Range;

use tl_core::{Result, invalid};

/// Marks a call without a complete result.
pub(crate) const MISSING: i64 = -1;

/// Rows of consecutive calls, as runs of equal numbers with the call behind each run.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Counts(Vec<(u64, i64)>);

impl Counts {
    pub fn all(calls: u64, rows: i64) -> Self {
        let mut counts = Self::default();
        counts.push(calls, rows);
        counts
    }

    pub fn push(&mut self, calls: u64, rows: i64) {
        let end = self.len() + calls;
        match self.0.last_mut() {
            _ if calls == 0 => {}
            Some(last) if last.1 == rows => last.0 = end,
            _ => self.0.push((end, rows)),
        }
    }

    /// Add calls behind the ones up to `start`. Nobody finished those that are skipped.
    pub fn put(&mut self, start: u64, calls: u64, rows: i64) -> Result<()> {
        let skipped = start.checked_sub(self.len());
        self.push(skipped.ok_or_else(|| invalid("the calls of a stage are not in order"))?, MISSING);
        self.push(calls, rows);
        Ok(())
    }

    /// The number of calls.
    pub fn len(&self) -> u64 {
        self.0.last().map_or(0, |(end, _)| *end)
    }

    /// Runs of calls with equal numbers of rows inside of `calls`, which has to exist.
    pub fn within(&self, calls: Range<u64>) -> Option<impl Iterator<Item = (Range<u64>, i64)> + '_> {
        if calls.start > calls.end || calls.end > self.len() {
            return None;
        }
        let first = self.0.partition_point(|(end, _)| *end <= calls.start);
        let mut start = calls.start;
        let runs = self.0[first..].iter().map_while(move |(end, rows)| {
            let end = calls.end.min(*end);
            (start < end).then(|| (std::mem::replace(&mut start, end)..end, *rows))
        });
        Some(runs)
    }

    pub fn runs(&self) -> impl Iterator<Item = (Range<u64>, i64)> + '_ {
        let starts = std::iter::once(0).chain(self.0.iter().map(|(end, _)| *end));
        starts.zip(&self.0).map(|(start, (end, rows))| (start..*end, *rows))
    }

    /// The number of each call.
    pub fn values(&self) -> impl Iterator<Item = i64> + '_ {
        self.runs().flat_map(|(calls, rows)| calls.map(move |_| rows))
    }

    /// Rows of some calls together.
    pub fn rows(&self, calls: Range<u64>) -> Option<u64> {
        Some(self.within(calls)?.map(|(calls, rows)| (calls.end - calls.start) * rows.max(0) as u64).sum())
    }
}

impl From<Vec<i64>> for Counts {
    fn from(values: Vec<i64>) -> Self {
        let mut counts = Self::default();
        values.chunk_by(|a, b| a == b).for_each(|run| counts.push(run.len() as u64, run[0]));
        counts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equal_calls_take_no_room() {
        let mut counts = Counts::default();
        counts.put(0, 50_000_000_000, 1).unwrap();
        counts.put(50_000_000_000, 1, 1).unwrap();
        counts.put(50_000_000_003, 2, 4).unwrap();
        assert_eq!(counts.0, [(50_000_000_001, 1), (50_000_000_003, MISSING), (50_000_000_005, 4)]);
        assert_eq!(counts.rows(50_000_000_000..50_000_000_004), Some(5));
        assert_eq!(counts.rows(0..50_000_000_006), None);
        assert!(counts.put(7, 1, 1).is_err());
    }

    #[test]
    fn runs_are_cut_where_somebody_asks() {
        let values = vec![1, 1, 1, MISSING, 2, 2];
        let counts = Counts::from(values.clone());
        assert_eq!(counts.values().collect::<Vec<_>>(), values);
        let within: Vec<_> = counts.within(1..5).unwrap().collect();
        assert_eq!(within, [(1..3, 1), (3..4, MISSING), (4..5, 2)]);
        assert_eq!(counts.within(2..2).unwrap().count(), 0);
        assert!(Counts::default().within(0..0).is_some());
    }
}
