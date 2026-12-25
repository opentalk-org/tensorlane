//! Conservative block pruning evidence for one scan. A reader may skip a
//! block only when its trusted per-column extrema prove that no row of the
//! block can satisfy the predicate. The query still filters every row, so
//! skipping is purely an optimisation and an absent extremum never prunes.

/// A positive predicate over Int64 storage columns, indexed like the scanned
/// schema. NULL never satisfies a range, so blocks are judged by their
/// non-null extrema.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Prune {
    /// The column value lies within the inclusive range.
    Range(usize, i64, i64),
    All(Vec<Prune>),
    Any(Vec<Prune>),
}

impl Prune {
    /// True only if `extrema` proves the block holds no qualifying row.
    pub fn excludes(&self, extrema: &impl Fn(usize) -> Option<(i64, i64)>) -> bool {
        match self {
            Self::Range(column, lo, hi) => extrema(*column).is_some_and(|(min, max)| max < *lo || min > *hi),
            Self::All(terms) => terms.iter().any(|term| term.excludes(extrema)),
            // An empty disjunction is never produced; refuse to prune on it.
            Self::Any(terms) => !terms.is_empty() && terms.iter().all(|term| term.excludes(extrema)),
        }
    }
}
