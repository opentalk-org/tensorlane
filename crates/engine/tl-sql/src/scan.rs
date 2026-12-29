//! What a reader receives for one scan, and what the owner proves about the
//! rows it returns.
use serde::{Deserialize, Serialize};
use tl_core::Hash;
use tl_graph::Schema;

/// One projected read of an immutable root.
pub struct Scan<'a> {
    pub root: &'a Hash,
    /// Empty selects cardinality only. Preserve row counts in zero-column batches.
    /// When the bound schema ends with the optional `tl_graph::ROW_COLUMNS`
    /// suffix, those two ordinals select stored positions and IDs.
    pub projection: &'a [usize],
    pub schema: &'a Schema,
}

/// Conservative block-pruning evidence: a positive predicate over Int64
/// storage columns, indexed like the scanned schema. A reader may skip a block
/// only when its trusted per-column extrema prove that no row can satisfy the
/// predicate. NULL never satisfies a range, so blocks are judged by their
/// non-null extrema. The query still filters every row, so an absent extremum
/// never prunes.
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

/// Exclusive end position, `_source`, `_job` and `_call` of consecutive rows
/// that one invocation wrote.
pub type Writer = (u64, String, Option<String>, Option<String>);

/// Proof of the immediate parent for explicit `_parent` and `_cursor` reads.
/// Expansion ranges use exclusive emission ends. Union IDs follow numeric
/// slot order, preserving repeated occurrences.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RowParents {
    Independent,
    Inherited,
    Emitted(Vec<(u64, String)>),
    Union(Vec<String>),
}

/// The evidence behind the virtual system columns of one input.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RowProvenance {
    pub writers: Vec<Writer>,
    pub parents: Option<RowParents>,
}
