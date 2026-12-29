//! What a failed assignment leaves for its retry.
use tl_core::{Hash, Map};
use tl_types::TableHandle;

/// Successful map rows in parent order, or a single iterator's verified prefix.
/// Never a completion or an ordinary read target.
#[derive(Clone, Debug, Default)]
pub struct SavedRows {
    /// Consumed rows and observed end by argument slot. An opaque iterator
    /// must replay this prefix, so it has no row holes.
    pub consumed: Option<Map<String, (u64, bool)>>,
    /// Cumulative child counts for a partially emitted expansion.
    pub parent_offsets: Vec<u64>,
    /// Positions in the parent, or in the selection of `part`.
    pub missing: Vec<u64>,
    pub ids: Vec<String>,
    pub messages: Vec<String>,
    /// Assigned by the retry selector, never inherited by a later attempt.
    pub omitted: Option<(Vec<u64>, String)>,
    /// The rows of an edit or a refresh that these belong to.
    pub part: Option<SavedPart>,
    pub root: TableHandle,
}

/// One changed block of an edit or a refresh.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SavedPart {
    pub block: String,
    pub positions: Hash,
    /// The execution whose result the edit or refresh changes.
    pub base: Hash,
}

/// The blocks of an edit that were finished before the one that failed.
#[derive(Clone, Debug, Default)]
pub struct SavedPrefix {
    /// The index of all changed blocks, and how many of them are finished.
    pub index: Hash,
    pub consumed: u64,
    pub root: TableHandle,
}

#[derive(Clone, Debug, Default)]
pub struct FailedAssignment {
    pub saved: Option<SavedRows>,
    /// The rows of the blocks after the first one that failed.
    pub later: Vec<SavedRows>,
    pub prefix: Option<SavedPrefix>,
    pub message: String,
    pub operation: Hash,
    pub dependencies: Hash,
}

impl FailedAssignment {
    pub fn rows(&self) -> impl Iterator<Item = &SavedRows> {
        self.saved.iter().chain(&self.later)
    }

    /// A failed whole call, which only another whole call completes.
    pub fn whole(&self) -> bool {
        self.saved.as_ref().is_none_or(|s| s.part.is_none())
    }
}
