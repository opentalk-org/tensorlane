//! What a failed assignment leaves for its retry.
use crate::{Changes, TableRoot};
use serde::{Deserialize, Serialize};
use tl_core::Hash;
use tl_work::{ChangedUnit, MaskSpec};

/// Successful map rows in parent order, or a single iterator's verified prefix.
/// This private root is never a completion or an ordinary read target.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SavedRows {
    /// An opaque iterator must replay this prefix. It has no row holes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumed: Option<tl_work::IteratorPositions>,
    /// Cumulative child counts for a partially emitted expansion.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parent_offsets: Vec<u32>,
    /// Positions in the parent, or in the selection of `part`.
    pub missing: Vec<u32>,
    pub ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub messages: Vec<String>,
    /// Assigned by the retry selector, never inherited by a later attempt.
    #[serde(skip)]
    pub omitted: Option<(Vec<u32>, String)>,
    /// The rows of an edit or a refresh that these belong to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub part: Option<SavedPart>,
    pub root: TableRoot,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavedPart {
    pub change: ChangedUnit,
    /// The execution whose result the edit or refresh changes.
    pub base: Hash,
    /// Rows of the table outside the whole selection. They stay valid.
    pub others: u64,
}

/// The blocks of an edit that were finished before the one that failed.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SavedPrefix {
    /// The index of all changed blocks, and how many of them are finished.
    pub index: Hash,
    pub consumed: u64,
    pub root: TableRoot,
    pub changes: Option<Changes>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FailedAssignment {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call: Option<tl_work::CallInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub saved: Option<Box<SavedRows>>,
    /// The rows of the blocks after the first one that failed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub later: Vec<SavedRows>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<Box<SavedPrefix>>,
    pub message: String,
    pub operation: Hash,
    pub dependencies: Hash,
    /// Arrival order within the run that recorded the failure.
    pub sequence: u64,
}

impl FailedAssignment {
    pub fn rows(&self) -> impl Iterator<Item = &SavedRows> {
        self.saved.as_deref().into_iter().chain(&self.later)
    }

    /// Every table that a retry reads.
    pub fn tables(&self) -> impl Iterator<Item = &Hash> {
        self.rows().map(|s| &s.root.content).chain(self.prefix.iter().map(|p| &p.root.content))
    }

    /// A failed whole call, which only another whole call completes.
    pub fn whole(&self) -> bool {
        self.saved.as_ref().is_none_or(|s| s.part.is_none())
    }

    /// What was kept of an assignment with this mask. A predicate selects its
    /// rows only on the node, which compares them.
    pub fn part(&self, mask: &MaskSpec) -> Option<&SavedRows> {
        let MaskSpec::Changes(changes) = mask else { return self.saved.as_deref() };
        let [change] = changes.as_slice() else { return None };
        self.rows().find(|s| s.part.as_ref().is_some_and(|part| part.change == *change))
    }

    pub fn errors(&self) -> impl Iterator<Item = (Option<&String>, &String)> {
        self.rows()
            .flat_map(move |s| {
                s.ids
                    .iter()
                    .enumerate()
                    .map(move |(i, uid)| (Some(uid), s.messages.get(i).unwrap_or(&self.message)))
            })
            .chain(self.saved.as_ref().is_none_or(|s| s.consumed.is_some()).then_some((None, &self.message)))
    }

    pub fn count(&self) -> u64 {
        let rows = self.saved.as_ref().filter(|s| s.consumed.is_none());
        rows.map_or(1, |_| self.rows().map(|s| s.missing.len() as u64).sum())
    }
}
