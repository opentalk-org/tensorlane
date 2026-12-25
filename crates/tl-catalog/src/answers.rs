//! Which computed answers belong to a result (docs/runtime.md, REFRESH).
//!
//! A call can answer differently each time, so equal inputs alone do not say
//! which stored answer a branch shows. Each REFRESH therefore marks what it
//! computes, and a later run reuses an answer only under the marks of its own
//! branch. Without marks a result accepts the answers of every branch.
use serde::{Deserialize, Serialize};
use tl_core::Hash;

/// More refreshes in part than this only cost calls: the oldest answers are
/// computed again instead of found.
const DEPTH: usize = 8;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Answers {
    /// Newest first. An empty mark stands for the answers before any REFRESH.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub marks: Vec<Hash>,
    /// The marks below the active replacements, which an UNREFRESH restores.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub below: Vec<Hash>,
}

impl Answers {
    /// Stands for the run until its admission names it, so that a preview and
    /// its run have equal plans.
    const RUN: &str = "run";

    pub fn is_plain(&self) -> bool {
        self.marks.is_empty() && self.below.is_empty()
    }

    /// For a call that has no result here: those of its executable, if any.
    pub fn inherit(marks: Option<&Vec<Hash>>) -> Self {
        Self { marks: marks.cloned().unwrap_or_default(), below: Vec::new() }
    }

    /// Only answers computed by this run count from now on.
    pub fn renew(&mut self) {
        self.marks = vec![Self::RUN.into()];
    }

    /// Answers computed by this run count before the earlier ones.
    pub fn extend(&mut self) {
        if self.marks.is_empty() {
            self.marks.push(Hash::default());
        }
        self.marks.insert(0, Self::RUN.into());
        self.marks.truncate(DEPTH);
    }

    pub fn renewed(&self) -> bool {
        Self::is_new(&self.marks)
    }

    /// Whether this run is the first of these marks.
    pub fn is_new(marks: &[Hash]) -> bool {
        marks.first().is_some_and(|mark| mark == Self::RUN)
    }

    /// Give the marks of this run their final name.
    pub fn name(marks: &mut [Hash], run: &str) {
        for mark in marks.iter_mut().filter(|mark| *mark == Self::RUN) {
            *mark = run.into();
        }
    }
}
