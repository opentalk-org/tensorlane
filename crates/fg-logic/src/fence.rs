//! The fence cascade (core-model §3 step 5): the least fixed point over the same dep graph whose
//! greatest fixed point is the commit closure (`commit::closure`).
//!
//! A fenced gen keeps a frontier: what it committed plus what it received and can close. A gen with
//! a dep on a `[block, i]` file of a fenced gen beyond that frontier read rows that will never
//! commit, so it is fenced too, and so on. A dep on a re-addressable output (a cell run, 1→N
//! children) never cascades: the relet recomputes the same addresses. A `count=N` member fences
//! its whole group.

use fg_model::ids::{FileId, GenId};
use std::collections::BTreeSet;

/// How a dep's file is addressed, from the gen that granted its id (K8).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Producer {
    /// A `[block, i]` file: only that file meets the dep.
    Block,
    /// Addresses any gen of the region can recompute.
    Readdressable,
}

/// A pending part of `consumer` read `file` of `producer` live.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Dep {
    pub consumer: GenId,
    pub producer: GenId,
    pub file: FileId,
    pub kind: Producer,
}

/// Every gen fenced when `seed` is: `within(gen, file)` says `file` is inside `gen`'s frontier.
pub fn cascade(
    seed: &[GenId],
    deps: &[Dep],
    groups: &[Vec<GenId>],
    within: impl Fn(GenId, FileId) -> bool,
) -> BTreeSet<GenId> {
    let mut fenced = BTreeSet::new();
    let mut stack = seed.to_vec();
    while let Some(g) = stack.pop() {
        if !fenced.insert(g) {
            continue;
        }
        stack.extend(groups.iter().filter(|m| m.contains(&g)).flatten());
        let lost = |d: &&Dep| d.producer == g && d.kind == Producer::Block && !within(g, d.file);
        stack.extend(deps.iter().filter(lost).map(|d| d.consumer));
    }
    fenced
}

#[cfg(test)]
#[path = "tests/fence.rs"]
mod tests;
