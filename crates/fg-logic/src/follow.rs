//! Refusals of continuous work (contract streaming.md "follow and loops"; core-model §5): what can
//! never complete over endless input.
//!
//! A table is endless when a loop member writes it, or under `follow=True` when an op this job
//! runs writes it; a copy or view of an endless table is endless too. Editable inputs are live under
//! follow, but not endless. Over endless input a live-live join, a window function or `LIMIT` never
//! completes, nor does a call waiting for its return (a value, `Table.result()`, an init value). A
//! call cannot read its own live output. A GROUP BY over live input is accepted: Z-set deltas
//! maintain it (`view`).

use crate::ir::{GraphSpec, Name, Node, Param, Selection};
use crate::loops::ViewReads;
use crate::refuse::PlanError;
use std::collections::{BTreeMap, BTreeSet};

/// What SQL planning found in a view (fg-store `classify`).
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct ViewSql {
    /// The tables a join combines; empty without a join.
    pub joined: Vec<String>,
    pub window: bool,
    pub limit: bool,
}

/// The tables no run of this job ever completes.
pub fn endless(sel: &Selection, follow: bool, loops: &[Vec<Name>], views: &ViewReads) -> BTreeSet<String> {
    let ops = sel.run.iter().filter(|n| follow && matches!(n, Name::Rows(_)));
    let mut out: BTreeSet<String> =
        loops.iter().flatten().chain(ops).filter_map(Name::table).map(Into::into).collect();
    loop {
        let reads_endless = |n: &&Name| match n {
            Name::Writer { source, .. } => out.contains(source),
            Name::View(v) => views.get(v).is_some_and(|r| !r.is_disjoint(&out)),
            _ => false,
        };
        let more: Vec<String> =
            sel.run.iter().filter(reads_endless).filter_map(Name::table).map(Into::into).collect();
        let before = out.len();
        out.extend(more);
        if out.len() == before {
            return out;
        }
    }
}

pub fn check(
    g: &GraphSpec,
    sel: &Selection,
    follow: bool,
    loops: &[Vec<Name>],
    views: &ViewReads,
    sql: &BTreeMap<String, ViewSql>,
) -> Result<(), PlanError> {
    let endless = endless(sel, follow, loops, views);
    let running = || g.nodes.iter().filter(|(n, _)| sel.run.contains(n));
    let waits = |v: &str| match g.nodes.get(&Name::Value(v.into())) {
        Some(node) if sel.run.contains(&Name::Value(v.into())) => {
            node.streams().into_iter().find(|t| endless.contains(*t))
        }
        _ => None,
    };
    for (name, node) in running() {
        if let (Name::Rows(t), Node::Rows { over, .. }) = (name, node) {
            if node.streams().contains(&t.as_str()) {
                return Err(PlanError::OwnStream { table: t.clone() });
            }
            if over.as_ref() == Some(t) {
                return Err(PlanError::OwnTableLive { table: t.clone() });
            }
        }
        for p in node.params().values() {
            if let Param::Value { value, .. } = p
                && waits(value).is_some()
            {
                return Err(PlanError::InitWaits { name: label(name), value: value.clone() });
            }
        }
    }
    for (name, node) in running() {
        let results = node.params().values().filter_map(|p| match p {
            Param::Result { table, .. } => endless.get(table).map(String::as_str),
            _ => None,
        });
        let streamed = match name {
            Name::Value(v) => waits(v),
            _ => None,
        };
        if let Some(t) = streamed.into_iter().chain(results).next() {
            return Err(PlanError::CompletionWait { name: label(name), table: t.into() });
        }
    }
    for v in sel.run.iter().filter_map(|n| if let Name::View(v) = n { Some(v) } else { None }) {
        let Some(s) = sql.get(v) else { continue };
        let over = views.get(v).is_some_and(|r| !r.is_disjoint(&endless));
        let live_join = s.joined.iter().filter(|t| endless.contains(*t)).count() >= 2;
        let what = [
            (live_join, "a join of two live inputs"),
            (over && s.window, "a window function"),
            (over && s.limit, "LIMIT"),
        ];
        if let Some((_, what)) = what.into_iter().find(|w| w.0) {
            return Err(PlanError::EndlessView { view: v.clone(), what: what.into() });
        }
    }
    Ok(())
}

/// A node's table, value or actor name.
fn label(name: &Name) -> String {
    match name {
        Name::Column { table, column } => format!("{table}.{column}"),
        n => n.table().map_or_else(
            || match n {
                Name::Value(v) | Name::Actor(v) => v.clone(),
                _ => unreachable!("only values and actors have no table"),
            },
            Into::into,
        ),
    }
}

#[cfg(test)]
#[path = "tests/follow.rs"]
mod tests;
