//! View plans (core-model §5 "Set-based views"): which inputs a view reads live, and the Z-set
//! rules its node driver applies.
//!
//! A view reads the live edges of the producers this job runs and the committed state of every
//! other table it reads. Every row on an edge has a weight: `Rows` are +1, a `Void` of a row the
//! view read is −1. Linear operators pass the weight through. Each aggregate keeps the state
//! its kind needs: one weighted running value; the running extreme, recomputed when a −1 removes
//! it; DataFusion's own value set for COUNT DISTINCT; or the touched groups recomputed from stored
//! rows. Each touched group becomes one upsert of its row, sent on as −old/+new.

use crate::ir::{GraphSpec, Name, Node, Selection, Store, Target};
use crate::loops::ViewReads;
use std::collections::{BTreeMap, BTreeSet};

/// What a view reads.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Inputs {
    /// Producers this job runs: the view follows their edges.
    pub live: Vec<Name>,
    /// Tables whose rows nothing in this job writes: read at the lease version.
    pub committed: Vec<String>,
}

pub fn inputs(g: &GraphSpec, sel: &Selection, view: &str, view_reads: &ViewReads) -> Inputs {
    let mut out = Inputs::default();
    let unstored = |node: &Node| matches!(node, Node::Column { store: Store::Unstored, .. });
    for t in view_reads.get(view).into_iter().flatten() {
        let writes = |(n, node): &(&Name, &Node)| n.table() == Some(t) && !unstored(node);
        let running: Vec<&Name> =
            g.nodes.iter().filter(writes).map(|(n, _)| n).filter(|n| sel.run.contains(n)).collect();
        if running.iter().all(|n| matches!(n, Name::Column { .. })) {
            out.committed.push(t.clone());
        }
        out.live.extend(running.into_iter().cloned());
    }
    out
}

/// `fg.graph` groups (R6): a listed member's deps inside its group run, even stored ones, and so do
/// a member column's own table writers in the group; deps outside keep `GraphSpec::select`'s rule,
/// so a group's other outputs never run. `groups`: name → members.
pub fn expand_groups(g: &GraphSpec, groups: &BTreeMap<String, BTreeSet<Name>>, sel: &mut Selection) {
    let mut stack: Vec<(Name, &BTreeSet<Name>)> = vec![];
    for members in groups.values() {
        stack.extend(sel.run.iter().filter(|n| members.contains(*n)).map(|n| (n.clone(), members)));
    }
    while let Some((name, members)) = stack.pop() {
        let column = matches!(name, Name::Column { .. });
        let own = |n: &&Name| column && !matches!(n, Name::Column { .. }) && n.table() == name.table();
        let writers: Vec<Name> =
            g.nodes.keys().filter(own).filter(|n| members.contains(*n)).cloned().collect();
        for dep in g.deps(&name).into_iter().chain(writers) {
            let unstored = matches!(g.nodes.get(&dep), Some(Node::Column { store: Store::Unstored, .. }));
            if members.contains(&dep) || unstored {
                sel.read.remove(&dep);
                if sel.run.insert(dep.clone()) {
                    stack.push((dep, members));
                }
            } else if !sel.run.contains(&dep) {
                sel.read.insert(dep);
            }
        }
    }
}

/// The state an aggregate keeps under ±1 weights.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Agg {
    /// One weighted running value: COUNT, SUM, AVG, VAR, STDDEV, COVAR, CORR, REGR, BIT_XOR.
    Weighted,
    /// MIN and MAX: the running extreme; a −1 that removes it recomputes the group.
    Extreme,
    /// COUNT DISTINCT: DataFusion's value set.
    Distinct,
    /// Anything else (MEDIAN, ARRAY_AGG, UDAFs): touched groups recompute from stored rows.
    Recompute,
}

/// The kind of aggregate function `name` (any case); `distinct` for `f(DISTINCT x)`.
pub fn agg(name: &str, distinct: bool) -> Agg {
    match name.to_ascii_lowercase().as_str() {
        "count" if distinct => Agg::Distinct,
        "min" | "max" => Agg::Extreme,
        "count" | "sum" | "avg" | "mean" | "bit_xor" | "corr" => Agg::Weighted,
        n if ["var", "stddev", "covar", "regr_"].iter().any(|p| n.starts_with(p)) => Agg::Weighted,
        _ => Agg::Recompute,
    }
}

/// The deltas a touched group sends on: −1 for its old row, +1 for its new one; a group whose
/// weight fell to 0 has no new row (a delete), an unchanged row sends nothing.
pub fn upsert<R: PartialEq>(old: Option<R>, new: Option<R>) -> Vec<(R, i8)> {
    match (old, new) {
        (Some(o), Some(n)) if o == n => vec![],
        (old, new) => old.map(|o| (o, -1)).into_iter().chain(new.map(|n| (n, 1))).collect(),
    }
}

impl GraphSpec {
    /// Targets run with their values, unstored, unnamed and never `stored` prerequisites (a never stored
    /// table's writers and rows too, and those of the tables a view `reads`); stored producers are
    /// read, except inside a listed member's group.
    pub fn select_stored(&self, stored: impl Fn(&str) -> bool, reads: &crate::loops::ViewReads) -> Selection {
        let names = |t: &Target| match t {
            Target::Column { table, column } => {
                vec![Name::Column { table: table.clone(), column: column.clone() }]
            }
            Target::Table(t) => self.nodes.keys().filter(|n| n.table() == Some(t)).cloned().collect(),
            Target::Value(v) => vec![Name::Value(v.clone())],
            Target::Writer { table, source } => {
                vec![Name::Writer { table: table.clone(), source: source.clone() }]
            }
        };
        let listed: BTreeSet<Name> = self.targets.iter().flat_map(names).collect();
        let mut sel = Selection::default();
        let mut stack: Vec<Name> = listed.iter().cloned().collect();
        while let Some(name) = stack.pop() {
            let unstored = match &name {
                Name::Rows(t) | Name::View(t) => t.starts_with('_') || !stored(t),
                Name::Writer { table, .. } => !stored(table),
                Name::Value(_) => true, // its consumers take it as of the inputs this job reads
                _ => matches!(self.nodes.get(&name), Some(Node::Column { store: Store::Unstored, .. })),
            };
            if !(listed.contains(&name) || unstored) {
                sel.read.insert(name);
            } else if sel.run.insert(name.clone()) {
                let tables: Vec<&String> = match &name {
                    Name::Column { table, .. } if !stored(table) => vec![table],
                    Name::View(v) => reads.get(v).into_iter().flatten().collect(),
                    _ => vec![],
                };
                let rows = tables.into_iter().flat_map(|t| self.rows_of(t));
                let rows = rows.filter(|n| !matches!(n, Name::Column { .. })).cloned();
                stack.extend(self.deps(&name).into_iter().chain(rows));
            }
        }
        expand_groups(self, &self.groups, &mut sel);
        sel
    }
}

#[cfg(test)]
#[path = "tests/view.rs"]
mod tests;
