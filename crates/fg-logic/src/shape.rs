//! Op shape → `OpPlan {split, region, cache, exec}` (core-model §5, docs/contracts.md §3), and the
//! shape refusals of a run's options and writers.
//!
//! Both roles compute a plan from the same inputs: the coordinator to place and decide, the node
//! to build its drivers. Inputs that need I/O (a view's class from SQL planning, a worker's
//! `count`) come in through `Context`.

use crate::ir::{GraphSpec, Name, Node, Param, Selection};
use crate::refuse::{Facts, PlanError};
use fg_model::rpc::RunOptions;
use std::collections::{BTreeMap, BTreeSet};

/// How an op's input is cut into calls.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Split {
    /// One call per input row.
    PerRow,
    /// `hash(key) mod buckets`, one chain per bucket.
    Bucket { by: By, buckets: u32 },
    /// A `count=N` rank group.
    Group(u32),
    /// One call.
    Single,
}

/// What a bucket's key is.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum By {
    /// A `by=` column.
    Column(String),
    /// A set-based view's group key.
    Group,
}

/// Where the output goes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Region {
    /// The input row's address.
    Cell,
    /// `P++[i]` under the parent row.
    Children,
    /// `[block, …]` per call.
    Range,
    /// `[rank] ++ source pos`.
    Writer,
    /// The whole table: set-view groups by first emission.
    Table,
}

/// What reuse is keyed on.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Cache {
    /// Coverage, then one key-map probe per cell.
    Cells,
    /// 1→N parents: `done(n)` entries.
    Entries,
    /// A chain of links per call.
    Chain,
    /// A view: driving-fragment coverage, or Z-set snapshot links.
    View,
    /// One chain for a loop component.
    Loop,
    /// Actors: restart from the last link, no reply hits.
    None,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Exec {
    Worker,
    Sql,
    Actor,
    System,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct OpPlan {
    pub split: Split,
    pub region: Region,
    pub cache: Cache,
    pub exec: Exec,
}

/// A view's class, from SQL planning (fg-store `classify`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ViewKind {
    RowLocal,
    SetBased,
}

/// The facts a plan needs beyond the IR.
#[derive(Clone, Debug, Default)]
pub struct Context {
    pub views: BTreeMap<String, ViewKind>,
    /// `WorkerDef.count` of each op's worker, by op name (K14); 1 when absent.
    pub ranks: BTreeMap<String, u32>,
    /// `P`, fixed per project.
    pub buckets: u32,
    /// Loop components (`loops::components`).
    pub loops: Vec<Vec<Name>>,
}

impl Context {
    fn in_loop(&self, name: &Name) -> bool {
        self.loops.iter().any(|c| c.contains(name))
    }
}

/// The plan of node `name`; `None` for a name the graph does not define (a `Target::Column` of a
/// stored column puts such names in `Selection::run`). Inside a loop component every op shares one chain, and every row
/// written gets `[block, i]` (core-model §2 order rule); a cell stays on its row.
pub fn plan(g: &GraphSpec, name: &Name, ctx: &Context) -> Option<OpPlan> {
    let node = g.nodes.get(name)?;
    let streams = !node.streams().is_empty();
    let chain = |split| (split, Region::Range, Cache::Chain, Exec::Worker);
    let single = |op: &str| match ctx.ranks.get(op).copied().unwrap_or(1) {
        n if n > 1 && streams => Split::Group(n),
        _ => Split::Single,
    };
    let stream_cache = if streams { Cache::Chain } else { Cache::Cells };
    let (split, region, cache, exec) = match node {
        Node::Column { .. } => (Split::PerRow, Region::Cell, stream_cache, Exec::Worker),
        Node::Rows { by: Some(by), .. } => {
            chain(Split::Bucket { by: By::Column(by.clone()), buckets: ctx.buckets })
        }
        Node::Rows { over: Some(_), .. } => {
            let cache = if streams { Cache::Chain } else { Cache::Entries };
            (Split::PerRow, Region::Children, cache, Exec::Worker)
        }
        Node::Rows { op, over: None, .. } | Node::Value { op, .. } => chain(single(&op.name)),
        Node::Actor { .. } => (Split::Single, Region::Range, Cache::None, Exec::Actor),
        Node::Writer { .. } => (Split::PerRow, Region::Writer, Cache::View, Exec::Sql),
        Node::View { .. } => match name {
            Name::View(v) if ctx.views.get(v) == Some(&ViewKind::SetBased) => {
                let split = Split::Bucket { by: By::Group, buckets: ctx.buckets };
                (split, Region::Table, Cache::View, Exec::Sql)
            }
            _ => (Split::PerRow, Region::Cell, Cache::View, Exec::Sql),
        },
    };
    Some(match ctx.in_loop(name) {
        true if matches!(node, Node::Column { .. }) => OpPlan { split, region, cache: Cache::Loop, exec },
        true => OpPlan { split, region: Region::Range, cache: Cache::Loop, exec },
        false => OpPlan { split, region, cache, exec },
    })
}

/// The first shape refusal of a run: `keep`, `refresh` and slices against what runs, results of
/// row-producing ops, cost columns, and writers.
pub fn check(g: &GraphSpec, sel: &Selection, opts: &RunOptions, facts: &Facts) -> Result<(), PlanError> {
    let running = |op: &str| -> Vec<&Name> { sel.run.iter().filter(|n| op_name(g, n) == Some(op)).collect() };
    for op in &opts.keep {
        if opts.refresh.contains(op) {
            return Err(PlanError::KeepWithRefresh { op: op.clone() });
        }
        if running(op).is_empty() {
            return Err(PlanError::KeepNotRun { op: op.clone() });
        }
        let earlier = |n: &Name| matches!(facts.outputs.get(n), Some(k) if Some(k) != op_key(g, n));
        if !running(op).into_iter().any(earlier) {
            return Err(PlanError::NothingToKeep { op: op.clone() });
        }
    }
    let sliced = opts.slices.iter().map(|s| &s.op);
    if let Some(op) = opts.refresh.iter().chain(sliced).find(|op| running(op).is_empty()) {
        return Err(PlanError::RefreshNotRun { op: op.clone() });
    }
    if let Some(s) = opts.slices.iter().find(|s| s.sql.trim().is_empty()) {
        return Err(PlanError::SliceNotView { op: s.op.clone() });
    }
    for (name, node) in g.nodes.iter().filter(|(n, _)| sel.run.contains(n)) {
        for p in node.params().values() {
            if let Param::Result { table, .. } = p
                && let Some(why) = no_result(g, table)
            {
                return Err(PlanError::ResultOfRows { table: table.clone(), why: why.into() });
            }
        }
        let (Name::Column { table, .. }, Node::Column { op, .. }) = (name, node) else { continue };
        if let Some(cost) = op.exec.batch.as_ref().and_then(|b| b.cost.as_ref()) {
            let col = Name::Column { table: table.clone(), column: cost.clone() };
            let stored = facts.schemas.get(table).and_then(|s| s.iter().find(|c| &c.0 == cost));
            let number = |t: &str| {
                t == "Null" || t.starts_with("Int") || t.starts_with("UInt") || t.starts_with("Float")
            };
            let known =
                g.nodes.contains_key(&col) || facts.columns.contains_key(&(table.clone(), cost.clone()));
            if !known || stored.is_some_and(|(_, t)| !number(t)) {
                return Err(PlanError::UnknownCost { op: op.name.clone(), column: cost.clone() });
            }
        }
    }
    writers(g, facts)
}

/// Why `table.result()` has no single return value, if it has none.
fn no_result(g: &GraphSpec, table: &str) -> Option<&'static str> {
    match g.nodes.get(&Name::Rows(table.into())) {
        Some(Node::Rows { by: Some(_), .. }) => Some("a by= op"),
        Some(Node::Rows { over: Some(_), .. }) => Some("an expansion"),
        Some(_) => None,
        None if g.nodes.keys().any(|n| matches!(n, Name::Writer { table: t, .. } if t == table)) => {
            Some("writers")
        }
        None => None,
    }
}

/// Whether column types `a` and `b` read as one type (`fg_store::schema::widen`'s scalar rules):
/// equal, one null, or both numbers.
fn widens(a: &str, b: &str) -> bool {
    let number = |t: &str| t.starts_with("Int") || t.starts_with("UInt") || t.starts_with("Float");
    a == b || a == "Null" || b == "Null" || (number(a) && number(b))
}

/// Writers of one table must agree on column types, and no table may copy itself.
pub fn writers(g: &GraphSpec, facts: &Facts) -> Result<(), PlanError> {
    let mut sources: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for n in g.nodes.keys() {
        if let Name::Writer { table, source } = n {
            sources.entry(table).or_default().push(source);
        }
    }
    for (table, srcs) in &sources {
        let mut types: BTreeMap<&str, (&str, &str)> = BTreeMap::new();
        let cols = srcs.iter().flat_map(|s| facts.schemas.get(*s).into_iter().flatten().map(move |c| (s, c)));
        for (s, (c, t)) in cols {
            let (first, ty) = *types.entry(c).or_insert((s, t));
            if !widens(ty, t) {
                let (table, column, writers) = (table.to_string(), c.clone(), format!("{first} and {s}"));
                return Err(PlanError::WriterTypes { table, column, writers });
            }
        }
    }
    for start in sources.keys() {
        let (mut seen, mut stack) = (BTreeSet::new(), vec![*start]);
        while let Some(t) = stack.pop() {
            for s in sources.get(t).into_iter().flatten() {
                if s == start {
                    return Err(PlanError::SelfCopy { table: start.to_string() });
                }
                if seen.insert(*s) {
                    stack.push(s);
                }
            }
        }
    }
    Ok(())
}

fn op_of<'a>(g: &'a GraphSpec, name: &Name) -> Option<&'a crate::ir::OpSpec> {
    match g.nodes.get(name)? {
        Node::Column { op, .. } | Node::Value { op, .. } | Node::Rows { op, .. } | Node::Actor { op, .. } => {
            Some(op)
        }
        Node::Writer { .. } | Node::View { .. } => None,
    }
}

/// The op name of an op node.
pub fn op_name<'a>(g: &'a GraphSpec, name: &Name) -> Option<&'a str> {
    op_of(g, name).map(|op| op.name.as_str())
}

fn op_key<'a>(g: &'a GraphSpec, name: &Name) -> Option<&'a fg_model::ids::Key> {
    op_of(g, name).map(|op| &op.op_key)
}

#[cfg(test)]
#[path = "tests/shape.rs"]
mod tests;
