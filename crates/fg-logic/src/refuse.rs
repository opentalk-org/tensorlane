//! Refusals before execution: rules over the IR, its selection and recorded facts. Every text is
//! pinned by `tests/testdata/plan_errors.txt`.

use crate::ir::{Arg, GraphSpec, Name, Node, Selection, Target};
use fg_model::ids::Key;
use std::collections::{BTreeMap, BTreeSet};

/// Columns are named `table.column`.
#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub enum PlanError {
    #[error("two different ops are named {name:?}; give one of them another name")]
    NameClash { name: String },
    #[error(
        "{column} was stored by other code than op {op} here; list it in run() to recompute it"
    )]
    ChangedUpstream { column: String, op: String },
    #[error("{column} has no recorded code or stored output; list it in run() to compute it")]
    NoRecordedCode { column: String },
    #[error("{by} reads {column}, which is neither an input column nor computed")]
    MissingInput { column: String, by: String },
    #[error("table {table} is listed, but nothing listed reads it")]
    UnreadTable { table: String },
    #[error(
        "{consumer} reads live table {table} directly and through {via}, which is not listed; list {via} in run()"
    )]
    Diamond {
        consumer: String,
        table: String,
        via: String,
    },
    #[error("{column} waits on value {value}, which reads its own table {table}")]
    WaitsOnOwnTable {
        column: String,
        value: String,
        table: String,
    },
}

/// What the catalog records for a column.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Recorded {
    Input,
    /// Computed under its current recipe's op key.
    Computed(Key),
}

/// The facts refusals read, fetched for the graph's names only.
#[derive(Clone, Debug, Default)]
pub struct Facts {
    pub columns: BTreeMap<(String, String), Recorded>,
    /// The tables each view reads, from SQL planning.
    pub view_reads: BTreeMap<String, BTreeSet<String>>,
}

/// The first refusal of a plan.
pub fn check(g: &GraphSpec, sel: &Selection, facts: &Facts) -> Result<(), PlanError> {
    let mut ops: BTreeMap<&str, &Key> = BTreeMap::new();
    for node in g.nodes.values() {
        let (Node::Column { op, .. } | Node::Value { op, .. }) = node else {
            continue;
        };
        if *ops.entry(&op.name).or_insert(&op.op_key) != &op.op_key {
            return Err(PlanError::NameClash {
                name: op.name.clone(),
            });
        }
    }
    let listed = g.targets.iter().filter_map(|t| match t {
        Target::Table(t) => Some(t.as_str()),
        _ => None,
    });
    let producing = sel
        .run
        .iter()
        .filter(|n| matches!(n, Name::Writer { .. } | Name::View(_)));
    let live: BTreeSet<&str> = producing
        .filter_map(Name::table)
        .chain(listed.clone())
        .collect();
    for name in &sel.run {
        if let (Name::Column { table, .. }, Some(Node::Column { args, .. })) =
            (name, g.nodes.get(name))
        {
            for arg in args {
                arg_rule(g, sel, facts, name, table, arg)?;
            }
        }
        let reads = tables_read(g, name, facts);
        for via in g.deps(name).iter().filter(|d| sel.read.contains(d)) {
            let (Name::Column { table, .. } | Name::Writer { source: table, .. }) = via else {
                continue;
            };
            if live.contains(table.as_str()) && reads.contains(table.as_str()) {
                let (consumer, table, via) = (label(name), table.clone(), label(via));
                return Err(PlanError::Diamond {
                    consumer,
                    table,
                    via,
                });
            }
        }
    }
    for name in &sel.read {
        let (Name::Column { table, column }, Some(Node::Column { op, .. })) =
            (name, g.nodes.get(name))
        else {
            continue;
        };
        match facts.columns.get(&(table.clone(), column.clone())) {
            Some(Recorded::Computed(k)) if *k == op.op_key => {}
            Some(Recorded::Computed(_)) => {
                return Err(PlanError::ChangedUpstream {
                    column: label(name),
                    op: op.name.clone(),
                });
            }
            _ => {
                return Err(PlanError::NoRecordedCode {
                    column: label(name),
                });
            }
        }
    }
    for table in listed {
        let editable = g.nodes.keys().all(|n| n.table() != Some(table));
        if editable
            && !sel
                .run
                .iter()
                .any(|n| tables_read(g, n, facts).contains(table))
        {
            return Err(PlanError::UnreadTable {
                table: table.into(),
            });
        }
    }
    Ok(())
}

/// The rules for one argument of a running column `name` of `table`.
fn arg_rule(
    g: &GraphSpec,
    sel: &Selection,
    facts: &Facts,
    name: &Name,
    table: &str,
    arg: &Arg,
) -> Result<(), PlanError> {
    match arg {
        Arg::Column(c) => {
            let defined = g.nodes.contains_key(&Name::Column {
                table: table.into(),
                column: c.clone(),
            });
            if !defined && !facts.columns.contains_key(&(table.into(), c.clone())) {
                return Err(PlanError::MissingInput {
                    column: format!("{table}.{c}"),
                    by: label(name),
                });
            }
        }
        Arg::Value(v) => {
            let value = Name::Value(v.clone());
            let own = matches!(g.nodes.get(&value), Some(Node::Value { reads, .. }) if reads.iter().any(|t| t == table));
            if own && sel.run.contains(&value) {
                let (column, value, table) = (label(name), v.clone(), table.into());
                return Err(PlanError::WaitsOnOwnTable {
                    column,
                    value,
                    table,
                });
            }
        }
    }
    Ok(())
}

/// The tables `name` reads directly.
fn tables_read<'a>(g: &'a GraphSpec, name: &'a Name, facts: &'a Facts) -> BTreeSet<&'a str> {
    match (name, g.nodes.get(name)) {
        (Name::Column { table, .. }, _) | (Name::Writer { source: table, .. }, _) => {
            [table.as_str()].into()
        }
        (Name::View(v), _) => facts
            .view_reads
            .get(v)
            .into_iter()
            .flatten()
            .map(String::as_str)
            .collect(),
        (_, Some(Node::Value { reads, .. })) => reads.iter().map(String::as_str).collect(),
        _ => BTreeSet::new(),
    }
}

/// `table.column`, or the name of a table or value.
fn label(name: &Name) -> String {
    match name {
        Name::Column { table, column } => format!("{table}.{column}"),
        Name::Writer { table, .. } | Name::View(table) | Name::Value(table) => table.clone(),
    }
}

#[cfg(test)]
#[path = "tests/refuse.rs"]
mod tests;
