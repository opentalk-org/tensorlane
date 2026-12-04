//! Refusals before execution: rules over the IR, its selection and recorded facts. Every text is
//! pinned by `tests/testdata/plan_errors.txt`.

use crate::ir::{GraphSpec, Name, Node, Param, Selection, Target};
use fg_model::ids::Key;
use std::collections::{BTreeMap, BTreeSet};

/// Columns are named `table.column`.
#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub enum PlanError {
    #[error("two different ops are named {name:?}; give one of them another name")]
    NameClash { name: String },
    #[error("{column} was stored by other code than op {op} here; list it in run() to recompute it")]
    ChangedUpstream { column: String, op: String },
    #[error("{column} has no recorded code or stored output; list it in run() to compute it")]
    NoRecordedCode { column: String },
    #[error(
        "{column} was computed on a limit= sample only, an incomplete input here; list it in run() to compute it in full"
    )]
    Sampled { column: String },
    #[error("{by} reads {column}, which is neither an input column nor computed")]
    MissingInput { column: String, by: String },
    #[error("table {table} is listed, but nothing listed reads it")]
    UnreadTable { table: String },
    #[error(
        "{consumer} reads live table {table} directly and through {via}, which is not listed; list {via} in run()"
    )]
    Diamond { consumer: String, table: String, via: String },
    #[error("{column} waits on value {value}, which reads its own table {table}")]
    WaitsOnOwnTable { column: String, value: String, table: String },
    #[error("op {op} is both kept and refreshed; keep= and refresh= exclude each other")]
    KeepWithRefresh { op: String },
    #[error("keep names op {op}, which this run does not run")]
    KeepNotRun { op: String },
    #[error("op {op} has no earlier code that wrote the same output to keep")]
    NothingToKeep { op: String },
    #[error("refresh names op {op}, which this run does not run")]
    RefreshNotRun { op: String },
    #[error("refresh of op {op} maps to something that is not a view selecting _id values")]
    SliceNotView { op: String },
    #[error("{table}.result() needs one call's return value, but {table} is written by {why}")]
    ResultOfRows { table: String, why: String },
    #[error("op {op} batches by cost column {column}, which its table does not have as a number")]
    UnknownCost { op: String, column: String },
    #[error("the writers {writers} of {table} give column {column} different types")]
    WriterTypes { table: String, column: String, writers: String },
    #[error("table {table} copies itself through its writers")]
    SelfCopy { table: String },
    #[error("view {view} uses {what} over endless op output, which never completes")]
    EndlessView { view: String, what: String },
    #[error("{name} waits for {table} to complete, but {table} is endless here (follow=True or a loop)")]
    CompletionWait { name: String, table: String },
    #[error("{table} streams its own live output")]
    OwnStream { table: String },
    #[error("{table} expands its own rows live")]
    OwnTableLive { table: String },
    #[error("{name} is initialized from value {value}, which waits on endless input")]
    InitWaits { name: String, value: String },
}

/// What the catalog records for a column.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Recorded {
    Input,
    /// Computed under its current recipe's op key.
    Computed(Key),
    /// Computed under that op key by a `limit=` run only: some rows have no cell.
    Sampled(Key),
}

/// The facts refusals read, fetched for the graph's names only.
#[derive(Clone, Debug, Default)]
pub struct Facts {
    pub columns: BTreeMap<(String, String), Recorded>,
    /// The tables each view reads, from SQL planning.
    pub view_reads: BTreeMap<String, BTreeSet<String>>,
    /// The `(table, column)` pairs each planned view actually reads.
    pub view_cols: BTreeMap<String, BTreeSet<(String, String)>>,
    /// Tables whose current stored rows were written by a `limit=` run only.
    pub sampled_tables: BTreeSet<String>,
    /// The op key that last wrote each output: a column, or `Rows(table)` (for `keep=`).
    pub outputs: BTreeMap<Name, Key>,
    /// Column names and Arrow type text forms of each table writers copy.
    pub schemas: BTreeMap<String, Vec<(String, String)>>,
}

/// The first refusal of a plan.
pub fn check(g: &GraphSpec, sel: &Selection, facts: &Facts) -> Result<(), PlanError> {
    let mut ops: BTreeMap<&str, &Key> = BTreeMap::new();
    for node in g.nodes.values() {
        let (Node::Column { op, .. }
        | Node::Value { op, .. }
        | Node::Rows { op, .. }
        | Node::Actor { op, .. }) = node
        else {
            continue;
        };
        if *ops.entry(&op.name).or_insert(&op.op_key) != &op.op_key {
            return Err(PlanError::NameClash { name: op.name.clone() });
        }
    }
    let listed = g.targets.iter().filter_map(|t| match t {
        Target::Table(t) => Some(t.as_str()),
        _ => None,
    });
    let producing = sel.run.iter().filter(|n| matches!(n, Name::Writer { .. } | Name::View(_)));
    let live: BTreeSet<&str> = producing.filter_map(Name::table).chain(listed.clone()).collect();
    for name in &sel.run {
        let over = match (name, g.nodes.get(name)) {
            (Name::Column { table, .. }, Some(node)) => Some((table, node)),
            (Name::Rows(_), Some(node @ Node::Rows { over: Some(over), .. })) => Some((over, node)), // 1→N
            _ => None,
        };
        for (table, arg) in
            over.into_iter().flat_map(|(t, node)| node.leaves().into_iter().map(move |a| (t, a)))
        {
            arg_rule(g, sel, facts, name, table, arg)?;
        }
        let reads = tables_read(g, name, facts);
        for &table in &reads {
            let writes_rows =
                sel.run.iter().any(|n| n.table() == Some(table) && !matches!(n, Name::Column { .. }));
            if !writes_rows && facts.sampled_tables.contains(table) {
                return Err(PlanError::Sampled { column: table.to_string() });
            }
        }
        if let Name::View(v) = name {
            for (table, col) in facts.view_cols.get(v).into_iter().flatten() {
                let col_name = Name::Column { table: table.clone(), column: col.clone() };
                if sel.run.contains(&col_name) {
                    continue;
                }
                if let Some(Node::Column { op, .. }) = g.nodes.get(&col_name) {
                    check_col(g, facts, &col_name, table, col, op)?;
                } else if matches!(
                    facts.columns.get(&(table.clone(), col.clone())),
                    Some(Recorded::Sampled(_))
                ) {
                    return Err(PlanError::Sampled { column: format!("{table}.{col}") });
                }
            }
        }
        if let Some(node) = g.nodes.get(name) {
            for p in node.params().values() {
                if let Param::Stream { table, column: None, .. } = p {
                    for ((t, c), rec) in &facts.columns {
                        if t == table
                            && matches!(rec, Recorded::Sampled(_))
                            && !sel.run.contains(&Name::Column { table: t.clone(), column: c.clone() })
                        {
                            return Err(PlanError::Sampled { column: format!("{t}.{c}") });
                        }
                    }
                }
            }
        }
        for via in g.deps(name).iter().filter(|d| sel.read.contains(d)) {
            let (Name::Column { table, .. } | Name::Writer { source: table, .. }) = via else {
                continue;
            };
            if live.contains(table.as_str()) && reads.contains(table.as_str()) {
                let (consumer, table, via) = (label(g, name), table.clone(), label(g, via));
                return Err(PlanError::Diamond { consumer, table, via });
            }
        }
    }
    for name in &sel.read {
        let (Name::Column { table, column }, Some(Node::Column { op, .. })) = (name, g.nodes.get(name))
        else {
            continue;
        };
        check_col(g, facts, name, table, column, op)?;
    }
    for table in listed {
        let editable = g.nodes.keys().all(|n| n.table() != Some(table));
        if editable && !sel.run.iter().any(|n| tables_read(g, n, facts).contains(table)) {
            return Err(PlanError::UnreadTable { table: table.into() });
        }
    }
    Ok(())
}

/// Checks an unlisted computed column `name` against its recorded catalog state.
fn check_col(
    g: &GraphSpec,
    facts: &Facts,
    name: &Name,
    table: &str,
    column: &str,
    op: &crate::ir::OpSpec,
) -> Result<(), PlanError> {
    match facts.columns.get(&(table.to_owned(), column.to_owned())) {
        Some(Recorded::Computed(k)) if *k == op.op_key => Ok(()),
        Some(Recorded::Sampled(k)) if *k == op.op_key => Err(PlanError::Sampled { column: label(g, name) }),
        Some(Recorded::Computed(_) | Recorded::Sampled(_)) => {
            Err(PlanError::ChangedUpstream { column: label(g, name), op: op.name.clone() })
        }
        _ => Err(PlanError::NoRecordedCode { column: label(g, name) }),
    }
}

/// The rules for one argument of a running column `name` of `table`.
fn arg_rule(
    g: &GraphSpec,
    sel: &Selection,
    facts: &Facts,
    name: &Name,
    table: &str,
    arg: &Param,
) -> Result<(), PlanError> {
    match arg {
        Param::Column { column: c, .. } => {
            let defined = g.nodes.contains_key(&Name::Column { table: table.into(), column: c.clone() });
            // Rows this run produces (a writer, an op or a view) have their columns at run time.
            let produced =
                sel.run.iter().any(|n| n.table() == Some(table) && !matches!(n, Name::Column { .. }));
            if !defined && !produced && !facts.columns.contains_key(&(table.into(), c.clone())) {
                return Err(PlanError::MissingInput { column: format!("{table}.{c}"), by: label(g, name) });
            }
        }
        Param::Value { value: v, .. } => {
            let value = Name::Value(v.clone());
            // A cycle when it reads the table whole, or a column that depends on `name`.
            let cyclic =
                |c: &String| depends_on(g, &Name::Column { table: table.into(), column: c.clone() }, name);
            let reads = |p: &Param| {
                matches!(p, Param::Stream { table: t, column, .. }
                if t == table && column.as_ref().is_none_or(cyclic))
            };
            let own =
                matches!(g.nodes.get(&value), Some(n @ Node::Value { .. }) if n.params().values().any(reads));
            if own && sel.run.contains(&value) {
                let (column, value, table) = (label(g, name), v.clone(), table.into());
                return Err(PlanError::WaitsOnOwnTable { column, value, table });
            }
        }
        _ => unreachable!("leaves are columns and values"),
    }
    Ok(())
}

/// Whether `from` equals `target` or transitively depends on it in `g`.
fn depends_on(g: &GraphSpec, from: &Name, target: &Name) -> bool {
    let (mut seen, mut stack) = (BTreeSet::new(), vec![from.clone()]);
    while let Some(cur) = stack.pop() {
        if &cur == target {
            return true;
        }
        if seen.insert(cur.clone()) {
            stack.extend(g.deps(&cur));
        }
    }
    false
}

/// The tables `name` reads directly.
fn tables_read<'a>(g: &'a GraphSpec, name: &'a Name, facts: &'a Facts) -> BTreeSet<&'a str> {
    match (name, g.nodes.get(name)) {
        (Name::Column { table, .. }, _) | (Name::Writer { source: table, .. }, _) => [table.as_str()].into(),
        (Name::View(v), _) => facts.view_reads.get(v).into_iter().flatten().map(String::as_str).collect(),
        (_, Some(n @ Node::Rows { over: Some(t), .. })) => {
            n.streams().into_iter().chain([t.as_str()]).collect()
        }
        (_, Some(node)) => node.streams().into_iter().collect(),
        _ => BTreeSet::new(),
    }
}

/// `table.column`, or the name of a table or value.
/// How an error names `name`: an unnamed node (`_…`, an op's output no table names) by its op.
fn label(g: &GraphSpec, name: &Name) -> String {
    match (name, g.nodes.get(name)) {
        (
            Name::Rows(t) | Name::Actor(t) | Name::Value(t),
            Some(Node::Rows { op, .. } | Node::Actor { op, .. } | Node::Value { op, .. }),
        ) if t.starts_with('_') => {
            format!("op {}", op.name)
        }
        (Name::Column { table, column }, _) => format!("{table}.{column}"),
        (Name::Writer { table, .. } | Name::View(table) | Name::Value(table), _) => table.clone(),
        (Name::Rows(table) | Name::Actor(table), _) => table.clone(),
    }
}

#[cfg(test)]
#[path = "tests/refuse.rs"]
mod tests;
