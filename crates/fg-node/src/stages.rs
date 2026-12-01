//! What a lease computes, from the IR and the catalog state the lease carries: its 1→1 column
//! stages and its 1→N expansion.

use crate::batcher::Policy;
use crate::engine::Lease;
use crate::expand::Spec;
use fg_logic::ir::{self, LeaseIr, Name, Node, OpSpec, Param};
use fg_logic::keys;
use fg_model::ids::{FileId, Key};
use fg_model::record::{Coverage, File};
use fg_model::wire::RunRef;
use fg_model::{Error, Result};
use std::collections::BTreeSet;

/// A 1→1 column op of a lease.
pub struct Stage {
    pub column: String,
    pub op: OpSpec,
    /// The call's parameters, in name order.
    pub params: Vec<(String, Param)>,
    /// The call-site constants digest of `cell_key`.
    pub constants: Vec<u8>,
    pub store: ir::Store,
    /// `{op_key} ∪ keeps(op_key)`.
    pub keys: Vec<Key>,
    /// The table's coverage rows.
    pub coverage: Vec<Coverage>,
    /// The committed cache runs under `keys`, newest first.
    pub cache: Vec<File>,
    /// Worker processes.
    pub slots: usize,
}

impl Stage {
    /// A stored op over `args` (each a parameter of the column's name), with no constants, keeps
    /// or cache, on one worker.
    pub fn new(column: &str, op: OpSpec, args: Vec<String>) -> Stage {
        let (keys, column, store) = (vec![op.op_key], column.to_owned(), ir::Store::Stored);
        let params = args.into_iter().map(|a| (a.clone(), Param::Column { column: a, fields: vec![] }));
        let (params, constants, coverage, cache) = (params.collect(), vec![], vec![], vec![]);
        Stage { column, op, params, constants, store, keys, coverage, cache, slots: 1 }
    }

    /// The recipe key of the stage's cells.
    pub(crate) fn recipe(&self) -> Key {
        keys::recipe_key(&self.op.op_key, &self.constants, &keys::binding(self.params.iter().map(|p| &p.1)))
    }

    pub(crate) fn policy(&self) -> Policy {
        let retries = self.op.exec.retries.max(1);
        let timeout = self.op.exec.timeout_ms.map(std::time::Duration::from_millis);
        Policy { retries, timeout, backoff: Default::default() }
    }
}

/// The 1→1 stages of a lease, each after the stages whose columns it reads.
pub(crate) fn stages(lease: &Lease, ir: &LeaseIr) -> Result<Vec<Stage>> {
    let mut names: Vec<&Name> = vec![];
    // Only columns order; a loop component's row calls read each other through the engine.
    let mut left: Vec<&Name> = ir.run.iter().filter(|n| matches!(n, Name::Column { .. })).collect();
    while !left.is_empty() {
        let ready = |n: &Name| ir.graph.deps(n).iter().all(|d| !left.contains(&d) || d == n);
        let (now, later): (Vec<&Name>, Vec<&Name>) = left.iter().partition(|n| ready(n));
        if now.is_empty() {
            return Err(Error::Invalid("the lease's ops read each other in a cycle".into()));
        }
        (names, left) = ([names, now].concat(), later);
    }
    let state = &lease.state;
    let keeps = |k: Key| state.keeps.iter().chain(&lease.options.keep).filter(move |(n, _)| *n == k);
    let files: Vec<File> = state.files.iter().filter(|f| f.table_id == lease.table).cloned().collect();
    let mut stages: Vec<Stage> = vec![];
    for name in names {
        let (Name::Column { column, .. }, Some(Node::Column { op, params, constants, store })) =
            (name, ir.graph.nodes.get(name))
        else {
            continue;
        };
        let mut st = Stage::new(column, op.clone(), vec![]);
        st.params = params.clone().into_iter().collect();
        (st.constants, st.store) = (constants.0.to_vec(), *store);
        st.keys.extend(keeps(op.op_key).flat_map(|(_, kept)| kept.iter().copied()));
        st.coverage = state.coverage.iter().filter(|c| c.table_id == lease.table).cloned().collect();
        // Coverage holds while what the column read is current and no stage it reads reruns there.
        let mut read = vec![];
        crate::stamp::leaves(&st.params, &mut read);
        let upstream = stages.iter().filter(|u: &&Stage| read.iter().any(|r| r.0 == u.column));
        let upstream: Vec<BTreeSet<FileId>> = upstream.map(crate::stamp::covered).collect();
        let now = |c: &Coverage| fg_store::keep::reads(&c.column_name, c.fragment, &state.recipes, &files);
        let open = |c: &Coverage| upstream.iter().any(|u| !u.contains(&c.fragment)) || c.files_read != now(c);
        st.coverage.retain(|c| c.column_name != *column || !open(c));
        let runs = state.cache.iter().filter(|(k, _)| st.keys.contains(k));
        st.cache = runs.flat_map(|(k, runs)| runs.iter().map(|r| cache_file(r, *k, column))).collect();
        if lease.options.refresh.contains(&op.op_key) {
            (st.coverage, st.cache) = (vec![], vec![]); // `refresh=`: every row is called again
        }
        let workers = lease.env.workers.iter().find(|w| w.ops.iter().any(|l| l.op == op.name));
        st.slots = workers.map_or(1, |w| w.count.max(1) as usize);
        stages.push(st);
    }
    Ok(stages)
}

/// The 1→N op of a lease, if it runs one: a row-producing op over a driving table.
pub(crate) fn expansion(lease: &Lease, ir: &LeaseIr) -> Result<Option<Spec>> {
    for name in &ir.run {
        let Some(Node::Rows { op, params, constants, over: Some(over), id_field, by: None }) =
            ir.graph.nodes.get(name)
        else {
            continue;
        };
        let over = lease.heads.iter().find(|h| &h.0 == over).map(|h| h.1);
        let over =
            over.ok_or_else(|| Error::Invalid(format!("the lease has no head of {name:?}'s input")))?;
        let (op, params) = (op.clone(), params.clone().into_iter().collect());
        let (constants, id_field) = (constants.0.to_vec(), id_field.clone());
        let rank = fg_logic::loops::writer_of(&ir.graph, name).and_then(|w| w.1);
        let name = if let Name::Rows(n) = name { n.clone() } else { String::new() };
        return Ok(Some(Spec { name, op, params, constants, id_field, over, rank }));
    }
    Ok(None)
}

/// The cache run `r` of `op_key` as a file row.
fn cache_file(r: &RunRef, op_key: Key, column: &str) -> File {
    let (column_name, op_key, value_type) = (Some(column.to_owned()), Some(op_key), None);
    let (tail_start, tail_end, retired, extra) = (r.tail.start, r.tail.end, None, String::new());
    File {
        table_id: r.table,
        id: r.file,
        fragment: r.file,
        column_name,
        op_key,
        value_type,
        version: 0,
        rows: 0,
        tail_start,
        tail_end,
        size: 0,
        retired,
        extra,
    }
}

#[cfg(test)]
#[path = "tests/stages.rs"]
mod tests;
