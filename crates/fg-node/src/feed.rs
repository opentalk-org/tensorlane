//! What a lease reads (core-model §5 "One feed by read position"): its stages, from the IR and
//! the catalog state the lease carries, and the feed of its input.
//!
//! A feed reads the committed fragments of the input at the lease version, in fragment and `_pos`
//! order, with the computed columns overlaid as SQL sees them, then the live edge events. A live
//! row at or below the last committed position read is dropped, so no position is read twice
//! across the switch.

use crate::batcher::Policy;
use crate::engine::{Driver, Event, Lease};
use crate::expand::Spec;
use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, BooleanArray, RecordBatch};
use fg_logic::commit::{Decision, per_row};
use fg_logic::ir::{self, LeaseIr, Name, Node, OpSpec, Param};
use fg_logic::keys;
use fg_model::formats::{CellRun, Loc};
use fg_model::ids::{FileId, FileName, Key, Pos, TableId};
use fg_model::record::Coverage;
use fg_model::record::File;
use fg_model::wire::{Msg, RunRef};
use fg_model::{Error, Result};
use fg_store::cellrun_io::{self, Ref};
use fg_store::keymap::{self, Run};
use fg_store::objstore::Store;
use futures::StreamExt;
use lance::deps::datafusion::arrow::compute::filter_record_batch;
use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

/// Events read ahead of the drivers.
const AHEAD: usize = 8;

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
        keys::recipe_key(&self.op.op_key, &self.constants)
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
    let mut left: Vec<&Name> = ir.run.iter().collect();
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
    let mut stages = vec![];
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
        let runs = state.cache.iter().filter(|(k, _)| st.keys.contains(k));
        st.cache = runs.flat_map(|(k, runs)| runs.iter().map(|r| cache_file(r, *k, column))).collect();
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
        return Ok(Some(Spec { op, params, constants, id_field, over }));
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

/// Bytes of cell values a stage keeps of the runs it read for hits.
const HIT_BUDGET: usize = 64 << 20;

/// What `covered` reads of a coverage row: the fragment ids in `files_read`.
fn fragment(name: &str) -> Option<FileId> {
    match name.parse() {
        Ok(FileName::Fragment(id)) => Some(id),
        _ => None,
    }
}

/// The fragments where every row has a cell of the stage's recipe (or a kept one).
pub(crate) fn covered(stage: &Stage) -> BTreeSet<FileId> {
    let recipes: Vec<Key> = stage.keys.iter().map(|k| keys::recipe_key(k, &stage.constants)).collect();
    let ours = |c: &&Coverage| c.column_name == stage.column && recipes.contains(&c.recipe);
    let covered = stage.coverage.iter().filter(ours).filter(|c| {
        let read: Vec<FileId> = c.files_read.split(',').filter_map(fragment).collect();
        per_row(Some((c.op_key, &read)), &[c.fragment], &stage.keys, None) == Decision::Covered
    });
    covered.map(|c| c.fragment).collect()
}

/// A stage's cache: its key-map runs, and the cell runs it read for hits, least recent first,
/// holding at most `budget` bytes of values (one run at least).
pub(crate) struct Hits {
    cache: Vec<File>,
    runs: Vec<Run>,
    pub(crate) read: Mutex<VecDeque<(FileId, Arc<CellRun>)>>,
    pub(crate) budget: usize,
}

impl Hits {
    pub(crate) fn new(store: &Store, cache: &[File]) -> Hits {
        let run = |f: &File| Run {
            path: format!("{}/data/c{}.lance", store.table_path(f.table_id), f.id.0).into(),
            tail: f.tail_start..f.tail_end,
        };
        let (runs, cache) = (cache.iter().map(run).collect(), cache.to_vec());
        Hits { cache, runs, read: Mutex::default(), budget: HIT_BUDGET }
    }

    /// Where each key's value is, if a run holds it.
    pub(crate) async fn probe(&self, store: &Store, keys: &[Key]) -> Result<Vec<Option<Loc>>> {
        match self.runs.is_empty() || keys.is_empty() {
            true => Ok(vec![None; keys.len()]),
            false => keymap::lookup::<Loc>(store, &self.runs, keys).await,
        }
    }

    /// A hit's value from its cell run, and where that run holds it.
    pub(crate) async fn get(&self, store: &Store, loc: Loc) -> Result<(ArrayRef, Ref)> {
        let f = self.cache.iter().find(|f| f.id == loc.file);
        let f = f.ok_or_else(|| Error::Corrupt(format!("cache entry in unknown file c{}", loc.file.0)))?;
        let at = Ref { table: f.table_id, file: f.id, row: loc.row };
        let cached = {
            let mut read = self.read.lock().unwrap();
            let at = read.iter().position(|r| r.0 == loc.file);
            at.and_then(|i| read.remove(i)).inspect(|r| read.push_back(r.clone())).map(|r| r.1)
        };
        let run = match cached {
            Some(run) => run,
            None => {
                let run = Arc::new(cellrun_io::read(store, f).await?);
                let mut read = self.read.lock().unwrap();
                read.push_back((loc.file, run.clone()));
                let size = |r: &(FileId, Arc<CellRun>)| r.1.values.get_array_memory_size();
                let mut held: usize = read.iter().map(size).sum();
                while held > self.budget && read.len() > 1 {
                    held -= read.pop_front().as_ref().map_or(0, size);
                }
                run
            }
        };
        Ok((run.values.slice(loc.row as usize, loc.n as usize), at))
    }
}

/// The feed of the drivers' input: its committed rows at the lease version, then `live`.
pub(crate) fn feed(
    store: Store,
    lease: &Lease,
    drivers: &[Box<dyn Driver>],
    live: mpsc::Receiver<Msg>,
) -> Result<mpsc::Receiver<Result<Event>>> {
    let input = drivers.iter().flat_map(|d| d.inputs()).next();
    let t = input.ok_or_else(|| Error::Invalid("the lease reads no table".into()))?.table;
    let state = &lease.state;
    let files: Vec<File> = state.files.iter().filter(|f| f.table_id == t).cloned().collect();
    let fragments: Vec<FileId> = match &lease.region.fragments {
        Some(only) => only.clone(),
        None => files.iter().filter(|f| f.id == f.fragment && f.retired.is_none()).map(|f| f.id).collect(),
    };
    let head = lease.heads.iter().find(|h| h.1 == t).and_then(|h| h.2);
    let version = lease.lance.iter().find(|l| l.0 == t).map(|l| l.1).or(head);
    let recipes = state.recipes.iter().filter(|r| r.table_id == t).cloned().collect::<Vec<_>>();
    let (tx, rx) = mpsc::channel(AHEAD);
    tokio::spawn(async move {
        let mut cursor: Option<Pos> = None;
        for fragment in version.map_or(vec![], |_| fragments) {
            let v = version.expect("fragments are read at a version");
            let rows =
                fg_store::tables::fragment_rows(&store, t, v, fragment, files.clone(), recipes.clone()).await;
            let mut rows = match rows {
                Ok(rows) => rows,
                Err(e) => return drop(tx.send(Err(e)).await),
            };
            while let Some(batch) = rows.next().await {
                let batch = batch.and_then(|b| high(&b, &mut cursor).map(|()| b));
                let ev = batch.map(|batch| Event { table: t, msg: Msg::Rows { batch, file: fragment } });
                if tx.send(ev).await.is_err() {
                    return;
                }
            }
        }
        follow(t, cursor, live, tx).await
    });
    Ok(rx)
}

/// Forwards the live events of `t`, dropping rows at or below `cursor`.
pub(crate) async fn follow(
    t: TableId,
    cursor: Option<Pos>,
    mut live: mpsc::Receiver<Msg>,
    tx: mpsc::Sender<Result<Event>>,
) {
    while let Some(msg) = live.recv().await {
        let msg = match (msg, &cursor) {
            (Msg::Rows { batch, file }, Some(c)) => match above(&batch, c) {
                Ok(batch) if batch.num_rows() == 0 => continue,
                Ok(batch) => Ok(Msg::Rows { batch, file }),
                Err(e) => Err(e),
            },
            (msg, _) => Ok(msg),
        };
        if tx.send(msg.map(|msg| Event { table: t, msg })).await.is_err() {
            return;
        }
    }
}

/// The positions of `batch`, when it has `_pos`.
fn positions(batch: &RecordBatch) -> Result<Option<Vec<Pos>>> {
    let Some(list) = batch.column_by_name("_pos") else { return Ok(None) };
    let list = list.as_list_opt::<i32>().ok_or_else(|| Error::Invalid("_pos is not a list".into()))?;
    Ok(Some(Pos::from_arrow(list)?))
}

/// Raises `cursor` to the highest position of `batch`.
fn high(batch: &RecordBatch, cursor: &mut Option<Pos>) -> Result<()> {
    if let Some(top) = positions(batch)?.and_then(|p| p.into_iter().max()) {
        *cursor = cursor.take().max(Some(top));
    }
    Ok(())
}

/// The rows of `batch` above `cursor`.
fn above(batch: &RecordBatch, cursor: &Pos) -> Result<RecordBatch> {
    let Some(positions) = positions(batch)? else { return Ok(batch.clone()) };
    let keep = BooleanArray::from_iter(positions.iter().map(|p| Some(p > cursor)));
    Ok(filter_record_batch(batch, &keep)?)
}

#[cfg(test)]
#[path = "tests/feed.rs"]
mod tests;
