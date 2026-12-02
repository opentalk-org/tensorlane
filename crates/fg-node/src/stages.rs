//! What a lease computes, from the IR and the catalog state the lease carries: its 1→1 column
//! stages and its 1→N expansion.

use crate::batcher::Policy;
use crate::engine::Lease;
use crate::expand::Spec;
use arrow_array::{Array, ArrayRef, new_null_array};
use arrow_schema::Field;
use fg_logic::commit::{CellLoc, Decision, per_row};
use fg_logic::ir::{self, LeaseIr, Name, Node, OpSpec, Param};
use fg_logic::keys;
use fg_model::formats::{CellRun, Loc};
use fg_model::ids::{FileId, FileName, Key};
use fg_model::record::{Coverage, File};
use fg_model::wire::RunRef;
use fg_model::{Error, Result};
use fg_store::cellrun_io::{self, Ref};
use fg_store::keymap::{self, Run};
use fg_store::objstore::Store;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
type Meta = crate::batcher::Meta;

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
    /// The streams it reads, at their versions (K19): its cell keys take them.
    pub streams: Vec<Key>,
    /// The type its op declares (`Op.returns`): its cells' type when no cell has one.
    pub declared: Option<arrow_schema::DataType>,
}

impl Stage {
    /// A stored op over `args` (each a parameter of the column's name), with no constants, keeps
    /// or cache, on one worker.
    pub fn new(column: &str, op: OpSpec, args: Vec<String>) -> Stage {
        let (keys, column, store) = (vec![op.op_key], column.to_owned(), ir::Store::Stored);
        let params = args.into_iter().map(|a| (a.clone(), Param::Column { column: a, fields: vec![] }));
        let (params, constants, coverage, cache) = (params.collect(), vec![], vec![], vec![]);
        let (slots, streams, declared) = (1, vec![], None);
        Stage { column, op, params, constants, store, keys, coverage, cache, slots, streams, declared }
    }

    /// The recipe key of the stage's cells.
    pub(crate) fn recipe(&self) -> Key {
        let binding = keys::binding(self.params.iter().map(|p| &p.1));
        keys::recipe_at(keys::recipe_key(&self.op.op_key, &self.constants, &binding), &self.streams)
    }

    /// The recipe its cell files carry for their coverage: as read when it reads streams, else none
    /// (zero: the catalog's).
    pub(crate) fn read(&self) -> Key {
        if self.streams.is_empty() { Key::default() } else { self.recipe() }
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
        let upstream: Vec<BTreeSet<FileId>> = upstream.map(covered).collect();
        let now = |c: &Coverage| fg_store::keep::reads(&c.column_name, c.fragment, &state.recipes, &files);
        let open = |c: &Coverage| upstream.iter().any(|u| !u.contains(&c.fragment)) || c.files_read != now(c);
        st.coverage.retain(|c| c.column_name != *column || !open(c));
        let runs = state.cache.iter().filter(|(k, _)| st.keys.contains(k));
        st.cache = runs.flat_map(|(k, runs)| runs.iter().map(|r| cache_file(r, *k, column))).collect();
        if lease.options.refresh.contains(&op.op_key) {
            (st.coverage, st.cache) = (vec![], vec![]); // `refresh=`: every row is called again
        }
        st.streams = streams(lease, &st.params)?;
        let declared = state.declared.iter().find(|d| d.0 == lease.table && d.1 == *column);
        let declared =
            declared.map(|d| fg_store::schema::field_of(column, Some(d.2.as_str()))).transpose()?;
        st.declared = declared.map(|f| f.data_type().clone());
        let workers = lease.env.workers.iter().find(|w| w.ops.iter().any(|l| l.op == op.name));
        st.slots = workers.map_or(1, |w| w.count.max(1) as usize);
        stages.push(st);
    }
    Ok(stages)
}

/// The streams `params` read, keyed at the versions the lease reads (K19).
fn streams(lease: &Lease, params: &[(String, Param)]) -> Result<Vec<Key>> {
    let at = |t: &str| lease.heads.iter().find(|h| h.0 == t).map(|h| (h.1, h.2));
    let streams = keys::streams_at(params.iter().map(|p| &p.1), at);
    streams.ok_or_else(|| Error::Invalid("the lease has no head of a stream it reads".into()))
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
        let (op, params): (_, Vec<_>) = (op.clone(), params.clone().into_iter().collect());
        let (constants, id_field) = (constants.0.to_vec(), id_field.clone());
        let rank = fg_logic::loops::writer_of(&ir.graph, name).and_then(|w| w.1);
        let name = if let Name::Rows(n) = name { n.clone() } else { String::new() };
        let streams = streams(lease, &params)?;
        return Ok(Some(Spec { name, op, params, constants, id_field, over, rank, streams }));
    }
    Ok(None)
}

/// The cache run `r` of `op_key` as a file row.
fn cache_file(r: &RunRef, op_key: Key, column: &str) -> File {
    let (column_name, op_key, value_type) = (Some(column.to_owned()), Some(op_key), r.value_type.clone());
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
        size: r.size,
        retired,
        extra,
        span: String::new(),
    }
}

/// Bytes of cell values a stage keeps of the runs it read for hits.
const HIT_BUDGET: usize = 64 << 20;

/// The fragments where every row has a cell of the stage's recipe (or a kept one).
pub(crate) fn covered(stage: &Stage) -> BTreeSet<FileId> {
    let binding = keys::binding(stage.params.iter().map(|p| &p.1));
    let recipe = |k: &Key| keys::recipe_at(keys::recipe_key(k, &stage.constants, &binding), &stage.streams);
    let recipes: Vec<Key> = stage.keys.iter().map(recipe).collect();
    let ours = |c: &&Coverage| c.column_name == stage.column && recipes.contains(&c.recipe);
    let fragment = |n: &str| match n.parse() {
        Ok(FileName::Fragment(id)) => Some(id),
        _ => None,
    };
    let covered = stage.coverage.iter().filter(ours).filter(|c| {
        let read: Vec<FileId> = c.files_read.split(',').filter_map(fragment).collect();
        per_row(Some((c.op_key, &read)), &[c.fragment], &stage.keys, None) == Decision::Covered
    });
    covered.map(|c| c.fragment).collect()
}

/// A hit's value, where its run holds it, and the value's field metadata.
type Hit = (ArrayRef, Ref, Meta);

/// A stage's cache: its key-map runs, and the cell runs it read for hits, least recent first,
/// holding at most `budget` bytes of values (one run at least).
pub(crate) struct Hits {
    pub(crate) cache: Vec<File>,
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
    pub(crate) async fn probe(&self, store: &Store, keys: &[Key]) -> Result<Vec<Option<CellLoc>>> {
        match self.runs.is_empty() || keys.is_empty() {
            true => Ok(vec![None; keys.len()]),
            false => keymap::lookup::<CellLoc>(store, &self.runs, keys).await,
        }
    }

    /// The values of the hits at `locs`, each with where its run holds it. The runs not held yet
    /// are read in one parallel step (their own values, sized: no HEAD). Unless `read`, a hit of
    /// a typed run is a null of its type: its cell is a reference, and nothing reads its value.
    pub(crate) async fn values(&self, store: &Store, locs: &[Loc], read: bool) -> Result<Vec<Hit>> {
        let file = |id: FileId| self.cache.iter().find(|f| f.id == id);
        let file =
            |id| file(id).ok_or_else(|| Error::Corrupt(format!("cache entry in unknown file c{}", id.0)));
        let typed = |f: &File| f.value_type.as_deref().and_then(|t| serde_json::from_str::<Field>(t).ok());
        let held = |id: FileId| self.read.lock().unwrap().iter().any(|r| r.0 == id);
        let wanted: BTreeMap<FileId, &File> =
            locs.iter().map(|l| Ok((l.file, file(l.file)?))).collect::<Result<_>>()?;
        let wanted: Vec<&File> =
            wanted.into_values().filter(|f| (read || typed(f).is_none()) && !held(f.id)).collect();
        let got =
            futures::future::try_join_all(wanted.iter().map(|f| cellrun_io::read_own(store, f))).await?;
        let mut held = self.read.lock().unwrap();
        held.extend(wanted.iter().zip(got).map(|(f, run)| (f.id, Arc::new(run))));
        let value = |l: &Loc| {
            let f = file(l.file)?;
            let at = Ref { table: f.table_id, file: f.id, row: l.row };
            Ok(match (held.iter().find(|r| r.0 == l.file), typed(f)) {
                (Some((_, r)), _) => (r.values.slice(l.row as usize, l.n as usize), at, r.value_meta.clone()),
                (None, Some(t)) => (new_null_array(t.data_type(), l.n as usize), at, t.metadata().clone()),
                (None, None) => return Err(Error::Corrupt(format!("run c{} read, not held", f.id.0))),
            })
        };
        let out = locs.iter().map(value).collect::<Result<Vec<_>>>()?;
        let size = |r: &(FileId, Arc<CellRun>)| r.1.values.get_array_memory_size();
        let mut bytes: usize = held.iter().map(size).sum();
        while bytes > self.budget && held.len() > 1 {
            bytes -= held.pop_front().as_ref().map_or(0, size);
        }
        Ok(out)
    }
}

/// Records in `known` the hits of `c` (probed `p`) that it leaves as references, unread.
pub(crate) fn unread(c: &crate::cell::Column<'_>, p: &crate::cell::Probed, known: &mut crate::stamp::Known) {
    if !c.read_hits.load(std::sync::atomic::Ordering::Relaxed) {
        let rows = p.open.iter().zip(&p.hits).filter_map(|(r, h)| Some((*r, (*h)?)));
        known.insert(c.stage.column.clone(), rows.collect());
    }
}

/// `batch` with the unread values (`known`) that the misses of `c` (probed `p`, but rows in
/// `skip`) pass to its calls: read from the runs that hold them, they leave `known`.
pub(crate) async fn fill(
    (columns, c): (&[crate::cell::Column<'_>], &crate::cell::Column<'_>),
    (p, skip): (&crate::cell::Probed, &BTreeSet<usize>),
    known: &mut crate::stamp::Known,
    mut batch: arrow_array::RecordBatch,
) -> Result<arrow_array::RecordBatch> {
    let misses: Vec<usize> = p.open.iter().zip(&p.hits).filter(|h| h.1.is_none()).map(|h| *h.0).collect();
    let mut leaves = vec![];
    crate::stamp::leaves(&c.stage.params, &mut leaves);
    for (column, _) in leaves {
        let Some(rows) = known.get_mut(column) else { continue };
        let want: Vec<(usize, CellLoc)> =
            misses.iter().filter(|r| !skip.contains(r)).filter_map(|r| Some((*r, rows.remove(r)?))).collect();
        let from = columns.iter().find(|x| x.stage.column == column);
        let (Some(from), false) = (from, want.is_empty()) else { continue };
        let locs: Vec<Loc> = want.iter().map(|w| w.1.at).collect();
        let (i, values) =
            (batch.schema().index_of(column)?, from.hits.values(&from.store, &locs, true).await?);
        let old = batch.column(i).clone();
        let cast = values.iter().map(|v| fg_store::schema::cast(column, &v.0, old.data_type()));
        let arrays: Vec<ArrayRef> = std::iter::once(Ok(old.clone())).chain(cast).collect::<Result<_>>()?;
        let mut at: Vec<(usize, usize)> = (0..batch.num_rows()).map(|r| (0, r)).collect();
        want.iter().enumerate().for_each(|(j, w)| at[w.0] = (j + 1, 0));
        let mut out = batch.columns().to_vec();
        let refs: Vec<&dyn arrow_array::Array> = arrays.iter().map(|a| a.as_ref()).collect();
        out[i] = lance::deps::datafusion::arrow::compute::interleave(&refs, &at)?;
        batch = arrow_array::RecordBatch::try_new(batch.schema(), out)?;
    }
    Ok(batch)
}

#[cfg(test)]
#[path = "tests/stages.rs"]
mod tests;
