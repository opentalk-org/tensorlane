//! What a lease reads (core-model §5 "One feed by read position"): its stages, from the IR and
//! the catalog state the lease carries, and the feed of its input.
//!
//! A feed reads the committed fragments of the input at the lease version, in `_pos` order, with the computed columns overlaid as SQL sees them, then the live edge events. A live
//! row at or below the last committed position read is dropped, so no position is read twice
//! across the switch.

use crate::batcher::Policy;
use crate::engine::{Driver, Event, InputSpec, Lease};
use crate::expand::Spec;
use arrow_array::cast::AsArray;
use arrow_array::{BooleanArray, RecordBatch};
use fg_logic::ir::{self, LeaseIr, Name, Node, OpSpec, Param};
use fg_logic::keys;
use fg_model::ids::{FileId, GenId, Key, Pos, TableId};
use fg_model::record::{Coverage, File};
use fg_model::wire::Notice;
use fg_model::wire::{Mark, Msg, RunRef};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use lance::deps::datafusion::arrow::compute::filter_record_batch;
use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

/// Fragments read at once for an input read in arrival order.
const UNORDERED: usize = 4;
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
        self.recipe_of(&self.op.op_key)
    }

    /// The recipe key of the stage's cells under op key `k` (its own, or one it keeps).
    pub(crate) fn recipe_of(&self, k: &Key) -> Key {
        keys::recipe_key(k, &self.constants, &ir::binding(self.params.iter().map(|p| &p.1)))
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

/// One input table of the drivers: whether any reads it in `_pos` order, and the columns read
/// (`None`: all of them, for a driver that lists none).
#[derive(Clone)]
struct Input {
    table: TableId,
    ordered: bool,
    columns: Option<BTreeSet<String>>,
}

/// The columns of `spec`, with the system columns every driver needs; `None` when it lists none.
fn listed(spec: &InputSpec) -> Option<BTreeSet<String>> {
    let base = ["_rowaddr", "_id", "_pos", "__fg_h"].map(String::from).into_iter();
    (!spec.columns.is_empty()).then(|| base.chain(spec.columns.iter().cloned()).collect())
}

/// The drivers' input tables in first-use order, their specs merged.
fn inputs(drivers: &[Box<dyn Driver>]) -> Vec<Input> {
    let mut inputs: Vec<Input> = vec![];
    // A table a driver writes reaches the lease's drivers that write too from the engine (a loop).
    let writes: BTreeSet<TableId> = drivers.iter().filter_map(|d| d.writes()).collect();
    let fed = |d: &dyn Driver| {
        let own = d.writes().is_some();
        d.inputs().into_iter().filter(|s| !own || !writes.contains(&s.table)).collect::<Vec<_>>()
    };
    for spec in drivers.iter().flat_map(|d| fed(d.as_ref())) {
        let at = inputs.iter().position(|i| i.table == spec.table);
        let Some(i) = at.map(|i| &mut inputs[i]) else {
            inputs.push(Input { table: spec.table, ordered: spec.ordered, columns: listed(&spec) });
            continue;
        };
        i.ordered |= spec.ordered;
        i.columns = i.columns.take().zip(listed(&spec)).map(|(a, b)| a.into_iter().chain(b).collect());
    }
    inputs
}

/// `batch` with only `columns`, in its own order.
fn project(batch: RecordBatch, columns: &Option<BTreeSet<String>>) -> Result<RecordBatch> {
    let Some(columns) = columns else { return Ok(batch) };
    let schema = batch.schema();
    let keep: Vec<usize> =
        (0..schema.fields().len()).filter(|i| columns.contains(schema.field(*i).name())).collect();
    Ok(batch.project(&keep)?)
}

/// The fragments of the first input not yet read. The feed opens the next one only once a driver
/// took the first batch of the one before (`started`), so it reads at most one fragment ahead, and
/// a steal can take every fragment no driver started.
pub(crate) struct Fragments {
    left: Mutex<VecDeque<FileId>>,
    room: tokio::sync::Semaphore,
}

pub(crate) type Queue = Arc<Fragments>;
type Events = mpsc::Receiver<Result<Event>>;

impl Fragments {
    pub(crate) fn new(left: Vec<FileId>, gated: bool) -> Queue {
        let room = tokio::sync::Semaphore::new(if gated { 1 } else { tokio::sync::Semaphore::MAX_PERMITS });
        Arc::new(Fragments { left: Mutex::new(left.into()), room })
    }

    pub(crate) async fn next(&self) -> Option<FileId> {
        self.room.acquire().await.ok()?.forget();
        self.left.lock().unwrap().pop_front()
    }

    /// A driver took the first batch of a fragment: the feed may open the next.
    pub(crate) fn started(&self) {
        self.room.add_permits(1);
    }

    #[cfg(test)]
    pub(crate) fn left(&self) -> usize {
        self.left.lock().unwrap().len()
    }

    /// Gives up those of `take` not opened yet.
    pub(crate) fn steal(&self, take: &[FileId]) -> Vec<FileId> {
        let mut left = self.left.lock().unwrap();
        let gave: Vec<FileId> = left.iter().filter(|f| take.contains(f)).copied().collect();
        left.retain(|f| !gave.contains(f));
        gave
    }
}

/// The committed rows of input `i` at the lease version: merged in `_pos` order when it is read in
/// order (`merge`), in fragment order when it is the first input of a gated feed, else up to
/// `UNORDERED` fragments at once in arrival order. The lease's region applies to the first input.
fn committed(
    store: Store,
    lease: &Lease,
    i: &Input,
    (first, gated): (bool, bool),
) -> (BoxStream<'static, Result<(FileId, RecordBatch)>>, Queue) {
    let (t, state) = (i.table, &lease.state);
    let files: Vec<File> = state.files.iter().filter(|f| f.table_id == t).cloned().collect();
    let fragments: Vec<FileId> = match &lease.region.fragments {
        Some(only) if first => only.clone(),
        _ => files.iter().filter(|f| f.id == f.fragment && f.retired.is_none()).map(|f| f.id).collect(),
    };
    let head = lease.heads.iter().find(|h| h.1 == t).and_then(|h| h.2);
    let queue = Fragments::new(fragments, gated && first);
    let Some(v) = lease.lance.iter().find(|l| l.0 == t).map(|l| l.1).or(head) else {
        return (futures::stream::empty().boxed(), queue);
    };
    let recipes = state.recipes.iter().filter(|r| r.table_id == t).cloned().collect::<Vec<_>>();
    let keeps: Arc<std::collections::BTreeMap<_, _>> = Arc::new(state.keeps.iter().cloned().collect());
    let columns = i.columns.clone();
    let next = |q: Queue| async move { q.next().await.map(|f| (f, q)) };
    let open = futures::stream::unfold(queue.clone(), next).map(move |f| {
        let (store, files, recipes, columns, keeps) =
            (store.clone(), files.clone(), recipes.clone(), columns.clone(), keeps.clone());
        async move {
            let rows =
                fg_store::tables::fragment_rows(&store, t, v, f, files, (recipes, &keeps), None).await?;
            Ok::<_, Error>(rows.map(move |b| Ok((f, project(b?, &columns)?))))
        }
    });
    let rows = match (i.ordered, first && gated) {
        (true, false) => {
            let all = open.buffered(UNORDERED).map_ok(StreamExt::boxed).try_collect::<Vec<_>>();
            futures::stream::once(all).map_ok(merge::by_pos).try_flatten().boxed()
        }
        (true, true) => open.buffered(1).try_flatten().boxed(),
        (false, _) => open.buffered(UNORDERED).try_flatten_unordered(UNORDERED).boxed(),
    };
    (if first { rows } else { ahead(rows) }, queue) // a later input's GETs overlap the first's
}

pub(crate) use merge::Rescan;

/// The feed of the drivers' inputs: the committed rows of each input table at the lease version,
/// then `live` (the edge of the first input). An input with no live edge ends after its committed
/// rows. A `gated` feed opens the first input's fragments one at a time, see `Fragments`.
pub(crate) fn feed(
    store: Store,
    lease: &Lease,
    drivers: &[Box<dyn Driver>],
    (live, gated, notices): (mpsc::Receiver<(GenId, Msg)>, bool, Option<mpsc::Receiver<Notice>>),
) -> Result<(Events, (TableId, Queue))> {
    let inputs = inputs(drivers);
    let Some(first) = inputs.first().map(|i| i.table) else {
        // Every table it reads comes from its own drivers (a loop component): a closed feed.
        return Ok((mpsc::channel(1).1, (lease.table, Fragments::new(vec![], false))));
    };
    let edge = |t: TableId| lease.inputs.iter().any(|i| i.table == t);
    let weighted =
        |t: TableId| drivers.iter().filter(|d| d.inputs().iter().any(|i| i.table == t)).all(|d| d.weighted());
    let watched =
        inputs.iter().filter(|i| !edge(i.table)).map(|i| (i.table, weighted(i.table), i.columns.clone()));
    let watch = notices.map(|n| (merge::Watch::new(store.clone(), lease, watched.collect()), n));
    let followed: Vec<TableId> = watch.iter().flat_map(|w| w.0.tables()).collect();
    let read = |i: &Input| (i.table, committed(store.clone(), lease, i, (i.table == first, gated)));
    let reads: Vec<_> = inputs.iter().map(read).collect();
    let queue = reads[0].1.1.clone();
    let reads: Vec<_> = reads.into_iter().map(|(t, (rows, _))| (t, rows)).collect();
    let edge = lease.inputs.iter().find(|i| i.table == first);
    let writers = edge.map_or(vec![], |i| i.producers.iter().map(|p| p.0).collect());
    let ordered = inputs[0].ordered && edge.is_none_or(|i| i.ordered);
    let marks = drivers.iter().all(|d| d.advances());
    let live = merge::Live { rx: live, writers, ordered, marks };
    let marks = live.marks && live.ordered;
    let columns = inputs.into_iter().next().and_then(|i| i.columns);
    let ((tx, rx), limit) = (mpsc::channel(AHEAD), lease.options.limit.map_or(usize::MAX, |n| n as usize));
    tokio::spawn(async move {
        let mut cursor: Option<Pos> = None;
        for (t, mut rows) in reads {
            let mut left = if t == first { limit } else { usize::MAX }; // `limit=` caps root reads
            while left > 0
                && let Some(read) = rows.next().await
            {
                let read = read.and_then(|(f, b)| {
                    let b = b.slice(0, b.num_rows().min(left));
                    left -= b.num_rows();
                    (t == first).then(|| high(&b, &mut cursor)).transpose()?;
                    Ok((f, b))
                });
                let ev = read.map(|(file, batch)| Event { table: t, msg: Msg::Rows { batch, file } });
                if tx.send(ev).await.is_err() {
                    return;
                }
            }
            let end = t != first && !followed.contains(&t);
            if end && tx.send(Ok(Event { table: t, msg: Msg::Mark(Mark::End) })).await.is_err() {
                return;
            }
        }
        // Nothing at or below the committed read comes live: drivers that keep positions say so.
        let advanced = cursor
            .clone()
            .filter(|_| marks)
            .map(|c| Event { table: first, msg: Msg::Mark(Mark::Advanced(c)) });
        if let Some(ev) = advanced
            && tx.send(Ok(ev)).await.is_err()
        {
            return;
        }
        merge::follow(first, cursor, live, tx, columns, watch).await
    });
    Ok((rx, (first, queue)))
}

/// The positions of `batch`, when it has `_pos`.
fn positions(batch: &RecordBatch) -> Result<Option<Vec<Pos>>> {
    let Some(list) = batch.column_by_name("_pos") else { return Ok(None) };
    let list = list.as_list_opt::<i32>().ok_or_else(|| Error::Invalid("_pos is not a list".into()))?;
    Ok(Some(Pos::from_arrow(list)?))
}

/// Raises `cursor` to the highest position of `batch`.
fn high(batch: &RecordBatch, cursor: &mut Option<Pos>) -> Result<()> {
    *cursor = cursor.take().max(positions(batch)?.and_then(|p| p.into_iter().max()));
    Ok(())
}

/// The rows of `batch` above `cursor`.
fn above(batch: &RecordBatch, cursor: &Pos) -> Result<RecordBatch> {
    let Some(positions) = positions(batch)? else { return Ok(batch.clone()) };
    let keep = BooleanArray::from_iter(positions.iter().map(|p| Some(p > cursor)));
    Ok(filter_record_batch(batch, &keep)?)
}

#[path = "merge.rs"]
pub(crate) mod merge;
#[cfg(test)]
#[path = "tests/feed.rs"]
mod tests;

/// `rows`, read from now on by a task of its own, one batch ahead of the reader.
fn ahead<T: Send + 'static>(mut rows: BoxStream<'static, T>) -> BoxStream<'static, T> {
    let (tx, rx) = mpsc::channel(1);
    tokio::spawn(async move {
        while tx.send(rows.next().await?).await.is_ok() {}
        Some(())
    });
    futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|r| (r, rx)) }).boxed()
}
