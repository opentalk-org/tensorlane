//! What a lease reads (core-model §5 "One feed by read position"): its stages, from the IR and
//! the catalog state the lease carries, and the feed of its input.
//!
//! A feed reads the committed fragments of the input at the lease version, in fragment and `_pos`
//! order, with the computed columns overlaid as SQL sees them, then the live edge events. A live
//! row at or below the last committed position read is dropped, so no position is read twice
//! across the switch.

use crate::batcher::Policy;
use crate::bucket::{Buckets, Host};
use crate::chain::{Spec as ChainSpec, Start, Stream};
use crate::engine::{self, Driver, Event, InputSpec, Lease};
use crate::expand::Spec;
use crate::range::Range;
use arrow_array::RecordBatchOptions;
use arrow_array::cast::AsArray;
use arrow_array::{BooleanArray, RecordBatch};
use arrow_schema::Schema;
use fg_logic::ir::{self, LeaseIr, Name, Node, OpSpec, Param};
use fg_logic::keys;
use fg_model::ids::{FileId, Key, Pos, TableId};
use fg_model::record::ChainKind;
use fg_model::record::{Coverage, File};
use fg_model::wire::{Mark, Msg, RunRef};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use lance::deps::datafusion::arrow::compute::filter_record_batch;
use std::collections::BTreeSet;
use std::sync::Arc;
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

/// The chain drivers of a lease: a `Range` per source or stream call (a value op, or a
/// row-producing op with no row input) and `Buckets` per `by=` call. Each starts fresh at link 0:
/// the lease carries no stored link decisions yet.
pub(crate) async fn chains(node: &engine::Node, lease: &Lease, ir: &LeaseIr) -> Result<Vec<Box<dyn Driver>>> {
    let mut drivers: Vec<Box<dyn Driver>> = vec![];
    for (spec, call_key, by) in calls(lease, ir)? {
        let host: Arc<dyn Host> = Arc::new(engine::Calls(node.worker_slots(&lease.env, &spec.op, 1).await?));
        let block = lease.blocks.start;
        drivers.push(match by {
            Some(by) => Box::new(Buckets::new(spec, host, call_key, &by, block, vec![])),
            None => Box::new(Range::new(spec, host, Start { call_key, block, ..Start::default() })),
        });
    }
    Ok(drivers)
}

/// The chain calls of a lease: their spec, call key and `by=` column.
pub(crate) fn calls(lease: &Lease, ir: &LeaseIr) -> Result<Vec<(ChainSpec, Key, Option<String>)>> {
    let mut calls = vec![];
    for name in &ir.run {
        let (op, params, constants, by, value) = match (name, ir.graph.nodes.get(name)) {
            (Name::Value(v), Some(Node::Value { op, params, constants })) => {
                (op, params, constants, None, Some(v))
            }
            (_, Some(Node::Rows { op, params, constants, over: None, by, .. })) => {
                (op, params, constants, by.as_ref(), None)
            }
            _ => continue,
        };
        let head = |t: &str| lease.heads.iter().find(|h| h.0 == t);
        let (mut streams, mut others, mut keys) = (vec![], vec![], vec![]);
        for (param, p) in params {
            let Param::Stream { table, column, .. } = p else {
                others.push((param.clone(), p.clone()));
                continue;
            };
            let h = head(table.as_str())
                .ok_or_else(|| Error::Invalid(format!("the lease has no head of {table}")))?;
            keys.push(keys::stream_key(h.1, column.as_deref()));
            let (param, table, columns) = (param.clone(), table.clone(), column.iter().cloned().collect());
            streams.push(Stream { param, table, id: h.1, columns });
        }
        let one = RecordBatchOptions::new().with_row_count(Some(1));
        let args = crate::stamp::args(
            &others,
            &RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &one)?,
            &[0],
        )?;
        let call_key = keys::cell_key(&op.op_key, &constants.0, &keys);
        let read_version =
            streams.first().and_then(|s| head(s.table.as_str())).and_then(|h| h.2).unwrap_or(0);
        let kind = if streams.is_empty() { ChainKind::Source } else { ChainKind::Stream };
        let (op, value, retries) = (op.clone(), value.cloned(), op.exec.retries);
        let spec = ChainSpec { op, kind, streams, args, read_version, value, retries };
        calls.push((spec, call_key, by.cloned()));
    }
    Ok(calls)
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
    let base = ["_rowaddr", "_id", "_pos"].map(String::from).into_iter();
    (!spec.columns.is_empty()).then(|| base.chain(spec.columns.iter().cloned()).collect())
}

/// The drivers' input tables in first-use order, their specs merged.
fn inputs(drivers: &[Box<dyn Driver>]) -> Vec<Input> {
    let mut inputs: Vec<Input> = vec![];
    for spec in drivers.iter().flat_map(|d| d.inputs()) {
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

/// The committed rows of input `i` at the lease version: in fragment and `_pos` order when it is
/// read in order, else up to `UNORDERED` fragments at once in arrival order. The lease's region
/// applies to the first input.
fn committed(
    store: Store,
    lease: &Lease,
    i: &Input,
    first: bool,
) -> BoxStream<'static, Result<(FileId, RecordBatch)>> {
    let (t, state) = (i.table, &lease.state);
    let files: Vec<File> = state.files.iter().filter(|f| f.table_id == t).cloned().collect();
    let fragments: Vec<FileId> = match &lease.region.fragments {
        Some(only) if first => only.clone(),
        _ => files.iter().filter(|f| f.id == f.fragment && f.retired.is_none()).map(|f| f.id).collect(),
    };
    let head = lease.heads.iter().find(|h| h.1 == t).and_then(|h| h.2);
    let Some(v) = lease.lance.iter().find(|l| l.0 == t).map(|l| l.1).or(head) else {
        return futures::stream::empty().boxed();
    };
    let recipes = state.recipes.iter().filter(|r| r.table_id == t).cloned().collect::<Vec<_>>();
    let columns = i.columns.clone();
    let open = futures::stream::iter(fragments).map(move |f| {
        let (store, files, recipes, columns) =
            (store.clone(), files.clone(), recipes.clone(), columns.clone());
        async move {
            let rows = fg_store::tables::fragment_rows(&store, t, v, f, files, recipes).await?;
            Ok::<_, Error>(rows.map(move |b| Ok((f, project(b?, &columns)?))))
        }
    });
    match i.ordered {
        true => open.buffered(1).try_flatten().boxed(),
        false => open.buffered(UNORDERED).try_flatten_unordered(UNORDERED).boxed(),
    }
}

/// A pass over one input from its start, for drivers that read it again (`iter()` per pass): its
/// committed rows at the lease version in `_pos` order, then `Mark::End`. Rows committed after the
/// lease version reach a pass through the live edge only, once. `region`: the lease's region applies.
#[cfg_attr(not(test), expect(dead_code, reason = "the Range driver's second pass reads it (N-chain R7)"))]
pub(crate) struct Rescan {
    store: Store,
    lease: Arc<Lease>,
    input: Input,
    region: bool,
}

#[cfg_attr(not(test), expect(dead_code, reason = "the Range driver's second pass reads it (N-chain R7)"))]
impl Rescan {
    pub(crate) fn new(store: Store, lease: Arc<Lease>, spec: &InputSpec, region: bool) -> Rescan {
        let columns = listed(spec);
        Rescan { store, lease, input: Input { table: spec.table, ordered: true, columns }, region }
    }

    pub(crate) fn pass(&self) -> BoxStream<'static, Result<Msg>> {
        let rows = committed(self.store.clone(), &self.lease, &self.input, self.region);
        let rows = rows.map(|r| r.map(|(file, batch)| Msg::Rows { batch, file }));
        rows.chain(futures::stream::once(async { Ok(Msg::Mark(Mark::End)) })).boxed()
    }
}

/// The feed of the drivers' inputs: the committed rows of each input table at the lease version,
/// then `live` (the edge of the first input). An input with no live edge ends after its committed
/// rows.
pub(crate) fn feed(
    store: Store,
    lease: &Lease,
    drivers: &[Box<dyn Driver>],
    live: mpsc::Receiver<Msg>,
) -> Result<mpsc::Receiver<Result<Event>>> {
    let inputs = inputs(drivers);
    let first = inputs.first().ok_or_else(|| Error::Invalid("the lease reads no table".into()))?.table;
    let read = |i: &Input| (i.table, committed(store.clone(), lease, i, i.table == first));
    let reads: Vec<_> = inputs.iter().map(read).collect();
    let columns = inputs.into_iter().next().and_then(|i| i.columns);
    let (tx, rx) = mpsc::channel(AHEAD);
    tokio::spawn(async move {
        let mut cursor: Option<Pos> = None;
        for (t, mut rows) in reads {
            while let Some(read) = rows.next().await {
                let read = read.and_then(|(f, b)| {
                    if t == first {
                        high(&b, &mut cursor)?;
                    }
                    Ok((f, b))
                });
                let ev = read.map(|(file, batch)| Event { table: t, msg: Msg::Rows { batch, file } });
                if tx.send(ev).await.is_err() {
                    return;
                }
            }
            if t != first && tx.send(Ok(Event { table: t, msg: Msg::Mark(Mark::End) })).await.is_err() {
                return;
            }
        }
        follow(first, cursor, live, tx, columns).await
    });
    Ok(rx)
}

/// Forwards the live events of `t` with only `columns`, dropping rows at or below `cursor`.
pub(crate) async fn follow(
    t: TableId,
    cursor: Option<Pos>,
    mut live: mpsc::Receiver<Msg>,
    tx: mpsc::Sender<Result<Event>>,
    columns: Option<BTreeSet<String>>,
) {
    let project = |b: RecordBatch| project(b, &columns);
    while let Some(msg) = live.recv().await {
        let msg = match (msg, &cursor) {
            (Msg::Rows { batch, file }, None) => project(batch).map(|batch| Msg::Rows { batch, file }),
            (Msg::Rows { batch, file }, Some(c)) => match above(&batch, c).and_then(project) {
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
