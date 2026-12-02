//! What a lease reads (core-model §5 "One feed by read position"). A feed reads the committed
//! fragments of each input at the lease version, in `_pos` order, with the computed columns
//! overlaid as SQL sees them; an input with a live edge holds them for the cells its writers send
//! (`live`), then goes on with the edge's events. No position is read twice across the switch.

use crate::engine::{Driver, Event, InputSpec, Lease, Sink};
use arrow_array::cast::AsArray;
use arrow_array::{BooleanArray, RecordBatch};
use fg_model::ids::{FileId, Pos, PosRange, TableId};
use fg_model::part::EdgeTime;
use fg_model::record::File;
use fg_model::wire::{Mark, Msg, Notice};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use lance::deps::datafusion::arrow::compute::filter_record_batch;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

/// Fragments read at once for an input read in arrival order.
const UNORDERED: usize = 4;
/// Events read ahead of the drivers.
const AHEAD: usize = 8;

/// One input table of the drivers: whether any reads it in `_pos` order, and the columns read
/// (`None`: all of them, for a driver that lists none).
#[derive(Clone)]
struct Input {
    table: TableId,
    ordered: bool,
    columns: Option<BTreeSet<String>>,
    /// Fragments no reader needs a row of: never opened.
    skip: BTreeSet<FileId>,
}

/// The columns of `spec`, with the system columns every driver needs; `None` when it lists none.
fn listed(spec: &InputSpec) -> Option<BTreeSet<String>> {
    let base = ["_rowaddr", "_id", "_pos", "__fg_h"].map(String::from).into_iter();
    (!spec.columns.is_empty()).then(|| base.chain(spec.columns.iter().cloned()).collect())
}

/// The drivers' input tables in first-use order, their specs merged.
fn inputs(drivers: &[Box<dyn Driver>], table: TableId) -> Vec<Input> {
    let mut inputs: Vec<Input> = vec![];
    let fed = |d: &dyn Driver| {
        d.inputs().into_iter().filter(|s| !routed(drivers, d, s.table, table)).collect::<Vec<_>>()
    };
    let specs = drivers.iter().flat_map(|d| fed(d.as_ref()).into_iter().map(|s| (d.skips(s.table), s)));
    for (skip, spec) in specs.collect::<Vec<_>>() {
        let at = inputs.iter().position(|i| i.table == spec.table);
        let Some(i) = at.map(|i| &mut inputs[i]) else {
            inputs.push(Input { table: spec.table, ordered: spec.ordered, columns: listed(&spec), skip });
            continue;
        };
        i.skip = i.skip.intersection(&skip).copied().collect();
        i.ordered |= spec.ordered;
        i.columns = i.columns.take().zip(listed(&spec)).map(|(a, b)| a.into_iter().chain(b).collect());
    }
    // A value taking a table from the driver writing it needs every row of it: none is skipped.
    for d in drivers.iter().filter(|d| !d.emits()) {
        let taken = |i: &&mut Input| d.inputs().iter().any(|s| s.table == i.table);
        let taken = inputs.iter_mut().filter(taken).filter(|i| routed(drivers, d.as_ref(), i.table, table));
        taken.for_each(|i| i.skip.clear());
    }
    inputs
}

/// Hands `ev` from driver `from` (`None`: the feed) to the other drivers reading its table, then
/// the rows each sent on. A value's call takes a table another driver writes from that driver.
pub(crate) async fn deliver(
    drivers: &mut [Box<dyn Driver>],
    reads: &[Vec<TableId>],
    sink: &mut Sink,
    (ev, from): (Event, Option<usize>),
) -> Result<()> {
    for i in (0..drivers.len()).filter(|&i| reads[i].contains(&ev.table) && from != Some(i)) {
        // A loop member takes a sibling's table from the sibling only: not a column's rows of it.
        let member = drivers[i].writes().is_some() && drivers.iter().any(|o| o.writes() == Some(ev.table));
        // A relayed table's maker hands rows to its Cell only; every reader (members too) takes the Cell's.
        let ext = drivers[i].emits() && drivers[i].writes().unwrap_or(sink.out.0) == ev.table;
        if match (from, sink.internal.1.get(&ev.table)) {
            (None, _) => routed(drivers, drivers[i].as_ref(), ev.table, sink.out.0),
            (Some(f), Some(&maker)) => f == maker && !ext,
            (Some(f), None) => member && drivers[f].writes() != Some(ev.table),
        } {
            continue;
        }
        sink.target(drivers[i].writes());
        let (at, blocked) = (std::time::Instant::now(), sink.held);
        drivers[i].event(ev.clone(), sink).await?;
        sink.target(drivers[i].writes());
        let rows = if let Msg::Rows { batch, .. } = &ev.msg { batch.num_rows() as u64 } else { 0 };
        let (held, e) = (sink.held - blocked, clock(sink, ev.table));
        (e.rows_in, e.read) = (e.rows_in + rows, e.read + if from.is_none() { rows } else { 0 });
        e.saturated_us += micros(at.elapsed().saturating_sub(held));
        e.blocked_us += micros(held);
        route(drivers, reads, sink, i).await?;
    }
    Ok(())
}

/// Whether driver `d` takes `table` from the lease's drivers writing it, not from the feed: a loop
/// member its siblings' rows, a value's call the rows another driver writes.
fn routed(drivers: &[Box<dyn Driver>], d: &dyn Driver, table: TableId, lease: TableId) -> bool {
    let writes = drivers.iter().any(|o| o.writes() == Some(table));
    let emitted = crate::calls::outs(drivers, lease).contains(&Some(table));
    (d.writes().is_some() && writes) || (!d.emits() && emitted)
}

/// The current publisher's account of its input edge from `upstream`, in its next part.
pub(crate) fn clock(sink: &mut Sink, upstream: TableId) -> &mut EdgeTime {
    let edges = &mut sink.publisher.next.edges;
    let i = edges.iter().position(|e| e.upstream == upstream);
    let i = i.unwrap_or_else(|| (edges.push(EdgeTime::new(upstream)), edges.len() - 1).1);
    &mut edges[i]
}

/// The feed made the drivers reading `table` wait `waited`: starved, for those with no work.
pub(crate) fn starved(
    drivers: &[Box<dyn Driver>],
    reads: &[Vec<TableId>],
    sink: &mut Sink,
    table: TableId,
    waited: Duration,
) {
    for i in (0..drivers.len()).filter(|&i| reads[i].contains(&table) && drivers[i].idle()) {
        sink.target(drivers[i].writes());
        clock(sink, table).starved_us += micros(waited);
    }
}

fn micros(d: Duration) -> u64 {
    d.as_micros().try_into().unwrap_or(u64::MAX)
}

/// Delivers the rows driver `from` wrote to a table another driver of the lease reads.
pub(crate) async fn route(
    drivers: &mut [Box<dyn Driver>],
    reads: &[Vec<TableId>],
    sink: &mut Sink,
    from: usize,
) -> Result<()> {
    // Only what `from` sent: what the drivers it hands rows to send goes on from them.
    for ev in std::mem::take(&mut sink.routed) {
        Box::pin(deliver(drivers, reads, sink, (ev, Some(from)))).await?;
    }
    Ok(())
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

    /// Gives up those of `take` not opened yet.
    pub(crate) fn steal(&self, take: &[FileId]) -> Vec<FileId> {
        let mut left = self.left.lock().unwrap();
        let gave: Vec<FileId> = left.iter().filter(|f| take.contains(f)).copied().collect();
        left.retain(|f| !gave.contains(f));
        gave
    }
}

/// The committed rows of input `i` at the lease version: in `_pos` order when read in order (merged,
/// or one by one when `merge::gated`), else up to `UNORDERED` fragments at once in arrival order.
/// The lease's region applies to the first input.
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
    let dealt = crate::ranks::dealt(lease); // its rows come over its dealer's edge
    let fragments = fragments.into_iter().filter(|f| !dealt && !i.skip.contains(f)).collect();
    let (fragments, gated) = merge::gated(fragments, &files, (gated && first, i.ordered));
    let head = lease.heads.iter().find(|h| h.1 == t).and_then(|h| h.2);
    let queue = Fragments::new(fragments, gated);
    let v = lease.lance.iter().find(|l| l.0 == t).map(|l| l.1).or(head);
    let Some(v) = v.filter(|_| !dealt) else {
        return (futures::stream::empty().boxed(), queue);
    };
    let recipes = state.recipes.iter().filter(|r| r.table_id == t).cloned().collect::<Vec<_>>();
    let keeps: Arc<BTreeMap<_, _>> = Arc::new(state.keeps.iter().cloned().collect());
    let (columns, next) = (i.columns.clone(), |q: Queue| async move { q.next().await.map(|f| (f, q)) });
    let open = futures::stream::unfold(queue.clone(), next).map(move |f| {
        let (store, files, recipes, columns, keeps) =
            (store.clone(), files.clone(), recipes.clone(), columns.clone(), keeps.clone());
        async move {
            let rows =
                fg_store::tables::fragment_rows(&store, t, v, f, files, (recipes, &keeps), None).await?;
            Ok::<_, Error>(rows.map(move |b| Ok((f, project(b?, &columns)?))))
        }
    });
    let rows = match (i.ordered, gated) {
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
/// held for the cells their live edge brings, then each live edge's events (`live`, spooled in
/// `dir` past the credit). An input with no live edge ends after its committed rows. A `gated` feed opens the first input's fragments one at a time, see `Fragments`.
pub(crate) fn feed(
    store: Store,
    lease: &Lease,
    drivers: &[Box<dyn Driver>],
    (live, gated, notices): (mpsc::Receiver<inbox::Tagged>, bool, Option<mpsc::Receiver<Notice>>),
    dir: &std::path::Path,
) -> Result<(Events, (TableId, Queue))> {
    let inputs = inputs(drivers, lease.table);
    let tables: Vec<TableId> = inputs.iter().map(|i| i.table).collect();
    let dealt = crate::ranks::follow_dealer(lease, &tables);
    let lease = dealt.as_ref().unwrap_or(lease);
    let Some(first) = inputs.first().map(|i| i.table) else {
        // Every table it reads comes from its own drivers (a loop component): a closed feed.
        return Ok((mpsc::channel(1).1, (lease.table, Fragments::new(vec![], false))));
    };
    let edge = |t: TableId| lease.inputs.iter().any(|i| i.table == t);
    let weighted =
        |t: TableId| drivers.iter().filter(|d| d.inputs().iter().any(|i| i.table == t)).all(|d| d.weighted());
    // A view reading a column's edge takes the deletions from the watch: the edge's voids lack rows.
    let reads = |i: &Input| match (edge(i.table), weighted(i.table)) {
        (true, true) => Some(merge::Reads::Deletes),
        (true, false) => None,
        (false, true) => Some(merge::Reads::Weighted),
        (false, false) => Some(merge::Reads::Plain),
    };
    // Rows a lease driver makes reach its readers from it, not the watch; its committed end ends nothing.
    let makes = |d: &dyn Driver, t| d.emits() && d.inputs().iter().all(|i| i.table != t);
    let own = |t: TableId| drivers.iter().any(|d| d.writes().unwrap_or(lease.table) == t && makes(&**d, t));
    let owned: Vec<TableId> = inputs.iter().map(|i| i.table).filter(|t| own(*t)).collect();
    let watch_it = |t: TableId| lease.options.follow || lease.options.live.contains(&t); // else fixed
    let watched = inputs.iter().filter(|i| !own(i.table) && watch_it(i.table));
    let watched = watched.filter_map(|i| Some((i.table, reads(i)?, i.columns.clone())));
    let watch = notices.map(|n| (merge::Watch::new(store.clone(), lease, watched.collect()), n));
    let followed: Vec<TableId> = watch.iter().flat_map(|w| w.0.tables()).collect();
    let read = |i: &Input| (i.table, committed(store.clone(), lease, i, (i.table == first, gated)));
    let reads: Vec<_> = inputs.iter().map(read).collect();
    let queue = reads[0].1.1.clone();
    let reads: Vec<_> = reads.into_iter().map(|(t, (rows, _))| (t, rows)).collect();
    // Each input with a live edge: its writers' messages, spooled, merged and held (`live`).
    let marks = drivers.iter().all(|d| d.takes_marks());
    let edged: Vec<(&Input, &fg_model::lease::LiveInput)> =
        inputs.iter().filter_map(|i| Some((i, lease.inputs.iter().find(|l| l.table == i.table)?))).collect();
    let tables: Vec<_> = edged.iter().map(inbox::lone).collect();
    let mut spooled = inbox::spool(live, &tables, dir, fg_link::STREAM_CREDIT as usize);
    let mut edges = std::collections::BTreeMap::new();
    for (i, l) in edged {
        let (rx, writers) =
            (spooled.remove(&i.table).expect("spooled"), l.producers.iter().map(|p| p.0).collect());
        let ordered = i.ordered && l.ordered;
        let live = live::Live { rx, writers, ordered, marks };
        // An ordered edge's committed rows wait for its writers.
        edges.insert(i.table, (None, live::Edge::new(live, i.columns.clone(), ordered)));
    }
    let marks = marks && inputs[0].ordered && edges.get(&first).is_none_or(|e| e.1.ordered());
    let ((tx, rx), limit) = (mpsc::channel(AHEAD), lease.options.limit.map_or(usize::MAX, |n| n as usize));
    // An input nothing follows ends after its rows (a call reads them in turn), the first too.
    let (closed, first_ends) =
        (edges.is_empty() && watch.is_none(), !edges.contains_key(&first) && !followed.contains(&first));
    let follow = lease.options.follow; // a live input of a finite lease ends too, edits coming after
    tokio::spawn(async move {
        let mut cursor: Option<Pos> = None;
        for (t, mut rows) in reads {
            let mut edge = edges.get_mut(&t);
            let mut left = if t == first { limit } else { usize::MAX }; // `limit=` caps root reads
            while left > 0
                && let Some(read) = rows.next().await
            {
                let read = read.and_then(|(f, b)| {
                    let b = b.slice(0, b.num_rows().min(left));
                    left -= b.num_rows();
                    (t == first).then(|| high(&b, &mut cursor)).transpose()?;
                    edge.as_mut().map(|e| high(&b, &mut e.0)).transpose()?;
                    Ok((f, b))
                });
                let mut next = Some(read); // an ordered edge's rows go as its writers pass them
                while let Some(read) = next.take() {
                    let read = match (read, edge.as_mut()) {
                        (Ok((f, b)), Some(e)) => e.1.overlay(b, &store).await.map(|(b, later)| {
                            next = later.map(|l| Ok((f, l)));
                            (f, b)
                        }),
                        (read, _) => read,
                    };
                    let ev = read.map(|(file, batch)| Event { table: t, msg: Msg::Rows { batch, file } });
                    if tx.send(ev).await.is_err() {
                        return;
                    }
                }
            }
            let end = edge.is_none() && (!follow || !followed.contains(&t)) && !owned.contains(&t);
            if end && tx.send(Ok(Event { table: t, msg: Msg::Mark(Mark::End) })).await.is_err() {
                return;
            }
        }
        if closed {
            return;
        }
        // Nothing at or below the committed read comes live: drivers that keep positions say so.
        let advanced = cursor
            .clone()
            .filter(|_| marks && !first_ends)
            .map(|c| Event { table: first, msg: Msg::Mark(Mark::Advanced(c)) });
        if let Some(ev) = advanced
            && tx.send(Ok(ev)).await.is_err()
        {
            return;
        }
        let edges = edges.into_iter().map(|(t, (cursor, edge))| (t, cursor, edge)).collect();
        merge::follow(edges, tx, watch).await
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

/// The rows of `batch` above `cursor` or in a `voided` range.
fn above(batch: &RecordBatch, cursor: &Pos, voided: &[PosRange]) -> Result<RecordBatch> {
    let Some(positions) = positions(batch)? else { return Ok(batch.clone()) };
    let keep = positions.iter().map(|p| Some(p > cursor || voided.iter().any(|r| r.contains(p))));
    Ok(filter_record_batch(batch, &BooleanArray::from_iter(keep))?)
}

#[path = "inbox.rs"]
pub(crate) mod inbox;
#[path = "live.rs"]
pub(crate) mod live;
#[path = "merge.rs"]
pub(crate) mod merge;
#[cfg(test)]
#[path = "tests/feed.rs"]
pub(crate) mod tests;

/// `rows`, read from now on by a task of its own, one batch ahead of the reader.
fn ahead<T: Send + 'static>(mut rows: BoxStream<'static, T>) -> BoxStream<'static, T> {
    let (tx, rx) = mpsc::channel(1);
    tokio::spawn(async move {
        while tx.send(rows.next().await?).await.is_ok() {}
        Some(())
    });
    futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|r| (r, rx)) }).boxed()
}
