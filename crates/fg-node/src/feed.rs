//! Lease input feed (core-model §5): reads committed fragments at V, then overlays/follows live edges.

use crate::engine::{Driver, Event, InputSpec, Lease, Sink};
use arrow_array::{BooleanArray, RecordBatch, cast::AsArray};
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

const UNORDERED: usize = 4;
const AHEAD: usize = 8;

#[derive(Clone)]
struct Input {
    table: TableId,
    ordered: bool,
    columns: Option<BTreeSet<String>>,
    skip: BTreeSet<FileId>,
    cursor: Option<crate::cutoff::CoveredCursor>,
    voids: Vec<PosRange>,
}

fn listed(spec: &InputSpec) -> Option<BTreeSet<String>> {
    let base = ["_rowaddr", "_id", "_pos", "__fg_h"].map(String::from).into_iter();
    (!spec.columns.is_empty()).then(|| base.chain(spec.columns.iter().cloned()).collect())
}

fn inputs(drivers: &[Box<dyn Driver>], table: TableId) -> Vec<Input> {
    let mut inputs: Vec<Input> = vec![];
    let fed = |d: &dyn Driver| {
        d.inputs()
            .into_iter()
            .filter(|s| !routed(drivers, d, s.table, table) || d.resumed())
            .collect::<Vec<_>>()
    };
    let specs = drivers
        .iter()
        .flat_map(|d| fed(d.as_ref()).into_iter().map(|s| (d.skips(s.table), d.skip_cursor(s.table), s)));
    for (skip, cursor, spec) in specs.collect::<Vec<_>>() {
        let Some(i) = inputs.iter().position(|i| i.table == spec.table).map(|i| &mut inputs[i]) else {
            let (table, ordered, columns, voids) = (spec.table, spec.ordered, listed(&spec), vec![]);
            inputs.push(Input { table, ordered, columns, skip, cursor, voids });
            continue;
        };
        i.skip = i.skip.intersection(&skip).copied().collect();
        i.cursor = None;
        i.ordered |= spec.ordered;
        i.columns = i.columns.take().zip(listed(&spec)).map(|(a, b)| a.into_iter().chain(b).collect());
    }
    for d in drivers.iter() {
        for s in d.inputs().into_iter().filter(|s| routed(drivers, d.as_ref(), s.table, table)) {
            for i in inputs.iter_mut().filter(|i| i.table == s.table) {
                if !d.emits() {
                    i.skip.clear();
                    i.cursor = None;
                }
                i.columns = i.columns.take().zip(listed(&s)).map(|(a, b)| a.into_iter().chain(b).collect());
            }
        }
    }
    inputs.iter_mut().for_each(|i| i.voids = drivers.iter().flat_map(|d| d.voids(i.table)).collect());
    inputs
}

pub(crate) async fn deliver(
    drivers: &mut [Box<dyn Driver>],
    reads: &[Vec<TableId>],
    sink: &mut Sink,
    (ev, from): (Event, Option<usize>),
) -> Result<()> {
    for i in (0..drivers.len()).filter(|&i| reads[i].contains(&ev.table) && from != Some(i)) {
        let member = drivers[i].writes().is_some() && drivers.iter().any(|o| o.writes() == Some(ev.table));
        let ext = drivers[i].emits() && drivers[i].writes().unwrap_or(sink.out.0) == ev.table;
        if match (from, sink.internal.1.get(&ev.table)) {
            (None, _) => routed(drivers, drivers[i].as_ref(), ev.table, sink.out.0) && !drivers[i].resumed(),
            (Some(f), Some(makers)) => makers.contains(&f) && !ext,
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

fn routed(drivers: &[Box<dyn Driver>], d: &dyn Driver, table: TableId, lease: TableId) -> bool {
    let writes = drivers.iter().any(|o| o.writes() == Some(table));
    let emitted = crate::calls::outs(drivers, lease).contains(&Some(table));
    (d.writes().is_some() && writes) || (!d.emits() && emitted)
}

pub(crate) fn clock(sink: &mut Sink, upstream: TableId) -> &mut EdgeTime {
    let edges = &mut sink.publisher.next.edges;
    let i = edges.iter().position(|e| e.upstream == upstream);
    let i = i.unwrap_or_else(|| (edges.push(EdgeTime::new(upstream)), edges.len() - 1).1);
    &mut edges[i]
}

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

pub(crate) async fn route(
    drivers: &mut [Box<dyn Driver>],
    reads: &[Vec<TableId>],
    sink: &mut Sink,
    from: usize,
) -> Result<()> {
    for ev in std::mem::take(&mut sink.routed) {
        Box::pin(deliver(drivers, reads, sink, (ev, Some(from)))).await?;
    }
    Ok(())
}

fn project(batch: RecordBatch, columns: &Option<BTreeSet<String>>) -> Result<RecordBatch> {
    let Some(columns) = columns else { return Ok(batch) };
    let schema = batch.schema();
    let keep: Vec<usize> = (0..schema.fields().len())
        .filter(|i| {
            let n = schema.field(*i).name();
            columns.contains(n) || n == "__fg_failed"
        })
        .collect();
    Ok(batch.project(&keep)?)
}

pub(crate) struct Fragments {
    left: Mutex<VecDeque<FileId>>,
    room: Option<tokio::sync::Semaphore>,
}

pub(crate) type Queue = Arc<Fragments>;
type Events = mpsc::Receiver<Result<Event>>;

impl Fragments {
    pub(crate) fn new(left: Vec<FileId>, gated: bool) -> Queue {
        Arc::new(Fragments {
            left: Mutex::new(left.into()),
            room: gated.then(|| tokio::sync::Semaphore::new(1)),
        })
    }

    pub(crate) async fn next(&self) -> Option<FileId> {
        if let Some(room) = &self.room {
            room.acquire().await.ok()?.forget();
        }
        self.left.lock().unwrap().pop_front()
    }

    pub(crate) fn started(&self) {
        if let Some(room) = &self.room {
            room.add_permits(1);
        }
    }

    pub(crate) fn steal(&self, take: &[FileId]) -> Vec<FileId> {
        let mut left = self.left.lock().unwrap();
        let gave: Vec<FileId> = left.iter().filter(|f| take.contains(f)).copied().collect();
        left.retain(|f| !gave.contains(f));
        gave
    }
}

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
    let dealt = crate::ranks::dealt(lease);
    let voided = |id: FileId| {
        let f = (!i.voids.is_empty()).then(|| files.iter().find(|f| f.id == id)).flatten();
        let span = f.and_then(|f| serde_json::from_str::<(Pos, Pos)>(&f.span).ok());
        span.is_some_and(|(lo, hi)| i.voids.iter().any(|r| r.contains(&lo) && r.contains(&hi)))
    };
    let fragments = crate::cutoff::filter_fragments(fragments, dealt, i.cursor.as_ref(), &i.skip, voided);
    let (fragments, gated) = merge::gated(fragments, &files, (gated && first, i.ordered));
    let head = lease.heads.iter().find(|h| h.1 == t).and_then(|h| h.2);
    let queue = Fragments::new(fragments, gated);
    let v = lease.lance.iter().find(|l| l.0 == t).map(|l| l.1).or(head);
    let Some(v) = v.filter(|_| !dealt) else {
        return (futures::stream::empty().boxed(), queue);
    };
    let recipes = state.recipes.iter().filter(|r| r.table_id == t).cloned().collect::<Vec<_>>();
    let keeps: Arc<BTreeMap<_, _>> = Arc::new(state.keeps.iter().cloned().collect());
    let reader = Arc::new(tokio::sync::OnceCell::<fg_store::tables::FragmentReader>::new());
    let (columns, next) = (i.columns.clone(), |q: Queue| async move { q.next().await.map(|f| (f, q)) });
    let open = futures::stream::unfold(queue.clone(), next).map(move |f| {
        let (store, files, recipes, columns, keeps, reader) =
            (store.clone(), files.clone(), recipes.clone(), columns.clone(), keeps.clone(), reader.clone());
        async move {
            let r = reader
                .get_or_try_init(|| {
                    fg_store::tables::FragmentReader::open(&store, t, v, files, (recipes, &keeps))
                })
                .await?;
            let rows = r.read(f, columns.as_ref()).await?;
            Ok::<_, Error>(rows.map(move |b| Ok((f, project(b?, &columns)?))))
        }
    });
    let rows = match (i.ordered, gated) {
        (true, false) => {
            let all = open.buffered(UNORDERED).map_ok(StreamExt::boxed).try_collect::<Vec<_>>();
            futures::stream::once(all).map_ok(merge::by_pos).try_flatten().boxed()
        }
        (true, true) => open.buffered(2).try_flatten().boxed(),
        (false, _) => open.buffered(UNORDERED).try_flatten_unordered(UNORDERED).boxed(),
    };
    (if first { rows } else { ahead(rows) }, queue)
}

pub(crate) use merge::Rescan;

type Notices = Option<(mpsc::Receiver<Notice>, merge::Watched)>;

pub(crate) fn feed(
    store: Store,
    lease: &Lease,
    drivers: &[Box<dyn Driver>],
    (live, gated, notices): (mpsc::Receiver<inbox::Tagged>, bool, Notices),
    dir: &std::path::Path,
) -> Result<(Events, (TableId, Queue))> {
    let inputs = inputs(drivers, lease.table);
    let tables: Vec<TableId> = inputs.iter().map(|i| i.table).collect();
    let dealt = crate::ranks::follow_dealer(lease, &tables);
    let lease = dealt.as_ref().unwrap_or(lease);
    let Some(first) = inputs.first().map(|i| i.table) else {
        return Ok((mpsc::channel(1).1, (lease.table, Fragments::new(vec![], false))));
    };
    let edge = |t: TableId| lease.inputs.iter().any(|i| i.table == t);
    let weighted =
        |t: TableId| drivers.iter().filter(|d| d.inputs().iter().any(|i| i.table == t)).all(|d| d.weighted());
    let reads = |i: &Input| match (edge(i.table), weighted(i.table)) {
        (true, true) => Some(merge::Reads::Deletes),
        (true, false) => None,
        (false, true) => Some(merge::Reads::Weighted),
        (false, false) => Some(merge::Reads::Plain),
    };
    let makes = |d: &dyn Driver, t| d.emits() && d.inputs().iter().all(|i| i.table != t);
    let own = |t: TableId| drivers.iter().any(|d| d.writes().unwrap_or(lease.table) == t && makes(&**d, t));
    let owned: Vec<TableId> = inputs.iter().map(|i| i.table).filter(|t| own(*t)).collect();
    let watch_it = |t: TableId| lease.options.follow || lease.options.live.contains(&t);
    let watched = inputs
        .iter()
        .filter(|i| !own(i.table) && watch_it(i.table))
        .filter_map(|i| Some((i.table, reads(i)?, i.columns.clone())));
    let watch =
        notices.map(|(n, w)| (merge::Watch::new(store.clone(), lease, watched.collect()).watched(w), n));
    let followed: Vec<TableId> = watch.iter().flat_map(|w| w.0.tables()).collect();
    let reads: Vec<_> = inputs
        .iter()
        .map(|i| (i.table, committed(store.clone(), lease, i, (i.table == first, gated))))
        .collect();
    let queue = reads[0].1.1.clone();
    let reads: Vec<_> = reads.into_iter().map(|(t, (rows, _))| (t, rows)).collect();
    let marks = drivers.iter().all(|d| d.takes_marks());
    let edged: Vec<_> =
        inputs.iter().filter_map(|i| Some((i, lease.inputs.iter().find(|l| l.table == i.table)?))).collect();
    let mut spooled = inbox::spool(
        live,
        &edged.iter().map(inbox::lone).collect::<Vec<_>>(),
        dir,
        fg_link::STREAM_CREDIT as usize,
    );
    let mut edges = BTreeMap::new();
    for (i, l) in edged {
        let (rx, writers) =
            (spooled.remove(&i.table).expect("spooled"), l.producers.iter().map(|p| p.0).collect());
        let ordered = i.ordered && l.ordered;
        let live = live::Live { rx, writers, ordered, marks };
        edges.insert(i.table, (None, live::Edge::new(live, i.columns.clone(), ordered)));
    }
    let marks = marks && inputs[0].ordered && edges.get(&first).is_none_or(|e| e.1.ordered());
    let ((tx, rx), limit) = (mpsc::channel(AHEAD), lease.options.limit.map_or(usize::MAX, |n| n as usize));
    let (closed, first_ends) =
        (edges.is_empty() && watch.is_none(), !edges.contains_key(&first) && !followed.contains(&first));
    let follow = lease.options.follow;
    tokio::spawn(async move {
        let mut cursor: Option<Pos> = None;
        for (t, mut rows) in reads {
            let mut edge = edges.get_mut(&t);
            let mut left = if t == first { limit } else { usize::MAX };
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
                let mut next = Some(read);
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
        let advanced = cursor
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

fn positions(batch: &RecordBatch) -> Result<Option<Vec<Pos>>> {
    let Some(list) = batch.column_by_name("_pos") else { return Ok(None) };
    let list = list.as_list_opt::<i32>().ok_or_else(|| Error::Invalid("_pos is not a list".into()))?;
    Ok(Some(Pos::from_arrow(list)?))
}

fn high(batch: &RecordBatch, cursor: &mut Option<Pos>) -> Result<()> {
    *cursor = cursor.take().max(positions(batch)?.and_then(|p| p.into_iter().max()));
    Ok(())
}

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

fn ahead<T: Send + 'static>(mut rows: BoxStream<'static, T>) -> BoxStream<'static, T> {
    let (tx, rx) = mpsc::channel(1);
    tokio::spawn(async move {
        while tx.send(rows.next().await?).await.is_ok() {}
        Some(())
    });
    futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|r| (r, rx)) }).boxed()
}
