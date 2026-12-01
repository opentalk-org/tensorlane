//! How the feed reads past a plain scan: the `_pos`-ordered read of an input's committed
//! fragments, and the follow watch of the inputs a `follow=True` lease reads.
//!
//! Fragments mostly hold disjoint position ranges, but an update re-inserts a row at its old
//! position in a newer fragment, so the ordered read merges them by position: it holds one batch
//! per fragment and sends, sliced from the batch with the lowest next position, the run of rows
//! below every other fragment's next one.

use crate::engine::{Event, InputSpec, Lease};
use crate::join::{Version, edits};
use arrow_array::RecordBatch;
use fg_model::ids::{FileId, GenId, Pos, PosRange, TableId};
use fg_model::wire::Notice;
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::TryStreamExt;
use futures::stream::BoxStream;
use futures::{StreamExt, future::try_join_all};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use tokio::sync::mpsc;

pub(crate) type Rows = BoxStream<'static, Result<(FileId, RecordBatch)>>;

/// The unsent rows of a fragment's current batch.
struct Head {
    file: FileId,
    batch: RecordBatch,
    pos: Vec<Pos>,
    at: usize,
}

impl Head {
    fn next(&self) -> &Pos {
        &self.pos[self.at]
    }
}

/// The next non-empty batch of `rows`.
async fn head(rows: &mut Rows) -> Result<Option<Head>> {
    while let Some(read) = rows.next().await {
        let (file, batch) = read?;
        let pos =
            super::positions(&batch)?.ok_or_else(|| Error::Invalid("an ordered read needs _pos".into()))?;
        if !pos.is_empty() {
            return Ok(Some(Head { file, batch, pos, at: 0 }));
        }
    }
    Ok(None)
}

/// The rows of `fragments` in `_pos` order.
pub(crate) fn by_pos(fragments: Vec<Rows>) -> Rows {
    let state: (Vec<Rows>, Option<Vec<Option<Head>>>) = (fragments, None);
    let step = |(mut rows, heads): (Vec<Rows>, Option<Vec<Option<Head>>>)| async move {
        let mut heads = match heads {
            Some(heads) => heads,
            None => try_join_all(rows.iter_mut().map(head)).await?,
        };
        let live = (0..heads.len()).filter(|&i| heads[i].is_some());
        let key = |i: &usize| heads[*i].as_ref().map(Head::next);
        let Some(i) = live.clone().min_by(|a, b| key(a).cmp(&key(b))) else { return Ok(None) };
        let bound = live.filter(|&j| j != i).filter_map(|j| key(&j)).min().cloned();
        let h = heads[i].as_mut().expect("a live fragment");
        let below = h.pos[h.at..].iter().take_while(|p| bound.as_ref().is_none_or(|b| *p < b)).count();
        let n = below.max(1);
        let out = (h.file, h.batch.slice(h.at, n));
        h.at += n;
        if h.at == h.pos.len() {
            heads[i] = head(&mut rows[i]).await?;
        }
        Ok::<_, Error>(Some((out, (rows, Some(heads)))))
    };
    futures::stream::try_unfold(state, step).boxed()
}

/// A lease's live edge: each message with its writer gen, the writers its lease lists (others
/// join on their first message), whether it is read in `_pos` order, and whether the merged
/// `Advanced` marks go on to its drivers (those that keep their input's positions).
pub(crate) struct Live {
    pub(crate) rx: mpsc::Receiver<(GenId, Msg)>,
    pub(crate) writers: Vec<GenId>,
    pub(crate) ordered: bool,
    pub(crate) marks: bool,
}

/// Forwards the live events of `t` with only `columns`, dropping rows at or below `cursor`, up to
/// the producer's `Mark::End`; a `follow=True` lease then goes on with its watch's edits.
pub(crate) async fn follow(
    t: TableId,
    cursor: Option<Pos>,
    live: Live,
    tx: mpsc::Sender<Result<Event>>,
    columns: Option<BTreeSet<String>>,
    watch: Option<(Watch, mpsc::Receiver<Notice>)>,
) {
    let Some((mut watch, mut notices)) = watch else { return forward(t, cursor, live, tx, columns).await };
    let mut forwarding = std::pin::pin!(forward(t, cursor, live, tx.clone(), columns));
    let mut forwarded = false;
    loop {
        tokio::select! {
            () = &mut forwarding, if !forwarded => forwarded = true,
            notice = notices.recv() => {
                let Some(notice) = notice else { return };
                let edits = watch.edits(&notice).await;
                let failed = edits.is_err();
                for ev in edits.map_or_else(|e| vec![Err(e)], |evs| evs.into_iter().map(Ok).collect()) {
                    if tx.send(ev).await.is_err() {
                        return;
                    }
                }
                if failed {
                    return;
                }
            }
        }
    }
}

/// The live edge alone: its writers' events, merged, up to every writer's `Mark::End`.
async fn forward(
    t: TableId,
    cursor: Option<Pos>,
    mut live: Live,
    tx: mpsc::Sender<Result<Event>>,
    columns: Option<BTreeSet<String>>,
) {
    let mut writers = Writers::new(&live);
    while let Some((w, msg)) = live.rx.recv().await {
        let msg = match (msg, &cursor) {
            (Msg::Rows { batch, file }, Some(c)) => match super::above(&batch, c) {
                Ok(batch) if batch.num_rows() == 0 => continue,
                Ok(batch) => Ok(Msg::Rows { batch, file }),
                Err(e) => Err(e),
            },
            (msg, _) => Ok(msg),
        };
        let out = msg.and_then(|msg| writers.take(w, msg, &columns));
        let (out, failed) = match out {
            Ok(out) => (out.into_iter().map(Ok).collect(), false),
            Err(e) => (vec![Err(e)], true),
        };
        let end = !failed && writers.ended();
        for msg in out.into_iter().chain(end.then_some(Ok(Msg::Mark(Mark::End)))) {
            if tx.send(msg.map(|msg| Event { table: t, msg })).await.is_err() {
                return;
            }
        }
        if failed || end {
            return;
        }
    }
}

/// What a writer may still send: anything (nothing heard yet), only positions above one, nothing.
enum Frontier {
    Any,
    Above(Pos),
    Ended,
}

/// One writer of a live edge: its rows not released yet, with its voids in order among them, and
/// whether its edge opened here (then only its own `Mark::End` or close ends it).
struct Writer {
    queue: VecDeque<Result<Head, Msg>>,
    frontier: Frontier,
    opened: bool,
}

impl Writer {
    const NEW: Writer = Writer { queue: VecDeque::new(), frontier: Frontier::Any, opened: false };

    fn head(&self) -> Option<&Pos> {
        self.queue.front()?.as_ref().ok().map(Head::next)
    }
}

/// The live merge of a lease's writers (core-model §5 "Read order"): an ordered input releases a
/// row once no writer can still send a lower position, as `by_pos` does for fragments, and an
/// arrival-order input passes everything on. Both end after every writer's `Mark::End`.
struct Writers {
    all: BTreeMap<GenId, Writer>,
    ordered: bool,
    /// Whether the merged frontier goes on as `Advanced`, and the last one sent.
    marks: bool,
    advanced: Option<Pos>,
}

impl Writers {
    fn new(live: &Live) -> Writers {
        let all = live.writers.iter().map(|w| (*w, Writer::NEW)).collect();
        let (marks, advanced) = (live.marks && live.ordered, Some(Pos(vec![])));
        Writers { all, ordered: live.ordered, marks, advanced }
    }

    /// Takes writer `w`'s message (a writer not listed joins); returns what is released. `Push`
    /// and `Ended` come from the coordinator: a writer granted after the lease, and its release,
    /// which ends only an edge that never opened here (an opened edge's rows may still be on
    /// their way); the edge's own messages open it.
    fn take(&mut self, w: GenId, msg: Msg, columns: &Option<BTreeSet<String>>) -> Result<Vec<Msg>> {
        let writer = self.all.entry(w).or_insert(Writer::NEW);
        writer.opened |= matches!(msg, Msg::Rows { .. } | Msg::Void(_) | Msg::Mark(_));
        match msg {
            Msg::Push(_) => {}
            Msg::Ended(_) if writer.opened => {}
            Msg::Mark(Mark::End) | Msg::Ended(_) => writer.frontier = Frontier::Ended,
            Msg::Mark(Mark::Advanced(p)) => match &writer.frontier {
                Frontier::Above(q) if *q >= p => {}
                Frontier::Ended => {}
                _ => writer.frontier = Frontier::Above(p),
            },
            Msg::Mark(Mark::Settled(_)) => {}
            Msg::Rows { batch, file } if !self.ordered => {
                return Ok(vec![Msg::Rows { batch: super::project(batch, columns)?, file }]);
            }
            Msg::Rows { batch, file } => {
                let pos = super::positions(&batch)?
                    .ok_or_else(|| Error::Invalid("an ordered live edge needs _pos".into()))?;
                let Some(last) = pos.last().cloned() else { return Ok(vec![]) };
                let batch = super::project(batch, columns)?;
                writer.queue.push_back(Ok(Head { file, batch, pos, at: 0 }));
                if !matches!(writer.frontier, Frontier::Ended) {
                    writer.frontier = Frontier::Above(last);
                }
            }
            other if !self.ordered => return Ok(vec![other]),
            other => writer.queue.push_back(Err(other)),
        }
        Ok(self.ready())
    }

    /// The voids due, then the rows below every other writer's next position or frontier.
    fn ready(&mut self) -> Vec<Msg> {
        let mut out = vec![];
        loop {
            for x in self.all.values_mut() {
                while let Some(Err(_)) = x.queue.front() {
                    out.extend(x.queue.pop_front().and_then(|v| v.err()));
                }
            }
            let heads = self.all.iter().filter_map(|(w, x)| Some((*w, x.head()?)));
            let Some((i, _)) = heads.min_by(|a, b| a.1.cmp(b.1)) else { break };
            // The lowest position another writer may still send, and whether it is a frontier.
            let mut bound: Option<(&Pos, bool)> = None;
            for (_, x) in self.all.iter().filter(|(w, _)| **w != i) {
                let b = match (x.head(), &x.frontier) {
                    (Some(h), _) => (h, false),
                    (None, Frontier::Above(p)) => (p, true),
                    (None, Frontier::Ended) => continue,
                    (None, Frontier::Any) => return self.advance(out),
                };
                bound = Some(bound.map_or(b, |a| if b.0 < a.0 { b } else { a }));
            }
            let bound = bound.map(|(p, f)| (p.clone(), f));
            let below = |p: &Pos| bound.as_ref().is_none_or(|(b, frontier)| p < b || *frontier && p == b);
            let x = self.all.get_mut(&i).expect("a writer with rows");
            let Some(Ok(h)) = x.queue.front_mut() else { unreachable!("a head") };
            let n = h.pos[h.at..].iter().take_while(|p| below(p)).count();
            // A position two writers both sent goes as it comes; only a frontier holds a row.
            let n = if n == 0 && bound.as_ref().is_some_and(|b| !b.1) { 1 } else { n };
            if n == 0 {
                break;
            }
            out.push(Msg::Rows { batch: h.batch.slice(h.at, n), file: h.file });
            h.at += n;
            if h.at == h.pos.len() {
                x.queue.pop_front();
            }
        }
        self.advance(out)
    }

    /// `out`, then the merged frontier once nothing is held: no writer sends at or below it.
    fn advance(&mut self, mut out: Vec<Msg>) -> Vec<Msg> {
        if !self.marks || self.all.values().any(|x| !x.queue.is_empty()) {
            return out;
        }
        let mut low: Option<&Pos> = None;
        for x in self.all.values() {
            match &x.frontier {
                Frontier::Any => return out,
                Frontier::Above(p) => low = Some(low.map_or(p, |l| l.min(p))),
                Frontier::Ended => {}
            }
        }
        if let Some(low) = low.filter(|l| self.advanced.as_ref().is_none_or(|a| *l > a)).cloned() {
            self.advanced = Some(low.clone());
            out.push(Msg::Mark(Mark::Advanced(low)));
        }
        out
    }

    /// Every writer ended and nothing is held.
    fn ended(&self) -> bool {
        let done = |x: &Writer| matches!(x.frontier, Frontier::Ended) && x.queue.is_empty();
        !self.all.is_empty() && self.all.values().all(done)
    }
}

/// The follow watch (`follow=True`, core-model §5): after the committed read, each notice that
/// moves a watched input's Lance version past the one read becomes that input's edits, newest
/// version wins (a notice that arrives late is already covered). A view reads them as one
/// weighted delta (−1 old rows, +1 new); other drivers as voids of the deleted positions, then
/// the added rows. Nodes read no catalog, so another job's new cells on a followed table are not
/// seen; a job's own columns reach its followers over edges.
pub(crate) struct Watch {
    store: Store,
    lease: Lease,
    /// Each watched input: its table, the Lance version read, whether its readers take weighted
    /// deltas, and its columns (`None`: all).
    tables: Vec<(TableId, u64, bool, Option<BTreeSet<String>>)>,
}

impl Watch {
    pub(crate) fn new(
        store: Store,
        lease: &Lease,
        inputs: Vec<(TableId, bool, Option<BTreeSet<String>>)>,
    ) -> Watch {
        // A table with no Lance version in the lease had no rows yet: every commit is new.
        let read = |t: TableId| lease.lance.iter().find(|l| l.0 == t).map_or(0, |l| l.1);
        let tables = inputs.into_iter().map(|(t, w, c)| (t, read(t), w, c)).collect();
        Watch { store, lease: lease.clone(), tables }
    }

    /// The watched inputs.
    pub(crate) fn tables(&self) -> Vec<TableId> {
        self.tables.iter().map(|w| w.0).collect()
    }

    /// The events of the commits `n` names, per watched input.
    pub(crate) async fn edits(&mut self, n: &Notice) -> Result<Vec<Event>> {
        let mut out = vec![];
        for (table, read, weighted, columns) in &mut self.tables {
            let t = *table;
            let Some(&(_, new)) = n.lance.iter().find(|l| l.0 == t && l.1 > *read) else { continue };
            let state = &self.lease.state;
            let files: Vec<_> = state.files.iter().filter(|f| f.table_id == t).cloned().collect();
            let recipes: Vec<_> = state.recipes.iter().filter(|r| r.table_id == t).cloned().collect();
            let version = |lance| Version { table: t, lance, files: files.clone(), recipes: recipes.clone() };
            let diff = fg_store::tables::version_diff(&self.store, t, *read, new).await?;
            let file = diff.added.first().copied().or(diff.deleted.first().map(|d| d.0.file()));
            if *weighted {
                let named: Vec<&str> = columns.iter().flatten().map(String::as_str).collect();
                let delta = edits(&self.store, &version(*read), &version(new), &[], &named).await?;
                if let (Some(batch), Some(file)) = (delta, file) {
                    out.push(Event { table: t, msg: Msg::Rows { batch, file } });
                }
            } else {
                let gone = diff.deleted.iter().map(|(_, p)| PosRange { lo: p.clone(), hi: p.successor() });
                let gone: Vec<PosRange> = gone.collect();
                if !gone.is_empty() {
                    out.push(Event { table: t, msg: Msg::Void(gone) });
                }
                let names: Option<Vec<String>> = columns.as_ref().map(|c| c.iter().cloned().collect());
                for f in diff.added {
                    let keeps = Default::default();
                    let rows = fg_store::tables::fragment_rows(
                        &self.store,
                        t,
                        new,
                        f,
                        files.clone(),
                        (recipes.clone(), &keeps),
                        names.as_deref(),
                    );
                    for batch in rows.await?.try_collect::<Vec<_>>().await? {
                        out.push(Event { table: t, msg: Msg::Rows { batch, file: f } });
                    }
                }
            }
            *read = new;
        }
        Ok(out)
    }
}

/// A pass over one input from its start, for drivers that read it again (`iter()` per pass): its
/// committed rows at the lease version in `_pos` order, then `Mark::End`. Rows committed after the
/// lease version reach a pass through the live edge only, once. `region`: the lease's region applies.
pub(crate) struct Rescan {
    store: Store,
    lease: Arc<Lease>,
    input: super::Input,
    region: bool,
}

impl Rescan {
    pub(crate) fn new(store: Store, lease: Arc<Lease>, spec: &InputSpec, region: bool) -> Rescan {
        let columns = super::listed(spec);
        Rescan { store, lease, input: super::Input { table: spec.table, ordered: true, columns }, region }
    }

    pub(crate) fn pass(&self) -> BoxStream<'static, Result<Msg>> {
        let rows = super::committed(self.store.clone(), &self.lease, &self.input, (self.region, false)).0;
        let rows = rows.map(|r| r.map(|(file, batch)| Msg::Rows { batch, file }));
        rows.chain(futures::stream::once(async { Ok(Msg::Mark(Mark::End)) })).boxed()
    }
}
