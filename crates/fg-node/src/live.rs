//! A lease's live edge (core-model §5 "Read order"): the merge of its writers' events by `_pos`,
//! and the hold of the rows read committed. A row read at the lease version may lack cells its
//! writers compute in the same job, so an ordered edge holds each committed batch until every
//! writer has passed its positions (or ended), and a live row at a read position overlays its
//! values onto the held row instead of being dropped. The hold pulls the edge only until the
//! writers pass the batch, so it keeps one committed batch and at most a batch per writer.

use super::merge::Head;
use crate::engine::Event;
use arrow_array::{Array, ArrayRef, RecordBatch, new_null_array};
use arrow_schema::{DataType, FieldRef, Schema};
use datafusion::arrow::compute::{cast, interleave};
use fg_model::ids::{GenId, Pos, TableId};
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use lance::deps::datafusion;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::mpsc;

/// A lease's live edge: each message with its writer gen, the writers its lease lists (others
/// join on their first message), whether it is read in `_pos` order, and whether the merged
/// `Advanced` marks go on to its drivers (those that keep their input's positions).
pub(crate) struct Live {
    pub(crate) rx: mpsc::Receiver<(GenId, Msg)>,
    pub(crate) writers: Vec<GenId>,
    pub(crate) ordered: bool,
    pub(crate) marks: bool,
}

/// A live edge being read: its writers' merge, the columns read, and what the merge released
/// while the committed read held it (`overlay`), in order.
pub(crate) struct Edge {
    rx: mpsc::Receiver<(GenId, Msg)>,
    writers: Writers,
    columns: Option<BTreeSet<String>>,
    pending: VecDeque<Msg>,
    /// Whether committed rows wait for the writers: an ordered live edge.
    holds: bool,
    /// The types live rows gave the columns read untyped (no cell committed yet).
    types: HashMap<String, DataType>,
}

impl Edge {
    /// The edge `live`; `holds`: committed rows wait for its writers, listed or announced later.
    pub(crate) fn new(live: Live, columns: Option<BTreeSet<String>>, holds: bool) -> Edge {
        let writers = Writers::new(&live);
        Edge { rx: live.rx, writers, columns, pending: VecDeque::new(), holds, types: HashMap::new() }
    }

    /// `batch`, read committed, once every writer has passed its positions, with the non-NULL
    /// values of the live rows at its positions in place of its own.
    pub(crate) async fn overlay(&mut self, batch: RecordBatch) -> Result<RecordBatch> {
        let Some(pos) = super::positions(&batch)?.filter(|_| self.holds) else { return Ok(batch) };
        let Some(hi) = pos.iter().max().cloned() else { return Ok(batch) };
        while !self.writers.passed(&hi) {
            let Some((w, msg)) = self.rx.recv().await else { break };
            self.pending.extend(self.writers.take(w, msg, &self.columns)?);
        }
        for msg in &self.pending {
            let Msg::Rows { batch: live, .. } = msg else { continue };
            for f in live.schema().fields().iter().filter(|f| *f.data_type() != DataType::Null) {
                self.types.entry(f.name().clone()).or_insert_with(|| f.data_type().clone());
            }
        }
        let at: HashMap<&Pos, usize> = pos.iter().enumerate().map(|(i, p)| (p, i)).collect();
        let (mut batch, mut rest) = (typed(batch, &self.types)?, VecDeque::new());
        for msg in std::mem::take(&mut self.pending) {
            let Msg::Rows { batch: live, file } = msg else {
                rest.push_back(msg);
                continue;
            };
            let lp = super::positions(&live)?.unwrap_or_default();
            let n = lp.iter().take_while(|p| **p <= hi).count();
            let pairs = lp[..n].iter().enumerate().filter_map(|(j, p)| Some((*at.get(p)?, j)));
            batch = set(&batch, &live, &pairs.collect::<Vec<_>>())?;
            if n < live.num_rows() {
                rest.push_back(Msg::Rows { batch: live.slice(n, live.num_rows() - n), file });
            }
        }
        self.pending = rest;
        Ok(batch)
    }
}

/// `held` with its untyped (all-NULL) columns that live rows gave a type in that type.
fn typed(held: RecordBatch, types: &HashMap<String, DataType>) -> Result<RecordBatch> {
    let schema = held.schema();
    let untyped = |f: &FieldRef| (*f.data_type() == DataType::Null).then(|| types.get(f.name())).flatten();
    if !schema.fields().iter().any(|f| untyped(f).is_some()) {
        return Ok(held);
    }
    let (mut fields, mut columns) = (vec![], vec![]);
    for (f, c) in schema.fields().iter().zip(held.columns()) {
        let ty = untyped(f).unwrap_or(f.data_type());
        fields.push(Arc::new(f.as_ref().clone().with_data_type(ty.clone())));
        columns.push(if ty == f.data_type() { c.clone() } else { new_null_array(ty, held.num_rows()) });
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())), columns)?)
}

/// `held` with the non-NULL values of `live`'s row `j` in its row `i`, for each pair, in the
/// user columns both have.
fn set(held: &RecordBatch, live: &RecordBatch, pairs: &[(usize, usize)]) -> Result<RecordBatch> {
    if pairs.is_empty() {
        return Ok(held.clone());
    }
    let mut columns = held.columns().to_vec();
    for (field, values) in live.schema().fields().iter().zip(live.columns()) {
        let Ok(c) = held.schema().index_of(field.name()) else { continue };
        if field.name().starts_with('_') {
            continue; // system columns (`_pos`, `_id`, `_rowaddr`, `__fg_*`) are the reader's own
        }
        let values = cast(values, columns[c].data_type())?;
        let mut take: Vec<(usize, usize)> = (0..held.num_rows()).map(|i| (0, i)).collect();
        pairs.iter().filter(|(_, j)| values.is_valid(*j)).for_each(|&(i, j)| take[i] = (1, j));
        let sources: [&dyn Array; 2] = [columns[c].as_ref(), values.as_ref()];
        columns[c] = interleave(&sources, &take)? as ArrayRef;
    }
    Ok(RecordBatch::try_new(held.schema(), columns)?)
}

/// The live edge past the committed read: what the hold released (rows at or below `cursor`
/// had their committed row and go no further), then its writers' events, merged, up to every
/// writer's `Mark::End`.
pub(crate) async fn forward(t: TableId, cursor: Option<Pos>, edge: Edge, tx: mpsc::Sender<Result<Event>>) {
    let Edge { mut rx, mut writers, columns, pending, .. } = edge;
    writers.advanced = writers.advanced.take().max(cursor.clone());
    let past = |msg: Msg| -> Result<Option<Msg>> {
        let Some(c) = &cursor else { return Ok(Some(msg)) };
        Ok(match msg {
            Msg::Rows { batch, file } => Some(super::above(&batch, c)?)
                .filter(|b| b.num_rows() > 0)
                .map(|batch| Msg::Rows { batch, file }),
            Msg::Mark(Mark::Advanced(p)) if p <= *c => None,
            msg => Some(msg),
        })
    };
    let mut out: Vec<Result<Msg>> = pending.into_iter().filter_map(|m| past(m).transpose()).collect();
    let mut failed = out.iter().any(Result::is_err);
    loop {
        let end = !failed && writers.ended();
        for msg in std::mem::take(&mut out).into_iter().chain(end.then_some(Ok(Msg::Mark(Mark::End)))) {
            if tx.send(msg.map(|msg| Event { table: t, msg })).await.is_err() {
                return;
            }
        }
        if failed || end {
            return;
        }
        let Some((w, msg)) = rx.recv().await else { return };
        // Rows past the read come merged; at or below it, the committed read had them.
        let msg = match msg {
            Msg::Rows { .. } => past(msg),
            msg => Ok(Some(msg)),
        };
        match msg.and_then(|m| m.map_or(Ok(vec![]), |m| writers.take(w, m, &columns))) {
            Ok(released) => out = released.into_iter().map(Ok).collect(),
            Err(e) => (out, failed) = (vec![Err(e)], true),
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

    /// Whether no writer can still send a row at or below `p`; a live edge has at least one, so
    /// none heard yet (all granted after the reader, announced by `Push`) passed nothing.
    fn passed(&self, p: &Pos) -> bool {
        !self.all.is_empty()
            && self.all.values().all(|x| {
                let sent = match &x.frontier {
                    Frontier::Any => false,
                    Frontier::Above(q) => q >= p,
                    Frontier::Ended => true,
                };
                sent && x.head().is_none_or(|h| h > p)
            })
    }

    /// Every writer ended and nothing is held.
    fn ended(&self) -> bool {
        let done = |x: &Writer| matches!(x.frontier, Frontier::Ended) && x.queue.is_empty();
        !self.all.is_empty() && self.all.values().all(done)
    }
}
