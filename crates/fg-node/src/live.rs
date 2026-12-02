//! A lease's live edge (core-model §5 "Read order"): the merge of its writers' events by `_pos`,
//! and the hold of the rows read committed. A row read at the lease version may lack cells its
//! writers compute in the same job, so an ordered edge holds each committed row until every
//! writer has passed its position (or ended), and a live row at a read position overlays its
//! values onto the held row instead of being dropped. The rows passed go on while a writer holds
//! a later one; the hold keeps one committed batch and at most a batch per writer.

use super::inbox::Writers;
use crate::engine::Event;

use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::arrow::compute::{filter_record_batch, interleave, take, take_record_batch};
use fg_model::Result;
use fg_model::ids::{GenId, Pos, PosRange, TableId};
use fg_model::wire::{Hits, Mark, Msg};
use fg_store::{objstore::Store, schema};
use lance::deps::datafusion;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::mpsc;

/// A lease's live edge: each message with its writer gen, the writers its lease lists (others
/// join on their first message), whether it is read in `_pos` order, and whether the merged
/// `Advanced` marks go on to its drivers (those that keep their input's positions).
pub(crate) struct Live {
    pub(crate) rx: mpsc::Receiver<Result<(GenId, Msg)>>,
    pub(crate) writers: Vec<GenId>,
    pub(crate) ordered: bool,
    pub(crate) marks: bool,
}

/// The rows of a committed batch that go now, and those that wait for the writers (`overlay`).
pub(crate) type Held = (RecordBatch, Option<RecordBatch>);

/// A live edge being read: its writers' merge, the columns read, and what the merge released
/// while the committed read held it (`overlay`), in order.
pub(crate) struct Edge {
    rx: mpsc::Receiver<Result<(GenId, Msg)>>,
    writers: Writers,
    columns: Option<BTreeSet<String>>,
    pending: VecDeque<Msg>,
    /// Whether committed rows wait for the writers: an ordered live edge.
    holds: bool,
    /// The fields (type and codec tag) live rows gave the columns read untyped (no cell committed yet).
    types: HashMap<String, Field>,
}

impl Edge {
    /// The edge `live`; `holds`: committed rows wait for its writers, listed or announced later.
    pub(crate) fn new(live: Live, columns: Option<BTreeSet<String>>, holds: bool) -> Edge {
        let writers = Writers::new(&live);
        Edge { rx: live.rx, writers, columns, pending: VecDeque::new(), holds, types: HashMap::new() }
    }

    pub(crate) fn ordered(&self) -> bool {
        self.holds
    }

    /// The rows of `batch` (read committed, in `_pos` order) every writer has passed, once it passed
    /// the first, with the non-NULL values of the live rows at their positions in place of their
    /// own; and the rest, which waits for a later call (a writer may hold a row for long).
    pub(crate) async fn overlay(&mut self, batch: RecordBatch, store: &Store) -> Result<Held> {
        let Some(all) = super::positions(&batch)?.filter(|_| self.holds) else { return Ok((batch, None)) };
        let Some(lo) = all.first().cloned() else { return Ok((batch, None)) };
        let (mut open, hi) = (true, all.iter().max().cloned().unwrap_or(lo.clone()));
        while !self.writers.passed(&hi) {
            let next = match self.writers.passed(&lo) {
                false => self.rx.recv().await,
                true => match self.rx.try_recv() {
                    Ok(next) => Some(next),
                    Err(mpsc::error::TryRecvError::Empty) => break, // the rows passed go now
                    Err(mpsc::error::TryRecvError::Disconnected) => None,
                },
            };
            let Some(next) = next else {
                open = false;
                break;
            };
            let (w, msg) = next?;
            self.pending.extend(self.writers.take(w, msg, &self.columns)?);
        }
        let n = if open { all.iter().take_while(|p| self.writers.passed(p)).count() } else { all.len() };
        let later = (n < all.len()).then(|| batch.slice(n, all.len() - n));
        let (batch, pos) = (batch.slice(0, n), &all[..n]);
        for msg in &self.pending {
            let Msg::Rows { batch: live, .. } = msg else { continue };
            for f in live.schema().fields().iter().filter(|f| !f.name().starts_with('_')) {
                learn(&mut self.types, f)?;
            }
        }
        let mut at: HashMap<&Pos, usize> = pos.iter().enumerate().map(|(i, p)| (p, i)).collect();
        let (mut batch, mut rest) = (typed(batch, &self.types)?, VecDeque::new());
        for msg in std::mem::take(&mut self.pending) {
            let (live, file) = match msg {
                Msg::Rows { batch, file } => (batch, file),
                // A writer voided read rows (it copies them again): they go, and rows it sends
                // there after the void go on as live rows.
                Msg::Void(gone) => {
                    at.retain(|p, _| !gone.iter().any(|r| r.contains(p)));
                    rest.push_back(Msg::Void(gone));
                    continue;
                }
                Msg::Mark(Mark::Hits(h)) => {
                    // A row this batch does not hold waits for its own (fragments may hold a
                    // re-inserted row out of order); past the committed read it goes no further.
                    let (now, later): (Vec<_>, Vec<_>) =
                        h.rows.iter().cloned().partition(|r| at.contains_key(&r.0));
                    let pairs: Vec<(usize, u32)> = now.iter().map(|(p, r)| (at[p], *r)).collect();
                    if !pairs.is_empty() {
                        let run = fg_store::cellrun_io::read(store, &h.run).await?;
                        let values = run.values;
                        let rows = UInt32Array::from_iter_values(pairs.iter().map(|p| p.1));
                        let live =
                            RecordBatch::try_from_iter([(h.column.as_str(), take(&values, &rows, None)?)])?;
                        let field = Field::new(&h.column, values.data_type().clone(), true);
                        learn(&mut self.types, &field.with_metadata(run.value_meta))?;
                        let pairs: Vec<(usize, usize)> =
                            pairs.iter().enumerate().map(|(j, p)| (p.0, j)).collect();
                        batch = set(&typed(batch, &self.types)?, &live, &pairs)?;
                    }
                    if !later.is_empty() {
                        rest.push_back(Msg::Mark(Mark::Hits(Hits { rows: later, ..h })));
                    }
                    continue;
                }
                msg => {
                    rest.push_back(msg);
                    continue;
                }
            };
            let lp = super::positions(&live)?.unwrap_or_default();
            let pairs: Vec<(usize, usize)> =
                lp.iter().enumerate().filter_map(|(j, p)| Some((*at.get(p)?, j))).collect();
            batch = set(&batch, &live, &pairs)?;
            if pairs.len() < live.num_rows() {
                let left = (0..lp.len() as u32).filter(|&j| !at.contains_key(&lp[j as usize]));
                let live = take_record_batch(&live, &UInt32Array::from_iter_values(left))?;
                rest.push_back(Msg::Rows { batch: live, file });
            }
        }
        self.pending = rest;
        let kept = BooleanArray::from_iter((0..pos.len()).map(|i| Some(at.contains_key(&pos[i]))));
        Ok((if at.len() < pos.len() { filter_record_batch(&batch, &kept)? } else { batch }, later))
    }
}

/// One batch from the equal runs of positions several writers sent: the widest, with the non-NULL
/// values of the others (a row and the cell another writer computed for it).
pub(super) fn merged(mut parts: Vec<RecordBatch>) -> Result<RecordBatch> {
    if parts.len() == 1 {
        return Ok(parts.remove(0));
    }
    parts.sort_by_key(|b| std::cmp::Reverse(b.num_columns()));
    let mut types = HashMap::new();
    for f in parts.iter().flat_map(|b| b.schema().fields().to_vec()) {
        if !f.name().starts_with('_') {
            learn(&mut types, &f)?;
        }
    }
    let mut batch = typed(parts.remove(0), &types)?;
    let pairs: Vec<(usize, usize)> = (0..batch.num_rows()).map(|k| (k, k)).collect();
    for part in &parts {
        batch = set(&batch, part, &pairs)?;
    }
    Ok(batch)
}

/// Widens the type live rows gave `column` by `ty` (`[]` then `[1]`: `List(Null)`, then `List(Int64)`).
fn learn(types: &mut HashMap<String, Field>, f: &Field) -> Result<()> {
    let f = match types.get(f.name()) {
        Some(had) => {
            let ty = schema::widen(f.name(), had.data_type(), f.data_type())?;
            let tag = if had.metadata().is_empty() { f.metadata() } else { had.metadata() };
            f.clone().with_data_type(ty).with_metadata(tag.clone())
        }
        None => f.clone(),
    };
    types.insert(f.name().clone(), f);
    Ok(())
}

/// `held` with its untyped columns (all NULL, `[]`, `{}`) that live rows gave a type in that
/// type, with their codec tag.
fn typed(held: RecordBatch, types: &HashMap<String, Field>) -> Result<RecordBatch> {
    let schema = held.schema();
    let to = |f: &FieldRef| untyped(f.data_type()).then(|| types.get(f.name())).flatten();
    if !schema.fields().iter().any(|f| to(f).is_some()) {
        return Ok(held);
    }
    let (mut fields, mut columns) = (vec![], vec![]);
    for (f, c) in schema.fields().iter().zip(held.columns()) {
        let to = to(f).map_or(f.as_ref().clone(), |t| t.clone().with_nullable(true));
        let same = to.data_type() == f.data_type();
        columns.push(if same { c.clone() } else { schema::cast(f.name(), c, to.data_type())? });
        fields.push(Arc::new(to));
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
        let values = schema::cast(field.name(), values, columns[c].data_type())?;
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
/// `drop_voids`: the follow watch sends the deleted rows instead (`merge::Reads::Deletes`).
pub(crate) async fn forward(
    t: TableId,
    cursor: Option<Pos>,
    edge: Edge,
    tx: mpsc::Sender<Result<Event>>,
    drop_voids: bool,
) {
    let Edge { mut rx, mut writers, columns, pending, .. } = edge;
    writers.advanced = writers.advanced.take().max(cursor.clone());
    // Rows a writer voided since the read come again past its void, at or below the cursor too.
    let mut voided: Vec<PosRange> = vec![];
    let mut past = |msg: Msg| -> Result<Option<Msg>> {
        if let Msg::Void(gone) = &msg {
            voided.extend(gone.iter().cloned());
        }
        if drop_voids && matches!(msg, Msg::Void(_)) {
            return Ok(None);
        }
        let Some(c) = &cursor else { return Ok(Some(msg)) };
        Ok(match msg {
            // A notice of hits serves only the hold: rows past the read come whole from their writer.
            Msg::Mark(Mark::Hits(_)) => None,
            Msg::Rows { batch, file } => Some(super::above(&batch, c, &voided)?)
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
        // The next message waits until the drivers took these events (a held edge's credit, O-D5).
        if failed || end || tx.reserve_many(tx.max_capacity()).await.is_err() {
            return;
        }
        let Some(next) = rx.recv().await else { return };
        // Rows past the read come merged; at or below it, the committed read had them.
        let msg = next.and_then(|(w, msg)| match msg {
            Msg::Rows { .. } | Msg::Void(_) | Msg::Mark(Mark::Hits(_)) => Ok(past(msg)?.map(|m| (w, m))),
            msg => Ok(Some((w, msg))),
        });
        match msg.and_then(|m| m.map_or(Ok(vec![]), |(w, m)| writers.take(w, m, &columns))) {
            Ok(released) => out = released.into_iter().map(Ok).collect(),
            Err(e) => (out, failed) = (vec![Err(e)], true),
        }
    }
}

/// `rows` with each column narrower than its widest type in `types` (`Publisher::types`) cast up,
/// losslessly; a wider column widens that type.
pub(crate) fn cast_up(types: &mut BTreeMap<String, DataType>, rows: &RecordBatch) -> Result<RecordBatch> {
    let (mut fields, mut columns) = (vec![], vec![]);
    for (f, c) in rows.schema().fields().iter().zip(rows.columns()) {
        let have = types.entry(f.name().clone()).or_insert_with(|| f.data_type().clone());
        let ty = fg_store::schema::widen(f.name(), have, f.data_type()).ok(); // `None` passes, for the round to refuse
        ty.iter().for_each(|ty| *have = ty.clone());
        match ty.filter(|ty| ty != f.data_type()) {
            Some(ty) => {
                columns.push(fg_store::schema::cast(f.name(), c, &ty)?);
                fields.push(Arc::new(f.as_ref().clone().with_data_type(ty)));
            }
            None => {
                fields.push(f.clone());
                columns.push(c.clone());
            }
        }
    }
    let schema = Schema::new_with_metadata(fields, rows.schema().metadata().clone());
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}

/// Whether `t` still lacks a type somewhere: `Null`, or a list or struct of only that (`[]`, `{}`).
pub(crate) fn untyped(t: &DataType) -> bool {
    match t {
        DataType::Null => true,
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => untyped(f.data_type()),
        DataType::Struct(fields) => fields.is_empty() || fields.iter().any(|f| untyped(f.data_type())),
        _ => false,
    }
}

/// `old` with its untyped columns widened by the types (and codec tags) `new` gives them.
pub(crate) fn retyped(old: &SchemaRef, new: &SchemaRef) -> Result<SchemaRef> {
    let field = |f: &FieldRef| match new.field_with_name(f.name()) {
        Ok(n) if untyped(f.data_type()) => {
            let ty = fg_store::schema::widen(f.name(), f.data_type(), n.data_type())?;
            Ok(Arc::new(f.as_ref().clone().with_data_type(ty).with_metadata(n.metadata().clone())))
        }
        _ => Ok(f.clone()),
    };
    let fields = old.fields().iter().map(field).collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new_with_metadata(fields, old.metadata().clone())))
}
