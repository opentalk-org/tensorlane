//! Lease live edge (core-model §5): merges writers by `_pos`, overlays committed rows, forwards past V.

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

pub(crate) struct Live {
    pub(crate) rx: mpsc::Receiver<Result<(GenId, Msg)>>,
    pub(crate) writers: Vec<GenId>,
    pub(crate) ordered: bool,
    pub(crate) marks: bool,
}

pub(crate) type Held = (RecordBatch, Option<RecordBatch>);

pub(crate) struct Edge {
    rx: mpsc::Receiver<Result<(GenId, Msg)>>,
    writers: Writers,
    columns: Option<BTreeSet<String>>,
    pending: VecDeque<Msg>,
    holds: bool,
    types: HashMap<String, Field>,
    voided: Vec<PosRange>,
}

impl Edge {
    pub(crate) fn new(live: Live, columns: Option<BTreeSet<String>>, holds: bool) -> Edge {
        let writers = Writers::new(&live);
        Edge {
            rx: live.rx,
            writers,
            columns,
            pending: VecDeque::new(),
            holds,
            types: HashMap::new(),
            voided: vec![],
        }
    }

    pub(crate) fn ordered(&self) -> bool {
        self.holds
    }

    pub(crate) async fn overlay(&mut self, batch: RecordBatch, store: &Store) -> Result<Held> {
        let Some(all) = super::positions(&batch)?.filter(|_| self.holds) else { return Ok((batch, None)) };
        let Some(lo) = all.first().cloned() else { return Ok((batch, None)) };
        let (mut open, hi) = (true, all.iter().max().cloned().unwrap_or(lo.clone()));
        while !self.writers.passed(&hi) {
            let next = match self.writers.passed(&lo) {
                false => self.rx.recv().await,
                true => match self.rx.try_recv() {
                    Ok(next) => Some(next),
                    Err(mpsc::error::TryRecvError::Empty) => break,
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
        let (mut batch, mut rest, mut added, mut deferred) =
            (typed(batch, &self.types)?, VecDeque::new(), vec![], vec![]);
        for msg in std::mem::take(&mut self.pending) {
            let (live, file) = match msg {
                Msg::Rows { batch, file } => (batch, file),
                Msg::Void(gone) => {
                    at.retain(|p, _| !gone.iter().any(|r| r.contains(p)));
                    for b in std::mem::take(&mut added) {
                        let Some(ps) = super::positions(&b)? else {
                            added.push(b);
                            continue;
                        };
                        let mask: BooleanArray =
                            ps.iter().map(|p| Some(!gone.iter().any(|r| r.contains(p)))).collect();
                        let b = filter_record_batch(&b, &mask)?;
                        if b.num_rows() > 0 {
                            added.push(b);
                        }
                    }
                    self.voided.extend(gone.iter().cloned());
                    let keep: Vec<_> = match at.keys().max().copied() {
                        Some(hi) => {
                            gone.into_iter().filter(|r| r.hi.as_ref().is_none_or(|h| h > hi)).collect()
                        }
                        None => gone,
                    };
                    if !keep.is_empty() {
                        deferred.extend(keep.iter().cloned());
                        rest.push_back(Msg::Void(keep));
                    }
                    continue;
                }
                Msg::Mark(Mark::Hits(h)) => {
                    let (now, later): (Vec<_>, Vec<_>) =
                        h.rows.iter().cloned().partition(|r| at.contains_key(&r.0));
                    let pairs: Vec<(usize, u32)> = now.iter().map(|(p, r)| (at[p], *r)).collect();
                    if !pairs.is_empty() {
                        let run = fg_store::cellrun_io::read(store, &h.run).await?;
                        let rows = UInt32Array::from_iter_values(pairs.iter().map(|p| p.1));
                        let live = RecordBatch::try_from_iter([(
                            h.column.as_str(),
                            take(&run.values, &rows, None)?,
                        )])?;
                        let field = Field::new(&h.column, run.values.data_type().clone(), true);
                        learn(&mut self.types, &field.with_metadata(run.value_meta))?;
                        let pairs: Vec<_> = pairs.iter().enumerate().map(|(j, p)| (p.0, j)).collect();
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
            let pairs: Vec<_> = lp.iter().enumerate().filter_map(|(j, p)| Some((*at.get(p)?, j))).collect();
            batch = set(&batch, &live, &pairs)?;
            if pairs.len() < live.num_rows() {
                let (mut inside, mut after, hi_live) = (vec![], vec![], pos.last());
                for (j, p) in lp.iter().enumerate().filter(|(_, p)| !at.contains_key(p)) {
                    if hi_live.is_some_and(|h| p <= h) && !deferred.iter().any(|r| r.contains(p)) {
                        inside.push(j as u32);
                    } else {
                        after.push(j as u32);
                    }
                }
                if !inside.is_empty() {
                    added.push(take_record_batch(&live, &UInt32Array::from(inside))?);
                }
                if !after.is_empty() {
                    rest.push_back(Msg::Rows {
                        batch: take_record_batch(&live, &UInt32Array::from(after))?,
                        file,
                    });
                }
            }
        }
        self.pending = rest;
        let kept = BooleanArray::from_iter((0..pos.len()).map(|i| Some(at.contains_key(&pos[i]))));
        let out = if at.len() < pos.len() { filter_record_batch(&batch, &kept)? } else { batch };
        if !added.is_empty() {
            let fields: Vec<FieldRef> = out
                .schema()
                .fields()
                .iter()
                .map(|f| {
                    let keep_nn = *f.data_type() == DataType::UInt64
                        || added.iter().all(|a| a.column_by_name(f.name()).is_some());
                    if f.is_nullable() || keep_nn {
                        f.clone()
                    } else {
                        Arc::new(f.as_ref().clone().with_nullable(true))
                    }
                })
                .collect();
            let schema = Arc::new(Schema::new_with_metadata(fields, out.schema().metadata().clone()));
            let mut parts = vec![RecordBatch::try_new(schema.clone(), out.columns().to_vec())?];
            for add in added {
                let cols = schema
                    .fields()
                    .iter()
                    .map(|f| match add.column_by_name(f.name()) {
                        Some(c) => schema::cast(f.name(), c, f.data_type()),
                        None if !f.is_nullable() && *f.data_type() == DataType::UInt64 => {
                            Ok(Arc::new(arrow_array::UInt64Array::from(vec![0u64; add.num_rows()]))
                                as ArrayRef)
                        }
                        None => Ok(arrow_array::new_null_array(f.data_type(), add.num_rows())),
                    })
                    .collect::<Result<Vec<_>>>()?;
                parts.push(RecordBatch::try_new(schema.clone(), cols)?);
            }
            let all = datafusion::arrow::compute::concat_batches(&schema, &parts)?;
            let ap = super::positions(&all)?.unwrap_or_default();
            let mut order: Vec<u32> = (0..all.num_rows() as u32).collect();
            order.sort_by(|a, b| ap[*a as usize].cmp(&ap[*b as usize]));
            return Ok((take_record_batch(&all, &UInt32Array::from(order))?, later));
        }
        Ok((out, later))
    }
}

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

fn typed(held: RecordBatch, types: &HashMap<String, Field>) -> Result<RecordBatch> {
    let schema = held.schema();
    let to = |f: &FieldRef| untyped(f.data_type()).then(|| types.get(f.name())).flatten();
    if !schema.fields().iter().any(|f| to(f).is_some()) {
        return Ok(held);
    }
    let (mut fields, mut columns) = (vec![], vec![]);
    for (f, c) in schema.fields().iter().zip(held.columns()) {
        let to = to(f).map_or(f.as_ref().clone(), |t| t.clone().with_nullable(true));
        columns.push(if to.data_type() == f.data_type() {
            c.clone()
        } else {
            schema::cast(f.name(), c, to.data_type())?
        });
        fields.push(Arc::new(to));
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())), columns)?)
}

fn set(held: &RecordBatch, live: &RecordBatch, pairs: &[(usize, usize)]) -> Result<RecordBatch> {
    if pairs.is_empty() {
        return Ok(held.clone());
    }
    let (mut fields, mut columns) = (held.schema().fields().to_vec(), held.columns().to_vec());
    for (field, values) in live.schema().fields().iter().zip(live.columns()) {
        let c = match held.schema().index_of(field.name()) {
            Ok(c) => c,
            Err(_) if field.name() == "__fg_failed" => {
                fields.push(Arc::new(Field::new("__fg_failed", DataType::Utf8, true)));
                columns.push(arrow_array::new_null_array(&DataType::Utf8, held.num_rows()));
                columns.len() - 1
            }
            Err(_) => continue,
        };
        if field.name().starts_with('_') && !matches!(field.name().as_str(), "_id" | "__fg_h" | "__fg_failed")
        {
            continue;
        }
        let ty = schema::widen(field.name(), columns[c].data_type(), values.data_type())?;
        if *columns[c].data_type() != ty {
            columns[c] = schema::cast(field.name(), columns[c].as_ref(), &ty)?;
            let tag = if fields[c].metadata().is_empty() { field.metadata() } else { fields[c].metadata() };
            fields[c] =
                Arc::new(fields[c].as_ref().clone().with_data_type(ty.clone()).with_metadata(tag.clone()));
        }
        let values =
            if *values.data_type() == ty { values.clone() } else { schema::cast(field.name(), values, &ty)? };
        let mut take: Vec<(usize, usize)> = (0..held.num_rows()).map(|i| (0, i)).collect();
        pairs.iter().filter(|(_, j)| values.is_valid(*j)).for_each(|&(i, j)| take[i] = (1, j));
        let sources: [&dyn Array; 2] = [columns[c].as_ref(), values.as_ref()];
        columns[c] = interleave(&sources, &take)? as ArrayRef;
    }
    let schema = Arc::new(Schema::new_with_metadata(fields, held.schema().metadata().clone()));
    Ok(RecordBatch::try_new(schema, columns)?)
}

pub(crate) async fn forward(
    t: TableId,
    cursor: Option<Pos>,
    edge: Edge,
    tx: mpsc::Sender<Result<Event>>,
    drop_voids: bool,
) {
    let Edge { mut rx, mut writers, columns, pending, mut voided, .. } = edge;
    writers.advanced = writers.advanced.take().max(cursor.clone());
    let mut past = |msg: Msg| -> Result<Option<Msg>> {
        if let Msg::Void(gone) = &msg {
            voided.extend(gone.iter().cloned());
        }
        if drop_voids && matches!(msg, Msg::Void(_)) {
            return Ok(None);
        }
        let Some(c) = &cursor else { return Ok(Some(msg)) };
        Ok(match msg {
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
        if failed || end || tx.reserve_many(tx.max_capacity()).await.is_err() {
            return;
        }
        let Some(next) = rx.recv().await else { return };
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

pub(crate) fn cast_up(types: &mut BTreeMap<String, DataType>, rows: &RecordBatch) -> Result<RecordBatch> {
    let (mut fields, mut columns) = (vec![], vec![]);
    for (f, c) in rows.schema().fields().iter().zip(rows.columns()) {
        let have = types.entry(f.name().clone()).or_insert_with(|| f.data_type().clone());
        let ty = schema::widen(f.name(), have, f.data_type()).ok();
        ty.iter().for_each(|ty| *have = ty.clone());
        match ty.filter(|ty| ty != f.data_type()) {
            Some(ty) => {
                columns.push(schema::cast(f.name(), c, &ty)?);
                fields.push(Arc::new(f.as_ref().clone().with_data_type(ty)));
            }
            None => (fields.push(f.clone()), columns.push(c.clone())).1,
        }
    }
    let schema = Schema::new_with_metadata(fields, rows.schema().metadata().clone());
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}

pub(crate) fn untyped(t: &DataType) -> bool {
    match t {
        DataType::Null => true,
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => untyped(f.data_type()),
        DataType::Struct(fields) => fields.is_empty() || fields.iter().any(|f| untyped(f.data_type())),
        _ => false,
    }
}

pub(crate) fn retyped(old: &SchemaRef, new: &SchemaRef) -> Result<SchemaRef> {
    let field = |f: &FieldRef| match new.field_with_name(f.name()) {
        Ok(n) if untyped(f.data_type()) => {
            let ty = schema::widen(f.name(), f.data_type(), n.data_type())?;
            Ok(Arc::new(f.as_ref().clone().with_data_type(ty).with_metadata(n.metadata().clone())))
        }
        _ => Ok(f.clone()),
    };
    let fields = old.fields().iter().map(field).collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new_with_metadata(fields, old.metadata().clone())))
}
