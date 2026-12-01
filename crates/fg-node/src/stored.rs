//! A stored view's rows (core-model §5). `LazyView` builds the view once its live inputs have
//! schemas; `ViewDriver` stores its weighted rows by `_id`. A run recomputes the view whole, so it
//! compares with the rows the table held (`Before`): an equal row stays where it is, a changed one
//! is voided and written again, and one the run no longer gives is voided at its end. An unchanged
//! rerun writes nothing.

use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::spill::{Keyed, Spill, consolidate, keys_of};
use crate::view::View;
use crate::zset::{WEIGHT, df, weighted, weights};
use arrow_array::cast::AsArray;
use arrow_array::types::{UInt32Type, UInt64Type};
use arrow_array::{ArrayRef, BinaryArray, RecordBatch, UInt32Array, UInt64Array};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use fg_model::ids::{FileId, Key, TableId, pos_type};
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use futures::StreamExt;
use futures::future::BoxFuture;
use lance::deps::datafusion::arrow::compute::{cast, filter_record_batch, take_record_batch};
use lance::deps::datafusion::arrow::row::{RowConverter, SortField};
use lance::deps::datafusion::catalog::TableProvider;
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// A view whose live inputs' schemas come from their first rows when the lease starts before
/// their first commit (a view over an output of the same job): events wait, up to `HELD` bytes,
/// until every live input has one; an input that ends without rows reads as `_id`, `_pos`.
pub(crate) struct LazyView {
    pub(crate) tables: Vec<TableId>,
    pub(crate) pending: Option<Pending>,
    pub(crate) built: Option<ViewDriver>,
}

pub(crate) struct Pending {
    pub(crate) ctx: lance::deps::datafusion::prelude::SessionContext,
    pub(crate) sql: String,
    pub(crate) live: Vec<(String, Option<SchemaRef>)>,
    pub(crate) block: i64,
    pub(crate) spill: Spill,
    pub(crate) held: (Vec<Event>, usize),
    /// The view's table with row addresses, `None` before its first version.
    pub(crate) own: Option<Arc<dyn TableProvider>>,
}

/// Bytes of input events a view holds while it waits for its inputs' schemas.
const HELD: usize = 64 << 20;

impl LazyView {
    /// Builds the view once every live input has a schema with every column typed (`force`: or
    /// untyped ones, all-NULL so far); returns the held events to replay.
    pub(crate) async fn build(&mut self, force: bool) -> Result<Vec<Event>> {
        let typed = |s: &SchemaRef| force || s.fields().iter().all(|f| *f.data_type() != DataType::Null);
        let Some(p) = self.pending.take_if(|p| p.live.iter().all(|l| l.1.as_ref().is_some_and(typed))) else {
            return Ok(vec![]);
        };
        let live = p.live.into_iter().map(|(n, s)| (n, s.expect("known"))).collect();
        let view = View::new(p.ctx.clone(), &p.sql, live, p.block, &p.spill).await?;
        let before = match p.own {
            Some(own) => Some(Before::load(&p.ctx, own, &view.stored, &p.spill).await?),
            None => None,
        };
        self.built = Some(ViewDriver::new(view, self.tables.clone(), &p.spill, before));
        Ok(p.held.0)
    }

    pub(crate) async fn on(&mut self, ev: Event, sink: &mut Sink) -> Result<()> {
        if let Some(p) = &mut self.pending {
            let k =
                self.tables.iter().position(|t| *t == ev.table).ok_or_else(|| df("an event of no input"))?;
            let rows = match &ev.msg {
                Msg::Rows { batch, .. } => Some(batch),
                _ => None,
            };
            let schema = match (rows, &ev.msg) {
                (Some(b), _) => Some(b.schema()),
                (None, Msg::Mark(Mark::End)) => Some(ids()),
                _ => None,
            };
            // A column with no value yet (all NULL) takes the type later rows give it.
            p.live[k].1 = match (p.live[k].1.take(), schema) {
                (Some(old), Some(new)) => Some(retyped(&old, &new)),
                (old, new) => old.or(new),
            };
            p.held.1 += rows.map_or(0, |b| b.get_array_memory_size());
            if p.held.1 > HELD && p.live.iter().any(|l| l.1.is_none()) {
                return Err(Error::Invalid("a view's inputs have no schema after 64 MiB of rows".into()));
            }
            let force = p.held.1 > HELD || matches!(ev.msg, Msg::Mark(Mark::End));
            p.held.0.push(ev);
            return self.replay(sink, force).await;
        }
        self.built.as_mut().expect("a view is built or pending").event(ev, sink).await
    }

    async fn replay(&mut self, sink: &mut Sink, force: bool) -> Result<()> {
        for ev in self.build(force).await? {
            self.built.as_mut().expect("built").event(ev, sink).await?;
        }
        Ok(())
    }
}

/// `old` with its untyped (Null) columns in the types `new` gives them.
fn retyped(old: &SchemaRef, new: &SchemaRef) -> SchemaRef {
    let field = |f: &FieldRef| match (f.data_type(), new.field_with_name(f.name())) {
        (DataType::Null, Ok(n)) => Arc::new(f.as_ref().clone().with_data_type(n.data_type().clone())),
        _ => f.clone(),
    };
    Arc::new(Schema::new_with_metadata(
        old.fields().iter().map(field).collect::<Vec<_>>(),
        old.metadata().clone(),
    ))
}

impl Driver for LazyView {
    fn inputs(&self) -> Vec<InputSpec> {
        self.tables.iter().map(|&table| InputSpec { table, ordered: true, columns: vec![] }).collect()
    }
    fn weighted(&self) -> bool {
        true
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.on(ev, sink))
    }
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        match &mut self.built {
            Some(v) => v.round(sink),
            None => Box::pin(std::future::ready(Ok(()))),
        }
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if let Some(p) = &mut self.pending {
                p.live.iter_mut().filter(|l| l.1.is_none()).for_each(|l| l.1 = Some(ids()));
                self.replay(sink, true).await?;
            }
            self.built.as_mut().expect("built").finish(sink).await
        })
    }
}

/// The schema of a table with no rows yet: `_id`, `_pos`.
pub(crate) fn ids() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("_id", DataType::Utf8, true), Field::new("_pos", pos_type(), true)]))
}

/// A view as an engine driver (contracts §5.3): it reads its live inputs' edges by table id,
/// streams its weighted rows and marks downstream at once, and stores its rows: +1 rows are written
/// as fragments of the view's table, and a −1 row voids the address its `_id` was written at
/// (`written`: `_id` → `(file, row)`, a spilling `Keyed` index, so memory stays bounded). Deletes
/// and updates reach a view as −1 rows that carry the old values (a bare void of positions names no
/// `_id`, so it fails).
pub(crate) struct ViewDriver {
    view: View,
    /// The table of each live input.
    tables: Vec<TableId>,
    written: Keyed,
    /// Whether the view's table has no rows yet and this run wrote none: it then commits an
    /// empty fragment, so the table has the view's columns.
    empty: bool,
    /// The rows the view's table held before this lease; `None` before its first version.
    before: Option<Before>,
}

impl ViewDriver {
    pub(crate) fn new(view: View, tables: Vec<TableId>, spill: &Spill, before: Option<Before>) -> ViewDriver {
        let (written, empty) = (Keyed::new(spill, "written"), before.is_none());
        ViewDriver { view, tables, written, empty, before }
    }

    pub(crate) async fn on(&mut self, ev: Event, sink: &mut Sink) -> Result<()> {
        let k = self.tables.iter().position(|t| *t == ev.table).ok_or_else(|| df("an event of no input"))?;
        let msgs = match ev.msg {
            Msg::Rows { file, .. } => {
                sink.read(&[file]);
                self.view.event(k, ev.msg).await?
            }
            Msg::Void(ranges) if ranges.is_empty() => vec![],
            Msg::Void(_) => return Err(df("a void of a view's input must carry the old rows (−1 rows)")),
            msg => self.view.event(k, msg).await?,
        };
        for m in msgs {
            let m = match m {
                Msg::Rows { batch, file } => match self.store(&batch, sink).await? {
                    // The lease's readers of the view take its stored rows; followers the weighted.
                    Some((file, plus)) => {
                        sink.route(Msg::Rows { batch: crate::sink::addressed(file, &plus)?, file });
                        drop(sink.edge().send(Msg::Rows { batch, file }).await);
                        continue;
                    }
                    None => Msg::Rows { batch, file },
                },
                m => m,
            };
            sink.downstream(m).await;
        }
        Ok(())
    }

    /// Stores the view's weighted rows `out`: voids the −1 rows' addresses, then writes the +1 rows
    /// as one fragment, which it returns.
    async fn store(&mut self, out: &RecordBatch, sink: &mut Sink) -> Result<Option<(FileId, RecordBatch)>> {
        let out = consolidate(out)?;
        let w = weights(&out)?;
        let ids = out.column_by_name("_id").ok_or_else(|| df("a stored view must select _id"))?;
        let keys = keys_of(ids.as_ref())?;
        let gone: Vec<Option<Key>> = keys.iter().zip(&w).map(|(k, w)| k.filter(|_| *w < 0)).collect();
        let wanted = gone.iter().flatten().count();
        if wanted > 0 {
            let at = self.written.probe(&gone).await?.ok_or_else(|| df("a −1 row the view never wrote"))?;
            if at.num_rows() != wanted {
                return Err(df("a −1 row of an _id the view did not write in this lease"));
            }
            let (files, rows) =
                (at.column(1).as_primitive::<UInt64Type>(), at.column(2).as_primitive::<UInt32Type>());
            let mut by_file: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
            files
                .values()
                .iter()
                .zip(rows.values())
                .for_each(|(f, r)| by_file.entry(*f).or_default().push(*r));
            by_file.into_iter().for_each(|(f, offsets)| sink.void(FileId(f), offsets));
            self.written
                .insert(&keys_of(at.column(0).as_ref())?, &weighted(&at, &vec![-1; at.num_rows()])?)
                .await?;
        }
        let plus = filter_record_batch(&out, &w.iter().map(|w| *w > 0).collect::<Vec<_>>().into())?;
        if plus.num_rows() == 0 {
            return Ok(None);
        }
        let data: Vec<usize> =
            (0..plus.num_columns()).filter(|&i| plus.schema().field(i).name() != WEIGHT).collect();
        let mut stored = plus.project(&data)?;
        if let Some(before) = &mut self.before {
            let (changed, kept) = before.changed(&stored, sink).await?;
            self.written.insert(&keys_of(kept.column(0).as_ref())?, &kept).await?;
            stored = changed;
        }
        if stored.num_rows() == 0 {
            return Ok(None);
        }
        let file = sink.rows(&stored).await?;
        self.empty = false;
        let ids = stored.column_by_name("_id").expect("selected").clone();
        let n = stored.num_rows();
        let files: ArrayRef = Arc::new(UInt64Array::from(vec![file.0; n]));
        let rows: ArrayRef = Arc::new(UInt32Array::from_iter_values(0..n as u32));
        let index = RecordBatch::try_from_iter([("_id", ids.clone()), ("file", files), ("row", rows)])?;
        self.written.insert(&keys_of(ids.as_ref())?, &index).await?;
        Ok(Some((file, stored)))
    }
}

impl Driver for ViewDriver {
    fn inputs(&self) -> Vec<InputSpec> {
        self.tables.iter().map(|&table| InputSpec { table, ordered: true, columns: vec![] }).collect()
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.on(ev, sink))
    }
    fn round<'a>(&'a mut self, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if let Some(before) = self.before.take() {
                before.gone(sink).await?;
            }
            if std::mem::take(&mut self.empty) {
                sink.rows(&RecordBatch::new_empty(self.view.stored.clone())).await?;
            }
            Ok(())
        })
    }
}

/// The rows a view's table held when the lease started: `_id`, then their `file`, `row` and
/// `digest` (of the row's stored columns), in a spilling `Keyed` index.
pub(crate) struct Before {
    ctx: SessionContext,
    own: Arc<dyn TableProvider>,
    rows: Keyed,
    stored: SchemaRef,
}

impl Before {
    /// Indexes the rows of `own`, the view's table, which `stored` describes.
    pub(crate) async fn load(
        ctx: &SessionContext,
        own: Arc<dyn TableProvider>,
        stored: &SchemaRef,
        spill: &Spill,
    ) -> Result<Before> {
        let (ctx, stored) = (ctx.clone(), stored.clone());
        let mut before = Before { rows: Keyed::new(spill, "before"), ctx, own, stored };
        let mut scan =
            before.ctx.read_table(before.own.clone()).map_err(df)?.execute_stream().await.map_err(df)?;
        while let Some(b) = scan.next().await {
            let b = b.map_err(df)?;
            let digests = digests(&b, &before.stored)?;
            let index = index(&b, &digests)?;
            before.rows.insert(&keys_of(index.column(0).as_ref())?, &index).await?;
        }
        Ok(before)
    }

    /// The rows of `rows` (the view's stored columns) to write: those whose `_id` the table did not
    /// hold, and those that differ from the held row, whose address it voids. Also the `written`
    /// index of the held rows that stay (`_id`, `file`, `row`).
    async fn changed(&mut self, rows: &RecordBatch, sink: &mut Sink) -> Result<(RecordBatch, RecordBatch)> {
        let keys = keys_of(rows.column_by_name("_id").expect("selected").as_ref())?;
        let Some(held) = self.rows.probe(&keys).await? else {
            return Ok((rows.clone(), index(&rows.slice(0, 0), &[])?.project(&[0, 1, 2])?));
        };
        let held_keys = keys_of(held.column(0).as_ref())?;
        let (files, offsets) =
            (held.column(1).as_primitive::<UInt64Type>(), held.column(2).as_primitive::<UInt32Type>());
        let digest = held.column(3).as_binary::<i32>();
        let at: HashMap<Key, usize> =
            held_keys.iter().enumerate().filter_map(|(i, k)| Some(((*k)?, i))).collect();
        let (new, mut write, mut kept) = (digests(rows, &self.stored)?, vec![], vec![]);
        for (k, d) in keys.iter().zip(&new) {
            let Some(&i) = k.as_ref().and_then(|k| at.get(k)) else {
                write.push(true);
                continue;
            };
            let same = d.as_ref().is_some_and(|d| d.0.as_slice() == digest.value(i));
            match same {
                true => kept.push(i as u32),
                false => sink.void(FileId(files.value(i)), vec![offsets.value(i)]),
            }
            write.push(!same);
        }
        self.rows.insert(&held_keys, &weighted(&held, &vec![-1; held.num_rows()])?).await?;
        let kept = take_record_batch(&held, &UInt32Array::from(kept))?;
        Ok((filter_record_batch(rows, &write.into())?, kept.project(&[0, 1, 2])?))
    }

    /// Voids the held rows this run did not give again.
    async fn gone(self, sink: &mut Sink) -> Result<()> {
        let ids = self.ctx.read_table(self.own).map_err(df)?.select_columns(&["_id"]).map_err(df)?;
        let mut scan = ids.execute_stream().await.map_err(df)?;
        while let Some(b) = scan.next().await {
            let Some(left) = self.rows.probe(&keys_of(b.map_err(df)?.column(0).as_ref())?).await? else {
                continue;
            };
            let (files, offsets) =
                (left.column(1).as_primitive::<UInt64Type>(), left.column(2).as_primitive::<UInt32Type>());
            let mut by_file: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
            files
                .values()
                .iter()
                .zip(offsets.values())
                .for_each(|(f, r)| by_file.entry(*f).or_default().push(*r));
            by_file.into_iter().for_each(|(f, offsets)| sink.void(FileId(f), offsets));
        }
        Ok(())
    }
}

/// Per row of `rows`, a digest of its `stored` columns cast to their types; `None` when it lacks one.
fn digests(rows: &RecordBatch, stored: &SchemaRef) -> Result<Vec<Option<Key>>> {
    let column = |f: &Arc<Field>| cast(rows.column_by_name(f.name())?, f.data_type()).ok();
    let Some(columns) = stored.fields().iter().map(column).collect::<Option<Vec<_>>>() else {
        return Ok(vec![None; rows.num_rows()]);
    };
    let fields = stored.fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let encoded = RowConverter::new(fields)?.convert_columns(&columns)?;
    keys_of(&BinaryArray::from_iter_values(encoded.iter().map(|r| r.as_ref().to_vec())))
}

/// The `Before` index rows of `rows` (with `_rowaddr`): `_id`, `file`, `row`, `digest`.
fn index(rows: &RecordBatch, digests: &[Option<Key>]) -> Result<RecordBatch> {
    let addr = match rows.column_by_name(crate::cell::ADDR) {
        Some(a) => a.as_primitive::<UInt64Type>().values().to_vec(),
        None => vec![],
    };
    let files: ArrayRef = Arc::new(UInt64Array::from_iter_values(addr.iter().map(|a| a >> 32)));
    let offsets: ArrayRef = Arc::new(UInt32Array::from_iter_values(addr.iter().map(|a| *a as u32)));
    let digest = digests.iter().map(|d| d.as_ref().map_or(&[][..], |d| &d.0[..]));
    let digest: ArrayRef = Arc::new(BinaryArray::from_iter_values(digest));
    let ids = rows.column_by_name("_id").ok_or_else(|| df("a stored view must select _id"))?.clone();
    Ok(RecordBatch::try_from_iter([("_id", ids), ("file", files), ("row", offsets), ("digest", digest)])?)
}
