//! A stored view's rows (core-model §5). `LazyView` builds the view once its live inputs have
//! schemas; `ViewDriver` stores its weighted rows by `_id`, against the rows the table held
//! (`finite::Before`), in query order for a finite `ORDER BY` view (`finite::Ordered`).

use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::feed::live::{retyped, untyped};
use crate::finite::{Before, Ordered};
use crate::spill::{Keyed, Spill, consolidate, keys_of};
use crate::view::View;
use crate::zset::{WEIGHT, df, positions, voided, weighted, weights};
use arrow_array::cast::AsArray;
use arrow_array::types::{UInt32Type, UInt64Type};
use arrow_array::{ArrayRef, RecordBatch, UInt32Array, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use fg_model::ids::{FileId, Key, PosRange, TableId, pos_type};
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use futures::StreamExt;
use futures::future::BoxFuture;
use lance::deps::datafusion::arrow::compute::filter_record_batch;
use lance::deps::datafusion::catalog::TableProvider;
use std::collections::BTreeMap;
use std::sync::Arc;

/// A view whose live inputs' schemas come from their first rows when the lease starts before
/// their first commit (a view over an output of the same job): events wait, up to `HELD` bytes,
/// until every live input has one. An input that ends without rows (`_id`, `_pos`), or of record types
/// (`__fg_type`) under a `Table.of(T)` view, reads a column the SQL names that it lacks as NULL.
pub(crate) struct LazyView {
    pub(crate) tables: Vec<TableId>,
    pub(crate) pending: Option<Pending>,
    pub(crate) built: Option<ViewDriver>,
    /// Its table, when not the lease's (a loop member's).
    pub(crate) writes: Option<TableId>,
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
    /// The lease's own directory, when its run is finite (not `follow=True`).
    pub(crate) finite: Option<std::path::PathBuf>,
}

/// Bytes of input events a view holds while it waits for its inputs' schemas.
const HELD: usize = 64 << 20;

impl LazyView {
    /// Builds the view once every live input has a schema with every column typed (`force`: or
    /// untyped ones, all-NULL so far); returns the held events to replay.
    pub(crate) async fn build(&mut self, force: bool) -> Result<Vec<Event>> {
        let typed = |s: &SchemaRef| force || s.fields().iter().all(|f| !untyped(f.data_type()));
        let Some(p) = self.pending.take_if(|p| p.live.iter().all(|l| l.1.as_ref().is_some_and(typed))) else {
            return Ok(vec![]);
        };
        let mut live: Vec<(String, SchemaRef)> =
            p.live.into_iter().map(|(n, s)| (n, s.expect("known"))).collect();
        let of = |s: &Schema| fg_store::classify::is_of(&p.sql) && s.column_with_name("__fg_type").is_some();
        let open: Vec<_> = live.iter().filter(|l| l.1 == ids() || of(&l.1)).map(|l| l.0.clone()).collect();
        while let Err(e) = crate::zset::Linear::plan(&p.ctx, &p.sql, &live).await {
            let Some((t, name)) = fg_store::classify::missing(&e, &open) else { break };
            let k = live.iter().position(|l| l.0 == t).expect("an open input");
            if live[k].1.field_with_name(&name).is_ok() {
                break;
            }
            let fields =
                live[k].1.fields().iter().cloned().chain([Arc::new(Field::new(name, DataType::Null, true))]);
            live[k].1 = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
        }
        let view = View::new(p.ctx.clone(), &p.sql, live, p.block, &p.spill).await?;
        let before = match p.own {
            Some(own) => Some(Before::load(&p.ctx, own, &view.stored, &p.spill).await?),
            None => None,
        };
        let ordered = match (&p.finite, view.row_local()) {
            (Some(dir), true) => {
                crate::finite::order(&p.ctx, &p.sql).await?.map(|by| Ordered::new(dir, by, p.block))
            }
            _ => None,
        };
        let mut driver = ViewDriver::new(view, self.tables.clone(), &p.spill, before);
        (driver.ordered, driver.stamps) = (ordered, (p.block, 0));
        driver.alone = self.tables.is_empty().then(|| (p.ctx.clone(), p.sql.clone(), p.block));
        self.built = Some(driver);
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
            // A column with no value yet (all NULL, `[]`, `{}`) takes the type later rows give it.
            p.live[k].1 = match (p.live[k].1.take(), schema) {
                (Some(old), Some(new)) => Some(retyped(&old, &new)?),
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

impl Driver for LazyView {
    fn inputs(&self) -> Vec<InputSpec> {
        self.tables.iter().map(|&table| InputSpec { table, ordered: true, columns: vec![] }).collect()
    }
    fn weighted(&self) -> bool {
        true
    }
    fn writes(&self) -> Option<TableId> {
        self.writes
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
/// (`written`: `_id` → `(file, row, _pos)`, a spilling `Keyed` index, so memory stays bounded).
/// Deletes and updates reach a view as −1 rows that carry the old values. A void of positions of the
/// input a row-local view's rows take `_pos` from resolves to the `_id`s at those positions (`voided`).
pub(crate) struct ViewDriver {
    view: View,
    /// The table of each live input.
    tables: Vec<TableId>,
    pub(crate) written: Keyed,
    /// The old address of each update whose +1 came before its −1 (the edge races the watch).
    early: BTreeMap<Key, (u64, u32)>,
    /// Whether the view's table has no rows yet and this run wrote none: it then commits an
    /// empty fragment, so the table has the view's columns.
    empty: bool,
    /// The rows the view's table held before this lease; `None` before its first version.
    before: Option<Before>,
    /// A finite `ORDER BY` view's rows, held until its end.
    ordered: Option<Ordered>,
    /// A view with no live input: its SQL, run whole at its end over the fixed sides in `ctx`.
    alone: Option<(lance::deps::datafusion::prelude::SessionContext, String, i64)>,
    /// The lease's block and the next row's index: a written row's stamp `row_stamp(block, i)`.
    pub(crate) stamps: (i64, u64),
}

impl ViewDriver {
    pub(crate) fn new(view: View, tables: Vec<TableId>, spill: &Spill, before: Option<Before>) -> ViewDriver {
        let (written, empty) = (Keyed::new(spill, "written"), before.is_none());
        let early = BTreeMap::new();
        ViewDriver { view, tables, written, early, empty, before, ordered: None, alone: None, stamps: (0, 0) }
    }

    pub(crate) async fn on(&mut self, ev: Event, sink: &mut Sink) -> Result<()> {
        let k = self.tables.iter().position(|t| *t == ev.table).ok_or_else(|| df("an event of no input"))?;
        let arms = self.view.positions_of(k).filter(|_| self.ordered.is_none());
        let msgs = match ev.msg {
            Msg::Rows { file, .. } => self.view.event(k, ev.msg).await.inspect(|_| sink.read(&[file]))?,
            Msg::Void(ranges) if ranges.is_empty() => vec![],
            Msg::Void(ranges) => {
                arms.ok_or_else(|| df("a void of an input the view takes no _pos from needs −1 rows"))?;
                sink.downstream(Msg::Void(ranges.clone())).await; // the edge's void goes on
                vec![Msg::Void(ranges)]
            }
            msg => self.view.event(k, msg).await?,
        };
        for m in msgs {
            match (m, &mut self.ordered) {
                (Msg::Rows { batch, .. }, Some(ordered)) => ordered.hold(&batch)?,
                (Msg::Void(ranges), _) => {
                    let ids = self.voided(&ranges, arms == Some(true)).await?;
                    self.unwrite(&ids, sink).await?;
                }
                (m, _) => self.emit(m, sink).await?,
            }
        }
        Ok(())
    }

    /// Stores the view's message `m` when it carries rows, and sends it on.
    async fn emit(&mut self, m: Msg, sink: &mut Sink) -> Result<()> {
        let m = match m {
            Msg::Rows { batch, file } => match self.store(&batch, sink).await? {
                // The lease's readers of the view take its stored rows; followers the weighted.
                Some((file, plus)) => {
                    sink.route(Msg::Rows { batch: crate::sink::addressed((file, 0), &plus)?, file });
                    drop(sink.edge().send(Msg::Rows { batch, file }).await);
                    return Ok(());
                }
                None => Msg::Rows { batch, file },
            },
            m => m,
        };
        sink.downstream(m).await;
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
        if wanted > 0 && self.unwrite(&gone, sink).await? != wanted {
            return Err(df("a −1 row of an _id the view did not write in this lease"));
        }
        let plus = filter_record_batch(&out, &w.iter().map(|w| *w > 0).collect::<Vec<_>>().into())?;
        if plus.num_rows() == 0 {
            return Ok(None);
        }
        self.once(&plus).await?;
        // Each written row gets its stamp, as an appended row does (core-model §2 "Row stamps").
        let i = self.stamps.1..self.stamps.1 + plus.num_rows() as u64;
        self.stamps.1 = i.end;
        let h = i.map(|i| fg_logic::keys::row_stamp(self.stamps.0, i).0);
        let h = arrow_array::FixedSizeBinaryArray::try_from_iter(h)?;
        let plus = crate::stamp::with_column(&plus, "__fg_h", Default::default(), Arc::new(h))?;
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
        let (ids, n) = (stored.column_by_name("_id").expect("selected").clone(), stored.num_rows());
        let files: ArrayRef = Arc::new(UInt64Array::from(vec![file.0; n]));
        let rows: ArrayRef = Arc::new(UInt32Array::from_iter_values(0..n as u32));
        let pos = stored.column_by_name(crate::zset::POS).ok_or_else(|| df("rows without _pos"))?.clone();
        let index = [("_id", ids.clone()), ("file", files), ("row", rows), ("_pos", pos)];
        let index = RecordBatch::try_from_iter(index)?;
        self.written.insert(&keys_of(ids.as_ref())?, &index).await?;
        Ok(Some((file, stored)))
    }

    /// The `_id`s of the rows this lease placed that a void of `ranges` removes (`zset::voided`).
    pub(crate) async fn voided(&self, ranges: &[PosRange], arms: bool) -> Result<Vec<Option<Key>>> {
        let pick = |b: &RecordBatch| voided(&[(b.column(0).clone(), positions(b)?)], ranges, arms);
        let found = self.written.scan(pick).await?;
        self.written.probe(&found).await?.map_or(Ok(vec![]), |live| pick(&live))
    }

    /// Voids the addresses the view wrote `ids` at and forgets them; returns how many it found.
    /// An `_id` whose update came early voids its old address (`early`); its new one stays.
    async fn unwrite(&mut self, ids: &[Option<Key>], sink: &mut Sink) -> Result<usize> {
        let early: Vec<_> = ids.iter().map(|k| k.and_then(|k| self.early.remove(&k))).collect();
        let ids: Vec<_> = ids.iter().zip(&early).map(|(k, e)| k.filter(|_| e.is_none())).collect();
        let at = self.written.probe(&ids).await?;
        let mut by_file: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
        let all = early.into_iter().flatten().chain(at.iter().flat_map(addresses));
        all.for_each(|(f, r)| by_file.entry(f).or_default().push(r));
        let found = by_file.values().map(Vec::len).sum();
        by_file.into_iter().for_each(|(f, offsets)| sink.void(FileId(f), offsets));
        if let Some(at) = at {
            self.forget(&at).await?;
        }
        Ok(found)
    }

    async fn forget(&mut self, at: &RecordBatch) -> Result<()> {
        self.written.insert(&keys_of(at.column(0).as_ref())?, &weighted(at, &vec![-1; at.num_rows()])?).await
    }

    /// Fails when an `_id` of the +1 rows `plus` is written twice: within them, or held already at
    /// another `_pos`. Held at the same `_pos`, it is an update whose +1 came before its −1: the old
    /// address is forgotten and kept for that −1 (`early`).
    async fn once(&mut self, plus: &RecordBatch) -> Result<()> {
        let ids = plus.column_by_name("_id").expect("selected");
        let keys = keys_of(ids.as_ref())?;
        let mut seen = std::collections::HashSet::new();
        let twice =
            weights(plus)?.iter().zip(&keys).position(|(w, k)| *w > 1 || k.is_some_and(|k| !seen.insert(k)));
        let named = match (twice, self.written.probe(&keys).await?.filter(|b| b.num_rows() > 0)) {
            (Some(i), _) => (ids.clone(), i),
            (None, Some(at)) => {
                let pos: BTreeMap<Key, _> =
                    keys.iter().zip(positions(plus)?).filter_map(|(k, p)| Some(((*k)?, p))).collect();
                let (held, at_pos) = (keys_of(at.column(0).as_ref())?, positions(&at)?);
                match (0..at.num_rows()).find(|&i| held[i].and_then(|k| pos.get(&k)) != Some(&at_pos[i])) {
                    Some(i) => (at.column(0).clone(), i),
                    None => {
                        self.early
                            .extend(held.iter().zip(addresses(&at)).filter_map(|(k, a)| Some(((*k)?, a))));
                        return self.forget(&at).await;
                    }
                }
            }
            (None, None) => return Ok(()),
        };
        let id = lance::deps::datafusion::arrow::util::display::array_value_to_string(&named.0, named.1)?;
        Err(df(format!("_id {id} written twice")))
    }
}

/// The `(file, row)` addresses of rows `at` of the `written` index.
fn addresses(at: &RecordBatch) -> impl Iterator<Item = (u64, u32)> + '_ {
    let (files, rows) =
        (at.column(1).as_primitive::<UInt64Type>(), at.column(2).as_primitive::<UInt32Type>());
    files.values().iter().copied().zip(rows.values().iter().copied())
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
            let rows = match (self.alone.take(), self.ordered.take()) {
                (Some((ctx, sql, block)), _) => Some(crate::finite::whole(&ctx, &sql, block).await?),
                (None, Some(ordered)) => Some(ordered.sorted().await?),
                (None, None) => None,
            };
            if let Some(mut rows) = rows {
                while let Some(batch) = rows.next().await {
                    self.emit(Msg::Rows { batch: batch?, file: FileId(0) }, sink).await?;
                }
            }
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
