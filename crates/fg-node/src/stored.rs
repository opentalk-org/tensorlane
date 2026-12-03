//! Stored view driver (`ViewDriver`, core-model §5).

use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::finite::{Before, Ordered};
use crate::spill::{Keyed, Spill, consolidate, keys_of};
use crate::view::View;
use crate::zset::{WEIGHT, df, positions, voided, weighted, weights};
use arrow_array::types::{UInt32Type, UInt64Type};
use arrow_array::{ArrayRef, RecordBatch, UInt32Array, UInt64Array, cast::AsArray};
use fg_model::Result;
use fg_model::ids::{FileId, Key, PosRange, TableId};
use fg_model::wire::{Mark, Msg};
use futures::{StreamExt, future::BoxFuture};
use lance::deps::datafusion::arrow::compute::filter_record_batch;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(crate) use crate::finite::{LazyView, Pending};

/// View driver: stores +1 rows and voids −1/voided addresses tracked in `written`.
pub(crate) struct ViewDriver {
    view: View,
    tables: Vec<TableId>,
    pub(crate) written: Keyed,
    early: BTreeMap<Key, (u64, u32)>,
    pub(crate) empty: bool,
    before: Option<Before>,
    pub(crate) incr: Option<crate::incr::Incr>,
    pub(crate) ordered: Option<Ordered>,
    pub(crate) follow: bool,
    pub(crate) alone: Option<(lance::deps::datafusion::prelude::SessionContext, String, i64)>,
    pub(crate) stamps: (i64, u64),
}

impl ViewDriver {
    pub(crate) fn new(view: View, tables: Vec<TableId>, spill: &Spill, before: Option<Before>) -> ViewDriver {
        let (written, empty, early) = (Keyed::new(spill, "written"), before.is_none(), BTreeMap::new());
        ViewDriver {
            view,
            tables,
            written,
            early,
            empty,
            before,
            incr: None,
            ordered: None,
            follow: true,
            alone: None,
            stamps: (0, 0),
        }
    }

    pub(crate) fn skips(&self, table: TableId) -> BTreeSet<FileId> {
        self.incr.as_ref().map(|i| i.skips(table)).unwrap_or_default()
    }

    pub(crate) async fn on(&mut self, ev: Event, sink: &mut Sink) -> Result<()> {
        let k = self.tables.iter().position(|t| *t == ev.table).ok_or_else(|| df("an event of no input"))?;
        let arms = self.view.positions_of(k).filter(|_| self.ordered.is_none());
        let msgs = match ev.msg {
            Msg::Rows { batch, file } => {
                let batch = match &mut self.incr {
                    Some(incr) => match incr.prepare(k, file, &batch).await? {
                        Some(b) => b,
                        None => {
                            sink.read(&[file]);
                            return Ok(());
                        }
                    },
                    None => batch,
                };
                self.view.event(k, Msg::Rows { batch, file }).await.inspect(|_| sink.read(&[file]))?
            }
            Msg::Void(r) if r.is_empty() => vec![],
            Msg::Void(_) if self.incr.as_ref().is_some_and(|i| !i.is_driving(k)) => vec![],
            Msg::Void(ranges) if (self.before.is_some() || !self.follow) && arms.is_none() => {
                self.view.void(k, &ranges)?;
                if let Some(o) = &mut self.ordered {
                    o.void(&ranges);
                }
                vec![]
            }
            Msg::Void(ranges) => {
                arms.ok_or_else(|| df("a void of an input the view takes no _pos from needs −1 rows"))?;
                sink.downstream(Msg::Void(ranges.clone())).await;
                vec![Msg::Void(ranges)]
            }
            Msg::Mark(Mark::End) => vec![],
            Msg::Mark(Mark::Advanced(pos)) => {
                self.view.advanced(k, &pos).await?;
                if self.tables.len() == 1
                    && self.view.row_local()
                    && self.before.is_none()
                    && self.ordered.is_none()
                {
                    vec![Msg::Mark(Mark::Advanced(pos))]
                } else {
                    vec![]
                }
            }
            msg => self.view.event(k, msg).await?,
        };
        for m in msgs {
            match (m, &mut self.ordered) {
                (Msg::Rows { batch, .. }, Some(ordered)) => ordered.hold(&batch)?,
                (Msg::Void(ranges), _) => match &mut self.incr {
                    Some(incr) => incr.void_own(&ranges, sink).await?,
                    None => {
                        let ids = self.voided(&ranges, arms == Some(true)).await?;
                        self.unwrite(&ids, sink).await?;
                    }
                },
                (m, _) => self.emit(m, sink).await?,
            }
        }
        Ok(())
    }

    async fn emit(&mut self, m: Msg, sink: &mut Sink) -> Result<()> {
        let m = match m {
            Msg::Rows { batch, file } => {
                let all_one = weights(&batch)?.iter().all(|&w| w == 1);
                match self.store(&batch, sink).await? {
                    Some((file, off, all, plus)) => {
                        if self.before.is_some() {
                            sink.emit_voids().await?;
                        }
                        if plus.num_rows() > 0 {
                            sink.route(Msg::Rows {
                                batch: crate::sink::addressed((file, off), &plus)?,
                                file,
                            });
                        } else if all_one {
                            return Ok(());
                        }
                        let edge = if !all_one {
                            self.stamp(batch, true)?
                        } else if self.before.is_some() {
                            crate::sink::addressed((file, off), &weighted(&plus, &vec![1; plus.num_rows()])?)?
                        } else {
                            crate::sink::addressed((file, off), &weighted(&all, &vec![1; all.num_rows()])?)?
                        };
                        drop(sink.edge().send(Msg::Rows { batch: edge, file }).await);
                        return Ok(());
                    }
                    None if self.before.is_some() => {
                        sink.emit_voids().await?;
                        if !all_one {
                            let edge = self.stamp(batch, true)?;
                            drop(sink.edge().send(Msg::Rows { batch: edge, file }).await);
                        }
                        return Ok(());
                    }
                    None => Msg::Rows { batch: if all_one { batch } else { self.stamp(batch, true)? }, file },
                }
            }
            m => m,
        };
        sink.downstream(m).await;
        Ok(())
    }

    fn stamp(&mut self, batch: RecordBatch, keep: bool) -> Result<RecordBatch> {
        if keep && batch.column_by_name("__fg_h").is_some() {
            return Ok(batch);
        }
        let i = self.stamps.1..self.stamps.1 + batch.num_rows() as u64;
        self.stamps.1 = i.end;
        let h = arrow_array::FixedSizeBinaryArray::try_from_iter(
            i.map(|i| fg_logic::keys::row_stamp(self.stamps.0, i).0),
        )?;
        crate::stamp::with_column(&batch, "__fg_h", Default::default(), Arc::new(h))
    }

    async fn store(
        &mut self,
        out: &RecordBatch,
        sink: &mut Sink,
    ) -> Result<Option<(FileId, u32, RecordBatch, RecordBatch)>> {
        let all_one = weights(out)?.iter().all(|&w| w == 1);
        let plus = if all_one {
            out.clone()
        } else {
            let (out, w) = {
                let c = consolidate(out)?;
                let w = weights(&c)?;
                (c, w)
            };
            let ids = out.column_by_name("_id").ok_or_else(|| df("a stored view must select _id"))?;
            let gone: Vec<Option<Key>> =
                keys_of(ids.as_ref())?.iter().zip(&w).map(|(k, w)| k.filter(|_| *w < 0)).collect();
            let wanted = gone.iter().flatten().count();
            if wanted > 0 && self.unwrite(&gone, sink).await? != wanted {
                return Err(df("a −1 row of an _id the view did not write in this lease"));
            }
            filter_record_batch(&out, &w.iter().map(|w| *w > 0).collect::<Vec<_>>().into())?
        };
        if plus.num_rows() == 0 {
            return Ok(None);
        }
        let ids = plus.column_by_name("_id").ok_or_else(|| df("a stored view must select _id"))?.clone();
        let keys = keys_of(ids.as_ref())?;
        self.once(&plus, &keys, all_one).await?;
        let plus = self.stamp(plus, false)?;
        let data: Vec<usize> =
            (0..plus.num_columns()).filter(|&i| plus.schema().field(i).name() != WEIGHT).collect();
        let mut stored = plus.project(&data)?;
        let all = stored.clone();
        let keys = match &mut self.before {
            Some(before) => {
                let (changed, kept) = before.changed(&stored, sink).await?;
                self.written.insert(&keys_of(kept.column(0).as_ref())?, &kept).await?;
                stored = changed;
                if stored.num_rows() == 0 {
                    return Ok(Some((FileId(0), 0, all, stored)));
                }
                keys_of(stored.column_by_name("_id").expect("selected").as_ref())?
            }
            None => keys,
        };
        let (file, off) = match self.view.row_local() && self.follow {
            true => (sink.rows(&stored).await?, 0),
            false => sink.yields(&stored).await?,
        };
        self.empty = false;
        let (ids, n) = (stored.column_by_name("_id").expect("selected").clone(), stored.num_rows());
        let files: ArrayRef = Arc::new(UInt64Array::from(vec![file.0; n]));
        let rows: ArrayRef = Arc::new(UInt32Array::from_iter_values(off..off + n as u32));
        let pos = stored.column_by_name(crate::zset::POS).ok_or_else(|| df("rows without _pos"))?.clone();
        let index =
            RecordBatch::try_from_iter([("_id", ids), ("file", files), ("row", rows), ("_pos", pos)])?;
        self.written.insert(&keys, &index).await?;
        Ok(Some((file, off, all, stored)))
    }

    pub(crate) async fn voided(&self, ranges: &[PosRange], arms: bool) -> Result<Vec<Option<Key>>> {
        let pick = |b: &RecordBatch| voided(&[(b.column(0).clone(), positions(b)?)], ranges, arms);
        let found = self.written.scan(pick).await?;
        self.written.probe(&found).await?.map_or(Ok(vec![]), |live| pick(&live))
    }

    async fn unwrite(&mut self, ids: &[Option<Key>], sink: &mut Sink) -> Result<usize> {
        let early: Vec<_> = ids.iter().map(|k| k.and_then(|k| self.early.remove(&k))).collect();
        let ids: Vec<_> = ids.iter().zip(&early).map(|(k, e)| k.filter(|_| e.is_none())).collect();
        let at = self.written.probe(&ids).await?;
        let mut by_file: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
        early.into_iter().flatten().chain(at.iter().flat_map(addresses)).for_each(|(f, r)| {
            by_file.entry(f).or_default().push(r);
        });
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

    async fn once(&mut self, plus: &RecordBatch, keys: &[Option<Key>], all_one: bool) -> Result<()> {
        let ids = plus.column_by_name("_id").expect("selected");
        let mut seen = std::collections::HashSet::with_capacity(keys.len());
        let twice = match all_one {
            true => keys.iter().position(|k| k.is_some_and(|k| !seen.insert(k))),
            false => weights(plus)?
                .iter()
                .zip(keys)
                .position(|(w, k)| *w > 1 || k.is_some_and(|k| !seen.insert(k))),
        };
        let named = match (twice, self.written.probe(keys).await?.filter(|b| b.num_rows() > 0)) {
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

fn addresses(at: &RecordBatch) -> impl Iterator<Item = (u64, u32)> + '_ {
    let (f, r) = (at.column(1).as_primitive::<UInt64Type>(), at.column(2).as_primitive::<UInt32Type>());
    f.values().iter().copied().zip(r.values().iter().copied())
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
                (None, None) => self.view.finish().await?,
            };
            if let Some(mut rows) = rows {
                while let Some(batch) = rows.next().await {
                    self.emit(Msg::Rows { batch: batch?, file: FileId(0) }, sink).await?;
                }
            }
            if let Some(mut incr) = self.incr.take() {
                for batch in incr.finish(&mut self.view, sink).await? {
                    self.emit(Msg::Rows { batch, file: FileId(0) }, sink).await?;
                }
            }
            if !self.early.is_empty() {
                return Err(df("duplicate _id without retraction"));
            }
            if let Some(before) = self.before.take() {
                before.gone(sink).await?;
                sink.emit_voids().await?;
            }
            if std::mem::take(&mut self.empty) {
                sink.rows(&RecordBatch::new_empty(self.view.stored.clone())).await?;
            }
            sink.downstream(Msg::Mark(Mark::End)).await;
            Ok(())
        })
    }
}
