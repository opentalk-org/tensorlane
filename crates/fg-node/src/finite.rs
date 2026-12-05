//! Whole-output view steps (`Before`, `Ordered`, `LazyView`, `whole`).

use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::feed::live::{retyped, untyped};
use crate::spill::{Keyed, Spill, keys_of};
use crate::stored::ViewDriver;
use crate::view::View;
use crate::zset::{POS, WEIGHT, df, weighted, weights};
use arrow_array::types::{UInt32Type, UInt64Type};
use arrow_array::{ArrayRef, BinaryArray, RecordBatch, UInt32Array, UInt64Array, cast::AsArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use fg_model::ids::{FileId, Key, Pos, PosRange, TableId, pos_type};
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use futures::{StreamExt, future::BoxFuture, stream::BoxStream};
use lance::deps::datafusion::arrow::compute::{cast, filter_record_batch, take_record_batch};
use lance::deps::datafusion::arrow::ipc::writer::FileWriter;
use lance::deps::datafusion::arrow::row::{RowConverter, SortField};
use lance::deps::datafusion::catalog::TableProvider;
use lance::deps::datafusion::common::{
    Column,
    tree_node::{Transformed, TreeNode},
};
use lance::deps::datafusion::datasource::file_format::options::ArrowReadOptions;
use lance::deps::datafusion::execution::{SendableRecordBatchStream, runtime_env::RuntimeEnvBuilder};
use lance::deps::datafusion::logical_expr::{Expr, LogicalPlan, SortExpr};
use lance::deps::datafusion::prelude::{SessionConfig, SessionContext};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::Arc;

/// Builds `ViewDriver` once every live input has a typed schema (buffering up to `HELD` bytes).
pub(crate) struct LazyView {
    pub(crate) tables: Vec<TableId>,
    pub(crate) pending: Option<Pending>,
    pub(crate) built: Option<ViewDriver>,
    pub(crate) writes: Option<TableId>,
}

pub(crate) struct Pending {
    pub(crate) ctx: SessionContext,
    pub(crate) sql: String,
    pub(crate) live: Vec<(String, Option<SchemaRef>)>,
    pub(crate) block: i64,
    pub(crate) spill: Spill,
    pub(crate) held: (Vec<Event>, usize),
    pub(crate) own: Option<Arc<dyn TableProvider>>,
    pub(crate) finite: Option<PathBuf>,
    pub(crate) incr: Option<crate::incr::IncrSeed>,
}

const HELD: usize = 64 << 20;

impl LazyView {
    pub(crate) async fn build(&mut self, force: bool) -> Result<Vec<Event>> {
        let is_of = |sql: &str| fg_store::classify::is_of(sql) || sql.contains(" WHERE __fg_type = '");
        let typed = |sql: &str, s: &SchemaRef| {
            force || is_of(sql) || s.fields().iter().all(|f| !untyped(f.data_type()))
        };
        let Some(p) =
            self.pending.take_if(|p| p.live.iter().all(|l| l.1.as_ref().is_some_and(|s| typed(&p.sql, s))))
        else {
            return Ok(vec![]);
        };
        let mut live: Vec<(String, SchemaRef)> =
            p.live.into_iter().map(|(n, s)| (n, s.expect("known"))).collect();
        let of = |s: &Schema| is_of(&p.sql) && s.column_with_name("__fg_type").is_some();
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
        let mut view = View::new(p.ctx.clone(), &p.sql, live, p.block, &p.spill).await?;
        if p.finite.is_some() {
            view.defer_agg();
        }
        let ordered = match (&p.finite, view.row_local()) {
            (Some(dir), true) => order(&p.ctx, &p.sql).await?.map(|by| Ordered::new(dir, by, p.block)),
            _ => None,
        };
        let incr = match p.incr {
            Some(s) => crate::incr::Incr::new(s, &view, &self.tables, ordered.is_some()).await,
            None => None,
        };
        let before = match (p.own, incr.is_some()) {
            (Some(own), false) => Some(Before::load(&p.ctx, own, &view.stored, &p.spill).await?),
            _ => None,
        };
        let mut driver = ViewDriver::new(view, self.tables.clone(), &p.spill, before);
        if incr.is_some() {
            driver.empty = false;
        }
        (driver.incr, driver.ordered, driver.follow, driver.stamps) =
            (incr, ordered, p.finite.is_none(), (p.block, 0));
        driver.alone = self.tables.is_empty().then(|| (p.ctx.clone(), p.sql.clone(), p.block));
        self.built = Some(driver);
        Ok(p.held.0)
    }

    pub(crate) async fn on(&mut self, ev: Event, sink: &mut Sink) -> Result<()> {
        if let Some(p) = &mut self.pending {
            let k =
                self.tables.iter().position(|t| *t == ev.table).ok_or_else(|| df("an event of no input"))?;
            let (rows, schema) = match &ev.msg {
                Msg::Rows { batch, .. } => (Some(batch), Some(batch.schema())),
                Msg::Mark(Mark::End) => (None, Some(ids())),
                _ => (None, None),
            };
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
    fn skips(&self, table: TableId) -> BTreeSet<FileId> {
        self.built.as_ref().map(|d| d.skips(table)).unwrap_or_default()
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

/// The rows a view's table held when the lease started: `_id`, `file`, `row`, `digest`.
pub(crate) struct Before {
    ctx: SessionContext,
    own: Arc<dyn TableProvider>,
    rows: Keyed,
    stored: SchemaRef,
}

impl Before {
    pub(crate) async fn load(
        ctx: &SessionContext,
        own: Arc<dyn TableProvider>,
        stored: &SchemaRef,
        spill: &Spill,
    ) -> Result<Before> {
        let mut before =
            Before { rows: Keyed::new(spill, "before"), ctx: ctx.clone(), own, stored: stored.clone() };
        let mut scan =
            before.ctx.read_table(before.own.clone()).map_err(df)?.execute_stream().await.map_err(df)?;
        while let Some(b) = scan.next().await {
            let b = b.map_err(df)?;
            let index = index(&b, &digests(&b, &before.stored)?)?;
            before.rows.insert(&keys_of(index.column(0).as_ref())?, &index).await?;
        }
        Ok(before)
    }

    pub(crate) async fn changed(
        &mut self,
        rows: &RecordBatch,
        sink: &mut Sink,
    ) -> Result<(RecordBatch, RecordBatch)> {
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
        let stay = filter_record_batch(rows, &write.iter().map(|w| !w).collect::<Vec<_>>().into())?;
        let pos = stay.column_by_name(POS).ok_or_else(|| df("rows without _pos"))?.clone();
        let names = ["_id", "file", "row"].into_iter().zip(kept.columns().iter().cloned());
        Ok((
            filter_record_batch(rows, &write.into())?,
            RecordBatch::try_from_iter(names.chain([(POS, pos)]))?,
        ))
    }

    pub(crate) async fn gone(self, sink: &mut Sink) -> Result<()> {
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

fn digests(rows: &RecordBatch, stored: &SchemaRef) -> Result<Vec<Option<Key>>> {
    let column = |f: &Arc<Field>| cast(rows.column_by_name(f.name())?, f.data_type()).ok();
    let Some(columns) = stored.fields().iter().map(column).collect::<Option<Vec<_>>>() else {
        return Ok(vec![None; rows.num_rows()]);
    };
    let fields = stored.fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let encoded = RowConverter::new(fields)?.convert_columns(&columns)?;
    keys_of(&BinaryArray::from_iter_values(encoded.iter().map(|r| r.as_ref().to_vec())))
}

fn index(rows: &RecordBatch, digests: &[Option<Key>]) -> Result<RecordBatch> {
    let addr = match rows.column_by_name(crate::cell::ADDR) {
        Some(a) => a.as_primitive::<UInt64Type>().values().to_vec(),
        None => vec![],
    };
    let files: ArrayRef = Arc::new(UInt64Array::from_iter_values(addr.iter().map(|a| a >> 32)));
    let offsets: ArrayRef = Arc::new(UInt32Array::from_iter_values(addr.iter().map(|a| *a as u32)));
    let digest: ArrayRef = Arc::new(BinaryArray::from_iter_values(
        digests.iter().map(|d| d.as_ref().map_or(&[][..], |d| &d.0[..])),
    ));
    let ids = rows.column_by_name("_id").ok_or_else(|| df("a stored view must select _id"))?.clone();
    Ok(RecordBatch::try_from_iter([("_id", ids), ("file", files), ("row", offsets), ("digest", digest)])?)
}

pub(crate) async fn order(ctx: &SessionContext, sql: &str) -> Result<Option<Vec<SortExpr>>> {
    let plan = ctx.state().create_logical_plan(sql).await.map_err(df)?;
    let LogicalPlan::Sort(sort) = ctx.state().optimize(&plan).map_err(df)? else { return Ok(None) };
    let bare = |e: Expr| match e {
        Expr::Column(c) => Ok(Transformed::yes(Expr::Column(Column::new_unqualified(c.name)))),
        e => Ok(Transformed::no(e)),
    };
    let by =
        sort.expr.into_iter().map(|s| Ok(SortExpr { expr: s.expr.transform(bare).map_err(df)?.data, ..s }));
    Ok(Some(by.collect::<Result<_>>()?))
}

pub(crate) struct Ordered {
    path: PathBuf,
    writer: Option<FileWriter<std::fs::File>>,
    by: Vec<SortExpr>,
    block: i64,
    voided: Vec<PosRange>,
}

impl Ordered {
    pub(crate) fn new(dir: &std::path::Path, by: Vec<SortExpr>, block: i64) -> Ordered {
        Ordered { path: dir.join("ordered.arrow"), writer: None, by, block, voided: vec![] }
    }

    pub(crate) fn void(&mut self, ranges: &[PosRange]) {
        self.voided.extend_from_slice(ranges);
    }

    pub(crate) fn hold(&mut self, rows: &RecordBatch) -> Result<()> {
        if weights(rows)?.iter().any(|w| *w < 0) {
            return Err(df("an ORDER BY view's input changed during its finite run"));
        }
        let data: Vec<usize> =
            (0..rows.num_columns()).filter(|&i| rows.schema().field(i).name() != WEIGHT).collect();
        let rows = rows.project(&data)?;
        if self.writer.is_none() {
            let file = std::fs::File::create(&self.path).map_err(df)?;
            self.writer = Some(FileWriter::try_new(file, &rows.schema())?);
        }
        Ok(self.writer.as_mut().expect("opened").write(&rows)?)
    }

    pub(crate) async fn sorted(mut self) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let Some(mut writer) = self.writer.take() else { return Ok(futures::stream::empty().boxed()) };
        writer.finish()?;
        let runtime =
            RuntimeEnvBuilder::new().with_memory_limit(crate::view::BUDGET, 1.0).build_arc().map_err(df)?;
        let ctx = SessionContext::new_with_config_rt(SessionConfig::new(), runtime);
        let path = self.path.to_str().ok_or_else(|| df("a non-UTF-8 spill path"))?;
        let rows = ctx.read_arrow(path, ArrowReadOptions::default()).await.map_err(df)?;
        let stream = rows.sort(self.by).map_err(df)?.execute_stream().await.map_err(df)?;
        Ok(positioned(stream, self.block, self.voided))
    }
}

pub(crate) async fn whole(
    ctx: &SessionContext,
    sql: &str,
    block: i64,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    Ok(positioned(ctx.sql(sql).await.map_err(df)?.execute_stream().await.map_err(df)?, block, vec![]))
}

fn positioned(
    rows: SendableRecordBatchStream,
    block: i64,
    voided: Vec<PosRange>,
) -> BoxStream<'static, Result<RecordBatch>> {
    let mut next = 0i64;
    rows.filter_map(move |b| {
        let res: Result<Option<RecordBatch>> = (|| {
            let mut b = b.map_err(df)?;
            if !voided.is_empty() {
                let keep: Vec<bool> = crate::zset::positions(&b)?
                    .iter()
                    .map(|p| !voided.iter().any(|r| r.contains(p)))
                    .collect();
                if keep.iter().any(|&k| !k) {
                    b = filter_record_batch(&b, &keep.into())?;
                }
            }
            if b.num_rows() == 0 {
                return Ok(None);
            }
            let at: Vec<Pos> = (next..next + b.num_rows() as i64).map(|i| Pos(vec![block, i])).collect();
            next += b.num_rows() as i64;
            let keep = |i: &usize| {
                b.schema().field(*i).name() != POS && !b.schema().field(*i).name().starts_with("__fg_")
            };
            let b = b.project(&(0..b.num_columns()).filter(keep).collect::<Vec<_>>())?;
            let (mut fields, mut columns) = (b.schema().fields().to_vec(), b.columns().to_vec());
            fields.push(Arc::new(Field::new(POS, pos_type(), false)));
            columns.push(Arc::new(Pos::to_arrow(&at)) as ArrayRef);
            let b = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
            Ok(Some(weighted(&b, &vec![1; b.num_rows()])?))
        })();
        std::future::ready(res.transpose())
    })
    .boxed()
}
