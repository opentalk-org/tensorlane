//! A view run's whole-output steps. A run recomputes the view whole, so it compares with the rows
//! the table holds (`Before`): an equal row stays where it is, a changed one is voided and written
//! again, and one the run no longer gives is voided at its end; an unchanged rerun writes nothing.
//! A finite view with a top-level `ORDER BY` keeps query-order positions (core-model §5): its rows
//! wait in a node-local Arrow file, then sort (DataFusion, spilling past the budget) and take
//! `[block, i]` (`Ordered`).

use crate::engine::Sink;
use crate::spill::{Keyed, Spill, keys_of};
use crate::zset::{POS, WEIGHT, df, weighted, weights};
use arrow_array::cast::AsArray;
use arrow_array::types::{UInt32Type, UInt64Type};
use arrow_array::{ArrayRef, BinaryArray, RecordBatch, UInt32Array, UInt64Array};
use arrow_schema::{Field, SchemaRef};
use fg_model::Result;
use fg_model::ids::{FileId, Key, Pos};
use futures::StreamExt;
use futures::stream::BoxStream;
use lance::deps::datafusion::arrow::compute::{cast, filter_record_batch, take_record_batch};
use lance::deps::datafusion::arrow::ipc::writer::FileWriter;
use lance::deps::datafusion::arrow::row::{RowConverter, SortField};
use lance::deps::datafusion::catalog::TableProvider;
use lance::deps::datafusion::common::Column;
use lance::deps::datafusion::common::tree_node::{Transformed, TreeNode};
use lance::deps::datafusion::datasource::file_format::options::ArrowReadOptions;
use lance::deps::datafusion::execution::SendableRecordBatchStream;
use lance::deps::datafusion::execution::runtime_env::RuntimeEnvBuilder;
use lance::deps::datafusion::logical_expr::{Expr, LogicalPlan, SortExpr};
use lance::deps::datafusion::prelude::{SessionConfig, SessionContext};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;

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
    /// index of the held rows that stay (`_id`, `file`, `row`, `_pos`).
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
        let kept = RecordBatch::try_from_iter(names.chain([(POS, pos)]))?;
        Ok((filter_record_batch(rows, &write.into())?, kept))
    }

    /// Voids the held rows this run did not give again.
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

/// The top-level `ORDER BY` of `sql` over `ctx`'s tables, by output column names; `None` without one.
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

/// A finite `ORDER BY` view's rows until its end, in a node-local Arrow file.
pub(crate) struct Ordered {
    path: PathBuf,
    writer: Option<FileWriter<std::fs::File>>,
    by: Vec<SortExpr>,
    block: i64,
}

impl Ordered {
    pub(crate) fn new(dir: &std::path::Path, by: Vec<SortExpr>, block: i64) -> Ordered {
        Ordered { path: dir.join("ordered.arrow"), writer: None, by, block }
    }

    /// Holds the view's weighted rows `rows`; a finite view's rows only arrive (+1).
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

    /// The held rows sorted, each at `[block, i]` in that order, weighted +1.
    pub(crate) async fn sorted(mut self) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let Some(mut writer) = self.writer.take() else { return Ok(futures::stream::empty().boxed()) };
        writer.finish()?;
        let runtime =
            RuntimeEnvBuilder::new().with_memory_limit(crate::view::BUDGET, 1.0).build_arc().map_err(df)?;
        let ctx = SessionContext::new_with_config_rt(SessionConfig::new(), runtime);
        let path = self.path.to_str().ok_or_else(|| df("a non-UTF-8 spill path"))?;
        let rows = ctx.read_arrow(path, ArrowReadOptions::default()).await.map_err(df)?;
        Ok(positioned(rows.sort(self.by).map_err(df)?.execute_stream().await.map_err(df)?, self.block))
    }
}

/// A view with no live input (it reads only pinned versions or system datasets), run whole at its
/// end: its rows in query order.
pub(crate) async fn whole(
    ctx: &SessionContext,
    sql: &str,
    block: i64,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    Ok(positioned(ctx.sql(sql).await.map_err(df)?.execute_stream().await.map_err(df)?, block))
}

/// `rows` in order, each at `[block, i]` as its last column `_pos`, weighted +1.
fn positioned(rows: SendableRecordBatchStream, block: i64) -> BoxStream<'static, Result<RecordBatch>> {
    let mut next = 0i64;
    rows.map(move |b| {
        let b = b.map_err(df)?;
        let at: Vec<Pos> = (next..next + b.num_rows() as i64).map(|i| Pos(vec![block, i])).collect();
        next += b.num_rows() as i64;
        let keep = |i: &usize| {
            b.schema().field(*i).name() != POS && !b.schema().field(*i).name().starts_with("__fg_")
        };
        let data: Vec<usize> = (0..b.num_columns()).filter(keep).collect();
        let b = b.project(&data)?;
        let (mut fields, mut columns) = (b.schema().fields().to_vec(), b.columns().to_vec());
        fields.push(Arc::new(Field::new(POS, fg_model::ids::pos_type(), false)));
        columns.push(Arc::new(Pos::to_arrow(&at)) as ArrayRef);
        let b = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns)?;
        weighted(&b, &vec![1; b.num_rows()])
    })
    .boxed()
}
