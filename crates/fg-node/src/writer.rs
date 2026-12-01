//! The copying writers of a lease (core-model §2 "Copy or multi-writer"): each copies its source
//! table's rows under its rank; a column writer copies its column as `value`, computing it first
//! when it is unstored.

use crate::cell::ADDR;
use crate::drivers::{slots, under, void_stored};
use crate::engine::{Driver, Event, InputSpec, Lease, Node, Sink};
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, StringArray, cast::AsArray};
use arrow_schema::{DataType, Field, Schema};
use fg_logic::ir::{LeaseIr, Name};
use fg_model::ids::{FileId, Pos, PosRange, TableId};
use fg_model::wire::Msg;
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use std::sync::Arc;

/// The copying writers a lease runs: each copies the rows of its source table into the lease's
/// table, a column writer with its column as `value` (`Writer::start`). An unnamed op output is no
/// copy: its op writes the table itself (`stages::expansion`).
pub(crate) fn writers(lease: &Lease, ir: &LeaseIr) -> Result<Vec<Writer>> {
    let mut out = vec![];
    for name in &ir.run {
        let (Name::Writer { source, .. }, Some(fg_logic::ir::Node::Writer { column, rank })) =
            (name, ir.graph.nodes.get(name))
        else {
            continue;
        };
        if ir.run.contains(&Name::Rows(source.clone())) {
            continue;
        }
        let head = lease.heads.iter().find(|h| &h.0 == source);
        let t = head.ok_or_else(|| Error::Invalid(format!("the lease has no head of {source}")))?.1;
        let rank = rank.ok_or_else(|| Error::Invalid(format!("writer {source} has no rank")))?;
        let output = lease.lance.iter().find(|l| l.0 == lease.table).map(|l| (lease.table, l.1));
        let (name, value, sent, stages) = (source.clone(), column.clone(), vec![], vec![]);
        out.push(Writer { source: t, name, rank, output, sent, value, stages });
    }
    Ok(out)
}

/// The stages of unstored column `column` of `table`, after those of the unstored columns it reads.
fn unstored(ir: &LeaseIr, table: &str, column: &str) -> Vec<crate::cell::Stage> {
    use fg_logic::ir::{Node as Ir, Store::Unstored};
    let name = Name::Column { table: table.into(), column: column.into() };
    let Some(Ir::Column { op, params, constants, store: Unstored }) = ir.graph.nodes.get(&name) else {
        return vec![];
    };
    let mut st = crate::cell::Stage::new(column, op.clone(), vec![]);
    let (params, constants): (Vec<_>, _) = (params.clone().into_iter().collect(), constants.0.to_vec());
    (st.params, st.constants, st.store) = (params, constants, Unstored);
    let mut reads = vec![];
    crate::stamp::leaves(&st.params, &mut reads);
    let mut out: Vec<_> = reads.iter().flat_map(|r| unstored(ir, table, r.0)).collect();
    out.push(st);
    out
}

/// Writer `name` copying table `source`: each row at `[rank] ++ its source _pos`, with the
/// source's columns but `_rowaddr` and the `__fg_*` fields but its row stamp `__fg_h` (a column
/// writer's column as `value`), `_id` qualified as `name/_id`, `_parent` the source `_id`, and
/// `_source = name`. A source void voids the copies under `[rank]`: those sent in this lease (rows
/// committed before it were voided at its start).
pub(crate) struct Writer {
    source: TableId,
    name: String,
    rank: i64,
    output: Option<(TableId, u64)>,
    /// The rows this lease wrote: positions per file.
    sent: Vec<(FileId, Vec<Pos>)>,
    /// A column writer's column, copied as `value`, and the stages computing it when unstored.
    value: Option<String>,
    stages: Vec<crate::cell::Column<'static>>,
}

impl Writer {
    /// The driver, computing a column writer's column first when it is unstored (it runs inside
    /// its consumer: execution.md).
    pub(crate) async fn start(mut self, node: &Node, lease: &Lease, ir: &LeaseIr) -> Result<Box<dyn Driver>> {
        for st in self.value.iter().flat_map(|c| unstored(ir, &self.name, c)) {
            let slots = slots(node, lease, &st.op, 1).await?.depth(st.op.exec.concurrency.max(1));
            self.stages.push(crate::cell::Column::new(st, node.store.clone(), slots));
        }
        Ok(Box::new(self))
    }

    /// Voids every row committed under `[rank]` before the first copy: each run copies its
    /// source whole, so a redefined or edited source replaces the writer's rows.
    async fn clear(&mut self, sink: &mut Sink) -> Result<()> {
        if self.output.is_some() {
            let all = vec![PosRange { lo: Pos(vec![self.rank]), hi: Some(Pos(vec![self.rank + 1])) }];
            self.void(&all, sink).await?;
            self.output = None;
            sink.downstream(Msg::Void(all)).await;
        }
        Ok(())
    }

    async fn on(&mut self, ev: Event, sink: &mut Sink) -> Result<()> {
        self.clear(sink).await?;
        match ev.msg {
            Msg::Rows { batch, file } => {
                sink.read(&[file]);
                let rows = self.ranked(&self.computed(batch, file, sink).await?)?;
                if rows.num_rows() > 0 {
                    let file = sink.rows(&rows).await?;
                    let list = rows.column_by_name("_pos").map(|c| c.as_any().downcast_ref::<ListArray>());
                    if let Some(Some(list)) = list {
                        self.sent.push((file, Pos::from_arrow(list)?));
                    }
                    sink.downstream(Msg::Rows { batch: crate::sink::addressed((file, 0), &rows)?, file })
                        .await;
                }
            }
            Msg::Void(ranges) if ranges.is_empty() => {}
            Msg::Void(ranges) => {
                let ranges: Vec<PosRange> = ranges.into_iter().map(|r| under(self.rank, r)).collect();
                self.void(&ranges, sink).await?;
                sink.downstream(Msg::Void(ranges)).await;
            }
            _ => {} // its source's marks: positions not under `[rank]`; the lease's edge ends it
        }
        Ok(())
    }

    async fn void(&mut self, ranges: &[PosRange], sink: &mut Sink) -> Result<()> {
        let within = |p: &Pos| ranges.iter().any(|r| r.contains(p));
        for (file, pos) in &self.sent {
            let gone: Vec<u32> = (0..pos.len() as u32).filter(|i| within(&pos[*i as usize])).collect();
            if !gone.is_empty() {
                sink.void(*file, gone);
            }
        }
        void_stored(sink, self.output, ranges, |_| true).await
    }

    /// `batch` with the stages' columns, but the rows that failed (their errors recorded).
    async fn computed(&self, mut batch: RecordBatch, file: FileId, sink: &mut Sink) -> Result<RecordBatch> {
        if !self.stages.is_empty() && batch.column_by_name(ADDR).is_none() {
            batch = crate::sink::addressed((file, 0), &batch)?; // live view rows; unstored cells use none
        }
        let mut failed = std::collections::BTreeSet::new();
        for c in &self.stages {
            let probed = c.probed(&batch).await?;
            let done = c.computed(batch, &failed, probed, (None, None)).await?;
            failed.extend(done.cells.iter().filter(|cell| cell.2).map(|cell| cell.0));
            done.errors.into_iter().for_each(|e| sink.error(e));
            done.calls.into_iter().for_each(|r| sink.call(r));
            batch = done.batch;
        }
        if failed.is_empty() {
            return Ok(batch); // a row writer's, or every row computed: no copy
        }
        let kept = (0..batch.num_rows()).filter(|r| !failed.contains(r)).map(|r| r as u32);
        let kept = arrow_array::UInt32Array::from_iter_values(kept);
        Ok(lance::deps::datafusion::arrow::compute::take_record_batch(&batch, &kept)?)
    }

    /// `batch`'s copied columns, `_pos` under prefix `[rank]`, `_id` qualified, `_parent` and
    /// `_source`.
    fn ranked(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let schema = batch.schema();
        let fg = |n: &str| n.starts_with("__fg_") && n != "__fg_h"; // a copy keeps its source's row stamp
        // A column writer copies its column as `value`, and no other `value` or stage column.
        let other = |n: &str| n == "value" || self.stages.iter().any(|c| c.stage.column == n);
        let other = |n: &str| self.value.as_deref().is_some_and(|v| v != n) && other(n);
        let skip = |n: &str| n == ADDR || fg(n) || n == "_source" || n == "_parent" || other(n);
        let mut fields: Vec<Arc<Field>> = vec![];
        let mut columns: Vec<ArrayRef> = vec![];
        for (f, c) in schema.fields().iter().zip(batch.columns()).filter(|(f, _)| !skip(f.name())) {
            let c = match f.name().as_str() {
                "_pos" => {
                    let list = c.as_any().downcast_ref::<ListArray>();
                    let list = list.ok_or_else(|| Error::Invalid("_pos is not a position list".into()))?;
                    let pos =
                        Pos::from_arrow(list)?.into_iter().map(|p| Pos([&[self.rank][..], &p.0].concat()));
                    Arc::new(Pos::to_arrow(&pos.collect::<Vec<_>>())) as ArrayRef
                }
                "_id" => {
                    fields.push(Arc::new(Field::new("_parent", DataType::Utf8, true)));
                    columns.push(c.clone());
                    let ids =
                        c.as_string::<i32>().iter().map(|id| id.map(|id| format!("{}/{id}", self.name)));
                    Arc::new(StringArray::from_iter(ids)) as ArrayRef
                }
                _ => c.clone(),
            };
            let named = Some(f.name().as_str()) == self.value.as_deref();
            fields.push(if named { Arc::new((**f).clone().with_name("value")) } else { f.clone() });
            columns.push(c);
        }
        let n = batch.num_rows();
        fields.push(Arc::new(Field::new("_source", DataType::Utf8, true)));
        columns.push(Arc::new(StringArray::from_iter_values(std::iter::repeat_n(&self.name, n))));
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(n));
        Ok(RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)?)
    }
}

impl Driver for Writer {
    fn inputs(&self) -> Vec<InputSpec> {
        vec![InputSpec { table: self.source, ordered: true, columns: vec![] }]
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.on(ev, sink))
    }
    fn round<'a>(&'a mut self, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.clear(sink).await?;
            futures::future::join_all(self.stages.iter().map(|c| c.slots.give_back())).await;
            Ok(())
        })
    }
}
