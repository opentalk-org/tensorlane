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
        let (Name::Writer { table, source }, Some(fg_logic::ir::Node::Writer { column, rank })) =
            (name, ir.graph.nodes.get(name))
        else {
            continue;
        };
        if source.starts_with('_') && ir.run.contains(&Name::Rows(source.clone())) {
            continue;
        }
        let head = lease.heads.iter().find(|h| &h.0 == source);
        let t = head.ok_or_else(|| Error::Invalid(format!("the lease has no head of {source}")))?.1;
        let rank = rank.ok_or_else(|| Error::Invalid(format!("writer {source} has no rank")))?;
        let table = lease.heads.iter().find(|h| h.0 == *table).map_or(lease.table, |h| h.1);
        let output = lease.lance.iter().find(|l| l.0 == table).map(|l| (table, l.1));
        let (name, value, sent, stages) = (source.clone(), column.clone(), vec![], vec![]);
        let stale_ranks = if out.iter().any(|w: &Writer| w.table == table) {
            vec![]
        } else {
            let active: std::collections::BTreeSet<i64> = ir
                .graph
                .nodes
                .iter()
                .filter_map(|(n, nd)| match (n, nd) {
                    (Name::Writer { table: wt, .. }, fg_logic::ir::Node::Writer { rank: Some(r), .. })
                        if lease.heads.iter().find(|h| h.0 == *wt).map_or(lease.table, |h| h.1) == table =>
                    {
                        Some(*r)
                    }
                    _ => None,
                })
                .collect();
            let mut stale: Vec<i64> = lease
                .state
                .files
                .iter()
                .filter(|f| f.table_id == table && f.id == f.fragment && f.retired.is_none())
                .filter_map(|f| {
                    f.source_ref().map(|s| s.rank).or_else(|| {
                        serde_json::from_str::<(Pos, Pos)>(&f.span)
                            .ok()
                            .and_then(|(lo, _)| lo.0.first().copied())
                    })
                })
                .filter(|r| !active.contains(r))
                .collect();
            stale.sort_unstable();
            stale.dedup();
            stale
        };
        out.push(Writer {
            table,
            source: t,
            name,
            rank,
            output,
            initial_output: output,
            sent,
            value,
            stages,
            store: None,
            src_lance: None,
            src_files: Default::default(),
            src_overlays: Default::default(),
            existing: Default::default(),
            kept: Default::default(),
            stale_ranks,
        });
    }
    Ok(out)
}

/// The stages of unstored column `column` of `table`, after those of the unstored columns it reads.
pub(crate) fn unstored(ir: &LeaseIr, table: &str, column: &str) -> Vec<crate::cell::Stage> {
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

pub(crate) async fn unstored_for(
    node: &Node,
    lease: &Lease,
    ir: &LeaseIr,
    table: TableId,
    params: &[(String, fg_logic::ir::Param)],
) -> Result<Vec<crate::cell::Column<'static>>> {
    let Some(name) = lease.heads.iter().find(|h| h.1 == table).map(|h| h.0.as_str()) else {
        return Ok(vec![]);
    };
    let (mut leaves, mut seen, mut out) = (vec![], std::collections::BTreeSet::new(), vec![]);
    crate::stamp::leaves(params, &mut leaves);
    for (col, _) in leaves {
        for st in unstored(ir, name, col) {
            if seen.insert(st.column.clone()) {
                let s = slots(node, lease, &st.op, 1, true).await?.depth(st.op.exec.concurrency.max(1));
                out.push(crate::cell::Column::new(st, node.store.clone(), s));
            }
        }
    }
    Ok(out)
}

pub(crate) async fn compute_stages(
    stages: &[crate::cell::Column<'static>],
    mut batch: RecordBatch,
    file: FileId,
    sink: &mut Sink,
) -> Result<(RecordBatch, std::collections::BTreeSet<usize>)> {
    if !stages.is_empty() && batch.column_by_name(ADDR).is_none() {
        batch = crate::sink::addressed((file, 0), &batch)?;
    }
    let mut failed = std::collections::BTreeSet::new();
    for c in stages {
        let probed = c.probed(&batch).await?;
        let done = c.computed(batch, &failed, probed, (None, None)).await?;
        failed.extend(done.cells.iter().filter(|cell| cell.2).map(|cell| cell.0));
        done.errors.into_iter().for_each(|e| sink.error(e));
        done.calls.into_iter().for_each(|r| sink.call(r));
        batch = done.batch;
    }
    Ok((batch, failed))
}

pub(crate) async fn apply_unstored(
    stages: &[crate::cell::Column<'static>],
    batch: RecordBatch,
    file: FileId,
    sink: &mut Sink,
) -> Result<(RecordBatch, bool)> {
    if stages.is_empty() {
        return Ok((batch, false));
    }
    let (b, bad) = compute_stages(stages, batch, file, sink).await?;
    if bad.is_empty() {
        return Ok((b, false));
    }
    let keep = (0..b.num_rows()).filter(|r| !bad.contains(r)).map(|r| r as u32);
    let kept = lance::deps::datafusion::arrow::compute::take_record_batch(
        &b,
        &arrow_array::UInt32Array::from_iter_values(keep),
    )?;
    Ok((kept, true))
}

/// Writer `name` copying table `source`: each row at `[rank] ++ its source _pos`, with the
/// source's columns but `_rowaddr` and the `__fg_*` fields but its row stamp `__fg_h` (a column
/// writer's column as `value`), `_id` qualified as `name/_id`, `_parent` the source `_id`, and
/// `_source = name`. A source void voids the copies under `[rank]`: those sent in this lease (rows
/// committed before it were voided at its start).
pub(crate) struct Writer {
    table: TableId,
    source: TableId,
    name: String,
    rank: i64,
    output: Option<(TableId, u64)>,
    initial_output: Option<(TableId, u64)>,
    sent: Vec<(FileId, Vec<Pos>)>,
    value: Option<String>,
    stages: Vec<crate::cell::Column<'static>>,
    store: Option<fg_store::objstore::Store>,
    src_lance: Option<u64>,
    src_files: std::collections::HashMap<FileId, fg_model::record::File>,
    src_overlays: std::collections::HashSet<FileId>,
    existing: std::collections::HashMap<(FileId, fg_model::ids::Key), FileId>,
    kept: std::collections::HashSet<FileId>,
    stale_ranks: Vec<i64>,
}

impl Writer {
    pub(crate) async fn start(mut self, node: &Node, lease: &Lease, ir: &LeaseIr) -> Result<Box<dyn Driver>> {
        self.store = Some(node.store.clone());
        self.src_lance = lease.lance.iter().find(|l| l.0 == self.source).map(|l| l.1);
        for f in lease.state.files.iter().filter(|f| f.retired.is_none()) {
            if f.table_id == self.source {
                if f.id == f.fragment {
                    self.src_files.insert(f.id, f.clone());
                } else {
                    self.src_overlays.insert(f.fragment);
                }
            } else if f.table_id == self.table
                && f.id == f.fragment
                && let Some(sr) = f.source_ref()
                && sr.source_name == self.name
                && sr.rank == self.rank
            {
                self.existing.insert((sr.source_file, sr.source_group), f.id);
            }
        }
        for st in self.value.iter().flat_map(|c| unstored(ir, &self.name, c)) {
            let slots = slots(node, lease, &st.op, 1, true).await?.depth(st.op.exec.concurrency.max(1));
            self.stages.push(crate::cell::Column::new(st, node.store.clone(), slots));
        }
        Ok(Box::new(self))
    }

    fn incremental(&self) -> bool {
        self.value.is_none() && self.stages.is_empty() && !self.existing.is_empty()
    }

    async fn clear(&mut self, sink: &mut Sink) -> Result<()> {
        if self.output.is_some() && !self.incremental() {
            let all = vec![PosRange { lo: Pos(vec![self.rank]), hi: Some(Pos(vec![self.rank + 1])) }];
            self.void(&all, sink).await?;
            self.output = None;
            sink.downstream(Msg::Void(all)).await;
        }
        Ok(())
    }

    async fn virtual_ref(&self, file: FileId) -> Result<Option<fg_model::part::SourceRef>> {
        if self.value.is_some() || !self.stages.is_empty() || self.src_overlays.contains(&file) {
            return Ok(None);
        }
        let Some(sf) = self.src_files.get(&file) else { return Ok(None) };
        if let (Some(store), Some(v)) = (&self.store, self.src_lance)
            && !crate::scan::log::fragment_deletes(store, self.source, v, file).await?.is_empty()
        {
            return Ok(None);
        }
        let step = fg_model::part::VirtualStep { rank: self.rank, source_name: self.name.clone() };
        if let Some(prev) = sf.source_ref().filter(|s| s.virtual_copy) {
            let mut steps = prev.steps;
            steps.push(step);
            return Ok(Some(fg_model::part::SourceRef {
                source_table: self.source,
                source_file: file,
                source_group: prev.source_group,
                source_version: 0,
                rank: self.rank,
                source_name: self.name.clone(),
                virtual_copy: true,
                steps,
                ext_parquet_json: prev.ext_parquet_json,
                ext_parquet_fid: prev.ext_parquet_fid,
                keep_offsets: prev.keep_offsets,
                proj_cols: prev.proj_cols,
                view_pos_prefix: prev.view_pos_prefix,
            }));
        }
        if let Some(meta) = fg_store::ext_parquet::parse_ext(sf) {
            let gh = meta
                .group_hash
                .parse::<fg_model::ids::Key>()
                .ok()
                .or_else(|| sf.group_hash())
                .unwrap_or_else(|| crate::storage::group_key(self.source, file));
            return Ok(Some(fg_model::part::SourceRef {
                source_table: self.source,
                source_file: file,
                source_group: gh,
                source_version: 0,
                rank: self.rank,
                source_name: self.name.clone(),
                virtual_copy: true,
                steps: vec![step],
                ext_parquet_json: serde_json::to_string(&meta).ok(),
                ext_parquet_fid: Some(file),
                keep_offsets: None,
                proj_cols: vec![],
                view_pos_prefix: None,
            }));
        }
        let gh = sf.group_hash().unwrap_or_else(|| crate::storage::group_key(self.source, file));
        Ok(Some(fg_model::part::SourceRef {
            source_table: self.source,
            source_file: file,
            source_group: gh,
            source_version: 0,
            rank: self.rank,
            source_name: self.name.clone(),
            virtual_copy: true,
            steps: vec![step],
            ext_parquet_json: None,
            ext_parquet_fid: None,
            keep_offsets: None,
            proj_cols: vec![],
            view_pos_prefix: None,
        }))
    }

    async fn on(&mut self, ev: Event, sink: &mut Sink) -> Result<()> {
        self.clear(sink).await?;
        match ev.msg {
            Msg::Rows { batch, file } => {
                sink.read(&[file]);
                if let Some(sr) = self.virtual_ref(file).await? {
                    if let Some(&dst_fid) = self.existing.get(&(file, sr.source_group)) {
                        self.kept.insert(dst_fid);
                        return Ok(());
                    }
                    let rows = self.ranked(&batch)?;
                    if rows.num_rows() > 0 {
                        let dst = sink.virtual_rows(&rows, sr).await?;
                        if let Some(Some(list)) =
                            rows.column_by_name("_pos").map(|c| c.as_any().downcast_ref::<ListArray>())
                        {
                            self.sent.push((dst, Pos::from_arrow(list)?));
                        }
                        sink.downstream(Msg::Rows {
                            batch: crate::sink::addressed((dst, 0), &rows)?,
                            file: dst,
                        })
                        .await;
                    }
                    return Ok(());
                }
                if self.incremental() {
                    let all = vec![PosRange { lo: Pos(vec![self.rank]), hi: Some(Pos(vec![self.rank + 1])) }];
                    let old: Vec<FileId> =
                        self.existing.iter().filter(|((sf, _), _)| *sf == file).map(|(_, &df)| df).collect();
                    if !old.is_empty() {
                        void_stored(sink, self.output, &all, |a| old.contains(&FileId(a >> 32))).await?;
                    }
                }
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
            _ => {}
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
    async fn computed(&self, batch: RecordBatch, file: FileId, sink: &mut Sink) -> Result<RecordBatch> {
        let (batch, failed) = compute_stages(&self.stages, batch, file, sink).await?;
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
        if self.value.is_none() && self.stages.is_empty() {
            return fg_store::lancefile::apply_virtual_steps(
                batch.clone(),
                &[fg_model::part::VirtualStep { rank: self.rank, source_name: self.name.clone() }],
            );
        }
        let schema = batch.schema();
        let fg = |n: &str| n.starts_with("__fg_") && n != "__fg_h";
        let other = |n: &str| n == "value" || self.stages.iter().any(|c| c.stage.column == n);
        let other = |n: &str| self.value.as_deref().is_some_and(|v| v != n) && other(n);
        let skip = |n: &str| n == ADDR || fg(n) || n == "_source" || n == "_parent" || other(n);
        let (mut fields, mut columns): (Vec<Arc<Field>>, Vec<ArrayRef>) = (vec![], vec![]);
        for (f, c) in schema.fields().iter().zip(batch.columns()).filter(|(f, _)| !skip(f.name())) {
            let c = match f.name().as_str() {
                "_pos" => {
                    let list = c
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .ok_or_else(|| Error::Invalid("_pos is not a position list".into()))?;
                    let pos =
                        Pos::from_arrow(list)?.into_iter().map(|p| Pos([&[self.rank][..], &p.0].concat()));
                    Arc::new(Pos::to_arrow(&pos.collect::<Vec<_>>())) as ArrayRef
                }
                "_id" => {
                    fields.push(Arc::new(Field::new("_parent", DataType::Utf8, true)));
                    columns.push(c.clone());
                    Arc::new(StringArray::from_iter(
                        c.as_string::<i32>().iter().map(|id| id.map(|id| format!("{}/{id}", self.name))),
                    )) as ArrayRef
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
        Ok(RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            columns,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(n)),
        )?)
    }
}

impl Driver for Writer {
    fn inputs(&self) -> Vec<InputSpec> {
        vec![InputSpec { table: self.source, ordered: true, columns: vec![] }]
    }
    fn writes(&self) -> Option<TableId> {
        Some(self.table)
    }
    fn voids(&self, table: TableId) -> Vec<PosRange> {
        if self.incremental() {
            return vec![];
        }
        self.output
            .filter(|o| o.0 == table)
            .map(|_| PosRange { lo: Pos(vec![self.rank]), hi: Some(Pos(vec![self.rank + 1])) })
            .into_iter()
            .collect()
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.on(ev, sink))
    }
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.clear(sink))
    }
    fn takes(&self) -> bool {
        self.output.is_none() || self.incremental()
    }
    fn wake_on(&mut self, _: Arc<tokio::sync::Notify>) -> bool {
        self.output.is_some() && !self.incremental()
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let out = self.output;
            if self.incremental() {
                let all = vec![PosRange { lo: Pos(vec![self.rank]), hi: Some(Pos(vec![self.rank + 1])) }];
                let kept = &self.kept;
                void_stored(sink, out, &all, |a| !kept.contains(&FileId(a >> 32))).await?;
                self.output = None;
            } else {
                self.clear(sink).await?;
            }
            for r in std::mem::take(&mut self.stale_ranks) {
                let range = vec![PosRange { lo: Pos(vec![r]), hi: Some(Pos(vec![r + 1])) }];
                void_stored(sink, self.initial_output, &range, |_| true).await?;
            }
            sink.emit_voids().await?;
            sink.route(Msg::Mark(fg_model::wire::Mark::End));
            futures::future::join_all(self.stages.iter().map(|c| c.slots.give_back())).await;
            Ok(())
        })
    }
}

pub(crate) struct Probe {
    store: fg_store::objstore::Store,
    runs: Vec<crate::storage::Run>,
    table: (TableId, u64),
    voided: std::collections::BTreeSet<(FileId, u32)>,
}

impl Probe {
    pub(crate) fn of(
        store: &fg_store::objstore::Store,
        lease: &Lease,
        graph: &fg_logic::ir::GraphSpec,
    ) -> Option<Probe> {
        let expands =
            graph.nodes.values().any(|n| matches!(n, fg_logic::ir::Node::Rows { over: Some(_), .. }));
        let lance = lease.lance.iter().find(|l| l.0 == lease.table).filter(|_| expands)?.1;
        let ids = lease.state.id_runs.iter().filter(|r| r.table == lease.table);
        let path = |r: &fg_model::lease::RunRef| {
            let g = r.group_hash.unwrap_or_else(|| crate::storage::group_key(r.table, r.file));
            object_store::path::Path::from(fg_model::edge::group_path(g))
        };
        let runs =
            ids.map(|r| crate::storage::Run { file: r.file, path: path(r), tail: r.tail.clone() }).collect();
        Some(Probe { store: store.clone(), runs, table: (lease.table, lance), voided: Default::default() })
    }

    pub(crate) async fn hits(
        &mut self,
        (rows, batches): &(Vec<crate::sink::Id>, Vec<(FileId, RecordBatch)>),
        voids: &[(FileId, Vec<u32>)],
    ) -> Result<Vec<(FileId, Vec<u32>)>> {
        use fg_model::formats::Row;
        use fg_model::ids::{Key, RowAddr};
        self.voided.extend(voids.iter().flat_map(|(f, rs)| rs.iter().map(move |r| (*f, *r))));
        let children = batches.iter().any(|b| b.1.column_by_name("_parent").is_some());
        if self.runs.is_empty() || rows.is_empty() || !children {
            return Ok(vec![]);
        }
        let mut keys: Vec<Key> = rows.iter().map(|r| r.0).collect();
        keys.sort();
        keys.dedup();
        let found = crate::storage::keymap_lookup_rows(&self.store, &self.runs, &keys).await?;
        let live = |r: &Row| !self.voided.contains(&(r.file, r.row));
        let hits: Vec<(Key, Row)> =
            keys.into_iter().zip(found).filter_map(|(k, r)| Some((k, r.filter(live)?))).collect();
        if hits.is_empty() {
            return Ok(vec![]);
        }
        let by_key: std::collections::HashMap<Key, Row> = hits.iter().copied().collect();
        let addrs: Vec<RowAddr> = hits.iter().map(|h| RowAddr::new(h.1.file, h.1.row)).collect();
        let old = crate::storage::take(&self.store, self.table.0, self.table.1, &addrs, &["_id", "_parent"])
            .await?;
        let taken = old.column_by_name("_id").map(|c| crate::storage::id_keys(c)).transpose()?;
        let mut upserts: std::collections::BTreeMap<FileId, Vec<u32>> = Default::default();
        for (i, key) in taken.into_iter().flatten().enumerate() {
            let Some(new) = rows.iter().find(|r| r.0 == key) else { continue };
            let ((id, by), was) = (crate::sink::named(new, batches), crate::sink::text(&old, "_parent", i));
            if let Some(was) = was.filter(|p| by != format!("by parent {p}")) {
                return Err(Error::Invalid(format!("_id {id} written twice, by parent {was} and {by}")));
            }
            if let Some(r) = by_key.get(&key)
                && self.voided.insert((r.file, r.row))
            {
                upserts.entry(r.file).or_default().push(r.row);
            }
        }
        Ok(upserts.into_iter().collect())
    }
}

pub(crate) fn merged_schema(
    emp: &Option<Arc<arrow_schema::Schema>>,
    sp: &[(std::path::PathBuf, Arc<arrow_schema::Schema>, Vec<PosRange>)],
    mem: &[RecordBatch],
) -> Result<Arc<arrow_schema::Schema>> {
    use arrow_schema::{DataType, Field, Schema};
    if sp.is_empty() && mem.is_empty() {
        return Ok(emp.clone().unwrap_or_else(|| {
            let f = |n, t| Field::new(n, t, false);
            Arc::new(Schema::new(vec![f("_id", DataType::Utf8), f("_pos", fg_model::ids::pos_type())]))
        }));
    }
    let mut fs: Vec<Field> = Vec::new();
    for s in emp.iter().chain(sp.iter().map(|x| &x.1)).chain(mem.iter().map(|b| b.schema_ref())) {
        for f in s.fields() {
            if let Some(g) = fs.iter_mut().find(|g| g.name() == f.name()) {
                let dt = fg_store::schema::widen(f.name(), g.data_type(), f.data_type())?;
                *g = g.clone().with_data_type(dt).with_nullable(g.is_nullable() || f.is_nullable());
            } else {
                fs.push((**f).clone());
            }
        }
    }
    let miss = |n: &str| {
        sp.iter().any(|x| x.1.field_with_name(n).is_err())
            || mem.iter().any(|b| b.column_by_name(n).is_none())
    };
    fs.iter_mut().filter(|f| miss(f.name())).for_each(|f| *f = f.clone().with_nullable(true));
    Ok(Arc::new(Schema::new(fs)))
}
