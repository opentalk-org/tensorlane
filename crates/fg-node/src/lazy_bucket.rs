//! Bucket run-length slicing and lazy fragment skipping for `stream(..., by = ...)`.

use crate::bucket::P;
use crate::chain::column;
use crate::drivers::span_overlaps;
use crate::scan::FragmentReader;
use arrow_array::{Array, RecordBatch, UInt32Array, UInt64Array, cast::AsArray};
use fg_logic::{keys::value_keys, loops::bucket_of};
use fg_model::Result;
use fg_model::ids::{FileId, Key, Pos, PosRange, TableId};
use fg_model::record::{File, Recipe};
use fg_model::wire::{Mark, Msg};
use fg_store::objstore::Store;
use futures::{StreamExt, TryStreamExt};
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Run-length `(bucket, start, len)` slices of `by` in `batch`.
pub(crate) fn bucket_runs(batch: &RecordBatch, by: &str) -> Result<Vec<(u32, usize, usize)>> {
    let col = column(batch, by)?;
    let mut runs: Vec<(u32, usize, usize)> = vec![];
    let mut push = |b, start, len| match runs.last_mut() {
        Some(last) if last.0 == b => last.2 += len,
        _ => runs.push((b, start, len)),
    };
    if let Some(ints) = col.as_primitive_opt::<arrow_array::types::Int64Type>()
        && ints.null_count() == 0
    {
        let (vals, mut i) = (ints.values(), 0);
        while i < vals.len() {
            let (v, start) = (vals[i], i);
            while i < vals.len() && vals[i] == v {
                i += 1;
            }
            push(bucket_of(&value_keys(&col.slice(start, 1))?[0], P), start, i - start);
        }
    } else {
        for (i, k) in value_keys(col)?.iter().enumerate() {
            push(bucket_of(k, P), i, 1);
        }
    }
    Ok(runs)
}

pub(crate) fn bucket_ids(batch: &RecordBatch, by: &str) -> Result<Vec<u32>> {
    let mut out = Vec::with_capacity(batch.num_rows());
    for (b, _, len) in bucket_runs(batch, by)? {
        out.resize(out.len() + len, b);
    }
    Ok(out)
}

pub(crate) fn filter_bucket(batch: &RecordBatch, by: &str, want: u32) -> Result<RecordBatch> {
    let mask: arrow_array::BooleanArray = bucket_ids(batch, by)?.into_iter().map(|x| x == want).collect();
    Ok(lance::deps::datafusion::arrow::compute::filter_record_batch(batch, &mask)?)
}

pub(crate) struct LazyBucket {
    store: Store,
    table: TableId,
    lance: u64,
    by: String,
    columns: Option<BTreeSet<String>>,
    files: Vec<File>,
    recipes: Vec<Recipe>,
    keeps: BTreeMap<Key, Vec<Key>>,
    voids: Vec<PosRange>,
    live_rows: Vec<(FileId, RecordBatch)>,
    dirty: BTreeSet<u32>,
}

impl LazyBucket {
    pub(crate) fn for_stream(
        store: &Store,
        lease: &crate::engine::Lease,
        spec: &crate::chain::Spec,
        by: &str,
    ) -> Option<LazyBucket> {
        if lease.state.view_since.is_empty()
            || spec.streams.len() != 1
            || spec.refresh
            || lease.options.limit.is_some()
        {
            return None;
        }
        let table = spec.streams[0].id;
        let _ = lease.inputs.iter().find(|i| i.table == table)?;
        let &(_, _, lance) = lease.state.view_since.iter().find(|v| v.0 == table)?;
        let columns = None;
        let files: Vec<File> = lease
            .state
            .files
            .iter()
            .filter(|f| f.table_id == table && f.retired.is_none())
            .cloned()
            .collect();
        let recipes: Vec<Recipe> =
            lease.state.recipes.iter().filter(|r| r.table_id == table).cloned().collect();
        let keeps: BTreeMap<Key, Vec<Key>> = lease.state.keeps.iter().cloned().collect();
        Some(LazyBucket {
            store: store.clone(),
            table,
            lance,
            by: by.to_owned(),
            columns,
            files,
            recipes,
            keeps,
            voids: vec![],
            live_rows: vec![],
            dirty: BTreeSet::new(),
        })
    }

    pub(crate) fn skips(&self, table: TableId) -> BTreeSet<FileId> {
        if table != self.table {
            return BTreeSet::new();
        }
        self.files.iter().filter(|f| f.id == f.fragment).map(|f| f.id).collect()
    }

    pub(crate) async fn step(
        &mut self,
        msg: Msg,
    ) -> Result<Option<(BTreeSet<u32>, Vec<FileId>, Vec<RecordBatch>)>> {
        match msg {
            Msg::Void(rs) => self.voids.extend(rs),
            Msg::Rows { batch, file } => {
                self.dirty.extend(bucket_ids(&batch, &self.by)?);
                self.live_rows.push((file, batch));
            }
            Msg::Mark(Mark::End) => return self.resolve().await.map(Some),
            _ => {}
        }
        Ok(None)
    }

    async fn resolve(&mut self) -> Result<(BTreeSet<u32>, Vec<FileId>, Vec<RecordBatch>)> {
        let reader = Arc::new(
            FragmentReader::open(
                &self.store,
                self.table,
                self.lance,
                self.files.clone(),
                (self.recipes.clone(), &self.keeps),
            )
            .await?,
        );
        let frags: Vec<File> = self.files.iter().filter(|f| f.id == f.fragment).cloned().collect();
        if !self.voids.is_empty() {
            let cols: BTreeSet<String> = ["_pos".into(), self.by.clone()].into_iter().collect();
            let hits: Vec<File> = frags.iter().filter(|f| span_overlaps(f, &self.voids)).cloned().collect();
            let voids = self.voids.clone();
            let by = self.by.clone();
            let found: Vec<Vec<u32>> = futures::stream::iter(hits)
                .map(|f| {
                    let (r, c, v, by) = (reader.clone(), cols.clone(), voids.clone(), by.clone());
                    async move {
                        let mut bs = Vec::new();
                        let mut st = r.read(f.id, Some(&c)).await?;
                        while let Some(b) = st.try_next().await? {
                            let ps = crate::chain::positions(&b)?;
                            let bks = bucket_ids(&b, &by)?;
                            for (p, bk) in ps.iter().zip(bks) {
                                if v.iter().any(|vr| vr.contains(p)) {
                                    bs.push(bk);
                                }
                            }
                        }
                        Ok::<_, fg_model::Error>(bs)
                    }
                })
                .buffer_unordered(16)
                .try_collect()
                .await?;
            self.dirty.extend(found.into_iter().flatten());
        }
        if self.dirty.is_empty() {
            return Ok((BTreeSet::new(), vec![], vec![]));
        }
        let dirty = self.dirty.clone();
        let voids = self.voids.clone();
        let by = self.by.clone();
        let out_cols = self.columns.clone();
        let taken: Vec<Vec<RecordBatch>> = futures::stream::iter(frags)
            .map(|f| {
                let (r, dirty, voids, by, out_cols) =
                    (reader.clone(), dirty.clone(), voids.clone(), by.clone(), out_cols.clone());
                async move {
                    let check_void = span_overlaps(&f, &voids);
                    let mut scan_cols: BTreeSet<String> = [by.clone()].into_iter().collect();
                    if check_void {
                        scan_cols.insert("_pos".into());
                    }
                    let mut addrs = Vec::new();
                    let mut st = r.read(f.id, Some(&scan_cols)).await?;
                    while let Some(b) = st.try_next().await? {
                        let bks = bucket_ids(&b, &by)?;
                        let ra = b
                            .column_by_name("_rowaddr")
                            .and_then(|c| c.as_any().downcast_ref::<UInt64Array>());
                        let pos = if check_void { Some(crate::chain::positions(&b)?) } else { None };
                        for (i, bk) in bks.into_iter().enumerate() {
                            if !dirty.contains(&bk) {
                                continue;
                            }
                            if let Some(ps) = &pos
                                && voids.iter().any(|vr| vr.contains(&ps[i]))
                            {
                                continue;
                            }
                            if let Some(a) = ra {
                                addrs.push(a.value(i) as u32);
                            }
                        }
                    }
                    addrs.sort_unstable();
                    addrs.dedup();
                    r.take_fragment(f.id, &addrs, out_cols.as_ref()).await
                }
            })
            .buffer_unordered(16)
            .try_collect()
            .await?;
        let mut parts: Vec<RecordBatch> = taken.into_iter().flatten().collect();
        let live_files: Vec<FileId> = self.live_rows.iter().map(|(f, _)| *f).collect();
        let live_from = parts.iter().map(RecordBatch::num_rows).sum::<usize>();
        parts.extend(self.live_rows.drain(..).map(|(_, b)| b));
        if parts.is_empty() {
            return Ok((self.dirty.clone(), live_files, vec![]));
        }
        let merged = align_and_sort(parts, live_from)?;
        Ok((self.dirty.clone(), live_files, vec![merged]))
    }
}

fn align_and_sort(parts: Vec<RecordBatch>, live_from: usize) -> Result<RecordBatch> {
    let mut fields: Vec<arrow_schema::FieldRef> = Vec::new();
    for b in &parts {
        for f in b.schema().fields() {
            if !fields.iter().any(|e| e.name() == f.name()) {
                fields.push(f.clone());
            }
        }
    }
    let mut aligned = Vec::with_capacity(parts.len());
    for b in parts {
        let n = b.num_rows();
        let mut cols = Vec::with_capacity(fields.len());
        for f in &fields {
            match b.column_by_name(f.name()) {
                Some(c) => cols.push(c.clone()),
                None => cols.push(arrow_array::new_null_array(f.data_type(), n)),
            }
        }
        aligned.push(RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields.clone())), cols)?);
    }
    let all = lance::deps::datafusion::arrow::compute::concat_batches(&aligned[0].schema(), &aligned)?;
    let pos: Vec<Pos> = crate::chain::positions(&all)?;
    let mut order: Vec<(usize, bool)> = (0..all.num_rows()).map(|i| (i, i >= live_from)).collect();
    order.sort_by(|a, b| pos[a.0].cmp(&pos[b.0]).then(a.1.cmp(&b.1)));
    let idx = UInt32Array::from(order.into_iter().map(|(i, _)| i as u32).collect::<Vec<_>>());
    Ok(take_record_batch(&all, &idx)?)
}

pub(crate) fn split_buckets(
    batch: &RecordBatch,
    runs: Vec<(u32, usize, usize)>,
) -> Result<Vec<(u32, RecordBatch)>> {
    use rayon::prelude::*;
    let mut rows: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
    for (b, start, len) in runs {
        rows.entry(b).or_default().extend(start as u32..(start + len) as u32);
    }
    rows.into_iter()
        .collect::<Vec<_>>()
        .into_par_iter()
        .map(|(b, t)| Ok((b, take_record_batch(batch, &UInt32Array::from(t))?)))
        .collect()
}

#[derive(Debug)]
pub(crate) struct MemStream(pub(crate) Arc<arrow_schema::Schema>, pub(crate) Vec<RecordBatch>);
impl lance::deps::datafusion::physical_plan::streaming::PartitionStream for MemStream {
    fn schema(&self) -> &Arc<arrow_schema::Schema> {
        &self.0
    }
    fn execute(
        &self,
        _: Arc<lance::deps::datafusion::execution::TaskContext>,
    ) -> lance::deps::datafusion::physical_plan::SendableRecordBatchStream {
        let sc = self.0.clone();
        let it = self.1.clone().into_iter().map(move |b| {
            crate::drivers::align(b, &sc)
                .map_err(|e| lance::deps::datafusion::error::DataFusionError::Execution(e.to_string()))
        });
        Box::pin(lance::deps::datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            self.0.clone(),
            futures::stream::iter(it),
        ))
    }
}

pub(crate) async fn compact_cells(
    store: &Store,
    table: TableId,
    files: &[File],
    offs: &BTreeMap<FileId, u32>,
    new_fid: FileId,
    ids: &mut std::ops::Range<u64>,
) -> Result<Vec<crate::storage::FileRef>> {
    let mut by_col: BTreeMap<(String, Key), Vec<&File>> = BTreeMap::new();
    for f in files.iter().filter(|f| f.id != f.fragment && f.retired.is_none()) {
        if let (Some(col), Some(op)) = (&f.column_name, f.op_key)
            && offs.contains_key(&f.fragment)
        {
            by_col.entry((col.clone(), op)).or_default().push(f);
        }
    }
    let mut out = Vec::new();
    for ((col, op), cfiles) in by_col {
        let (mut roffs, mut rkeys, mut rvals, mut failed) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let (mut recipe, mut value_meta) = (Key::default(), std::collections::HashMap::new());
        for cf in cfiles {
            let base = offs[&cf.fragment];
            let run = crate::storage::read_cell_run(store, cf).await?;
            if recipe == Key::default() {
                recipe = run.recipe;
            }
            if value_meta.is_empty() {
                value_meta = run.value_meta;
            }
            roffs.extend(run.offsets.into_iter().map(|o| base + o));
            rkeys.extend(run.keys);
            failed.extend(run.failed.into_iter().map(|o| base + o));
            rvals.push(run.values);
        }
        if rvals.is_empty() {
            continue;
        }
        let values = if rvals.len() == 1 {
            rvals.pop().unwrap()
        } else {
            lance::deps::datafusion::arrow::compute::concat(
                &rvals.iter().map(arrow_array::ArrayRef::as_ref).collect::<Vec<_>>(),
            )?
        };
        let cid = FileId(
            ids.next().ok_or_else(|| fg_model::Error::Invalid("compaction out of cell file ids".into()))?,
        );
        let merged = fg_model::formats::CellRun {
            column: col,
            op_key: op,
            fragment: new_fid,
            offsets: roffs,
            keys: rkeys,
            values,
            failed,
            recipe,
            value_meta,
        };
        out.push(crate::storage::write_cell_run(store, table, cid, &merged, &[]).await?);
    }
    Ok(out)
}

pub(crate) fn sort_by_left_pos(b: RecordBatch, left: &[RecordBatch]) -> Result<RecordBatch> {
    if b.num_rows() <= 1 || left.is_empty() {
        return Ok(b);
    }
    let Some(ids) =
        b.column_by_name("_id").and_then(|c| c.as_any().downcast_ref::<arrow_array::StringArray>())
    else {
        return Ok(b);
    };
    let mut pos_by: std::collections::HashMap<String, fg_model::ids::Pos> = Default::default();
    for lb in left {
        let Ok(ps) = crate::chain::positions(lb) else { continue };
        if let Some(lids) =
            lb.column_by_name("_id").and_then(|c| c.as_any().downcast_ref::<arrow_array::StringArray>())
        {
            for (i, p) in ps.into_iter().enumerate() {
                if !arrow_array::Array::is_null(lids, i) {
                    pos_by.insert(lids.value(i).to_owned(), p);
                }
            }
        }
    }
    if pos_by.is_empty() {
        return Ok(b);
    }
    let mut order: Vec<u32> = (0..b.num_rows() as u32).collect();
    order.sort_by(|&a, &c| {
        let pa = (!arrow_array::Array::is_null(ids, a as usize)).then(|| pos_by.get(ids.value(a as usize)));
        let pc = (!arrow_array::Array::is_null(ids, c as usize)).then(|| pos_by.get(ids.value(c as usize)));
        pa.flatten().cmp(&pc.flatten())
    });
    Ok(take_record_batch(&b, &UInt32Array::from(order))?)
}
