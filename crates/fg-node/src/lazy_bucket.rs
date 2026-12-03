//! Lazy `by=` bucket resolution: skips reading unchanged committed fragments until dirty buckets are known.

use crate::bucket::P;
use crate::cell::ADDR;
use crate::chain::column;
use crate::drivers::{slice_in_range, span_overlaps};
use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array, cast::AsArray, types::UInt64Type};
use arrow_schema::{DataType, FieldRef, Schema};
use fg_logic::{keys::value_keys, loops::bucket_of};
use fg_model::ids::{FileId, Key, Pos, PosRange, TableId};
use fg_model::record::{File, Recipe};
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use fg_store::{objstore::Store, tables::FragmentReader};
use futures::StreamExt;
use lance::deps::datafusion::arrow::compute::{concat_batches, take_record_batch};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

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

fn pos_list(b: &RecordBatch) -> Result<&arrow_array::GenericListArray<i32>> {
    Ok(b.column_by_name("_pos").ok_or_else(|| Error::Invalid("rows without _pos".into()))?.as_list::<i32>())
}

fn align_and_sort(parts: Vec<RecordBatch>, live_from: usize) -> Result<RecordBatch> {
    let base = parts[0].schema();
    let fields: Vec<FieldRef> = base
        .fields()
        .iter()
        .map(|f| {
            let (mut ty, mut meta) = (f.data_type().clone(), f.metadata().clone());
            for p in &parts[1..] {
                if let Ok(pf) = p.schema().field_with_name(f.name())
                    && let Ok(w) = fg_store::schema::widen(f.name(), &ty, pf.data_type())
                {
                    if meta.is_empty() && !pf.metadata().is_empty() {
                        meta = pf.metadata().clone();
                    }
                    ty = w;
                }
            }
            let keep_nn =
                ty == DataType::UInt64 || parts.iter().all(|p| p.column_by_name(f.name()).is_some());
            let nullable = f.is_nullable() || !keep_nn;
            Arc::new(f.as_ref().clone().with_data_type(ty).with_nullable(nullable).with_metadata(meta))
        })
        .collect();
    let schema = Arc::new(Schema::new_with_metadata(fields, base.metadata().clone()));
    let mut aligned = Vec::with_capacity(parts.len());
    for p in parts {
        let cols: Vec<ArrayRef> = schema
            .fields()
            .iter()
            .map(|f: &FieldRef| match p.column_by_name(f.name()) {
                Some(c) => fg_store::schema::cast(f.name(), c, f.data_type()),
                None if !f.is_nullable() && *f.data_type() == DataType::UInt64 => {
                    Ok(Arc::new(arrow_array::UInt64Array::from(vec![0u64; p.num_rows()])) as ArrayRef)
                }
                None => Ok(arrow_array::new_null_array(f.data_type(), p.num_rows())),
            })
            .collect::<Result<_>>()?;
        aligned.push(RecordBatch::try_new(schema.clone(), cols)?);
    }
    let all = concat_batches(&schema, &aligned)?;
    let pos = Pos::from_arrow(pos_list(&all)?)?;
    let mut order: Vec<usize> = (0..all.num_rows()).collect();
    order.sort_by(|&a, &b| pos[a].cmp(&pos[b]).then_with(|| (a >= live_from).cmp(&(b >= live_from))));
    let mut dedup: Vec<u32> = Vec::with_capacity(order.len());
    for i in 0..order.len() {
        if i + 1 >= order.len() || pos[order[i]] != pos[order[i + 1]] {
            dedup.push(order[i] as u32);
        }
    }
    Ok(take_record_batch(&all, &UInt32Array::from(dedup))?)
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
            || !lease.inputs.iter().any(|i| i.table == spec.streams[0].id)
        {
            return None;
        }
        let s0 = &spec.streams[0];
        let (_, _, lance) = lease.state.view_since.iter().find(|v| v.0 == s0.id)?;
        let cols = (!s0.columns.is_empty()).then(|| {
            ["_rowaddr", "_id", "_pos", "__fg_h"]
                .into_iter()
                .map(String::from)
                .chain(s0.columns.iter().cloned())
                .collect()
        });
        let files = lease.state.files.iter().filter(|f| f.table_id == s0.id).cloned().collect();
        let recipes = lease.state.recipes.iter().filter(|r| r.table_id == s0.id).cloned().collect();
        let keeps = lease.state.keeps.iter().cloned().collect();
        Some(LazyBucket {
            store: store.clone(),
            table: s0.id,
            lance: *lance,
            by: by.to_owned(),
            columns: cols,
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
        self.files.iter().filter(|f| f.id == f.fragment && f.retired.is_none()).map(|f| f.id).collect()
    }

    pub(crate) async fn step(
        &mut self,
        msg: Msg,
    ) -> Result<Option<(BTreeSet<u32>, Vec<FileId>, Vec<RecordBatch>)>> {
        match msg {
            Msg::Void(ranges) => self.voids.extend(ranges),
            Msg::Rows { batch, file } if batch.num_rows() > 0 => {
                self.dirty.extend(bucket_ids(&batch, &self.by)?);
                self.live_rows.push((file, batch));
            }
            Msg::Mark(Mark::End) => return self.resolve().await.map(Some),
            _ => {}
        }
        Ok(None)
    }

    pub(crate) async fn resolve(&mut self) -> Result<(BTreeSet<u32>, Vec<FileId>, Vec<RecordBatch>)> {
        let live_frags: Vec<File> =
            self.files.iter().filter(|f| f.id == f.fragment && f.retired.is_none()).cloned().collect();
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
        if !self.voids.is_empty() {
            let overlap: Vec<FileId> =
                live_frags.iter().filter(|f| span_overlaps(f, &self.voids)).map(|f| f.id).collect();
            let cols: BTreeSet<String> = ["_pos".into(), self.by.clone()].into();
            let futs = overlap.into_iter().map(|fid| {
                let (reader, cols, by, voids) = (reader.clone(), cols.clone(), &self.by, &self.voids);
                async move {
                    let (mut s, mut hit) = (reader.read(fid, Some(&cols)).await?, BTreeSet::new());
                    while let Some(b) = s.next().await {
                        let b = b?;
                        let list = pos_list(&b)?;
                        let vals = list.values().as_primitive::<arrow_array::types::Int64Type>().values();
                        let offs = list.value_offsets();
                        let matched: Vec<u32> = (0..b.num_rows())
                            .filter(|&i| {
                                let p = &vals[offs[i] as usize..offs[i + 1] as usize];
                                voids.iter().any(|r| slice_in_range(p, r))
                            })
                            .map(|i| i as u32)
                            .collect();
                        if !matched.is_empty() {
                            hit.extend(bucket_ids(&take_record_batch(&b, &UInt32Array::from(matched))?, by)?);
                        }
                    }
                    Ok::<_, Error>(hit)
                }
            });
            for res in futures::stream::iter(futs).buffer_unordered(16).collect::<Vec<_>>().await {
                self.dirty.extend(res?);
            }
        }
        let dirty = std::mem::take(&mut self.dirty);
        if dirty.is_empty() {
            return Ok((dirty, vec![], vec![]));
        }
        let scan_futs = live_frags.into_iter().map(|f| {
            let (reader, by, dirty, voids) =
                (reader.clone(), self.by.clone(), dirty.clone(), self.voids.clone());
            let has_void = !voids.is_empty() && span_overlaps(&f, &voids);
            async move {
                let mut cols: BTreeSet<String> = [by.clone()].into();
                if has_void {
                    cols.insert("_pos".into());
                }
                let (mut s, mut addrs) = (reader.read(f.id, Some(&cols)).await?, vec![]);
                while let Some(b) = s.next().await {
                    let b = b?;
                    let bs = bucket_ids(&b, &by)?;
                    let addr = b
                        .column_by_name(ADDR)
                        .ok_or_else(|| Error::Invalid("rows without _rowaddr".into()))?
                        .as_primitive::<UInt64Type>();
                    if has_void {
                        let list = pos_list(&b)?;
                        let vals = list.values().as_primitive::<arrow_array::types::Int64Type>().values();
                        let offs = list.value_offsets();
                        for (i, (&bk, &a)) in bs.iter().zip(addr.values()).enumerate() {
                            let p = &vals[offs[i] as usize..offs[i + 1] as usize];
                            if dirty.contains(&bk) && !voids.iter().any(|r| slice_in_range(p, r)) {
                                addrs.push(a as u32);
                            }
                        }
                    } else {
                        for (&bk, &a) in bs.iter().zip(addr.values()) {
                            if dirty.contains(&bk) {
                                addrs.push(a as u32);
                            }
                        }
                    }
                }
                if addrs.is_empty() {
                    Ok::<_, Error>(vec![])
                } else {
                    reader.take_fragment(f.id, addrs).await
                }
            }
        });
        let mut parts: Vec<RecordBatch> = vec![];
        for res in futures::stream::iter(scan_futs).buffer_unordered(16).collect::<Vec<_>>().await {
            for b in res? {
                let b = match &self.columns {
                    Some(cols) => {
                        let s = b.schema();
                        let keep: Vec<usize> =
                            (0..s.fields().len()).filter(|i| cols.contains(s.field(*i).name())).collect();
                        b.project(&keep)?
                    }
                    None => b,
                };
                if b.num_rows() > 0 {
                    parts.push(b);
                }
            }
        }
        let live_from: usize = parts.iter().map(RecordBatch::num_rows).sum();
        let (mut live_files, live_rows) = (vec![], std::mem::take(&mut self.live_rows));
        for (fid, b) in live_rows {
            live_files.push(fid);
            if b.num_rows() > 0 {
                parts.push(b);
            }
        }
        if parts.is_empty() {
            return Ok((dirty, live_files, vec![]));
        }
        Ok((dirty, live_files, vec![align_and_sort(parts, live_from)?]))
    }
}
