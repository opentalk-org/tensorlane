//! O(Δ) incremental state for a finite row-local stored view matching its previous SQL/params.

use crate::engine::Sink;
use crate::zset::{POS, df};
use arrow_array::{Array, RecordBatch, UInt32Array, cast::AsArray, types::UInt64Type};
use fg_model::ids::{FileId, Key, Pos, PosRange, TableId};
use fg_model::record::{File, Recipe};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use fg_store::tables::FragmentReader;
use futures::StreamExt;
use lance::deps::datafusion::arrow::compute::{cast, filter_record_batch, take_record_batch};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

pub(crate) struct IncrSeed {
    pub(crate) store: Store,
    pub(crate) own: (TableId, u64, Vec<File>),
    pub(crate) heads: Vec<(TableId, u64, u64)>,
    pub(crate) since: Vec<(TableId, u64, u64)>,
    pub(crate) live_edges: BTreeSet<TableId>,
    pub(crate) files: Vec<File>,
    pub(crate) recipes: Vec<Recipe>,
    pub(crate) keeps: BTreeMap<Key, Vec<Key>>,
}

struct Lookup {
    table: TableId,
    cur: (u64, u64),
    prev: (u64, u64),
    left_key: String,
    t0_lance: u64,
    meta: (Vec<File>, Vec<Recipe>, BTreeMap<Key, Vec<Key>>),
    readers: (Option<FragmentReader>, Option<Arc<FragmentReader>>),
}

pub(crate) struct Incr {
    store: Store,
    own: (TableId, u64, Vec<File>),
    own_reader: Option<Arc<FragmentReader>>,
    route: (TableId, usize, Option<usize>),
    skip: BTreeMap<TableId, BTreeSet<FileId>>,
    lookup: Option<Lookup>,
    init_voids: Vec<PosRange>,
    voided: Vec<PosRange>,
    seen: (HashSet<String>, HashSet<String>),
    pending_drive: Vec<(FileId, RecordBatch)>,
}

fn live_frags(files: &[File], t: TableId) -> BTreeSet<FileId> {
    let keep = |f: &&File| f.table_id == t && f.id == f.fragment && f.retired.is_none();
    files.iter().filter(keep).map(|f| f.id).collect()
}

fn in_sorted_ranges(p: &Pos, sorted: &[PosRange]) -> bool {
    let at = sorted.partition_point(|r| r.lo <= *p);
    for r in sorted[..at].iter().rev() {
        if r.hi.as_ref().is_none_or(|h| p < h) {
            return true;
        }
        if r.hi.as_ref().is_some_and(|h| h <= p) && r.lo < *p {
            break;
        }
    }
    false
}

fn addrs(b: &RecordBatch) -> &[u64] {
    b.column_by_name(crate::cell::ADDR).expect("addr").as_primitive::<UInt64Type>().values()
}

fn string_col(batch: &RecordBatch, name: &str) -> Result<Vec<Option<String>>> {
    let col = batch.column_by_name(name).ok_or_else(|| df(format!("column {name} missing")))?;
    let s = cast(col, &arrow_schema::DataType::Utf8)?;
    Ok(s.as_string::<i32>().iter().map(|s| s.map(str::to_owned)).collect())
}

async fn open_reader(
    store: &Store,
    (t, lance): (TableId, u64),
    (files, recipes, keeps): &(Vec<File>, Vec<Recipe>, BTreeMap<Key, Vec<Key>>),
) -> Result<FragmentReader> {
    let fs = files.iter().filter(|f| f.table_id == t).cloned().collect();
    let rs = recipes.iter().filter(|r| r.table_id == t).cloned().collect();
    FragmentReader::open(store, t, lance, fs, (rs, keeps)).await
}

async fn emit(
    view: &mut crate::view::View,
    idx: usize,
    file: FileId,
    batch: RecordBatch,
    out: &mut Vec<RecordBatch>,
) -> Result<()> {
    for m in view.event(idx, fg_model::wire::Msg::Rows { batch, file }).await? {
        if let fg_model::wire::Msg::Rows { batch, .. } = m {
            out.push(batch);
        }
    }
    Ok(())
}

impl Incr {
    pub(crate) async fn new(
        seed: IncrSeed,
        view: &crate::view::View,
        tables: &[TableId],
        is_ordered: bool,
    ) -> Option<Incr> {
        if is_ordered || !view.row_local() || view.fixed_count() > 0 {
            return None;
        }
        let d_idx = (0..tables.len()).find(|&i| view.positions_of(i) == Some(false))?;
        let t0 = tables[d_idx];
        let (cur0, prev0) = (seed.heads.iter().find(|h| h.0 == t0)?, seed.since.iter().find(|s| s.0 == t0)?);
        if cur0.1 < prev0.1 || (cur0.1 == prev0.1 && !seed.live_edges.contains(&t0)) {
            return None;
        }
        let mut skip_t0 = live_frags(&seed.files, t0);
        let mut init_voids = Vec::new();
        if cur0.1 > prev0.1 {
            if cur0.2 <= prev0.2 { return None; }
            let diff = fg_store::tables::version_diff(&seed.store, t0, prev0.2, cur0.2).await.ok()?;
            if !diff.moved.is_empty() { return None; }
            diff.added.iter().for_each(|f| { skip_t0.remove(f); });
            if seed.files.iter().any(|f| {
                f.table_id == t0 && f.column_name.is_some() && f.retired.is_none()
                    && f.version > prev0.1 && skip_t0.contains(&f.fragment)
            }) {
                return None;
            }
            init_voids = diff.deleted.into_iter().map(|(_, p)| PosRange { hi: p.successor(), lo: p }).collect();
        }
        let mut skip = BTreeMap::from([(t0, skip_t0)]);
        let (l_idx, lookup) = match tables.len() {
            1 => (None, None),
            2 => {
                let (l_idx, left_key) = (1 - d_idx, view.id_join(d_idx, 1 - d_idx)?.to_owned());
                let t1 = tables[l_idx];
                let (cur1, prev1) =
                    (seed.heads.iter().find(|h| h.0 == t1)?, seed.since.iter().find(|s| s.0 == t1)?);
                if cur1.1 < prev1.1 {
                    return None;
                }
                skip.insert(t1, live_frags(&seed.files, t1));
                let (table, cur, prev, t0_lance) = (t1, (cur1.1, cur1.2), (prev1.1, prev1.2), cur0.2);
                let (meta, readers) = ((seed.files, seed.recipes, seed.keeps), (None, None));
                (Some(l_idx), Some(Lookup { table, cur, prev, left_key, t0_lance, meta, readers }))
            }
            _ => return None,
        };
        let (store, own, route) = (seed.store, seed.own, (t0, d_idx, l_idx));
        let (own_reader, voided, seen, pending_drive) = (None, vec![], Default::default(), vec![]);
        Some(Incr { store, own, own_reader, route, skip, lookup, init_voids, voided, seen, pending_drive })
    }

    pub(crate) fn is_driving(&self, k: usize) -> bool {
        k == self.route.1
    }

    pub(crate) fn skips(&self, table: TableId) -> BTreeSet<FileId> {
        self.skip.get(&table).cloned().unwrap_or_default()
    }

    pub(crate) async fn void_own(&mut self, ranges: &[PosRange], sink: &mut Sink) -> Result<()> {
        let mut sorted = ranges.to_vec();
        sorted.sort_by(|a, b| a.lo.cmp(&b.lo));
        self.voided.extend(sorted.iter().cloned());
        if self.own_reader.is_none() {
            let (own, empty) = (&self.own, BTreeMap::new());
            let r = FragmentReader::open(&self.store, own.0, own.1, own.2.clone(), (vec![], &empty)).await?;
            self.own_reader = Some(Arc::new(r));
        }
        let is_pt = |r: &PosRange| {
            r.hi.as_ref().is_some_and(|h| h.0.len() == r.lo.0.len() + 1 && h.0.last() == Some(&i64::MIN))
        };
        let all_points = sorted.iter().all(is_pt);
        let points: HashSet<&[i64]> =
            if all_points { sorted.iter().map(|r| r.lo.0.as_slice()).collect() } else { Default::default() };
        let (reader, cols) = (self.own_reader.as_ref().expect("opened"), BTreeSet::from(["_pos".into()]));
        let keep = |f: &&File| {
            f.id == f.fragment && f.retired.is_none() && crate::drivers::span_overlaps(f, &sorted)
        };
        let frags: Vec<FileId> = self.own.2.iter().filter(keep).map(|f| f.id).collect();
        let futs = frags.into_iter().map(|fid| {
            let (reader, cols, points, sorted) = (reader.clone(), cols.clone(), &points, &sorted);
            async move {
                let (mut stream, mut offsets) = (reader.read(fid, Some(&cols)).await?, vec![]);
                while let Some(b) = stream.next().await {
                    let b = b?;
                    if all_points {
                        let list =
                            b.column_by_name(POS).ok_or_else(|| df("rows without _pos"))?.as_list::<i32>();
                        let vals = list.values().as_primitive::<arrow_array::types::Int64Type>().values();
                        let offs = list.value_offsets();
                        for (i, &a) in addrs(&b).iter().enumerate() {
                            if points.contains(&vals[offs[i] as usize..offs[i + 1] as usize]) {
                                offsets.push(a as u32);
                            }
                        }
                    } else {
                        for (p, &a) in crate::zset::positions(&b)?.iter().zip(addrs(&b)) {
                            if in_sorted_ranges(p, sorted) {
                                offsets.push(a as u32);
                            }
                        }
                    }
                }
                Ok::<_, Error>((fid, offsets))
            }
        });
        for res in futures::stream::iter(futs).buffer_unordered(16).collect::<Vec<_>>().await {
            let (fid, offsets) = res?;
            if !offsets.is_empty() {
                sink.void(fid, offsets);
            }
        }
        Ok(())
    }

    async fn ensure_right(&mut self) -> Result<()> {
        let Some(l) = &mut self.lookup else { return Ok(()) };
        if l.readers.0.is_none() {
            l.readers.0 = Some(open_reader(&self.store, (l.table, l.cur.1), &l.meta).await?);
        }
        Ok(())
    }

    pub(crate) async fn prepare(
        &mut self,
        k: usize,
        file: FileId,
        batch: &RecordBatch,
    ) -> Result<Option<RecordBatch>> {
        let Some(l_idx) = self.route.2 else { return Ok(Some(batch.clone())) };
        if k == l_idx {
            let keep: Vec<bool> = string_col(batch, "_id")?
                .into_iter()
                .map(|id| id.is_none_or(|id| (self.seen.1.insert(id.clone()), self.seen.0.insert(id)).1))
                .collect();
            return if keep.iter().all(|&x| x) {
                Ok(Some(batch.clone()))
            } else if keep.iter().any(|&x| x) {
                Ok(Some(filter_record_batch(batch, &keep.into())?))
            } else {
                Ok(None)
            };
        }
        if batch.num_rows() > 0 {
            self.pending_drive.push((file, batch.clone()));
        }
        Ok(None)
    }

    async fn load_missing(&mut self, batches: &[&RecordBatch], view: &mut crate::view::View) -> Result<()> {
        let Some(l_idx) = self.route.2 else { return Ok(()) };
        let left_key = self.lookup.as_ref().expect("lookup").left_key.clone();
        let mut missing = BTreeSet::new();
        for batch in batches {
            for id in string_col(batch, &left_key)?.into_iter().flatten() {
                if !self.seen.0.contains(&id) {
                    missing.insert(id);
                }
            }
        }
        if !missing.is_empty() {
            let missing: Vec<String> = missing.into_iter().collect();
            self.ensure_right().await?;
            let found =
                self.lookup.as_ref().expect("l").readers.0.as_ref().expect("r").by_ids(&missing).await?;
            self.seen.0.extend(missing);
            for rb in found {
                let _ = view.event(l_idx, fg_model::wire::Msg::Rows { batch: rb, file: FileId(0) }).await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn finish(
        &mut self,
        view: &mut crate::view::View,
        sink: &mut Sink,
    ) -> Result<Vec<RecordBatch>> {
        let init_voids = std::mem::take(&mut self.init_voids);
        if !init_voids.is_empty() {
            self.void_own(&init_voids, sink).await?;
            sink.downstream(fg_model::wire::Msg::Void(init_voids)).await;
        }
        if self.lookup.is_none() {
            return Ok(vec![]);
        }
        let (mut out, (t0, d_idx, _)) = (vec![], self.route);
        let pending = std::mem::take(&mut self.pending_drive);
        if !pending.is_empty() {
            let refs: Vec<&RecordBatch> = pending.iter().map(|(_, b)| b).collect();
            self.load_missing(&refs, view).await?;
            for (file, batch) in pending {
                emit(view, d_idx, file, batch, &mut out).await?;
            }
        }
        let mut changed = std::mem::take(&mut self.seen.1);
        let (t1, cur, prev, left_key, t0_lance) = {
            let l = self.lookup.as_ref().expect("l");
            (l.table, l.cur, l.prev, l.left_key.clone(), l.t0_lance)
        };
        if cur.0 > prev.0 {
            let diff = fg_store::tables::version_diff(&self.store, t1, prev.1, cur.1).await?;
            if !diff.added.is_empty() {
                self.ensure_right().await?;
                let cols = BTreeSet::from(["_id".into()]);
                let rr = self.lookup.as_ref().expect("l").readers.0.as_ref().expect("r");
                for f in diff.added {
                    let mut s = rr.read(f, Some(&cols)).await?;
                    while let Some(b) = s.next().await {
                        changed.extend(string_col(&b?, "_id")?.into_iter().flatten());
                    }
                }
            }
            if !diff.deleted.is_empty() {
                let addrs: Vec<_> = diff.deleted.iter().map(|(a, _)| *a).collect();
                let old = fg_store::tables::take(&self.store, t1, prev.1, &addrs, &["_id"]).await?;
                if old.num_rows() > 0 {
                    changed.extend(string_col(&old, "_id")?.into_iter().flatten());
                }
            }
        }
        if changed.is_empty() {
            return Ok(out);
        }
        self.voided.sort_by(|a, b| a.lo.cmp(&b.lo));
        let (left_reader, t0_frags) = {
            let l = self.lookup.as_mut().expect("l");
            if l.readers.1.is_none() {
                l.readers.1 = Some(Arc::new(open_reader(&self.store, (t0, t0_lance), &l.meta).await?));
            }
            (l.readers.1.as_ref().expect("r").clone(), live_frags(&l.meta.0, t0))
        };
        let cols = BTreeSet::from([left_key.clone()]);
        let futs = t0_frags.into_iter().map(|f| {
            let (reader, cols, left_key, changed) = (left_reader.clone(), cols.clone(), &left_key, &changed);
            async move {
                let (mut s, mut addrs_out) = (reader.read(f, Some(&cols)).await?, vec![]);
                while let Some(b) = s.next().await {
                    let b = b?;
                    let col =
                        b.column_by_name(left_key).ok_or_else(|| df(format!("column {left_key} missing")))?;
                    let text = cast(col, &arrow_schema::DataType::Utf8)?;
                    let keys = text.as_string::<i32>();
                    for (i, &a) in addrs(&b).iter().enumerate() {
                        if !keys.is_null(i) && changed.contains(keys.value(i)) {
                            addrs_out.push(a as u32);
                        }
                    }
                }
                Ok::<_, Error>((f, addrs_out))
            }
        });
        let mut to_rejoin = vec![];
        for hit in futures::stream::iter(futs).buffer_unordered(16).collect::<Vec<_>>().await {
            let (f, found) = hit?;
            if found.is_empty() {
                continue;
            }
            for b in left_reader.take_fragment(f, found).await? {
                let (mut keep, mut poses) = (vec![], vec![]);
                for (i, p) in crate::zset::positions(&b)?.into_iter().enumerate() {
                    if !in_sorted_ranges(&p, &self.voided) {
                        keep.push(i as u32);
                        poses.push(p);
                    }
                }
                if !keep.is_empty() {
                    let sub = match keep.len() == b.num_rows() {
                        true => b,
                        false => take_record_batch(&b, &UInt32Array::from(keep))?,
                    };
                    to_rejoin.push((f, sub, poses));
                }
            }
        }
        if !to_rejoin.is_empty() {
            let refs: Vec<&RecordBatch> = to_rejoin.iter().map(|(_, b, _)| b).collect();
            self.load_missing(&refs, view).await?;
        }
        for (f, b, poses) in to_rejoin {
            let pt = |p: Pos| PosRange { hi: Some(Pos([&p.0[..], &[i64::MIN]].concat())), lo: p };
            let ranges: Vec<_> = poses.into_iter().map(pt).collect();
            self.void_own(&ranges, sink).await?;
            emit(view, d_idx, f, b, &mut out).await?;
        }
        Ok(out)
    }
}
