//! Value-Edge compute shapes (`1->1` partial, dedup, Python, `1->N`, `N->1`, `N->M`), compaction, GC, blobs.
use crate::ve_engine::VeEngine;
use arrow_array::{Array, BooleanArray, Int64Array, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::{concat::concat_batches, filter::filter_record_batch, take::take_record_batch};
use fg_logic::value_edge::*;
use fg_model::{Error, Result, edge::*, ids::Domain, ids::Key};
use fg_store::{objstore::Store, ve_compact::compact_source_groups, ve_index::*, ve_sql::*, ve_store::*};
use futures::StreamExt;
use object_store::{ObjectStore, path::Path as OPath, prefix::PrefixStore};
use std::{collections::BTreeMap, collections::BTreeSet, io::Write, path::Path, process::*, sync::Arc};
type RB = RecordBatch;
type Bm = EdgeFailureBitmap;
type Owned = [(String, i64)];
type StrSet = BTreeSet<String>;
type GcRes = Result<GcReport>;
type NtoM = Result<(Key, BTreeMap<String, RB>, usize)>;
type KeyN = Result<(Key, usize)>;
type OneToN = Result<(Key, usize, BTreeMap<u64, ChildEndOffsets>)>;
type OptOff<'a> = Option<&'a ChildEndOffsets>;
type OptRB = Result<(Key, Option<RB>, usize)>;
type Fences = Result<Vec<RootFence>>;
const PY_RUNNER: &str = "import importlib.util, json, sys\n\
spec = importlib.util.spec_from_file_location('m', sys.argv[1])\n\
mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)\n\
print(json.dumps([getattr(mod, sys.argv[2])(x) for x in json.loads(sys.stdin.read())]))";
/// Result of a partial-failure-aware `1->1` run (`EdgeFailureBitmap` + 8-run folding).
#[derive(Clone, Debug)]
pub struct PartialRunResult {
    pub edge: Key,
    pub computed_rows: usize,
    pub failed_rows: usize,
    pub folded: bool,
    pub bitmap: Bm,
}
fn err_f(e: impl std::fmt::Display) -> Error {
    Error::Failed(e.to_string())
}
fn utf8_col(b: &RB, i: usize) -> Result<&StringArray> {
    b.column(i).as_any().downcast_ref::<StringArray>().ok_or_else(|| Error::Invalid("expected Utf8".into()))
}
fn utf8_batch(col: &str, vals: Vec<String>) -> Result<RB> {
    let sc = Arc::new(Schema::new(vec![Field::new(col, DataType::Utf8, false)]));
    Ok(RecordBatch::try_new(sc, vec![Arc::new(StringArray::from(vals))])?)
}
async fn deleted_offsets(store: &Store, del: &DelBitmap) -> Result<Vec<u32>> {
    match del {
        DelBitmap::Empty => Ok(vec![]),
        DelBitmap::Inline(v) => Ok(v.clone()),
        DelBitmap::Spilled { hash, .. } => read_spilled_deletion(store, *hash).await,
    }
}
async fn filter_live_batch(store: &Store, b: &RB, del: &DelBitmap) -> Result<RB> {
    let ds: BTreeSet<u32> = deleted_offsets(store, del).await?.into_iter().collect();
    if ds.is_empty() {
        return Ok(b.clone());
    }
    let keep: Vec<bool> = (0..b.num_rows()).map(|i| !ds.contains(&(i as u32))).collect();
    Ok(filter_record_batch(b, &BooleanArray::from(keep))?)
}
fn merge_partial(pbm: &Bm, prb: &RB, nbm: &Bm, nrb: &RB) -> Result<(RB, Bm)> {
    let (mut rows, mut bm) = (Vec::with_capacity(nrb.num_rows()), Bm::new(nrb.num_rows()));
    for r in 0..nrb.num_rows() {
        let keep = !pbm.is_failed(r) && r < prb.num_rows();
        rows.push(if keep { prb.slice(r, 1) } else { nrb.slice(r, 1) });
        if !keep && nbm.is_failed(r) {
            bm.set_failed(r);
        }
    }
    Ok((concat_batches(&nrb.schema(), &rows)?, bm))
}
async fn list_store_owned(store: &Store, prefixes: &[&str]) -> Result<Vec<(String, i64)>> {
    let dbg = format!("{store:?}");
    let u = dbg.strip_prefix("Store(").and_then(|s| s.strip_suffix(')')).unwrap_or("");
    let Ok(url) = reqwest::Url::parse(u) else { return Ok(vec![]) };
    let cloud = |k: &String| ["AWS_", "GOOGLE_", "AZURE_"].iter().any(|p| k.starts_with(p));
    let opts = std::env::vars().filter(|(k, _)| cloud(k)).map(|(k, v)| (k.to_lowercase(), v));
    let Ok((os, pfx)) = object_store::parse_url_opts(&url, opts) else { return Ok(vec![]) };
    let os: Arc<dyn ObjectStore> =
        if pfx.as_ref().is_empty() { os.into() } else { Arc::new(PrefixStore::new(os, pfx)) };
    let mut out = Vec::new();
    for p in prefixes {
        let mut s = os.list(Some(&OPath::from(*p)));
        while let Some(Ok(m)) = s.next().await {
            out.push((m.location.to_string(), m.last_modified.timestamp_millis()));
        }
    }
    Ok(out)
}
impl VeEngine {
    async fn read_edge_one(&self, edge: Key, g: Key) -> Option<RB> {
        read_edge(&self.store, edge, g).await.ok()?.into_iter().next()
    }
    pub(crate) async fn lookup_run_project(&self, run_id: &str) -> String {
        if let Some(p) = self.c.projects.lock().unwrap().get(run_id).cloned() {
            return p;
        }
        for seq in (1..=self.catalog.last_commit_seq().await.unwrap_or(0)).rev() {
            let p = OPath::from(commit_path(seq));
            let Ok(Some(sz)) = self.store.head(&p).await else { continue };
            let Ok(raw) = self.store.get(&p, 0..sz).await else { continue };
            let dec = raw.strip_prefix(b"FGCB").and_then(|b| zstd::bulk::decompress(b, 4 << 20).ok());
            let raw = dec.as_deref().unwrap_or(&raw);
            let Ok(rec) = serde_json::from_slice::<CommitRecord>(raw) else { continue };
            for op in rec.ops.into_iter().rev() {
                if let CommitOp::RecordRun { run_id: id, project, .. } = op
                    && id == run_id
                    && !project.is_empty()
                {
                    return project;
                }
            }
        }
        String::new()
    }
    fn bump_partial(&self, key: (Key, Key), rows: usize, bm: Bm, out: RB) -> bool {
        let mut gd = self.c.partial.lock().unwrap();
        let e = gd.entry(key).or_insert_with(|| (0, Bm::new(rows), None));
        let fl = needs_partial_failure_fold(e.0 + 1);
        *e = (if fl { 1 } else { e.0 + 1 }, bm, Some(out));
        fl
    }
    pub async fn run_1to1_partial<F>(&self, s: &str, fh: Key, t: i64, mut f: F) -> Result<PartialRunResult>
    where
        F: FnMut(&RB) -> Result<(RB, Bm)>,
    {
        let (canon_fn, edge, _, plan) = self.load_supergroup_plan(s, fh).await?;
        let (mut computed_rows, mut failed_rows, mut folded) = (0usize, 0usize, false);
        let (mut bitmap, mut ops, mask) = (Bm::default(), Vec::new(), all_mask());
        for (supergroup, ch, mut done_bits) in plan {
            let SupergroupPlan::RunGroups(missing) = plan_supergroup(&ch, done_bits) else { continue };
            let mut changed = false;
            for (idx, g) in missing {
                let Some(batch) = read_group(&self.store, g).await?.into_iter().next() else { continue };
                let (ro, rbm) = f(&batch)?;
                let rbm = Bm::from_bytes(&rbm.to_bytes())?;
                let prev = self.c.partial.lock().unwrap().get(&(edge, g)).cloned();
                let (out, bm) = match prev {
                    Some((_, ref pbm, Some(ref prb))) => merge_partial(pbm, prb, &rbm, &ro)?,
                    _ => (ro, rbm),
                };
                (computed_rows, failed_rows, bitmap) =
                    (computed_rows + out.num_rows(), failed_rows + bm.failed_count(), bm.clone());
                if bm.failed_count() == 0 {
                    write_edge(&self.store, edge, g, &out).await?;
                    self.c.partial.lock().unwrap().remove(&(edge, g));
                    done_bits.set(idx);
                    changed = true;
                } else if self.bump_partial((edge, g), batch.num_rows(), bm, out.clone()) {
                    write_edge(&self.store, edge, g, &out).await?;
                    folded = true;
                }
            }
            if changed {
                ops.push(CommitOp::SetSupergroupDone { supergroup, canon_fn, mask, del_seq: 0, done_bits });
            }
        }
        self.commit_ops(ops, t).await?;
        Ok(PartialRunResult { edge, computed_rows, failed_rows, folded, bitmap })
    }
    pub async fn run_1ton<F>(&self, s: &str, out_s: &str, fh: Key, t: i64, mut f: F) -> OneToN
    where
        F: FnMut(&RB) -> Result<(RB, Vec<u32>)>,
    {
        let (canon_fn, edge, groups, plan) = self.load_supergroup_plan(s, fh).await?;
        let mut next_seq = self.catalog.source_groups(out_s).await?.last().map_or(1, |g| g.seq + 1);
        let (mut children_n, mut offsets_map, mut ops, mask) = (0, BTreeMap::new(), vec![], all_mask());
        for (slot, (supergroup, ch, mut done_bits)) in plan.into_iter().enumerate() {
            let SupergroupPlan::RunGroups(missing) = plan_supergroup(&ch, done_bits) else { continue };
            for (idx, g) in missing {
                done_bits.set(idx);
                let parent = &groups[slot * SUPERGROUP_SIZE + idx];
                let Some(batch) = read_group(&self.store, g).await?.into_iter().next() else { continue };
                let (children, counts) = f(&batch)?;
                let offsets = ChildEndOffsets::from_counts(&counts);
                children_n += children.num_rows();
                write_edge(&self.store, edge, g, &children).await?;
                write_child_offsets(&self.store, edge, g, &offsets).await?;
                let (group, _) = write_group(&self.store, &children).await?;
                let (seq, source_id) = (next_seq, out_s.to_owned());
                next_seq += 1;
                ops.push(CommitOp::AppendSource { source_id: source_id.clone(), seq, group });
                let dels = deleted_offsets(&self.store, &parent.del_bitmap).await?;
                let added_offsets = propagate_parent_deletions(&offsets, &dels);
                if !added_offsets.is_empty() {
                    let (del_seq, spilled_hash) = (1, None);
                    ops.push(CommitOp::DeleteRows { source_id, seq, del_seq, added_offsets, spilled_hash });
                }
                offsets_map.insert(parent.seq, offsets);
            }
            ops.push(CommitOp::SetSupergroupDone { supergroup, canon_fn, mask, del_seq: 0, done_bits });
        }
        self.commit_ops(ops, t).await?;
        Ok((edge, children_n, offsets_map))
    }
    pub async fn run_nto1<F>(&self, s: &str, fh: Key, _t: i64, mut f: F) -> OptRB
    where
        F: FnMut(Option<&RB>, &RB) -> Result<RB>,
    {
        let canon = self.catalog.keep_map().await?.canon_fn(fh);
        let edge = edge_hash(canon, &[Key::derive(Domain::Group, &[s.as_bytes()])], all_mask());
        let mut prev = Key::derive(Domain::Edge, &[b"__nto1_init__", s.as_bytes()]);
        let (mut state, mut computed) = (None::<RB>, 0usize);
        for sg in &self.catalog.source_groups(s).await? {
            let link =
                Key::derive(Domain::Group, &[&prev.0, &sg.group.0, &sg.del_seq.to_le_bytes(), &canon.0]);
            if let Some(b) = self.read_edge_one(edge, link).await {
                (state, prev) = (Some(b), link);
                continue;
            }
            if let Some(b) = read_group(&self.store, sg.group).await?.first() {
                let live = filter_live_batch(&self.store, b, &sg.del_bitmap).await?;
                if live.num_rows() > 0 {
                    let next = f(state.as_ref(), &live)?;
                    write_edge(&self.store, edge, link, &next).await?;
                    (state, computed) = (Some(next), computed + 1);
                }
            }
            prev = link;
        }
        Ok((edge, state, computed))
    }
    pub async fn run_ntom_by<F>(&self, s: &str, by: &str, fh: Key, _t: i64, mut f: F) -> NtoM
    where
        F: FnMut(&str, &RB) -> Result<RB>,
    {
        let canon = self.catalog.keep_map().await?.canon_fn(fh);
        let edge =
            edge_hash(canon, &[Key::derive(Domain::Group, &[s.as_bytes(), by.as_bytes()])], all_mask());
        let mut live_batches = Vec::new();
        for sg in &self.catalog.source_groups(s).await? {
            for b in read_group(&self.store, sg.group).await? {
                let live = filter_live_batch(&self.store, &b, &sg.del_bitmap).await?;
                live_batches.extend((live.num_rows() > 0).then_some(live));
            }
        }
        let Some(first) = live_batches.first() else { return Ok((edge, BTreeMap::new(), 0)) };
        let all = concat_batches(&first.schema(), &live_batches)?;
        let ci = all.schema().index_of(by).map_err(|_| Error::NotFound(format!("by_col `{by}`")))?;
        let mut parts: BTreeMap<String, Vec<u32>> = BTreeMap::new();
        if let Some(a) = all.column(ci).as_any().downcast_ref::<StringArray>() {
            (0..a.len()).for_each(|i| parts.entry(a.value(i).to_owned()).or_default().push(i as u32));
        } else if let Some(n) = all.column(ci).as_any().downcast_ref::<Int64Array>() {
            (0..n.len()).for_each(|i| parts.entry(n.value(i).to_string()).or_default().push(i as u32));
        } else {
            return Err(Error::Invalid(format!("unsupported by_col type for `{by}`")));
        }
        let (mut outputs, mut computed) = (BTreeMap::new(), 0usize);
        for (pkey, idxs) in parts {
            let pbatch = take_record_batch(&all, &UInt32Array::from(idxs))?;
            let digest = Key::derive(Domain::Group, &[pkey.as_bytes(), &encode_batch(&pbatch)?]);
            if let Some(b) = self.read_edge_one(edge, digest).await {
                outputs.insert(pkey, b);
                continue;
            }
            let out = f(&pkey, &pbatch)?;
            write_edge(&self.store, edge, digest, &out).await?;
            outputs.insert(pkey, out);
            computed += 1;
        }
        Ok((edge, outputs, computed))
    }
    pub async fn gc(&self, o: &Owned, l: &StrSet, t: i64, r: i64, m: Option<i64>, d: bool) -> GcRes {
        execute_fenced_gc(&self.store, &self.catalog, o, l, t, r, m, d).await
    }
    pub async fn gc_live_global(&self, t: i64, r: i64, m: Option<i64>, b: GcBudget, d: bool) -> GcRes {
        const P: [&str; 5] = ["groups", "edges", "epacks", "blobs", "deletions"];
        let (t0, o, st, cat) =
            (std::time::Instant::now(), list_store_owned(&self.store, &P).await?, &self.store, &self.catalog);
        let mut live = cat.all_live_containers_with_store(st).await?;
        let mut rep = execute_fenced_gc_budgeted(st, cat, &o, &live, t, r, m, d, b).await?;
        if d {
            return Ok(rep);
        }
        live.extend(cat.tombstones().await?.into_keys().chain(rep.tombstoned.iter().cloned()));
        let mut rem = b.max_containers.unwrap_or(usize::MAX).saturating_sub(rep.deleted.len());
        let age = r.saturating_add(fg_store::lease::TTL.as_millis() as i64);
        for prefix in P {
            let left = b.max_duration_ms.map(|ms| ms.saturating_sub(t0.elapsed().as_millis() as u64));
            if rem == 0 || left == Some(0) {
                break;
            }
            let swept = sweep_orphans(st, prefix, &live, rem, age, t, left).await?;
            rem = rem.saturating_sub(swept.len());
            rep.deleted.extend(swept);
        }
        Ok(rep)
    }
    pub async fn pin_run(&self, run_id: &str, pinned: bool, now: i64) -> Result<()> {
        let err = || Error::NotFound(format!("run {run_id}"));
        let (snapshot_inline, snapshot_path, _) = self.catalog.run_snapshot(run_id).await?.ok_or_else(err)?;
        let project = self.lookup_run_project(run_id).await;
        let op =
            CommitOp::RecordRun { run_id: run_id.into(), project, snapshot_inline, snapshot_path, pinned };
        self.commit_ops(vec![op], now).await
    }
    pub async fn compact_source(&self, src: &str, live_edges: &[Key], now: i64) -> Result<Vec<Key>> {
        let (mut sized, mut out) = (Vec::new(), Vec::new());
        for sg in &self.catalog.source_groups(src).await? {
            let bs = read_group(&self.store, sg.group).await?;
            let rows: usize = bs.iter().map(RB::num_rows).sum();
            let bytes: usize = bs.iter().map(|b| encode_batch(b).map_or(0, |v| v.len())).sum();
            let ratio = if rows == 0 { 0.0 } else { sg.del_bitmap.count() as f64 / rows as f64 };
            sized.push((sg.seq, bytes, ratio));
        }
        for seqs in plan_size_tiered_compaction(&sized) {
            out.push(compact_source_groups(&self.store, &self.catalog, src, &seqs, live_edges, now).await?);
        }
        Ok(out)
    }
    pub async fn compact_lsm<F>(&self, m: &str, l: u8, mb: usize, t: i64, f: F) -> Fences
    where
        F: FnMut(&str, u32, u32) -> Option<Vec<u8>>,
    {
        let tomb: StrSet = self.catalog.tombstones().await?.into_keys().collect();
        let fs = compact_lsm_runs(&self.store, &self.catalog, m, l, mb, &tomb, t, f).await?;
        let mut gd = self.c.fences.lock().unwrap();
        fs.iter().for_each(|f| _ = gd.insert(f.run_ref.clone(), f.clone()));
        Ok(fs)
    }
    pub async fn propagate_1ton_deletes(&self, e: Key, g: Key, o: OptOff<'_>, d: &[u32]) -> Result<Vec<u32>> {
        match o {
            Some(o) => Ok(propagate_parent_deletions(o, d)),
            None => Ok(propagate_parent_deletions(&read_child_offsets(&self.store, e, g).await?, d)),
        }
    }
    pub async fn run_1to1_global_dedup<F>(&self, s: &str, c: usize, o: &str, k: Key, t: i64, mut f: F) -> KeyN
    where
        F: FnMut(&str) -> String,
    {
        let (canon, mut computed, mut new_entries) = (self.catalog.keep_map().await?.canon_fn(k), 0, vec![]);
        let (map_id, runs) = (canon.to_string(), self.map_runs(&canon.to_string()).await?);
        let fences = self.load_fences(&runs).await;
        let edge = edge_hash(canon, &[Key::derive(Domain::Group, &[s.as_bytes()])], all_mask());
        for sg in &self.catalog.source_groups(s).await? {
            let Some(b) = read_group(&self.store, sg.group).await?.into_iter().next() else { continue };
            let strs = utf8_col(&b, c)?;
            let keys: Vec<_> =
                (0..strs.len()).map(|i| Key::derive(Domain::Cell, &[strs.value(i).as_bytes()])).collect();
            let hits = probe_lsm_batch(&self.store, &runs, &fences, &keys).await?;
            let mut outputs = Vec::with_capacity(strs.len());
            for (i, &k) in keys.iter().enumerate() {
                if let Some(IndexValue::Inline(bs)) = hits.get(&k) {
                    outputs.push(String::from_utf8(bs.clone()).unwrap_or_default());
                } else {
                    let val = f(strs.value(i));
                    computed += 1;
                    if val.len() <= INDEX_INLINE_MAX {
                        new_entries.push((k, IndexValue::Inline(val.as_bytes().to_vec())));
                    }
                    outputs.push(val);
                }
            }
            write_edge(&self.store, edge, sg.group, &utf8_batch(o, outputs)?).await?;
        }
        self.commit_ops(self.flush_lsm(map_id, s, t, new_entries).await?.into_iter().collect(), t).await?;
        Ok((edge, computed))
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn run_1to1_python(&self, s: &str, py: &Path, sym: &str, ci: usize, oc: &str, t: i64) -> KeyN {
        let (fh, _) = fg_lane::op_key_for_path(py, sym).ok_or_else(|| Error::Plan(format!("op {sym}")))?;
        let (py, sym, out_name) = (py.display().to_string(), sym.to_owned(), oc.to_owned());
        self.run_1to1(s, fh, t, move |b| {
            let strs = utf8_col(b, ci)?;
            let vals: Vec<_> = (0..strs.len()).map(|i| strs.value(i)).collect();
            let (mut cmd, p) = (Command::new("python3"), Stdio::piped);
            let mut ch = cmd
                .args(["-c", PY_RUNNER, &py, &sym])
                .stdin(p())
                .stdout(p())
                .stderr(p())
                .spawn()
                .map_err(err_f)?;
            let json = serde_json::to_string(&vals).map_err(err_f)?;
            ch.stdin.as_mut().unwrap().write_all(json.as_bytes()).map_err(err_f)?;
            let out = ch.wait_with_output().map_err(err_f)?;
            if !out.status.success() {
                return Err(Error::Failed(String::from_utf8_lossy(&out.stderr).into_owned()));
            }
            utf8_batch(&out_name, serde_json::from_slice(&out.stdout).map_err(err_f)?)
        })
        .await
    }
    pub async fn store_heavy_blobs(&self, blobs: &[&[u8]]) -> Result<Vec<StoredBlob>> {
        let pid = u64::from_le_bytes(Key::derive(Domain::Cell, blobs).0[..8].try_into().unwrap()).max(1);
        let (mut w, mut out) = (BlobPackWriter::new(pid), Vec::with_capacity(blobs.len()));
        for &b in blobs {
            out.push(w.add(&self.store, b.to_vec().into()).await?);
        }
        let _ = if !w.is_empty() { Some(w.finish(&self.store).await?) } else { None };
        Ok(out)
    }
    pub async fn read_heavy_blob(&self, desc: &BlobDesc) -> Result<Vec<u8>> {
        Ok(read_heavy_blob(&self.store, *desc, &BTreeMap::new(), Some(&self.catalog)).await?.to_vec())
    }
}
