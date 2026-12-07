//! Value-Edge compute shape drivers (`1->1` partial-failure folding, global dedup, Python op,
//! `1->N`, `N->1`, partitioned `N->M`), compaction, and global fenced GC on `VeEngine`.

use crate::ve_engine::VeEngine;
use arrow_array::{Array, BooleanArray, Int64Array, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::{concat::concat_batches, filter::filter_record_batch, take::take_record_batch};
use fg_logic::value_edge::*;
use fg_model::{Error, Result, edge::*, ids::Domain, ids::Key};
use fg_store::{objstore::Store, ve_compact::compact_source_groups, ve_index::*, ve_sql::*, ve_store::*};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

type RB = RecordBatch;
type Owned = [(String, i64)];
type StrSet = BTreeSet<String>;
type GcRes = Result<GcReport>;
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
    pub bitmap: EdgeFailureBitmap,
}

fn err_f(e: impl std::fmt::Display) -> Error {
    Error::Failed(e.to_string())
}
fn utf8_col(b: &RB, i: usize) -> Result<&StringArray> {
    b.column(i)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| Error::Invalid("expected Utf8 column".into()))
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
    let offs = deleted_offsets(store, del).await?;
    if offs.is_empty() {
        return Ok(b.clone());
    }
    let del_set: BTreeSet<u32> = offs.into_iter().collect();
    let keep: Vec<bool> = (0..b.num_rows()).map(|i| !del_set.contains(&(i as u32))).collect();
    Ok(filter_record_batch(b, &BooleanArray::from(keep))?)
}
fn collect_owned(root: &Path, dir: &Path, out: &mut Vec<(String, i64)>) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    for e in entries.flatten() {
        let p = e.path();
        if p.is_dir() {
            collect_owned(root, &p, out);
        } else if p.is_file()
            && let Ok(rel) = p.strip_prefix(root)
        {
            let m = e.metadata().ok().and_then(|m| m.modified().ok());
            let mt = m.and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map_or(0, |d| d.as_millis() as i64);
            out.push((rel.to_string_lossy().replace('\\', "/"), mt));
        }
    }
}

impl VeEngine {
    async fn read_edge_one(&self, edge: Key, g: Key) -> Option<RB> {
        read_edge(&self.store, edge, g).await.ok()?.into_iter().next()
    }
    pub async fn run_1to1_partial<F: FnMut(&RB) -> Result<(RB, EdgeFailureBitmap)>>(
        &self,
        src: &str,
        fn_h: Key,
        now: i64,
        mut f: F,
    ) -> Result<PartialRunResult> {
        let (canon_fn, edge, _, plan) = self.load_supergroup_plan(src, fn_h).await?;
        let (mut computed_rows, mut failed_rows, mut folded) = (0usize, 0usize, false);
        let (mut bitmap, mut ops, mask) = (EdgeFailureBitmap::default(), Vec::new(), all_mask());
        for (supergroup, ch, mut done_bits) in plan {
            let SupergroupPlan::RunGroups(missing) = plan_supergroup(&ch, done_bits) else { continue };
            let mut changed = false;
            for (idx, g) in missing {
                let Some(batch) = read_group(&self.store, g).await?.into_iter().next() else { continue };
                let (out, bm) = f(&batch)?;
                let bm = EdgeFailureBitmap::from_bytes(&bm.to_bytes())?;
                computed_rows += out.num_rows();
                failed_rows += bm.failed_count();
                bitmap = bm.clone();
                if bm.failed_count() == 0 {
                    write_edge(&self.store, edge, g, &out).await?;
                    self.partial_runs.lock().unwrap().remove(&(edge, g));
                    done_bits.set(idx);
                    changed = true;
                } else {
                    let fold = {
                        let mut guard = self.partial_runs.lock().unwrap();
                        let e = guard
                            .entry((edge, g))
                            .or_insert_with(|| (0, EdgeFailureBitmap::new(batch.num_rows()), None));
                        (e.0, e.1, e.2) = (e.0 + 1, bm, Some(out.clone()));
                        let fl = needs_partial_failure_fold(e.0);
                        if fl {
                            e.0 = 1;
                        }
                        fl
                    };
                    if fold {
                        write_edge(&self.store, edge, g, &out).await?;
                        folded = true;
                    }
                }
            }
            if changed {
                ops.push(CommitOp::SetSupergroupDone { supergroup, canon_fn, mask, del_seq: 0, done_bits });
            }
        }
        self.commit_ops(ops, now).await?;
        Ok(PartialRunResult { edge, computed_rows, failed_rows, folded, bitmap })
    }
    pub async fn run_1ton<F: FnMut(&RB) -> Result<(RB, Vec<u32>)>>(
        &self,
        src: &str,
        out_src: &str,
        fn_h: Key,
        now: i64,
        mut expand: F,
    ) -> Result<(Key, usize, BTreeMap<u64, ChildEndOffsets>)> {
        let (canon_fn, edge, groups, plan) = self.load_supergroup_plan(src, fn_h).await?;
        let mask = all_mask();
        let mut next_seq = self.catalog.source_groups(out_src).await?.last().map_or(1, |g| g.seq + 1);
        let (mut children_n, mut offsets_map, mut ops) = (0usize, BTreeMap::new(), Vec::new());
        for (slot, (supergroup, ch, mut done_bits)) in plan.into_iter().enumerate() {
            let SupergroupPlan::RunGroups(missing) = plan_supergroup(&ch, done_bits) else { continue };
            for (idx, g) in missing {
                let parent = &groups[slot * SUPERGROUP_SIZE + idx];
                if let Some(batch) = read_group(&self.store, g).await?.first() {
                    let (children, counts) = expand(batch)?;
                    let offsets = ChildEndOffsets::from_counts(&counts);
                    children_n += children.num_rows();
                    write_edge(&self.store, edge, g, &children).await?;
                    let (group, _) = write_group(&self.store, &children).await?;
                    let (seq, source_id) = (next_seq, out_src.to_owned());
                    next_seq += 1;
                    ops.push(CommitOp::AppendSource { source_id: source_id.clone(), seq, group });
                    let dels = deleted_offsets(&self.store, &parent.del_bitmap).await?;
                    let added_offsets = propagate_parent_deletions(&offsets, &dels);
                    if !added_offsets.is_empty() {
                        ops.push(CommitOp::DeleteRows {
                            source_id,
                            seq,
                            del_seq: 1,
                            added_offsets,
                            spilled_hash: None,
                        });
                    }
                    offsets_map.insert(parent.seq, offsets);
                }
                done_bits.set(idx);
            }
            ops.push(CommitOp::SetSupergroupDone { supergroup, canon_fn, mask, del_seq: 0, done_bits });
        }
        self.commit_ops(ops, now).await?;
        Ok((edge, children_n, offsets_map))
    }
    pub async fn run_nto1<F: FnMut(Option<&RB>, &RB) -> Result<RB>>(
        &self,
        src: &str,
        fh: Key,
        _t: i64,
        mut f: F,
    ) -> Result<(Key, Option<RB>, usize)> {
        let canon = self.catalog.keep_map().await?.canon_fn(fh);
        let edge = edge_hash(canon, &[Key::derive(Domain::Group, &[src.as_bytes()])], all_mask());
        let mut prev = Key::derive(Domain::Edge, &[b"__nto1_init__", src.as_bytes()]);
        let (mut state, mut computed) = (None::<RB>, 0usize);
        for sg in &self.catalog.source_groups(src).await? {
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
    pub async fn run_ntom_by<F: FnMut(&str, &RB) -> Result<RB>>(
        &self,
        src: &str,
        by_col: &str,
        fh: Key,
        _t: i64,
        mut f: F,
    ) -> Result<(Key, BTreeMap<String, RB>, usize)> {
        let canon = self.catalog.keep_map().await?.canon_fn(fh);
        let edge =
            edge_hash(canon, &[Key::derive(Domain::Group, &[src.as_bytes(), by_col.as_bytes()])], all_mask());
        let mut live_batches = Vec::new();
        for sg in &self.catalog.source_groups(src).await? {
            for b in read_group(&self.store, sg.group).await? {
                let live = filter_live_batch(&self.store, &b, &sg.del_bitmap).await?;
                if live.num_rows() > 0 {
                    live_batches.push(live);
                }
            }
        }
        if live_batches.is_empty() {
            return Ok((edge, BTreeMap::new(), 0));
        }
        let all = concat_batches(&live_batches[0].schema(), &live_batches)?;
        let ci = all.schema().index_of(by_col).map_err(|_| Error::NotFound(format!("by_col `{by_col}`")))?;
        let mut parts: BTreeMap<String, Vec<u32>> = BTreeMap::new();
        if let Some(s) = all.column(ci).as_any().downcast_ref::<StringArray>() {
            (0..s.len()).for_each(|i| parts.entry(s.value(i).to_owned()).or_default().push(i as u32));
        } else if let Some(n) = all.column(ci).as_any().downcast_ref::<Int64Array>() {
            (0..n.len()).for_each(|i| parts.entry(n.value(i).to_string()).or_default().push(i as u32));
        } else {
            return Err(Error::Invalid(format!("unsupported by_col type for `{by_col}`")));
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
        let mut o = Vec::new();
        if let Some(root) = self.store.local_packs().and_then(|p| p.parent().map(PathBuf::from)) {
            P.iter().for_each(|p| collect_owned(&root, &root.join(p), &mut o));
        }
        let (st, cat, live) = (&self.store, &self.catalog, self.catalog.all_live_containers().await?);
        let (mb, mc) = (b.max_bytes, b.max_containers);
        let mut rep = execute_fenced_gc_budgeted(st, cat, &o, &live, t, r, m, d, mb, mc).await?;
        if !d {
            let mut known = live;
            known.extend(cat.tombstones().await?.into_keys());
            known.extend(rep.tombstoned.iter().cloned());
            let mut rem = mc.unwrap_or(usize::MAX).saturating_sub(rep.deleted.len());
            for prefix in P {
                if rem == 0 {
                    break;
                }
                let swept = sweep_orphans(st, prefix, &known, rem, r, t).await?;
                rem = rem.saturating_sub(swept.len());
                rep.deleted.extend(swept);
            }
        }
        Ok(rep)
    }
    pub async fn pin_run(&self, run_id: &str, pinned: bool, now: i64) -> Result<()> {
        let err = || Error::NotFound(format!("run {run_id}"));
        let (si, sp, _) = self.catalog.run_snapshot(run_id).await?.ok_or_else(err)?;
        let op = CommitOp::RecordRun {
            run_id: run_id.into(),
            project: String::new(),
            snapshot_inline: si,
            snapshot_path: sp,
            pinned,
        };
        self.commit_ops(vec![op], now).await
    }
    pub async fn compact_source(&self, src: &str, live_edges: &[Key], now: i64) -> Result<Vec<Key>> {
        let mut sized = Vec::new();
        for sg in &self.catalog.source_groups(src).await? {
            let bs = read_group(&self.store, sg.group).await?;
            let rows: usize = bs.iter().map(RB::num_rows).sum();
            let bytes: usize = bs.iter().map(|b| encode_batch(b).map_or(0, |v| v.len())).sum();
            sized.push((
                sg.seq,
                bytes,
                if rows == 0 { 0.0 } else { sg.del_bitmap.count() as f64 / rows as f64 },
            ));
        }
        let mut out = Vec::new();
        for seqs in plan_size_tiered_compaction(&sized) {
            out.push(compact_source_groups(&self.store, &self.catalog, src, &seqs, live_edges, now).await?);
        }
        Ok(out)
    }
    pub fn propagate_1ton_deletes(&self, offsets: &ChildEndOffsets, deleted: &[u32]) -> Vec<u32> {
        propagate_parent_deletions(offsets, deleted)
    }
    pub async fn run_1to1_global_dedup<F: FnMut(&str) -> String>(
        &self,
        src: &str,
        col_idx: usize,
        out_col: &str,
        fh: Key,
        t: i64,
        mut f: F,
    ) -> Result<(Key, usize)> {
        let canon = self.catalog.keep_map().await?.canon_fn(fh);
        let map_id = canon.to_string();
        let runs: Vec<_> = self.catalog.key_map_runs(&map_id).await?.into_iter().map(|(_, r)| r).collect();
        let edge = edge_hash(canon, &[Key::derive(Domain::Group, &[src.as_bytes()])], all_mask());
        let (mut computed, mut new_entries) = (0usize, Vec::new());
        for sg in &self.catalog.source_groups(src).await? {
            let Some(b) = read_group(&self.store, sg.group).await?.into_iter().next() else { continue };
            let strs = utf8_col(&b, col_idx)?;
            let keys: Vec<_> =
                (0..strs.len()).map(|i| Key::derive(Domain::Cell, &[strs.value(i).as_bytes()])).collect();
            let hits = probe_lsm_batch(&self.store, &runs, &BTreeMap::new(), &keys).await?;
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
            write_edge(&self.store, edge, sg.group, &utf8_batch(out_col, outputs)?).await?;
        }
        if let Some(op) = self.flush_lsm(map_id, src, t, new_entries).await? {
            self.commit_ops(vec![op], t).await?;
        }
        Ok((edge, computed))
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn run_1to1_python(
        &self,
        src: &str,
        py_file: &Path,
        sym: &str,
        in_col: usize,
        out_col: &str,
        t: i64,
    ) -> Result<(Key, usize)> {
        let (fh, _) = fg_lane::op_key_for_path(py_file, sym)
            .ok_or_else(|| Error::Plan(format!("cannot hash python op {sym} in {}", py_file.display())))?;
        let (py, sym, out_name) = (py_file.display().to_string(), sym.to_owned(), out_col.to_owned());
        self.run_1to1(src, fh, t, move |b| {
            let strs = utf8_col(b, in_col)?;
            let payload = serde_json::to_string(&(0..strs.len()).map(|i| strs.value(i)).collect::<Vec<_>>())
                .map_err(err_f)?;
            let mut cmd = Command::new("python3");
            cmd.args(["-c", PY_RUNNER, &py, &sym])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            let mut ch = cmd.spawn().map_err(|e| Error::Failed(format!("spawn python3: {e}")))?;
            ch.stdin.as_mut().unwrap().write_all(payload.as_bytes()).map_err(err_f)?;
            let out = ch.wait_with_output().map_err(err_f)?;
            if !out.status.success() {
                return Err(Error::Failed(String::from_utf8_lossy(&out.stderr).into_owned()));
            }
            utf8_batch(&out_name, serde_json::from_slice(&out.stdout).map_err(err_f)?)
        })
        .await
    }
}
