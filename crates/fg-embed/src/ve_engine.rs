//! End-to-end Value-Edge runtime engine wiring `fg-model`, `fg-logic`, `fg-store`, and `fg-lane`.
use arrow_array::{Array, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_select::{concat::concat_batches, take::take_record_batch};
use fg_lane::tvar::{TableSeed, TvarBindings};
use fg_logic::value_edge::*;
use fg_model::{Error, Result, edge::*, ids::Domain, ids::Key};
use fg_store::{objstore::Store, ve_commit::*, ve_index::*, ve_sql::*, ve_store::*};
use std::{collections::BTreeMap, collections::BTreeSet, path::Path, sync::Arc, sync::Mutex, time::Instant};
pub(crate) type PartialEntry = (usize, EdgeFailureBitmap, Option<RecordBatch>);
pub(crate) type SgPlanRow = (Key, Vec<Key>, DoneBits);
type SgPlan = (Key, Key, Vec<SourceGroup>, Vec<SgPlanRow>);
type RB = RecordBatch;
type GStat = (Key, GroupStats);
type EdgeMap = BTreeMap<String, Key>;
type Dels = Vec<(u64, Vec<u32>)>;
type Ops = Vec<CommitOp>;
type Idx = Vec<(Key, IndexValue)>;
type Ctx<'a> = (&'a str, u64, i64);
type Bindings = Vec<VeGroupBinding>;
type BatchFn<'a> = &'a mut dyn FnMut(&RB) -> Result<RB>;
type Ov = Option<CacheMode>;
type OptRB<'a> = Option<&'a RB>;
type ModeRes = Result<(FnIndexMode, u8)>;
type RBs = Result<Vec<RB>>;
type SCols = Vec<String>;
type ScRef = SchemaRef;
type KeyN = Result<(Key, usize)>;
#[derive(Default)]
pub(crate) struct VeCache {
    pub epacks: Mutex<BTreeMap<(Key, Key), String>>,
    pub streaks: Mutex<BTreeMap<Key, u8>>,
    pub partial: Mutex<BTreeMap<(Key, Key), PartialEntry>>,
    pub schemas: Mutex<BTreeMap<String, (SchemaRef, SCols)>>,
    pub fences: Mutex<BTreeMap<String, RootFence>>,
    pub projects: Mutex<BTreeMap<String, String>>,
}
/// Self-contained Value-Edge execution engine over an object `Store` + `VeCatalog`.
#[derive(Clone)]
pub struct VeEngine {
    pub store: Store,
    pub catalog: VeCatalog,
    pub(crate) c: Arc<VeCache>,
}
pub(crate) fn supergroup_key(src: &str, slot: usize, ch: &[Key]) -> Key {
    let tail = || Key::derive(Domain::Supergroup, &[src.as_bytes(), &(slot as u64).to_le_bytes()]);
    if ch.len() == SUPERGROUP_SIZE { supergroup_hash(ch) } else { tail() }
}
pub(crate) fn base_col_stats_edge(src: &str, col: &str) -> Key {
    Key::derive(Domain::Edge, &[b"__base_stats__", src.as_bytes(), col.as_bytes()])
}
pub(crate) fn extract_id_col(b: &RB) -> Option<SCols> {
    let idx = b.schema().index_of("_id").or_else(|_| b.schema().index_of("id")).ok()?;
    let arr = b.column(idx).as_any().downcast_ref::<StringArray>()?;
    Some((0..arr.len()).map(|i| arr.value(i).to_owned()).collect())
}
pub(crate) fn row_input_key(b: &RB, row: usize) -> Result<Key> {
    if let Some(a) = b.column(0).as_any().downcast_ref::<StringArray>() {
        return Ok(Key::derive(Domain::Cell, &[a.value(row).as_bytes()]));
    }
    Ok(Key::derive(Domain::Cell, &[&encode_batch(&b.slice(row, 1))?]))
}
fn lsm_tail(e: Idx) -> Result<Vec<u8>> {
    if e.is_empty() { Ok(vec![]) } else { encode_lsm_run(&LsmRun::build(0, e)) }
}
impl VeEngine {
    pub fn new(store: Store, catalog: VeCatalog) -> Self {
        Self { store, catalog, c: Arc::default() }
    }
    pub async fn open(uri_in: &str) -> Result<Self> {
        let (uri, base) = if uri_in.contains("://") {
            (uri_in.to_owned(), uri_in.strip_prefix("file://").unwrap_or(uri_in).to_owned())
        } else {
            let _ = std::fs::create_dir_all(uri_in);
            let s = std::fs::canonicalize(uri_in).unwrap_or_else(|_| uri_in.into()).display().to_string();
            (format!("file://{s}"), s)
        };
        let (store, dir) = (Store::connect(&uri, &[])?, Path::new(&base).join("_catalog"));
        let _ = std::fs::create_dir_all(&dir);
        let cat = VeCatalog::open(&dir.join("ve_catalog.sqlite").display().to_string()).await?;
        cat.takeover_and_replay(&store, "cli", 0).await?;
        Ok(Self::new(store, cat))
    }
    pub(crate) async fn commit_ops(&self, ops: Ops, now: i64) -> Result<()> {
        if !ops.is_empty() {
            self.catalog.commit(&self.store, ops, now).await?;
        }
        Ok(())
    }
    pub(crate) async fn map_runs(&self, map_id: &str) -> Result<SCols> {
        Ok(self.catalog.key_map_runs(map_id).await?.into_iter().map(|(_, r)| r).collect())
    }
    pub(crate) async fn load_fences(&self, runs: &[String]) -> BTreeMap<String, RootFence> {
        let mut map = self.c.fences.lock().unwrap().clone();
        for r in runs.iter().filter(|r| !map.contains_key(*r)).cloned().collect::<Vec<_>>() {
            if let Ok(Some(run)) = read_lsm_run(&self.store, &r).await {
                let f = run.root_fence(r.clone());
                self.c.fences.lock().unwrap().insert(r.clone(), f.clone());
                map.insert(r, f);
            }
        }
        map
    }
    pub(crate) async fn flush_lsm(&self, map: String, s: &str, t: i64, v: Idx) -> Result<Option<CommitOp>> {
        if v.is_empty() {
            return Ok(None);
        }
        let run_ref = format!("index/{map}/l0_{s}_{t}.lsm");
        let f = write_lsm_run(&self.store, &run_ref, &LsmRun::build(0, v)).await?;
        self.c.fences.lock().unwrap().insert(run_ref.clone(), f);
        Ok(Some(CommitOp::RegisterKeyMapRun { map_id: map, level: 0, run_ref }))
    }
    async fn sg_stats(&self, sg: Key, edge: Key) -> BTreeMap<Key, GroupStats> {
        let v = read_supergroup_stats(&self.store, sg, edge).await.unwrap_or_default();
        v.into_iter().map(|s| (s.group, s)).collect()
    }
    async fn save_stats(&self, sg: Key, edge: Key, ch: &[Key], m: &BTreeMap<Key, GroupStats>) -> Result<()> {
        let ord: Vec<_> = ch.iter().filter_map(|g| m.get(g).cloned()).collect();
        if !ord.is_empty() {
            write_supergroup_stats(&self.store, sg, edge, &ord).await?;
        }
        Ok(())
    }
    pub(crate) async fn load_supergroup_plan(&self, src: &str, fn_h: Key) -> Result<SgPlan> {
        let (canon, mask) = (self.catalog.keep_map().await?.canon_fn(fn_h), all_mask());
        let groups = self.catalog.source_groups(src).await?;
        if groups.is_empty() {
            return Ok((canon, edge_hash(canon, &[], mask), groups, Vec::new()));
        }
        let edge = edge_hash(canon, &[Key::derive(Domain::Group, &[src.as_bytes()])], mask);
        let gk: Vec<Key> = groups.iter().map(|g| g.group).collect();
        let mk = |(s, c): (usize, &[Key])| (supergroup_key(src, s, c), c.to_vec());
        let sg_ch: Vec<_> = gk.chunks(SUPERGROUP_SIZE).enumerate().map(mk).collect();
        let keys: Vec<_> = sg_ch.iter().map(|(sg, _)| (*sg, canon, mask, 0u64)).collect();
        let done = self.catalog.supergroup_done_batch(&keys).await?;
        Ok((canon, edge, groups, sg_ch.into_iter().zip(done).map(|((sg, c), db)| (sg, c, db)).collect()))
    }
    async fn commit_chunks(&self, (s, mut q, t): Ctx<'_>, mut o: Ops, b: OptRB<'_>) -> Result<Option<GStat>> {
        let (mut first, mut id_w, mut new_st) = (None, vec![], BTreeMap::<_, BTreeMap<_, _>>::new());
        for sub in b.into_iter().flat_map(|b| split_byte_bounded(b, TARGET_GROUP_BYTES, MAX_GROUP_ROWS)) {
            let ids = extract_id_col(&sub);
            let es = ids.iter().flatten().enumerate().map(|(r, id)| (id_key(id), encode_id_loc(q, r as u32)));
            let (g, st, _, _) = write_group_with_tail(&self.store, &sub, &lsm_tail(es.collect())?).await?;
            first.get_or_insert((g, st));
            for (c, cs) in compute_all_group_stats(g, &sub) {
                new_st.entry(c).or_default().insert(g, cs);
            }
            o.push(CommitOp::AppendSource { source_id: s.to_owned(), seq: q, group: g });
            id_w.extend(ids.map(|v| (q, v)));
            q += 1;
        }
        self.commit_ops(o, t).await?;
        for (seq, ids) in id_w {
            let r: Vec<&str> = ids.iter().map(String::as_str).collect();
            let f = write_id_lsm(&self.store, &self.catalog, s, seq, &r, t).await?;
            self.c.fences.lock().unwrap().insert(f.run_ref.clone(), f);
        }
        if new_st.is_empty() {
            return Ok(first);
        }
        let gk: Vec<Key> = self.catalog.source_groups(s).await?.iter().map(|g| g.group).collect();
        for (col, cst) in &new_st {
            let edge = base_col_stats_edge(s, col);
            for (slot, ch) in gk.chunks(SUPERGROUP_SIZE).enumerate() {
                let Some(_) = ch.iter().find(|k| cst.contains_key(k)) else { continue };
                let sg = supergroup_key(s, slot, ch);
                let mut by_g = self.sg_stats(sg, edge).await;
                by_g.extend(ch.iter().filter_map(|g| cst.get(g).map(|st| (*g, st.clone()))));
                self.save_stats(sg, edge, ch, &by_g).await?;
            }
        }
        Ok(first)
    }
    pub async fn append_from_tvar(&self, tv: &TvarBindings, v: &str, b: &RB, t: i64) -> Result<GStat> {
        let src = match tv.tables.get(v) {
            Some(TableSeed::Store(id)) => id.as_str(),
            Some(_) => return Err(Error::Invalid(format!("cannot append to read-only source `{v}`"))),
            None => return Err(Error::Invalid(format!("cannot append to `{v}`: not from_store(...)"))),
        };
        let next = self.catalog.source_groups(src).await?.last().map_or(1, |g| g.seq + 1);
        let msg = || Error::Invalid(format!("cannot append empty batch to `{v}`"));
        self.commit_chunks((src, next, t), vec![], Some(b)).await?.ok_or_else(msg)
    }
    async fn probe_id_hits(&self, src: &str, ids: &[&str]) -> Result<BTreeMap<String, (u64, u32)>> {
        let runs = self.map_runs(&format!("_id/{src}")).await?;
        probe_id_lsm(&self.store, &self.catalog, src, &self.load_fences(&runs).await, ids).await
    }
    pub async fn upsert_source(&self, src: &str, d: Dels, b: OptRB<'_>, t: i64) -> Result<Option<Key>> {
        let existing = self.catalog.source_groups(src).await?;
        let (mut by_seq, mut ops) = (BTreeMap::<u64, Vec<u32>>::new(), Vec::new());
        d.into_iter().for_each(|(s, o)| by_seq.entry(s).or_default().extend(o));
        if let Some(ids) = b.and_then(extract_id_col) {
            let r: Vec<&str> = ids.iter().map(String::as_str).collect();
            for &(s, w) in self.probe_id_hits(src, &r).await?.values() {
                by_seq.entry(s).or_default().push(w);
            }
        }
        for (seq, mut added_offsets) in by_seq {
            added_offsets.sort_unstable();
            added_offsets.dedup();
            let err = || Error::NotFound(format!("source {src} group seq {seq}"));
            let del_seq = existing.iter().find(|g| g.seq == seq).ok_or_else(err)?.del_seq + 1;
            let source_id = src.to_owned();
            ops.push(CommitOp::DeleteRows { source_id, seq, del_seq, added_offsets, spilled_hash: None });
        }
        let next = existing.last().map_or(1, |g| g.seq + 1);
        Ok(self.commit_chunks((src, next, t), ops, b).await?.map(|(k, _)| k))
    }
    pub async fn delete_source(&self, src: &str, ids: &[&str], now: i64) -> Result<usize> {
        let (hits, mut m) = (self.probe_id_hits(src, ids).await?, BTreeMap::<u64, Vec<u32>>::new());
        hits.values().for_each(|&(s, r)| m.entry(s).or_default().push(r));
        self.upsert_source(src, m.into_iter().collect(), None, now).await?;
        Ok(hits.len())
    }
    pub async fn update_fn_index_mode(&self, f: Key, us: u64, n: u64, ov: Ov, t: i64) -> ModeRes {
        let cur = self.catalog.fn_index_mode(f).await?.unwrap_or(FnIndexMode::GroupOnly);
        let streak = self.c.streaks.lock().unwrap().get(&f).copied().unwrap_or(0);
        let is_rem = self.store.local_packs().is_none();
        let (next, ns) = decide_index_mode_hysteresis(cur, streak, us, n, is_rem, ov);
        self.c.streaks.lock().unwrap().insert(f, ns);
        if next != cur {
            self.commit_ops(vec![CommitOp::SetFnIndexMode { canon_fn: f, mode: next }], t).await?;
        }
        Ok((next, ns))
    }
    pub async fn run_1to1<F: FnMut(&RB) -> Result<RB>>(&self, src: &str, fh: Key, t: i64, mut f: F) -> KeyN {
        let (canon_fn, edge, _, plan) = self.load_supergroup_plan(src, fh).await?;
        let (mask, map_id) = (all_mask(), canon_fn.to_string());
        let mut mode = self.catalog.fn_index_mode(canon_fn).await?.unwrap_or(FnIndexMode::GroupOnly);
        let (runs, mut computed, mut ops, mut new_idx) = (self.map_runs(&map_id).await?, 0, vec![], vec![]);
        let (mut epack, mut ep_groups) = (EpackBuilder::default(), Vec::new());
        for (supergroup, ch, mut done_bits) in plan {
            let SupergroupPlan::RunGroups(missing) = plan_supergroup(&ch, done_bits) else { continue };
            let mut sg_st = self.sg_stats(supergroup, edge).await;
            for (idx, g) in missing {
                done_bits.set(idx);
                let Some(b) = read_group(&self.store, g).await?.into_iter().next() else { continue };
                let t0 = Instant::now();
                let (out, n) = self.probe(&b, mode, &runs, &mut f).await?;
                computed += n;
                if n > 0 {
                    let us = t0.elapsed().as_micros() as u64 / n as u64;
                    mode = self.update_fn_index_mode(canon_fn, us, n as u64, None, t).await?.0;
                }
                sg_st.insert(g, compute_group_stats(g, &out, 0));
                let raw = encode_batch(&out)?;
                if EpackBuilder::should_pack(raw.len()) && mode != FnIndexMode::ValueIndexed {
                    epack.add(edge, g, &raw);
                    ep_groups.push((supergroup, g));
                } else {
                    let (ef, mut g_idx) = (edge_path(edge, g), Vec::new());
                    for r in 0..if mode == FnIndexMode::ValueIndexed { b.num_rows() } else { 0 } {
                        let v = IndexValue::EdgeRef { edge_file: ef.clone(), row: r as u32, count: 1 };
                        g_idx.push((row_input_key(&b, r)?, v));
                    }
                    write_edge_with_tail(&self.store, edge, g, &out, &lsm_tail(g_idx.clone())?).await?;
                    new_idx.extend(g_idx);
                }
            }
            self.save_stats(supergroup, edge, &ch, &sg_st).await?;
            ops.push(CommitOp::SetSupergroupDone { supergroup, canon_fn, mask, del_seq: 0, done_bits });
        }
        if !epack.is_empty() {
            let ep = epack.finish(&self.store, self.catalog.last_commit_seq().await? + 1).await?;
            let (mut seen, mut gd) = (BTreeSet::new(), self.c.epacks.lock().unwrap());
            for (sg, g) in ep_groups {
                gd.insert((edge, g), ep.clone());
                let op = || CommitOp::SetSupergroupEpack { supergroup: sg, edge, epack_ref: ep.clone() };
                ops.extend(seen.insert(sg).then(op));
            }
        }
        ops.extend(self.flush_lsm(map_id, src, t, new_idx).await?);
        self.commit_ops(ops, t).await?;
        Ok((edge, computed))
    }
    async fn probe(&self, b: &RB, m: FnIndexMode, r: &[String], f: BatchFn<'_>) -> Result<(RB, usize)> {
        if m != FnIndexMode::ValueIndexed || r.is_empty() || b.num_rows() == 0 {
            return f(b).map(|o| (o.clone(), o.num_rows()));
        }
        let keys: Vec<Key> = (0..b.num_rows()).map(|i| row_input_key(b, i)).collect::<Result<_>>()?;
        let hits = probe_lsm_batch(&self.store, r, &self.load_fences(r).await, &keys).await?;
        let (mut res, mut miss) = (vec![None; b.num_rows()], Vec::new());
        for (i, k) in keys.iter().enumerate() {
            if let Some(v) = hits.get(k) {
                res[i] = resolve_edge_ref(&self.store, v).await?;
            }
            if res[i].is_none() {
                miss.push(i as u32);
            }
        }
        let n = miss.len();
        if n == b.num_rows() {
            return Ok((f(b)?, n));
        } else if n > 0 {
            let sub = f(&take_record_batch(b, &UInt32Array::from(miss.clone()))?)?;
            miss.iter().enumerate().for_each(|(p, &o)| res[o as usize] = Some(sub.slice(p, 1)));
        }
        let parts: Vec<_> = res.into_iter().flatten().collect();
        Ok((concat_batches(&parts[0].schema(), &parts)?, n))
    }
    pub async fn keep_fn(&self, new_fn: Key, old_fn: Key, now_ms: i64) -> Result<()> {
        self.commit_ops(vec![CommitOp::SetFnKeep { new_fn, old_fn }], now_ms).await
    }
    pub(crate) async fn build_group_bindings(&self, s: &str, b: &[String], e: &EdgeMap) -> Result<Bindings> {
        let groups = self.catalog.source_groups(s).await?;
        let gk: Vec<Key> = groups.iter().map(|g| g.group).collect();
        let (mut base_st, mut edge_st) = (BTreeMap::new(), BTreeMap::new());
        let mut ep = self.c.epacks.lock().unwrap().clone();
        for (slot, ch) in gk.chunks(SUPERGROUP_SIZE).enumerate() {
            let sg = supergroup_key(s, slot, ch);
            for c in b {
                let st = self.sg_stats(sg, base_col_stats_edge(s, c)).await;
                base_st.extend(st.into_iter().map(|(g, s)| ((c.clone(), g), s)));
            }
            let cat_ep = self.catalog.supergroup_epacks(&sg.to_string()).await?;
            for (c, &ek) in e {
                edge_st.extend(self.sg_stats(sg, ek).await.into_iter().map(|(g, st)| ((c.clone(), g), st)));
                if let Some(r) = cat_ep.get(&ek.to_string()) {
                    ch.iter().for_each(|&g| _ = ep.entry((ek, g)).or_insert_with(|| r.clone()));
                }
            }
        }
        let mut out = Vec::with_capacity(groups.len());
        for sg in groups {
            let (group, del_bitmap, mut stats, mut edge_overrides) =
                (sg.group, sg.del_bitmap, BTreeMap::new(), BTreeMap::new());
            for c in b {
                stats.extend(base_st.get(&(c.clone(), group)).map(|s| (c.clone(), s.clone())));
            }
            for (c, &edge) in e {
                stats.extend(edge_st.get(&(c.clone(), group)).map(|st| (c.clone(), st.clone())));
                let mk = |r: &String| EdgeSource::Epack { epack_ref: r.clone(), edge };
                edge_overrides
                    .insert(c.clone(), ep.get(&(edge, group)).map_or(EdgeSource::EdgeFile(edge), mk));
            }
            out.push(VeGroupBinding { group, del_bitmap, mask_bits: None, stats, edge_overrides });
        }
        Ok(out)
    }
    pub async fn query_source_sql(&self, t: &str, s: &str, sc: ScRef, bc: SCols, e: EdgeMap, q: &str) -> RBs {
        self.c.schemas.lock().unwrap().insert(t.to_owned(), (sc.clone(), bc.clone()));
        let groups = self.build_group_bindings(s, &bc, &e).await?;
        let spec = VeTableSpec { schema: sc, base_cols: bc, groups };
        query_ve_sql(&self.store, &BTreeMap::from([(t.to_owned(), spec)]), q).await
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn snapshot_run(
        &self,
        id: &str,
        p: &str,
        t: &str,
        s: &str,
        b: &[String],
        e: &EdgeMap,
        pin: bool,
        now: i64,
    ) -> Result<()> {
        let snap: VeRunSnapshot = BTreeMap::from([(t.to_owned(), self.build_group_bindings(s, b, e).await?)]);
        let raw = serde_json::to_vec(&snap).map_err(|e| Error::Failed(e.to_string()))?;
        self.c.projects.lock().unwrap().insert(id.to_owned(), p.to_owned());
        record_run_snapshot(&self.store, &self.catalog, id, p, raw, pin, now).await
    }
    pub async fn query_sql_at_version(&self, run_id: &str, sql: &str) -> RBs {
        let raw = load_run_snapshot(&self.store, &self.catalog, run_id).await?;
        let snap: VeRunSnapshot = serde_json::from_slice(&raw.ok_or_else(|| Error::NotFound(run_id.into()))?)
            .map_err(|e| Error::Corrupt(e.to_string()))?;
        let (cached, mut tables) = (self.c.schemas.lock().unwrap().clone(), VeTables::new());
        for (tbl, b) in &snap {
            if let Some((schema, base_cols)) = cached.get(tbl).cloned() {
                tables.insert(tbl.clone(), VeTableSpec { schema, base_cols, groups: vec![] });
                continue;
            }
            let first = b.first().ok_or_else(|| Error::NotFound(format!("empty snapshot {tbl}")))?;
            let (mut fds, mut base_cols, g) = (Vec::<Field>::new(), Vec::new(), first.group);
            if let Some(rb) = read_group(&self.store, g).await?.first() {
                base_cols.extend(rb.schema().fields().iter().map(|f| f.name().clone()));
                fds.extend(rb.schema().fields().iter().map(|f| f.as_ref().clone()));
            }
            let st = &self.store;
            for (col, src) in &first.edge_overrides {
                let bs = match src {
                    EdgeSource::EdgeFile(e) => read_edge(st, *e, g).await?,
                    EdgeSource::Epack { epack_ref: r, edge: e } => read_epack_edge(st, r, *e, g).await?,
                };
                if let Some(sc) = bs.first().map(RB::schema) {
                    fds.push(sc.field(sc.index_of(col).unwrap_or(0)).clone().with_name(col));
                }
            }
            let schema = Arc::new(Schema::new(fds));
            tables.insert(tbl.clone(), VeTableSpec { schema, base_cols, groups: vec![] });
        }
        let has = sql.to_ascii_uppercase().contains("FOR VERSION AS OF");
        let ver = if has { sql.to_owned() } else { format!("{sql} FOR VERSION AS OF '{run_id}'") };
        query_ve_sql_at_version(&self.store, &self.catalog, &tables, &ver).await
    }
}
#[cfg(test)]
#[path = "tests/ve_engine.rs"]
mod tests;
