//! End-to-end Value-Edge runtime engine wiring `fg-model`, `fg-logic`, `fg-store`, and `fg-lane`.

use arrow_array::{Array, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_select::{concat::concat_batches, take::take_record_batch};
use fg_lane::tvar::{TableSeed, TvarBindings};
use fg_logic::value_edge::*;
use fg_model::{Error, Result, edge::*, ids::Domain, ids::Key};
use fg_store::{objstore::Store, ve_commit::*, ve_index::*, ve_sql::*, ve_store::*};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{Arc, Mutex},
    time::Instant,
};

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
type OptRB<'a> = Option<&'a RB>;

/// Self-contained Value-Edge execution engine over an object `Store` + `VeCatalog`.
#[derive(Clone)]
pub struct VeEngine {
    pub store: Store,
    pub catalog: VeCatalog,
    pub(crate) group_epacks: Arc<Mutex<BTreeMap<(Key, Key), String>>>,
    pub(crate) fn_streaks: Arc<Mutex<BTreeMap<Key, u8>>>,
    pub(crate) partial_runs: Arc<Mutex<BTreeMap<(Key, Key), PartialEntry>>>,
    pub(crate) table_schemas: Arc<Mutex<BTreeMap<String, (SchemaRef, Vec<String>)>>>,
}

pub(crate) fn supergroup_key(src: &str, slot: usize, ch: &[Key]) -> Key {
    let tail = || Key::derive(Domain::Supergroup, &[src.as_bytes(), &(slot as u64).to_le_bytes()]);
    if ch.len() == SUPERGROUP_SIZE { supergroup_hash(ch) } else { tail() }
}
pub(crate) fn base_stats_edge(src: &str) -> Key {
    Key::derive(Domain::Edge, &[b"__base_stats__", src.as_bytes()])
}
pub(crate) fn extract_id_col(b: &RB) -> Option<Vec<String>> {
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

impl VeEngine {
    pub fn new(store: Store, catalog: VeCatalog) -> Self {
        let (group_epacks, fn_streaks, partial_runs, table_schemas) = Default::default();
        Self { store, catalog, group_epacks, fn_streaks, partial_runs, table_schemas }
    }
    pub async fn open(store_uri: &str) -> Result<Self> {
        let (uri, base) = if store_uri.contains("://") {
            (store_uri.to_owned(), store_uri.strip_prefix("file://").unwrap_or(store_uri).to_owned())
        } else {
            let p = Path::new(store_uri);
            let _ = std::fs::create_dir_all(p);
            let s = std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf()).display().to_string();
            (format!("file://{s}"), s)
        };
        let (store, cat_dir) = (Store::connect(&uri, &[])?, Path::new(&base).join("_catalog"));
        let _ = std::fs::create_dir_all(&cat_dir);
        let cat = VeCatalog::open(&cat_dir.join("ve_catalog.sqlite").display().to_string()).await?;
        cat.takeover_and_replay(&store, "cli", 0).await?;
        Ok(Self::new(store, cat))
    }
    pub(crate) async fn commit_ops(&self, ops: Ops, now: i64) -> Result<()> {
        if !ops.is_empty() {
            self.catalog.commit(&self.store, ops, now).await?;
        }
        Ok(())
    }
    pub(crate) async fn flush_lsm(&self, map: String, s: &str, t: i64, v: Idx) -> Result<Option<CommitOp>> {
        if v.is_empty() {
            return Ok(None);
        }
        let run_ref = format!("index/{map}/l0_{s}_{t}.lsm");
        write_lsm_run(&self.store, &run_ref, &LsmRun::build(0, v)).await?;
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
        let f = |(s, c): (usize, &[Key])| (supergroup_key(src, s, c), c.to_vec());
        let sg_ch: Vec<_> = gk.chunks(SUPERGROUP_SIZE).enumerate().map(f).collect();
        let keys: Vec<_> = sg_ch.iter().map(|(sg, _)| (*sg, canon, mask, 0u64)).collect();
        let done = self.catalog.supergroup_done_batch(&keys).await?;
        Ok((canon, edge, groups, sg_ch.into_iter().zip(done).map(|((sg, c), db)| (sg, c, db)).collect()))
    }
    async fn commit_chunks(&self, (s, mut q, t): Ctx<'_>, mut o: Ops, b: OptRB<'_>) -> Result<Option<GStat>> {
        let (mut first, mut new_st, mut id_w) = (None, BTreeMap::new(), Vec::new());
        if let Some(batch) = b {
            for sub in split_byte_bounded(batch, TARGET_GROUP_BYTES, MAX_GROUP_ROWS) {
                let (group, st) = write_group(&self.store, &sub).await?;
                first.get_or_insert((group, st.clone()));
                new_st.insert(group, st);
                o.push(CommitOp::AppendSource { source_id: s.to_owned(), seq: q, group });
                id_w.extend(extract_id_col(&sub).map(|ids| (q, ids)));
                q += 1;
            }
        }
        self.commit_ops(o, t).await?;
        for (seq, ids) in id_w {
            let r: Vec<&str> = ids.iter().map(String::as_str).collect();
            write_id_lsm(&self.store, &self.catalog, s, seq, &r, t).await?;
        }
        if !new_st.is_empty() {
            let gk: Vec<Key> = self.catalog.source_groups(s).await?.iter().map(|g| g.group).collect();
            let edge = base_stats_edge(s);
            for (slot, ch) in gk.chunks(SUPERGROUP_SIZE).enumerate() {
                if ch.iter().any(|k| new_st.contains_key(k)) {
                    let sg = supergroup_key(s, slot, ch);
                    let mut by_g = self.sg_stats(sg, edge).await;
                    by_g.extend(ch.iter().filter_map(|g| new_st.get(g).map(|st| (*g, st.clone()))));
                    self.save_stats(sg, edge, ch, &by_g).await?;
                }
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
    pub async fn upsert_source(&self, src: &str, d: Dels, b: Option<&RB>, t: i64) -> Result<Option<Key>> {
        let existing = self.catalog.source_groups(src).await?;
        let mut by_seq: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
        d.into_iter().for_each(|(s, o)| by_seq.entry(s).or_default().extend(o));
        if let Some(batch) = b
            && let Some(ids) = extract_id_col(batch)
        {
            let r: Vec<&str> = ids.iter().map(String::as_str).collect();
            let hits = probe_id_lsm(&self.store, &self.catalog, src, &BTreeMap::new(), &r).await?;
            hits.values().for_each(|&(s, row)| by_seq.entry(s).or_default().push(row));
        }
        let mut ops = Vec::new();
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
        let hits = probe_id_lsm(&self.store, &self.catalog, src, &BTreeMap::new(), ids).await?;
        let mut by_seq: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
        hits.values().for_each(|&(s, r)| by_seq.entry(s).or_default().push(r));
        self.upsert_source(src, by_seq.into_iter().collect(), None, now).await?;
        Ok(hits.len())
    }
    pub async fn update_fn_index_mode(&self, f: Key, us: u64, n: u64, t: i64) -> Result<(FnIndexMode, u8)> {
        let cur = self.catalog.fn_index_mode(f).await?.unwrap_or(FnIndexMode::GroupOnly);
        let streak = self.fn_streaks.lock().unwrap().get(&f).copied().unwrap_or(0);
        let (next, ns) = decide_index_mode_hysteresis(cur, streak, us, n);
        self.fn_streaks.lock().unwrap().insert(f, ns);
        if next != cur {
            self.commit_ops(vec![CommitOp::SetFnIndexMode { canon_fn: f, mode: next }], t).await?;
        }
        Ok((next, ns))
    }
    pub async fn run_1to1<F: FnMut(&RB) -> Result<RB>>(
        &self,
        src: &str,
        fh: Key,
        t: i64,
        mut f: F,
    ) -> Result<(Key, usize)> {
        let (canon_fn, edge, _, plan) = self.load_supergroup_plan(src, fh).await?;
        let (mask, map_id) = (all_mask(), canon_fn.to_string());
        let mut mode = self.catalog.fn_index_mode(canon_fn).await?.unwrap_or(FnIndexMode::GroupOnly);
        let runs: Vec<_> = self.catalog.key_map_runs(&map_id).await?.into_iter().map(|(_, r)| r).collect();
        let (mut computed, mut ops, mut new_idx) = (0usize, Vec::new(), Vec::new());
        let (mut epack, mut ep_groups) = (EpackBuilder::default(), Vec::new());
        for (supergroup, ch, mut done_bits) in plan {
            let SupergroupPlan::RunGroups(missing) = plan_supergroup(&ch, done_bits) else { continue };
            let mut sg_st = self.sg_stats(supergroup, edge).await;
            for (idx, g) in missing {
                if let Some(b) = read_group(&self.store, g).await?.first() {
                    let t0 = Instant::now();
                    let (out, n) = self.probe(b, mode, &runs, &mut f).await?;
                    computed += n;
                    if n > 0 {
                        let us = t0.elapsed().as_micros() as u64 / n as u64;
                        mode = self.update_fn_index_mode(canon_fn, us, n as u64, t).await?.0;
                    }
                    sg_st.insert(g, compute_group_stats(g, &out, 0));
                    let raw = encode_batch(&out)?;
                    if EpackBuilder::should_pack(raw.len()) && mode != FnIndexMode::ValueIndexed {
                        epack.add(edge, g, &raw);
                        ep_groups.push((supergroup, g));
                    } else {
                        let (ef, _) = write_edge(&self.store, edge, g, &out).await?;
                        if mode == FnIndexMode::ValueIndexed {
                            for r in 0..b.num_rows() {
                                let (edge_file, row) = (ef.clone(), r as u32);
                                new_idx.push((
                                    row_input_key(b, r)?,
                                    IndexValue::EdgeRef { edge_file, row, count: 1 },
                                ));
                            }
                        }
                    }
                }
                done_bits.set(idx);
            }
            self.save_stats(supergroup, edge, &ch, &sg_st).await?;
            ops.push(CommitOp::SetSupergroupDone { supergroup, canon_fn, mask, del_seq: 0, done_bits });
        }
        if !epack.is_empty() {
            let ep = epack.finish(&self.store, self.catalog.last_commit_seq().await? + 1).await?;
            let (mut seen, mut guard) = (BTreeSet::new(), self.group_epacks.lock().unwrap());
            for (supergroup, g) in ep_groups {
                guard.insert((edge, g), ep.clone());
                if seen.insert(supergroup) {
                    ops.push(CommitOp::SetSupergroupEpack { supergroup, edge, epack_ref: ep.clone() });
                }
            }
        }
        ops.extend(self.flush_lsm(map_id, src, t, new_idx).await?);
        self.commit_ops(ops, t).await?;
        Ok((edge, computed))
    }
    async fn probe(&self, b: &RB, m: FnIndexMode, r: &[String], f: BatchFn<'_>) -> Result<(RB, usize)> {
        if m != FnIndexMode::ValueIndexed || r.is_empty() || b.num_rows() == 0 {
            let out = f(b)?;
            return Ok((out.clone(), out.num_rows()));
        }
        let keys: Vec<Key> = (0..b.num_rows()).map(|i| row_input_key(b, i)).collect::<Result<_>>()?;
        let hits = probe_lsm_batch(&self.store, r, &BTreeMap::new(), &keys).await?;
        let (mut res, mut miss) = (vec![None; b.num_rows()], Vec::new());
        for (i, k) in keys.iter().enumerate() {
            if let Some(v @ IndexValue::EdgeRef { .. }) = hits.get(k)
                && let Some(rb) = resolve_edge_ref(&self.store, v).await?
            {
                res[i] = Some(rb);
            } else {
                miss.push(i as u32);
            }
        }
        let n = miss.len();
        if n == b.num_rows() {
            return Ok((f(b)?, n));
        }
        if n > 0 {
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
        for (slot, ch) in gk.chunks(SUPERGROUP_SIZE).enumerate() {
            let sg = supergroup_key(s, slot, ch);
            base_st.extend(self.sg_stats(sg, base_stats_edge(s)).await);
            for (c, &ek) in e {
                edge_st.extend(self.sg_stats(sg, ek).await.into_iter().map(|(g, st)| ((c.clone(), g), st)));
            }
        }
        let ep = self.group_epacks.lock().unwrap().clone();
        let mut out = Vec::with_capacity(groups.len());
        for sg in groups {
            let (group, del_bitmap, mut stats, mut edge_overrides) =
                (sg.group, sg.del_bitmap, BTreeMap::new(), BTreeMap::new());
            stats.extend(b.first().and_then(|c| base_st.get(&group).map(|st| (c.clone(), st.clone()))));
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
    pub async fn query_source_sql(
        &self,
        tbl: &str,
        src: &str,
        schema: SchemaRef,
        base_cols: Vec<String>,
        ed: EdgeMap,
        sql: &str,
    ) -> Result<Vec<RB>> {
        self.table_schemas.lock().unwrap().insert(tbl.to_owned(), (schema.clone(), base_cols.clone()));
        let groups = self.build_group_bindings(src, &base_cols, &ed).await?;
        let t = BTreeMap::from([(tbl.to_owned(), VeTableSpec { schema, base_cols, groups })]);
        query_ve_sql(&self.store, &t, sql).await
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn snapshot_run(
        &self,
        id: &str,
        proj: &str,
        tbl: &str,
        src: &str,
        base: &[String],
        ed: &EdgeMap,
        pin: bool,
        t: i64,
    ) -> Result<()> {
        let snap: VeRunSnapshot =
            BTreeMap::from([(tbl.to_owned(), self.build_group_bindings(src, base, ed).await?)]);
        let payload = serde_json::to_vec(&snap).map_err(|e| Error::Failed(e.to_string()))?;
        record_run_snapshot(&self.store, &self.catalog, id, proj, payload, pin, t).await
    }
    pub async fn query_sql_at_version(&self, run_id: &str, sql: &str) -> Result<Vec<RB>> {
        let raw = load_run_snapshot(&self.store, &self.catalog, run_id).await?;
        let raw = raw.ok_or_else(|| Error::NotFound(run_id.to_owned()))?;
        let snap: VeRunSnapshot = serde_json::from_slice(&raw).map_err(|e| Error::Corrupt(e.to_string()))?;
        let cached = self.table_schemas.lock().unwrap().clone();
        let mut tables: VeTables = BTreeMap::new();
        for (tbl, bindings) in &snap {
            let (schema, base_cols) = if let Some(s) = cached.get(tbl) {
                s.clone()
            } else {
                let first =
                    bindings.first().ok_or_else(|| Error::NotFound(format!("empty snapshot {tbl}")))?;
                let (mut fields, mut bcols) = (Vec::<Field>::new(), Vec::new());
                if let Some(b) = read_group(&self.store, first.group).await?.first() {
                    bcols.extend(b.schema().fields().iter().map(|f| f.name().clone()));
                    fields.extend(b.schema().fields().iter().map(|f| f.as_ref().clone()));
                }
                let g = first.group;
                for (col, src) in &first.edge_overrides {
                    let bs = match src {
                        EdgeSource::EdgeFile(e) => read_edge(&self.store, *e, g).await?,
                        EdgeSource::Epack { epack_ref: r, edge: e } => {
                            read_epack_edge(&self.store, r, *e, g).await?
                        }
                    };
                    if let Some(b) = bs.first() {
                        let sc = b.schema();
                        fields.push(sc.field(sc.index_of(col).unwrap_or(0)).clone().with_name(col));
                    }
                }
                (Arc::new(Schema::new(fields)), bcols)
            };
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
