//! End-to-end Value-Edge runtime engine wiring `fg-model`, `fg-logic`, `fg-store`, and `fg-lane`.

use arrow_array::{Array, RecordBatch, StringArray};
use arrow_schema::SchemaRef;
use fg_lane::tvar::{TableSeed, TvarBindings};
use fg_logic::value_edge::{
    SupergroupPlan, all_mask, edge_hash, plan_size_tiered_compaction, plan_supergroup, supergroup_hash,
};
use fg_model::edge::{ChildEndOffsets, CommitOp, GroupStats, IndexValue};
use fg_model::ids::{Domain, Key};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use fg_store::ve_commit::VeCatalog;
use fg_store::ve_compact::compact_source_groups;
use fg_store::ve_index::{LsmRun, probe_lsm_batch, write_lsm_run};
use fg_store::ve_sql::{EdgeSource, VeGroupBinding, VeTableSpec, propagate_parent_deletions, query_ve_sql};
use fg_store::ve_store::{
    GcReport, compute_group_stats, encode_batch, execute_fenced_gc, read_group, write_edge, write_group,
};
use std::collections::{BTreeMap, BTreeSet};

/// Self-contained Value-Edge execution engine over an object `Store` + `VeCatalog`.
#[derive(Clone)]
pub struct VeEngine {
    pub store: Store,
    pub catalog: VeCatalog,
}

impl VeEngine {
    pub fn new(store: Store, catalog: VeCatalog) -> Self {
        Self { store, catalog }
    }

    pub async fn open(store_uri: &str) -> Result<Self> {
        let store = Store::connect(store_uri, &[])?;
        let base = store_uri.strip_prefix("file://").unwrap_or(store_uri);
        let cat_path = std::path::Path::new(base).join("_catalog/ve_catalog.sqlite");
        let catalog = VeCatalog::open(&cat_path.display().to_string()).await?;
        catalog.takeover_and_replay(&store, "cli", 0).await?;
        Ok(Self { store, catalog })
    }

    /// Validates that `var_name` is bound to `from_store("<id>")` in `.tvar` (refuses derived or
    /// read-only targets), writes a new group, and appends it via `_commits/<seq>.cbor`.
    pub async fn append_from_tvar(
        &self,
        tvar: &TvarBindings,
        var_name: &str,
        batch: &RecordBatch,
        now_ms: i64,
    ) -> Result<(Key, GroupStats)> {
        let source_id = match tvar.tables.get(var_name) {
            Some(TableSeed::Store(id)) => id.as_str(),
            Some(_) => {
                return Err(Error::Invalid(format!(
                    "cannot append to read-only source `{var_name}` (not bound via from_store(...))"
                )));
            }
            None => {
                return Err(Error::Invalid(format!(
                    "cannot append to `{var_name}`: not a mutable from_store(...) root input"
                )));
            }
        };
        let (group, stats) = write_group(&self.store, batch).await?;
        let next_seq = self.catalog.source_groups(source_id).await?.last().map_or(1, |g| g.seq + 1);
        self.catalog
            .commit(
                &self.store,
                vec![CommitOp::AppendSource { source_id: source_id.to_owned(), seq: next_seq, group }],
                now_ms,
            )
            .await?;
        Ok((group, stats))
    }

    /// Upsert/delete rows in `source_id`: attaches inline deletion bitmap to old group(s) (O(1),
    /// 0 GETs on old group) and appends `delta_batch` as a new `G_delta` group (1 PUT).
    pub async fn upsert_source(
        &self,
        source_id: &str,
        deletions: Vec<(u64, Vec<u32>)>, // (group_seq, deleted_offsets)
        delta_batch: Option<&RecordBatch>,
        now_ms: i64,
    ) -> Result<Option<Key>> {
        let existing = self.catalog.source_groups(source_id).await?;
        let mut ops = Vec::new();
        for (seq, offs) in deletions {
            let cur = existing
                .iter()
                .find(|g| g.seq == seq)
                .ok_or_else(|| Error::NotFound(format!("source {source_id} group seq {seq}")))?;
            ops.push(CommitOp::DeleteRows {
                source_id: source_id.to_owned(),
                seq,
                del_seq: cur.del_seq + 1,
                added_offsets: offs,
                spilled_hash: None,
            });
        }
        let mut delta_key = None;
        if let Some(batch) = delta_batch {
            let (g, _) = write_group(&self.store, batch).await?;
            let next_seq = existing.last().map_or(1, |g| g.seq + 1);
            ops.push(CommitOp::AppendSource { source_id: source_id.to_owned(), seq: next_seq, group: g });
            delta_key = Some(g);
        }
        self.catalog.commit(&self.store, ops, now_ms).await?;
        Ok(delta_key)
    }

    /// Executes a `1->1` op over `source_id` using 32-byte `supergroup_done` O(1) skip + `--keep`
    /// canonical root resolution (`canon_fn`). Returns `(edge_hash, computed_rows)`.
    pub async fn run_1to1<F>(
        &self,
        source_id: &str,
        fn_hash: Key,
        now_ms: i64,
        mut compute: F,
    ) -> Result<(Key, usize)>
    where
        F: FnMut(&RecordBatch) -> Result<RecordBatch>,
    {
        let keep = self.catalog.keep_map().await?;
        let canon = keep.canon_fn(fn_hash);
        let mask = all_mask();
        let groups = self.catalog.source_groups(source_id).await?;
        if groups.is_empty() {
            return Ok((edge_hash(canon, &[], mask), 0));
        }
        let g_keys: Vec<Key> = groups.iter().map(|g| g.group).collect();
        let edge =
            edge_hash(canon, &[Key::derive(fg_model::ids::Domain::Group, &[source_id.as_bytes()])], mask);
        let mut computed_rows = 0usize;
        let mut commit_ops = Vec::new();

        for (slot_idx, chunk) in g_keys.chunks(fg_model::edge::SUPERGROUP_SIZE).enumerate() {
            // Sealed 256-group supergroups key on their content supergroup_hash; the growing tail
            // supergroup keys on `(source_id, slot_idx)` so appending `G_delta` hits prior groups in O(1)!
            let sg = if chunk.len() == fg_model::edge::SUPERGROUP_SIZE {
                supergroup_hash(chunk)
            } else {
                Key::derive(
                    fg_model::ids::Domain::Supergroup,
                    &[source_id.as_bytes(), &(slot_idx as u64).to_le_bytes()],
                )
            };
            let mut done_bits = self.catalog.supergroup_done(sg, canon, mask, 0).await?;
            if let SupergroupPlan::RunGroups(missing) = plan_supergroup(chunk, done_bits) {
                for (idx, g) in missing {
                    let input = read_group(&self.store, g).await?;
                    if let Some(batch) = input.first() {
                        let out = compute(batch)?;
                        computed_rows += out.num_rows();
                        write_edge(&self.store, edge, g, &out).await?;
                    }
                    done_bits.set(idx);
                }
                commit_ops.push(CommitOp::SetSupergroupDone {
                    supergroup: sg,
                    canon_fn: canon,
                    mask,
                    del_seq: 0,
                    done_bits,
                });
            }
        }
        if !commit_ops.is_empty() {
            self.catalog.commit(&self.store, commit_ops, now_ms).await?;
        }
        Ok((edge, computed_rows))
    }

    /// Registers a `--keep` alias (`new_fn -> old_fn`) durably in `_commits/` + catalog.
    pub async fn keep_fn(&self, new_fn: Key, old_fn: Key, now_ms: i64) -> Result<()> {
        self.catalog.commit(&self.store, vec![CommitOp::SetFnKeep { new_fn, old_fn }], now_ms).await?;
        Ok(())
    }

    /// Queries a source + derived edges with DataFusion SQL (respecting deletion bitmaps & masks).
    pub async fn query_source_sql(
        &self,
        table_name: &str,
        source_id: &str,
        schema: SchemaRef,
        base_cols: Vec<String>,
        derived_edges: BTreeMap<String, Key>,
        sql: &str,
    ) -> Result<Vec<RecordBatch>> {
        let groups = self.catalog.source_groups(source_id).await?;
        let mut bindings = Vec::with_capacity(groups.len());
        for sg in groups {
            let mut stats = BTreeMap::new();
            let base = read_group(&self.store, sg.group).await?;
            if let Some(b) = base.first() {
                stats.insert(
                    base_cols.first().cloned().unwrap_or_default(),
                    compute_group_stats(sg.group, b, 0),
                );
            }
            let edge_overrides =
                derived_edges.iter().map(|(col, &e)| (col.clone(), EdgeSource::EdgeFile(e))).collect();
            bindings.push(VeGroupBinding {
                group: sg.group,
                del_bitmap: sg.del_bitmap,
                mask_bits: None,
                stats,
                edge_overrides,
            });
        }
        let spec = VeTableSpec { schema, base_cols, groups: bindings };
        let tables = BTreeMap::from([(table_name.to_owned(), spec)]);
        query_ve_sql(&self.store, &tables, sql).await
    }

    /// Runs 2-phase fenced GC with retention & dry-run guardrails.
    pub async fn gc(
        &self,
        owned: &[(String, i64)],
        live: &BTreeSet<String>,
        now_ms: i64,
        retention_ms: i64,
        active_min_lease_ms: Option<i64>,
        dry_run: bool,
    ) -> Result<GcReport> {
        execute_fenced_gc(
            &self.store,
            &self.catalog,
            owned,
            live,
            now_ms,
            retention_ms,
            active_min_lease_ms,
            dry_run,
        )
        .await
    }

    /// Runs Phase 2 size-tiered fan-in-8 & `>10%` deleted group compaction on `source_id`,
    /// folding all `live_edges` atomically with `del_seq` CAS (0 recomputation).
    pub async fn compact_source(&self, source_id: &str, live_edges: &[Key], now_ms: i64) -> Result<Vec<Key>> {
        let groups = self.catalog.source_groups(source_id).await?;
        let mut sized = Vec::with_capacity(groups.len());
        for sg in &groups {
            let batches = read_group(&self.store, sg.group).await?;
            let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            let bytes: usize = batches.iter().map(|b| encode_batch(b).map(|v| v.len()).unwrap_or(0)).sum();
            let del_ratio = if rows == 0 { 0.0 } else { sg.del_bitmap.count() as f64 / rows as f64 };
            sized.push((sg.seq, bytes, del_ratio));
        }
        let mut compacted = Vec::new();
        for batch_seqs in plan_size_tiered_compaction(&sized) {
            let g_clean =
                compact_source_groups(&self.store, &self.catalog, source_id, &batch_seqs, live_edges, now_ms)
                    .await?;
            compacted.push(g_clean);
        }
        Ok(compacted)
    }

    /// Executes a value-indexed `1->1` string op across `source_id`: probes global `index/<canon_fn>/`
    /// so identical values from *different* sources (`a` vs `b`) compute ONCE and reuse inline hits!
    pub async fn run_1to1_global_dedup<F>(
        &self,
        source_id: &str,
        col_idx: usize,
        out_col: &str,
        fn_hash: Key,
        now_ms: i64,
        mut compute_one: F,
    ) -> Result<(Key, usize)>
    where
        F: FnMut(&str) -> String,
    {
        let keep = self.catalog.keep_map().await?;
        let canon = keep.canon_fn(fn_hash);
        let mask = all_mask();
        let map_id = canon.to_string();
        let existing_runs: Vec<String> =
            self.catalog.key_map_runs(&map_id).await?.into_iter().map(|(_, r)| r).collect();
        let groups = self.catalog.source_groups(source_id).await?;
        let edge = edge_hash(canon, &[Key::derive(Domain::Group, &[source_id.as_bytes()])], mask);
        let mut computed = 0usize;
        let mut new_entries = Vec::new();

        for sg in &groups {
            let batches = read_group(&self.store, sg.group).await?;
            let Some(batch) = batches.first() else { continue };
            let strs = batch
                .column(col_idx)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| Error::Invalid("expected Utf8 column for global dedup".into()))?;
            let keys: Vec<Key> =
                (0..strs.len()).map(|i| Key::derive(Domain::Cell, &[strs.value(i).as_bytes()])).collect();
            let hits = probe_lsm_batch(&self.store, &existing_runs, &BTreeMap::new(), &keys).await?;
            let mut outputs = Vec::with_capacity(strs.len());
            for (i, &k) in keys.iter().enumerate() {
                if let Some(IndexValue::Inline(bytes)) = hits.get(&k) {
                    outputs.push(String::from_utf8(bytes.clone()).unwrap_or_default());
                } else {
                    let val = compute_one(strs.value(i));
                    computed += 1;
                    if val.len() <= fg_model::edge::INDEX_INLINE_MAX {
                        new_entries.push((k, IndexValue::Inline(val.as_bytes().to_vec())));
                    }
                    outputs.push(val);
                }
            }
            let out_schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                out_col,
                arrow_schema::DataType::Utf8,
                false,
            )]));
            let out_batch =
                RecordBatch::try_new(out_schema, vec![std::sync::Arc::new(StringArray::from(outputs))])?;
            write_edge(&self.store, edge, sg.group, &out_batch).await?;
        }

        if !new_entries.is_empty() {
            let run_ref = format!("index/{map_id}/l0_{source_id}_{now_ms}.lsm");
            write_lsm_run(&self.store, &run_ref, &LsmRun::build(0, new_entries)).await?;
            self.catalog
                .commit(&self.store, vec![CommitOp::RegisterKeyMapRun { map_id, level: 0, run_ref }], now_ms)
                .await?;
        }
        Ok((edge, computed))
    }

    /// Propagates parent deletions in `source_id` through `1->N` `ChildEndOffsets` in O(deleted).
    pub fn propagate_1ton_deletes(&self, offsets: &ChildEndOffsets, deleted_parents: &[u32]) -> Vec<u32> {
        propagate_parent_deletions(offsets, deleted_parents)
    }

    /// Executes a real Python op (`py_file::symbol`) over `source_id` using `pyast_deps` for
    /// transitive `fn_hash`, 32-byte `supergroup_done` O(1) skip, and steady-state `decide_index_mode`.
    #[allow(clippy::too_many_arguments)]
    pub async fn run_1to1_python(
        &self,
        source_id: &str,
        py_file: &std::path::Path,
        symbol: &str,
        in_col: usize,
        out_col: &str,
        now_ms: i64,
    ) -> Result<(Key, usize)> {
        let (fn_hash, _) = fg_lane::op_key_for_path(py_file, symbol)
            .ok_or_else(|| Error::Plan(format!("cannot hash python op {symbol} in {}", py_file.display())))?;
        let py_path = py_file.to_path_buf();
        let sym = symbol.to_owned();
        let out_name = out_col.to_owned();
        self.run_1to1(source_id, fn_hash, now_ms, move |batch| {
            let strs = batch
                .column(in_col)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| Error::Invalid("expected Utf8 input column".into()))?;
            let vals: Vec<&str> = (0..strs.len()).map(|i| strs.value(i)).collect();
            let payload = serde_json::to_string(&vals).map_err(|e| Error::Failed(e.to_string()))?;
            let script = "import importlib.util, json, sys\n\
                spec = importlib.util.spec_from_file_location('m', sys.argv[1])\n\
                mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)\n\
                fn = getattr(mod, sys.argv[2])\n\
                xs = json.loads(sys.stdin.read())\n\
                print(json.dumps([fn(x) for x in xs]))";
            let mut child = std::process::Command::new("python3")
                .args(["-c", script, &py_path.display().to_string(), &sym])
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .map_err(|e| Error::Failed(format!("spawn python3: {e}")))?;
            use std::io::Write;
            child
                .stdin
                .as_mut()
                .unwrap()
                .write_all(payload.as_bytes())
                .map_err(|e| Error::Failed(e.to_string()))?;
            let out = child.wait_with_output().map_err(|e| Error::Failed(e.to_string()))?;
            if !out.status.success() {
                return Err(Error::Failed(String::from_utf8_lossy(&out.stderr).into_owned()));
            }
            let res: Vec<String> =
                serde_json::from_slice(&out.stdout).map_err(|e| Error::Failed(e.to_string()))?;
            let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                &out_name,
                arrow_schema::DataType::Utf8,
                false,
            )]));
            Ok(RecordBatch::try_new(schema, vec![std::sync::Arc::new(StringArray::from(res))])?)
        })
        .await
    }
}

#[cfg(test)]
#[path = "tests/ve_engine.rs"]
mod tests;
