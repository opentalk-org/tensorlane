//! Cache administration: `Unpin`, `PinEdge`/`UnpinEdge`, surgical `CacheDrop` (with `dry_run`),
//! and dollar-priced GC orchestration preserving `fg.jobs.{tlane,trun,tvar}`, `fg.ops`, `fg.calls`, `tags`.

use crate::Shared;
use crate::catalog_put::{CatalogEdit, PROJECT};
use arrow_array::Array;
use fg_model::{
    Error, Result,
    fleet::Op,
    ids::JobId,
    record::{Job, Query},
};
use fg_store::cache_gc::{CacheGcMode, CacheGcPlan, CachePricing, EdgeCallStats, list_prefix_sized};
use object_store::path::Path as ObjPath;
use serde::Serialize;
use sqlx::{Row, query};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Serialize)]
struct CacheDropReport {
    target: String,
    dry_run: bool,
    force: bool,
    bytes_freed: u64,
    edges_dropped: Vec<String>,
    protected_skipped: Vec<String>,
    runs_going_cold: Vec<String>,
}

impl Shared {
    pub(crate) async fn unpin_job(&self, job: JobId) -> Result<()> {
        let mut record = self.catalog.job(job).await?.ok_or_else(|| Error::NotFound(format!("{job}")))?;
        record.pinned = false;
        self.runs.lock().unwrap().get_mut(&job).into_iter().for_each(|r| r.record.pinned = false);
        let _ = query("UPDATE runs SET pinned = 0 WHERE run_id = ?1")
            .bind(job.to_string())
            .execute(self.catalog.ve().pool())
            .await;
        self.catalog.ve().mark_dirty();
        crate::blocks::edit(self, vec![(PROJECT, CatalogEdit::Job(record))]).await
    }

    pub(crate) async fn pin_edge(&self, pin_key: &str, kind: &str, label: Option<&str>) -> Result<()> {
        self.catalog.ve().pin_cache_key(pin_key, kind, label, crate::jobs::now().0 / 1000).await
    }

    pub(crate) async fn unpin_edge(&self, pin_key: &str) -> Result<()> {
        self.catalog.ve().unpin_cache_key(pin_key).await.map(drop)
    }

    /// Surgical op/edge drop with `dry_run` preview and protection checks (`leases`, `cache_pins`).
    /// Never deletes `jobs`, `ops`, `calls`, or `tags`.
    pub(crate) async fn cache_drop(&self, target: &str, dry_run: bool, force: bool) -> Result<String> {
        let trimmed = target.trim();
        if trimmed.is_empty() {
            return Err(Error::Invalid("cache_drop target cannot be empty".into()));
        }
        if let Some(gh) = trimmed.strip_prefix("group:").map(str::trim).filter(|s| !s.is_empty()) {
            return self.drop_group(trimmed, gh, dry_run, force).await;
        }
        let now_ms = crate::jobs::now().0 / 1000;
        let (edges, op_filter) = self.resolve_drop_edges(trimmed).await?;
        let pinned_edges: BTreeSet<String> = self
            .catalog
            .ve()
            .list_cache_pins()
            .await?
            .into_iter()
            .filter_map(|p| p.pin_key.strip_prefix("edge:").map(str::to_owned))
            .collect();
        let active_leases: i64 = query("SELECT COUNT(*) FROM leases WHERE expires_ms > ?1")
            .bind(now_ms)
            .fetch_one(self.catalog.ve().pool())
            .await
            .map_err(|e| Error::Failed(format!("cache_drop leases: {e}")))?
            .get(0);

        let (mut bytes_freed, mut edges_dropped, mut protected_skipped, mut delete_locs) =
            (0u64, Vec::new(), Vec::new(), Vec::new());

        for eh in &edges {
            if !force && (active_leases > 0 || pinned_edges.contains(eh)) {
                protected_skipped.push(eh.clone());
                continue;
            }
            let items = list_prefix_sized(&self.store, &format!("edges/{eh}")).await?;
            if items.is_empty() {
                continue;
            }
            for (loc, size, _) in items {
                bytes_freed += size;
                delete_locs.push(loc);
            }
            edges_dropped.push(eh.clone());
        }

        let runs_going_cold = self.affected_runs(&edges_dropped, op_filter.as_deref()).await?;

        if !dry_run && !edges_dropped.is_empty() {
            let paths: Vec<_> = delete_locs.iter().map(|loc| ObjPath::from(loc.as_str())).collect();
            self.store.delete(paths).await?;
            for eh in &edges_dropped {
                query("DELETE FROM supergroup_done WHERE edge_hash = ?1")
                    .bind(eh)
                    .execute(self.catalog.ve().pool())
                    .await
                    .map_err(|e| Error::Failed(format!("cache_drop clear supergroup_done: {e}")))?;
            }
            self.catalog.ve().mark_dirty();
        }

        serde_json::to_string(&CacheDropReport {
            target: trimmed.to_owned(),
            dry_run,
            force,
            bytes_freed,
            edges_dropped,
            protected_skipped,
            runs_going_cold,
        })
        .map_err(|e| Error::Failed(format!("cache_drop json: {e}")))
    }

    async fn drop_group(&self, target: &str, gh: &str, dry_run: bool, force: bool) -> Result<String> {
        let (now_ms, pool) = (crate::jobs::now().0 / 1000, self.catalog.ve().pool());
        let pinned =
            self.catalog.ve().list_cache_pins().await?.iter().any(|p| p.pin_key == format!("group:{gh}"));
        let refs: i64 = query(
            "SELECT (SELECT COUNT(*) FROM sources WHERE group_hash=?1)+(SELECT COUNT(*) FROM leases WHERE expires_ms>?2)",
        )
        .bind(gh)
        .bind(now_ms)
        .fetch_one(pool)
        .await
        .map_or(0, |r| r.get(0));
        let (mut bytes_freed, mut edges_dropped, mut protected_skipped, mut del) =
            (0u64, vec![], vec![], vec![]);
        if !force && (pinned || refs > 0) {
            protected_skipped.push(gh.to_owned());
        } else {
            let direct = ObjPath::from(format!("groups/{gh}.lance"));
            if let Ok(Some(sz)) = self.store.head(&direct).await {
                bytes_freed += sz;
                del.push(direct);
            }
            for (loc, sz, _) in list_prefix_sized(&self.store, &format!("groups/{gh}")).await? {
                bytes_freed += sz;
                del.push(ObjPath::from(loc.as_str()));
            }
            if !del.is_empty() {
                edges_dropped.push(gh.to_owned());
                if !dry_run {
                    self.store.delete(del).await?;
                }
            }
        }
        serde_json::to_string(&CacheDropReport {
            target: target.to_owned(),
            dry_run,
            force,
            bytes_freed,
            edges_dropped,
            protected_skipped,
            runs_going_cold: vec![],
        })
        .map_err(|e| Error::Failed(e.to_string()))
    }

    async fn resolve_drop_edges(&self, target: &str) -> Result<(BTreeSet<String>, Option<String>)> {
        if let Some(hex) = target.strip_prefix("edge:") {
            return Ok((BTreeSet::from([hex.trim().to_owned()]), None));
        }
        let op_name = target.strip_prefix("op:").unwrap_or(target).trim();
        let rows =
            query("SELECT DISTINCT edge_hash FROM supergroup_done WHERE canon_fn = ?1 OR edge_hash = ?1")
                .bind(op_name)
                .fetch_all(self.catalog.ve().pool())
                .await
                .map_err(|e| Error::Failed(format!("resolve_drop_edges: {e}")))?;
        let mut set: BTreeSet<String> = rows.into_iter().map(|r| r.get(0)).collect();
        if let Ok(ops) = self.catalog.rows::<Op>(Query::default()).await {
            set.extend(ops.into_iter().filter(|o| o.name == op_name).map(|o| o.op_key.to_string()));
        }
        Ok((set, Some(op_name.to_owned())))
    }

    async fn affected_runs(&self, dropped_edges: &[String], op_name: Option<&str>) -> Result<Vec<String>> {
        if dropped_edges.is_empty() {
            return Ok(vec![]);
        }
        Ok(self
            .catalog
            .rows::<Job>(Query::default())
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|j| {
                op_name.is_some_and(|op| {
                    j.tlane.as_deref().is_some_and(|t| t.contains(op)) || j.targets.contains(op)
                }) || dropped_edges.iter().any(|e| j.ir.as_deref().is_some_and(|s| s.contains(e)))
            })
            .map(|j| j.id.to_string())
            .collect())
    }

    /// Orchestrates dollar-priced break-even GC using miss-only compute stats from `fg.calls`.
    pub async fn run_dollar_gc(
        &self,
        pricing: &CachePricing,
        mode: CacheGcMode,
        dry_run: bool,
    ) -> Result<CacheGcPlan> {
        let now_ms = crate::jobs::now().0 / 1000;
        let stats = self.miss_only_edge_stats().await?;
        self.catalog.ve().plan_dollar_gc(&self.store, &stats, pricing, mode, now_ms, dry_run).await
    }

    pub(crate) async fn miss_only_edge_stats(&self) -> Result<BTreeMap<String, EdgeCallStats>> {
        use arrow_array::cast::AsArray;
        use futures::TryStreamExt;
        let mut by_edge: BTreeMap<String, EdgeCallStats> = BTreeMap::new();
        let ops = self.catalog.rows::<Op>(Query::default()).await.unwrap_or_default();
        let mut name_to_edges: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let sg_rows = query("SELECT DISTINCT edge_hash, canon_fn FROM supergroup_done WHERE canon_fn != ''")
            .fetch_all(self.catalog.ve().pool())
            .await
            .unwrap_or_default();
        let mut fn_to_edges: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for r in sg_rows {
            fn_to_edges.entry(r.get::<String, _>(1)).or_default().push(r.get::<String, _>(0));
        }
        let jobs = self.catalog.rows::<Job>(Query::default()).await.unwrap_or_default();
        let ir_idx = crate::cache_summary::ir_edge_index(&jobs);
        ir_idx.fn_key.into_iter().for_each(|(eh, fk)| fn_to_edges.entry(fk).or_default().push(eh));
        ir_idx.op_name.into_iter().for_each(|(eh, op)| name_to_edges.entry(op).or_default().push(eh));
        for o in ops {
            let k = o.op_key.to_string();
            let entry = name_to_edges.entry(o.name).or_default();
            entry.push(k.clone());
            if let Some(es) = fn_to_edges.get(&k) {
                entry.extend(es.iter().cloned());
            }
        }
        let q = crate::control::Query {
            sql: "SELECT op, op_key, worker_s, gpu_seconds, rows_out, rows_cached FROM fg.calls \
                  WHERE COALESCE(rows_out, 0) > COALESCE(rows_cached, 0) \
                     OR (COALESCE(rows_cached, 0) = 0 AND (COALESCE(worker_s, 0.0) > 0.0 OR COALESCE(gpu_seconds, 0.0) > 0.0))"
                .into(),
            p: crate::sql_srv::Params::None,
            ir: None,
            raw: false,
        };
        let Ok(stream) = self.serve_query(&q, &crate::server::LOCAL).await else {
            return Ok(by_edge);
        };
        let batches: Vec<_> = stream.try_collect().await.unwrap_or_default();
        for b in batches {
            let (Some(ops_c), ok_c, Some(ws_c), Some(gs_c), Some(ro_c), Some(rc_c)) = (
                b.column_by_name("op").and_then(|c| c.as_string_opt::<i32>()),
                b.column_by_name("op_key").and_then(|c| c.as_string_opt::<i32>()),
                b.column_by_name("worker_s")
                    .and_then(|c| c.as_primitive_opt::<arrow_array::types::Float64Type>()),
                b.column_by_name("gpu_seconds")
                    .and_then(|c| c.as_primitive_opt::<arrow_array::types::Float64Type>()),
                b.column_by_name("rows_out")
                    .and_then(|c| c.as_primitive_opt::<arrow_array::types::UInt64Type>()),
                b.column_by_name("rows_cached")
                    .and_then(|c| c.as_primitive_opt::<arrow_array::types::UInt64Type>()),
            ) else {
                continue;
            };
            for i in 0..b.num_rows() {
                let op = ops_c.value(i).to_owned();
                let (ws, gs) = (ws_c.value(i).max(0.0), gs_c.value(i).max(0.0));
                let delta = ro_c.value(i).saturating_sub(rc_c.value(i));
                let mut targets: BTreeSet<String> =
                    name_to_edges.get(&op).cloned().unwrap_or_default().into_iter().collect();
                targets.insert(op.clone());
                if let Some(ok_col) = ok_c
                    && !ok_col.is_null(i)
                {
                    let ok = ok_col.value(i).to_owned();
                    if let Some(es) = fn_to_edges.get(&ok) {
                        targets.extend(es.iter().cloned());
                    }
                    targets.insert(ok);
                }
                for key in targets {
                    let e = by_edge
                        .entry(key)
                        .or_insert_with(|| EdgeCallStats { op_name: Some(op.clone()), ..Default::default() });
                    e.gpu_s += gs;
                    if gs <= 0.0 {
                        e.cpu_s += ws;
                    }
                    e.rows_computed += delta;
                }
            }
        }
        Ok(by_edge)
    }

    async fn simulate_inner(&self, spec_json: &str) -> Result<SimReport> {
        let spec: SimSpec = if spec_json.trim().is_empty() {
            SimSpec::default()
        } else {
            serde_json::from_str(spec_json).map_err(|e| Error::Invalid(e.to_string()))?
        };
        let mode = spec.mode.unwrap_or_else(|| "budget".into()).to_ascii_lowercase();
        let pricing = crate::cache_summary::merge_pricing(spec.pricing);
        let summ = self.cache_summary_report(pricing.clone()).await?;
        let max_b = spec.max_gb.map(|g| (g.max(0.0) * 1e9) as u64);
        let (mut rem_b, mut rem_u, mut evicted) = (summ.total_bytes, summ.total_storage_usd_mo, Vec::new());
        for it in &summ.items {
            if it.protected || (it.kind != "edge" && !it.score.overdue) {
                continue;
            }
            let over = max_b.is_some_and(|c| rem_b > c)
                || spec.max_usd_mo.is_some_and(|c| rem_u > c)
                || spec.retention_days.is_some_and(|d| it.score.idle_days >= d);
            if if mode == "overdue" { it.score.overdue } else { over } {
                rem_b = rem_b.saturating_sub(it.bytes);
                rem_u = (rem_u - it.score.storage_usd_mo).max(0.0);
                evicted.push(it.clone());
            }
        }
        let freed_bytes: u64 = evicted.iter().map(|i| i.bytes).sum();
        let freed_usd_mo: f64 = evicted.iter().map(|i| i.score.storage_usd_mo).sum();
        let cold_set: BTreeSet<String> = evicted.iter().flat_map(|i| i.runs.iter().cloned()).collect();
        let warm_set: BTreeSet<String> = summ
            .items
            .iter()
            .flat_map(|i| i.runs.iter())
            .filter(|r| !cold_set.contains(*r))
            .cloned()
            .collect();
        Ok(SimReport {
            mode,
            freed_bytes,
            freed_usd_mo,
            evicted_count: evicted.len(),
            kept_bytes: summ.total_bytes.saturating_sub(freed_bytes),
            kept_usd_mo: (summ.total_storage_usd_mo - freed_usd_mo).max(0.0),
            warm_runs: warm_set.into_iter().collect(),
            cold_runs: cold_set.into_iter().collect(),
            evicted_items: evicted,
            pricing,
        })
    }

    pub(crate) async fn cache_simulate_json(&self, spec_json: &str) -> Result<String> {
        serde_json::to_string(&self.simulate_inner(spec_json).await?)
            .map_err(|e| Error::Failed(e.to_string()))
    }

    pub(crate) async fn cache_dollar_gc_json(&self, spec_json: &str) -> Result<String> {
        let sim = self.simulate_inner(spec_json).await?;
        let (mut freed_bytes, mut edges_dropped) = (0u64, Vec::new());
        for it in &sim.evicted_items {
            if let Ok(v) =
                serde_json::from_str::<serde_json::Value>(&self.cache_drop(&it.key, false, false).await?)
            {
                freed_bytes += v.get("bytes_freed").and_then(|x| x.as_u64()).unwrap_or(0);
                if let Some(arr) = v.get("edges_dropped").and_then(|x| x.as_array()) {
                    edges_dropped.extend(arr.iter().filter_map(|x| x.as_str().map(str::to_owned)));
                }
            }
        }
        serde_json::to_string(&serde_json::json!({ "ok": true, "freed_bytes": freed_bytes, "edges_dropped": edges_dropped, "simulation": sim }))
            .map_err(|e| Error::Failed(e.to_string()))
    }
}

#[derive(Default, serde::Deserialize)]
struct SimSpec {
    mode: Option<String>,
    max_gb: Option<f64>,
    max_usd_mo: Option<f64>,
    retention_days: Option<f64>,
    pricing: Option<crate::cache_summary::PricingPatch>,
}
#[derive(Serialize)]
struct SimReport {
    mode: String,
    freed_bytes: u64,
    freed_usd_mo: f64,
    evicted_count: usize,
    kept_bytes: u64,
    kept_usd_mo: f64,
    warm_runs: Vec<String>,
    cold_runs: Vec<String>,
    evicted_items: Vec<crate::cache_summary::CacheSummaryItem>,
    pricing: CachePricing,
}
impl crate::Coordinator {
    pub async fn run_dollar_gc(&self, p: &CachePricing, m: CacheGcMode, dry: bool) -> Result<CacheGcPlan> {
        self.0.run_dollar_gc(p, m, dry).await
    }
}
