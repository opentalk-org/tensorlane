//! Coordinator-side `CacheSummary`, `CacheSimulate`, and `CacheDollarGc` RPCs.
//! Uses `object_store::list` + `StoreCatalog` + `fg.calls` + `jobs.ir.edge_hashes` + `sources`
//! so local stores, R2/S3, and remote `fg server` clusters behave identically.

use crate::Shared;
use fg_model::fleet::Op;
use fg_model::record::{Job, JobState, Query};
use fg_model::{Error, Result};
use fg_store::cache_gc::{CachePin, CachePricing, EdgeCallStats, EdgeScore, list_prefix_sized, score_edge};
use serde::{Deserialize, Serialize};
use sqlx::{Row, query};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct CacheSummaryItem {
    pub key: String,
    pub kind: String,
    pub hash: String,
    pub label: String,
    pub op_name: Option<String>,
    pub bytes: u64,
    pub files: u64,
    pub cells: u64,
    pub cpu_s: f64,
    pub gpu_s: f64,
    pub cache_hits: u64,
    pub last_hit_ms: i64,
    pub status: String,
    pub protected: bool,
    pub runs: Vec<String>,
    #[serde(flatten)]
    pub score: EdgeScore,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct CacheSummaryReport {
    pub total_bytes: u64,
    pub edges_bytes: u64,
    pub groups_bytes: u64,
    pub blobs_bytes: u64,
    pub blobs_files: u64,
    pub protected_bytes: u64,
    pub reclaimable_bytes: u64,
    pub total_storage_usd_mo: f64,
    pub protected_recompute_usd: f64,
    pub compute_saved_usd: f64,
    pub overdue_bytes: u64,
    pub overdue_usd_mo: f64,
    pub pinned_count: usize,
    pub pins: Vec<CachePin>,
    pub pricing: CachePricing,
    pub items: Vec<CacheSummaryItem>,
}
#[derive(Clone, Debug, Default, Deserialize)]
pub(crate) struct PricingPatch {
    pub storage_usd_per_gb_month: Option<f64>,
    pub cpu_usd_per_hr: Option<f64>,
    pub gpu_usd_per_hr: Option<f64>,
    pub gpu_tiers: Option<BTreeMap<String, f64>>,
    pub op_cost_usd_per_1k_rows: Option<BTreeMap<String, f64>>,
}

pub(crate) fn merge_pricing(patch: Option<PricingPatch>) -> CachePricing {
    let mut p = CachePricing::default();
    let Some(ov) = patch else { return p };
    p.storage_usd_per_gb_month =
        ov.storage_usd_per_gb_month.map_or(p.storage_usd_per_gb_month, |v| v.max(0.0));
    p.cpu_usd_per_hr = ov.cpu_usd_per_hr.map_or(p.cpu_usd_per_hr, |v| v.max(0.0));
    p.gpu_usd_per_hr = ov.gpu_usd_per_hr.map_or(p.gpu_usd_per_hr, |v| v.max(0.0));
    if let Some(m) = ov.gpu_tiers {
        p.gpu_tiers.extend(m.into_iter().map(|(k, v)| (k, v.max(0.0))));
    }
    if let Some(m) = ov.op_cost_usd_per_1k_rows {
        p.op_cost_usd_per_1k_rows.extend(m.into_iter().map(|(k, v)| (k, v.max(0.0))));
    }
    p
}

fn short_name(full: &str) -> String {
    let parts: Vec<&str> = full.split('.').collect();
    if parts.len() >= 2 {
        format!("{}.{}", parts[parts.len() - 2], parts[parts.len() - 1])
    } else {
        full.to_owned()
    }
}

fn bucket_by_key(
    items: Vec<(String, u64, i64)>,
    prefix: &str,
    trim_lance: bool,
) -> BTreeMap<String, (u64, u64, i64)> {
    let mut out: BTreeMap<String, (u64, u64, i64)> = BTreeMap::new();
    for (loc, sz, mt) in items {
        let Some(k) = loc.strip_prefix(prefix).and_then(|r| r.split('/').next()) else { continue };
        let k = if trim_lance { k.trim_end_matches(".lance") } else { k };
        if !k.is_empty() {
            let e = out.entry(k.to_owned()).or_insert((0, 0, 0));
            *e = (e.0 + sz, e.1 + 1, e.2.max(mt));
        }
    }
    out
}

fn round_score(mut s: EdgeScore) -> EdgeScore {
    s.breakeven_days = (s.breakeven_days * 100.0).round() / 100.0;
    s.idle_days = (s.idle_days * 100.0).round() / 100.0;
    s.keep_ratio = (s.keep_ratio * 1000.0).round() / 1000.0;
    s
}

pub(crate) struct IrEdgeIndex {
    pub(crate) label: BTreeMap<String, String>,
    pub(crate) runs: BTreeMap<String, BTreeSet<String>>,
    pub(crate) op_name: BTreeMap<String, String>,
    pub(crate) fn_key: BTreeMap<String, String>,
}

pub(crate) fn ir_edge_index(jobs: &[Job]) -> IrEdgeIndex {
    use fg_logic::ir::{GraphSpec, Name, Node};
    let mut out = IrEdgeIndex {
        label: BTreeMap::new(),
        runs: BTreeMap::new(),
        op_name: BTreeMap::new(),
        fn_key: BTreeMap::new(),
    };
    for j in jobs {
        let Some(ir) = &j.ir else { continue };
        let Ok(g) = GraphSpec::decode(ir.as_bytes()) else { continue };
        for (col, eh) in &g.edge_hashes {
            let eh_s = eh.to_string();
            out.label.entry(eh_s.clone()).or_insert_with(|| short_name(col));
            out.runs.entry(eh_s).or_default().insert(j.id.to_string());
        }
        for (name, node) in &g.nodes {
            let (col, op) = match (name, node) {
                (Name::Column { table, column }, Node::Column { op, .. }) => {
                    (format!("{table}.{column}"), op)
                }
                (Name::Value(v), Node::Value { op, .. }) => (v.clone(), op),
                (Name::Rows(t), Node::Rows { op, .. }) => (t.clone(), op),
                _ => continue,
            };
            if let Some(eh) = g.edge_hashes.get(&col) {
                let eh_s = eh.to_string();
                out.op_name.entry(eh_s.clone()).or_insert_with(|| op.name.clone());
                out.fn_key.entry(eh_s).or_insert_with(|| op.op_key.to_string());
            }
        }
    }
    out
}

impl Shared {
    pub(crate) async fn cache_summary_report(&self, pricing: CachePricing) -> Result<CacheSummaryReport> {
        let now_ms = crate::jobs::now().0 / 1000;
        let ve = self.catalog.ve();
        let pins = ve.list_cache_pins().await?;
        let pin_map: BTreeMap<String, CachePin> =
            pins.iter().map(|p| (p.pin_key.clone(), p.clone())).collect();
        let hits = ve.edge_hits_map().await?;
        let call_stats = self.miss_only_edge_stats().await?;

        let (mut edge_fn, group_src, sys_groups, tagged_jobs) = self.ve_label_maps().await;
        let active_leases: i64 = query("SELECT COUNT(*) FROM leases WHERE expires_ms > ?1")
            .bind(now_ms)
            .fetch_one(ve.pool())
            .await
            .map_or(0, |r| r.get(0));

        let jobs = self.catalog.rows::<Job>(Query::default()).await.unwrap_or_default();
        let pinned_jobs: BTreeSet<String> =
            jobs.iter().filter(|j| j.pinned).map(|j| j.id.to_string()).collect();
        let running_jobs: BTreeSet<String> = jobs
            .iter()
            .filter(|j| matches!(j.status, JobState::Queued | JobState::Running))
            .map(|j| j.id.to_string())
            .collect();
        let mut ir_idx = ir_edge_index(&jobs);
        for (eh, fk) in ir_idx.fn_key {
            edge_fn.entry(eh).or_insert(fk);
        }
        let op_by_key: BTreeMap<String, String> = self
            .catalog
            .rows::<Op>(Query::default())
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|o| (o.op_key.to_string(), o.name))
            .collect();

        let edge_b = bucket_by_key(list_prefix_sized(&self.store, "edges").await?, "edges/", false);
        let group_b = bucket_by_key(list_prefix_sized(&self.store, "groups").await?, "groups/", true);
        let blobs = list_prefix_sized(&self.store, "blobs").await?;
        let (blobs_bytes, blobs_files) = (blobs.iter().map(|(_, s, _)| *s).sum::<u64>(), blobs.len() as u64);

        let mut items = Vec::new();
        for (eh, (bytes, files, mt)) in edge_b {
            let pin = pin_map.get(&format!("edge:{eh}"));
            let fn_k = edge_fn.get(&eh).map(String::as_str).unwrap_or("");
            let op_name = ir_idx
                .op_name
                .get(&eh)
                .or_else(|| op_by_key.get(&eh))
                .or_else(|| op_by_key.get(fn_k))
                .cloned()
                .or_else(|| (!fn_k.is_empty() && fn_k.len() < 32).then(|| fn_k.to_owned()));
            let st = call_stats
                .get(&eh)
                .or_else(|| (!fn_k.is_empty()).then(|| call_stats.get(fn_k)).flatten())
                .or_else(|| op_name.as_deref().and_then(|o| call_stats.get(o)))
                .cloned()
                .unwrap_or_default();
            let (last_ms, hcnt) = hits.get(&eh).map_or((mt, 0), |h| (h.last_hit_ms, h.hit_count));
            let sc = round_score(score_edge(bytes, &st, last_ms, hcnt, now_ms, &pricing));
            let mut rset = ir_idx.runs.remove(&eh).unwrap_or_default();
            if let Some(op) = &op_name {
                for j in &jobs {
                    if j.tlane.as_deref().is_some_and(|t| t.contains(op.as_str()))
                        || j.targets.contains(op.as_str())
                    {
                        rset.insert(j.id.to_string());
                    }
                }
            }
            let runs: Vec<String> = rset.into_iter().take(20).collect();
            let status = if pin.is_some() || runs.iter().any(|r| pinned_jobs.contains(r)) {
                "pinned"
            } else if active_leases > 0 || runs.iter().any(|r| running_jobs.contains(r)) {
                "active"
            } else if runs.iter().any(|r| tagged_jobs.contains(r)) {
                "tagged"
            } else if sc.overdue {
                "overdue"
            } else {
                "keep"
            };
            let label = pin
                .and_then(|p| p.label.clone())
                .or_else(|| ir_idx.label.get(&eh).cloned())
                .or_else(|| op_name.clone())
                .unwrap_or_else(|| eh.chars().take(12).collect());
            items.push(CacheSummaryItem {
                key: format!("edge:{eh}"),
                kind: "edge".into(),
                hash: eh,
                label,
                op_name,
                bytes,
                files,
                cells: st.rows_computed,
                cpu_s: (st.cpu_s * 1000.0).round() / 1000.0,
                gpu_s: (st.gpu_s * 1000.0).round() / 1000.0,
                cache_hits: hcnt,
                last_hit_ms: last_ms,
                status: status.into(),
                protected: matches!(status, "pinned" | "tagged" | "active"),
                runs,
                score: sc,
            });
        }
        for (gh, (bytes, files, mt)) in group_b {
            if sys_groups.contains(&gh) {
                continue;
            }
            let pin = pin_map.get(&format!("group:{gh}"));
            let known_src = group_src.get(&gh);
            let orphan = known_src.is_none();
            let mut sc = round_score(score_edge(bytes, &EdgeCallStats::default(), mt, 0, now_ms, &pricing));
            (sc.breakeven_days, sc.keep_ratio, sc.overdue) = (0.0, 0.0, orphan && pin.is_none());
            let label = pin
                .and_then(|p| p.label.clone())
                .or_else(|| known_src.cloned())
                .unwrap_or_else(|| format!("Orphaned ({})", &gh[..gh.len().min(8)]));
            items.push(CacheSummaryItem {
                key: format!("group:{gh}"),
                kind: "group".into(),
                hash: gh,
                label,
                bytes,
                files,
                last_hit_ms: mt,
                status: if pin.is_some() {
                    "pinned"
                } else if orphan {
                    "overdue"
                } else {
                    "keep"
                }
                .into(),
                protected: pin.is_some(),
                score: sc,
                ..Default::default()
            });
        }

        let mut attributed_blobs = 0u64;
        let pack_rows = query(
            "SELECT owner_ref, COALESCE(SUM(size), 0) FROM packs \
             WHERE owner_ref IS NOT NULL AND owner_ref != '' GROUP BY owner_ref",
        )
        .fetch_all(ve.pool())
        .await
        .unwrap_or_default();
        for r in pack_rows {
            let (raw_owner, sz): (String, i64) = (r.get(0), r.get(1));
            let sz = sz.max(0) as u64;
            if sz == 0 {
                continue;
            }
            let lbl = short_name(raw_owner.trim_start_matches("orphan:"));
            let prefix = format!("{lbl}.");
            let idx = items
                .iter()
                .position(|i| i.kind == "group" && i.label == lbl)
                .or_else(|| items.iter().position(|i| i.label == lbl || i.label.starts_with(&prefix)));
            if let Some(i) = idx {
                items[i].bytes += sz;
                items[i].score.storage_usd_mo = pricing.storage_usd_mo(items[i].bytes);
                attributed_blobs += sz;
            }
        }
        let unattributed_blobs = blobs_bytes.saturating_sub(attributed_blobs);

        items.sort_by(|a, b| {
            a.protected
                .cmp(&b.protected)
                .then(a.score.keep_ratio.total_cmp(&b.score.keep_ratio))
                .then(b.bytes.cmp(&a.bytes))
        });
        let (eb, gb, pb, rb) = items.iter().fold((0, 0, 0, 0), |(e, g, p, r), i| {
            let ie = i.kind == "edge";
            (
                e + u64::from(ie) * i.bytes,
                g + u64::from(i.kind == "group") * i.bytes,
                p + u64::from(i.protected) * i.bytes,
                r + u64::from(!i.protected && ie) * i.bytes,
            )
        });
        let total_bytes = eb + gb + unattributed_blobs;
        let ov_it = || items.iter().filter(|i| !i.protected && i.score.overdue && i.kind == "edge");
        Ok(CacheSummaryReport {
            total_bytes,
            edges_bytes: eb,
            groups_bytes: gb,
            blobs_bytes: unattributed_blobs,
            blobs_files,
            protected_bytes: pb,
            reclaimable_bytes: rb,
            total_storage_usd_mo: pricing.storage_usd_mo(total_bytes),
            protected_recompute_usd: items
                .iter()
                .filter(|i| i.protected)
                .map(|i| i.score.recompute_usd)
                .sum(),
            compute_saved_usd: items.iter().map(|i| i.score.recompute_usd).sum(),
            overdue_bytes: ov_it().map(|i| i.bytes).sum(),
            overdue_usd_mo: ov_it().map(|i| i.score.storage_usd_mo).sum(),
            pinned_count: pins.len() + pinned_jobs.len(),
            pins,
            pricing,
            items,
        })
    }

    async fn ve_label_maps(
        &self,
    ) -> (BTreeMap<String, String>, BTreeMap<String, String>, BTreeSet<String>, BTreeSet<String>) {
        let p = self.catalog.ve().pool();
        let q_pair = |sql: &'static str| async move { query(sql).fetch_all(p).await.unwrap_or_default() };
        let ef = q_pair("SELECT DISTINCT edge_hash, canon_fn FROM supergroup_done WHERE canon_fn != ''")
            .await
            .into_iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect();
        let (mut gs, mut sys_g) = (BTreeMap::new(), BTreeSet::new());
        for r in q_pair("SELECT DISTINCT group_hash, source_id FROM sources").await {
            let (gh, src): (String, String) = (r.get(0), r.get(1));
            if src.starts_with("fg.") {
                sys_g.insert(gh);
            } else {
                gs.insert(gh, short_name(&src));
            }
        }
        let tg = q_pair("SELECT DISTINCT job_id FROM tags").await.into_iter().map(|r| r.get(0)).collect();
        (ef, gs, sys_g, tg)
    }

    pub(crate) async fn cache_summary_json(&self, pricing_json: Option<&str>) -> Result<String> {
        let patch: Option<PricingPatch> = match pricing_json {
            Some(s) if !s.trim().is_empty() => {
                Some(serde_json::from_str(s).map_err(|e| Error::Invalid(e.to_string()))?)
            }
            _ => None,
        };
        let rep = self.cache_summary_report(merge_pricing(patch)).await?;
        serde_json::to_string(&rep).map_err(|e| Error::Failed(e.to_string()))
    }
}
