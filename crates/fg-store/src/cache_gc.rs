//! Name-independent Value-Edge cache pinning (`cache_pins`), hit tracking (`edge_hits`),
//! and dollar-priced break-even GC (`CachePricing`, `plan_dollar_gc`).

use crate::{
    Ctx,
    commit::StoreCatalog,
    compact::extract_snapshot_refs,
    objstore::{Store, store_error},
    store as vs,
};
use fg_model::{Error, Result};
use futures::TryStreamExt;
use object_store::{ObjectStore, path::Path as ObjPath};
use serde::{Deserialize, Serialize};
use sqlx::{Row, query};
use std::collections::{BTreeMap, BTreeSet};

const MS_PER_DAY: f64 = 86_400_000.0;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CachePin {
    pub pin_key: String,
    pub kind: String,
    pub label: Option<String>,
    pub created_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeHit {
    pub edge_hash: String,
    pub last_hit_ms: i64,
    pub hit_count: u64,
}

/// Dollar pricing parameters for cache economics (never enters any op key).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CachePricing {
    pub storage_usd_per_gb_month: f64,
    pub cpu_usd_per_hr: f64,
    pub gpu_usd_per_hr: f64,
    pub gpu_tiers: BTreeMap<String, f64>,
    pub op_cost_usd_per_1k_rows: BTreeMap<String, f64>,
}

impl Default for CachePricing {
    fn default() -> Self {
        let tiers = [
            ("4090", 0.8),
            ("L4", 0.8),
            ("A10G", 0.8),
            ("A100", 1.8),
            ("L40S", 1.8),
            ("H100", 3.0),
            ("H200", 3.0),
        ];
        Self {
            storage_usd_per_gb_month: 0.015, // Cloudflare R2 default ($0.023 S3, $0.10 NVMe)
            cpu_usd_per_hr: 0.20,
            gpu_usd_per_hr: 1.20,
            gpu_tiers: tiers.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
            op_cost_usd_per_1k_rows: BTreeMap::new(),
        }
    }
}

impl CachePricing {
    pub fn gpu_rate(&self, model: Option<&str>) -> f64 {
        let Some(m) = model.filter(|s| !s.trim().is_empty()) else { return self.gpu_usd_per_hr };
        let up = m.to_ascii_uppercase();
        self.gpu_tiers
            .iter()
            .find(|(k, _)| up.contains(&k.to_ascii_uppercase()))
            .map_or(self.gpu_usd_per_hr, |(_, &v)| v)
    }

    pub fn storage_usd_mo(&self, bytes: u64) -> f64 {
        (bytes as f64 / 1e9) * self.storage_usd_per_gb_month.max(0.0)
    }

    pub fn recompute_usd(&self, stats: &EdgeCallStats) -> f64 {
        let cpu = (stats.cpu_s.max(0.0) / 3600.0) * self.cpu_usd_per_hr.max(0.0);
        let gpu = (stats.gpu_s.max(0.0) / 3600.0) * self.gpu_rate(stats.gpu_model.as_deref()).max(0.0);
        let api = stats
            .op_name
            .as_deref()
            .and_then(|op| self.op_cost_usd_per_1k_rows.get(op))
            .map_or(0.0, |&rate| (stats.rows_computed as f64 / 1000.0) * rate.max(0.0));
        cpu + gpu + api
    }
}

/// Miss-only compute stats for an edge (`rows_out > rows_cached`, never cache-hit calls).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct EdgeCallStats {
    pub op_name: Option<String>,
    pub cpu_s: f64,
    pub gpu_s: f64,
    pub gpu_model: Option<String>,
    pub rows_computed: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct EdgeScore {
    pub storage_usd_mo: f64,
    pub recompute_usd: f64,
    pub breakeven_days: f64,
    pub idle_days: f64,
    pub keep_ratio: f64,
    pub overdue: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum CacheGcMode {
    Budget { max_bytes: Option<u64>, max_usd_mo: Option<f64>, retention_ms: Option<i64> },
    Overdue { min_grace_ms: i64 },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EdgeGcCandidate {
    pub container_ref: String,
    pub edge_hash: String,
    pub op_name: Option<String>,
    pub bytes: u64,
    #[serde(flatten)]
    pub score: EdgeScore,
    pub cache_hits: u64,
    pub protected: bool,
    pub protection_reason: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CacheGcPlan {
    pub total_bytes: u64,
    pub protected_bytes: u64,
    pub reclaimable_bytes: u64,
    pub reclaimable_usd_mo: f64,
    pub total_recompute_usd: f64,
    pub candidates: Vec<EdgeGcCandidate>,
    pub evict_refs: Vec<String>,
    pub dry_run: bool,
}

/// Computes dollar storage cost, recompute value, break-even horizon, and dimensionless keep ratio.
pub fn score_edge(
    bytes: u64,
    stats: &EdgeCallStats,
    last_hit_ms: i64,
    hit_count: u64,
    now_ms: i64,
    pricing: &CachePricing,
) -> EdgeScore {
    let (storage_usd_mo, recompute_usd) = (pricing.storage_usd_mo(bytes), pricing.recompute_usd(stats));
    let breakeven_days = if storage_usd_mo > 1e-12 {
        (30.0 * recompute_usd / storage_usd_mo).min(365_000.0)
    } else {
        365_000.0
    };
    let idle_days = ((now_ms.saturating_sub(last_hit_ms)) as f64 / MS_PER_DAY).max(0.0);
    let keep_ratio = (breakeven_days / idle_days.max(1.0)) * (1.0 + (1.0 + hit_count as f64).ln());
    let overdue = idle_days >= 1.0 && keep_ratio < 1.0;
    EdgeScore { storage_usd_mo, recompute_usd, breakeven_days, idle_days, keep_ratio, overdue }
}

fn edge_hash_of(path: &str) -> Option<&str> {
    path.strip_prefix("edges/")?.split('/').next().filter(|s| !s.is_empty())
}

/// Lists `(path, size_bytes, last_modified_ms)` for all objects under `prefix`.
pub async fn list_prefix_sized(store: &Store, prefix: &str) -> Result<Vec<(String, u64, i64)>> {
    let items: Vec<_> =
        store.inner.list(Some(&ObjPath::from(prefix))).try_collect().await.map_err(store_error)?;
    let map =
        |m: object_store::ObjectMeta| (m.location.to_string(), m.size, m.last_modified.timestamp_millis());
    Ok(items.into_iter().map(map).collect())
}

impl StoreCatalog {
    pub async fn pin_cache_key(
        &self,
        pin_key: &str,
        kind: &str,
        label: Option<&str>,
        now_ms: i64,
    ) -> Result<()> {
        if !matches!(kind, "edge" | "group" | "job") {
            return Err(Error::Invalid(format!("invalid cache pin kind `{kind}` (expected edge|group|job)")));
        }
        if pin_key.trim().is_empty() {
            return Err(Error::Invalid("pin_key cannot be empty".into()));
        }
        let q = "INSERT OR REPLACE INTO cache_pins (pin_key, kind, label, created_ms) VALUES (?1,?2,?3,?4)";
        query(q)
            .bind(pin_key)
            .bind(kind)
            .bind(label)
            .bind(now_ms)
            .execute(&self.pool)
            .await
            .ctx("pin_cache")?;
        self.mark_dirty();
        Ok(())
    }

    pub async fn unpin_cache_key(&self, pin_key: &str) -> Result<bool> {
        let q = "DELETE FROM cache_pins WHERE pin_key = ?1";
        let n = query(q).bind(pin_key).execute(&self.pool).await.ctx("unpin_cache")?.rows_affected();
        if n > 0 {
            self.mark_dirty();
        }
        Ok(n > 0)
    }

    pub async fn list_cache_pins(&self) -> Result<Vec<CachePin>> {
        let rows = self
            .all("SELECT pin_key, kind, label, created_ms FROM cache_pins ORDER BY created_ms DESC")
            .await?;
        let to_pin = |r: sqlx::sqlite::SqliteRow| CachePin {
            pin_key: r.get(0),
            kind: r.get(1),
            label: r.get(2),
            created_ms: r.get(3),
        };
        Ok(rows.into_iter().map(to_pin).collect())
    }

    pub async fn record_edge_hit(&self, edge_hash: &str, now_ms: i64) -> Result<()> {
        let q = "INSERT INTO edge_hits VALUES (?1,?2,1) ON CONFLICT(edge_hash) DO UPDATE SET last_hit_ms=MAX(last_hit_ms,excluded.last_hit_ms),hit_count=hit_count+1";
        query(q).bind(edge_hash).bind(now_ms).execute(&self.pool).await.ctx("record_edge_hit").map(drop)
    }

    pub async fn edge_hits_map(&self) -> Result<BTreeMap<String, EdgeHit>> {
        let rows = self.all("SELECT edge_hash, last_hit_ms, hit_count FROM edge_hits").await?;
        Ok(rows
            .into_iter()
            .map(|r| {
                let h: String = r.get(0);
                (
                    h.clone(),
                    EdgeHit {
                        edge_hash: h,
                        last_hit_ms: r.get(1),
                        hit_count: r.get::<i64, _>(2).max(0) as u64,
                    },
                )
            })
            .collect())
    }

    /// Extends `live` with containers protected by `cache_pins` and pinned/tagged runs (`runs` + `tags`).
    pub async fn extend_pinned_cache_refs(&self, store: &Store, live: &mut BTreeSet<String>) -> Result<()> {
        for pin in self.list_cache_pins().await? {
            if let Some(hex) = pin.pin_key.strip_prefix("group:") {
                live.insert(format!("groups/{hex}.lance"));
            } else if let Some(hex) = pin.pin_key.strip_prefix("edge:") {
                live.extend(
                    list_prefix_sized(store, &format!("edges/{hex}")).await?.into_iter().map(|(l, _, _)| l),
                );
            }
        }
        let q = "SELECT r.run_id, r.snapshot_inline, r.snapshot_path FROM runs r WHERE r.pinned=1 OR r.run_id IN (SELECT job_id FROM tags)";
        for r in self.all(q).await? {
            let rid: String = r.get(0);
            let raw = match (r.get::<Option<Vec<u8>>, _>(1), r.get::<Option<String>, _>(2)) {
                (Some(b), _) => Some(b),
                (None, Some(_)) => vs::load_run_snapshot(store, self, &rid).await?,
                _ => None,
            };
            if let Some(b) = raw {
                extract_snapshot_refs(&b, live);
            }
        }
        Ok(())
    }

    /// Computes the full never-evict set: active leases, pinned/tagged runs, `cache_pins`, `external_pins`.
    pub async fn protected_cache_set(&self, store: &Store, now_ms: i64) -> Result<BTreeSet<String>> {
        let mut live = BTreeSet::new();
        for r in self.all("SELECT container_ref FROM external_pins").await? {
            live.insert(r.get::<String, _>(0));
        }
        self.extend_pinned_cache_refs(store, &mut live).await?;
        let active: i64 = query("SELECT COUNT(*) FROM leases WHERE expires_ms > ?1")
            .bind(now_ms)
            .fetch_one(&self.pool)
            .await
            .ctx("active leases")?
            .get(0);
        let has_jobs =
            self.one("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1", "jobs").await?.is_some();
        let running = has_jobs
            && !self.all("SELECT 1 FROM jobs WHERE status IN ('queued','running') LIMIT 1").await?.is_empty();
        if active > 0 || running {
            live.extend(list_prefix_sized(store, "edges").await?.into_iter().map(|(l, _, _)| l));
        }
        if has_jobs {
            for r in self.all("SELECT ir FROM jobs WHERE (pinned=1 OR id IN (SELECT job_id FROM tags)) AND ir IS NOT NULL").await? {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&r.get::<String, _>(0))
                    && let Some(m) = v.get("edge_hashes").and_then(|x| x.as_object())
                {
                    for eh in m.values().filter_map(|x| x.as_str()) {
                        live.extend(list_prefix_sized(store, &format!("edges/{eh}")).await?.into_iter().map(|(l, _, _)| l));
                    }
                }
            }
        }
        Ok(live)
    }

    /// Dollar-priced break-even GC over `edges/`. Never deletes `jobs`, `ops`, `calls`, or `tags`.
    pub async fn plan_dollar_gc(
        &self,
        store: &Store,
        call_stats: &BTreeMap<String, EdgeCallStats>,
        pricing: &CachePricing,
        mode: CacheGcMode,
        now_ms: i64,
        dry_run: bool,
    ) -> Result<CacheGcPlan> {
        let protected = self.protected_cache_set(store, now_ms).await?;
        let pinned_edges: BTreeSet<String> = self
            .list_cache_pins()
            .await?
            .into_iter()
            .filter_map(|p| p.pin_key.strip_prefix("edge:").map(str::to_owned))
            .collect();
        let hits = self.edge_hits_map().await?;
        let items = list_prefix_sized(store, "edges").await?;
        let mut plan = CacheGcPlan { dry_run, ..Default::default() };
        for (loc, bytes, mtime_ms) in items {
            let Some(eh) = edge_hash_of(&loc).map(str::to_owned) else { continue };
            let stats = call_stats.get(&eh).cloned().unwrap_or_default();
            let (last_ms, hit_count) = hits.get(&eh).map_or((mtime_ms, 0), |h| (h.last_hit_ms, h.hit_count));
            let sc = score_edge(bytes, &stats, last_ms, hit_count, now_ms, pricing);
            let is_prot = protected.contains(&loc) || pinned_edges.contains(&eh);
            let reason = pinned_edges
                .contains(&eh)
                .then(|| "pinned_edge".into())
                .or_else(|| is_prot.then(|| "protected".into()));
            plan.total_bytes += bytes;
            plan.total_recompute_usd += sc.recompute_usd;
            if is_prot {
                plan.protected_bytes += bytes;
            }
            plan.candidates.push(EdgeGcCandidate {
                container_ref: loc,
                edge_hash: eh,
                op_name: stats.op_name,
                bytes,
                score: sc,
                cache_hits: hit_count,
                protected: is_prot,
                protection_reason: reason,
            });
        }
        plan.candidates.sort_by(|a, b| a.score.keep_ratio.total_cmp(&b.score.keep_ratio));

        let (mut rem_bytes, mut rem_usd) = (plan.total_bytes, pricing.storage_usd_mo(plan.total_bytes));
        for c in plan.candidates.iter().filter(|c| !c.protected) {
            let evict = match &mode {
                CacheGcMode::Overdue { min_grace_ms } => {
                    c.score.overdue && (c.score.idle_days * MS_PER_DAY) >= (*min_grace_ms as f64)
                }
                CacheGcMode::Budget { max_bytes, max_usd_mo, retention_ms } => {
                    max_bytes.is_some_and(|cap| rem_bytes > cap)
                        || max_usd_mo.is_some_and(|cap| rem_usd > cap)
                        || retention_ms.is_some_and(|ret| (c.score.idle_days * MS_PER_DAY) >= (ret as f64))
                }
            };
            if evict {
                rem_bytes = rem_bytes.saturating_sub(c.bytes);
                rem_usd = (rem_usd - c.score.storage_usd_mo).max(0.0);
                plan.reclaimable_bytes += c.bytes;
                plan.reclaimable_usd_mo += c.score.storage_usd_mo;
                plan.evict_refs.push(c.container_ref.clone());
            }
        }
        if !dry_run && !plan.evict_refs.is_empty() {
            store.delete(plan.evict_refs.iter().map(|l| ObjPath::from(l.as_str())).collect()).await?;
            for eh in plan.evict_refs.iter().filter_map(|l| edge_hash_of(l)).collect::<BTreeSet<_>>() {
                query("DELETE FROM supergroup_done WHERE edge_hash = ?1")
                    .bind(eh)
                    .execute(&self.pool)
                    .await
                    .ctx("clear_sg")?;
            }
            self.mark_dirty();
        }
        Ok(plan)
    }
}

#[cfg(test)]
#[path = "tests/cache_gc.rs"]
mod tests;
