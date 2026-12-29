use serde::{Deserialize, Serialize};
use tl_core::{Result, invalid};

pub const MIN_ORPHAN_GRACE_S: u64 = 3600;
const ONE_MIB: u64 = 1 << 20;

fn default_one() -> f64 {
    1.0
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum Eviction {
    #[default]
    Manual,
    Ttl {
        #[serde(rename = "ttl")]
        seconds: u64,
    },
    BreakEven {
        #[serde(rename = "min_break_even")]
        min_days: f64,
    },
    Budget {
        #[serde(rename = "max_storage")]
        max_bytes: u64,
        #[serde(rename = "min_break_even")]
        min_break_even_days: f64,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct GcPolicy {
    #[serde(flatten)]
    pub eviction: Eviction,
    #[serde(default)]
    pub keep_history: u64,
    #[serde(default)]
    pub orphan_grace_s: u64,
    #[serde(default)]
    pub protect_branches: tl_core::Set<String>,
    #[serde(default)]
    pub protect_tags: tl_core::Set<String>,
    #[serde(default)]
    pub keep_branch_tips: Option<u64>,
    #[serde(default)]
    pub keep_failed: Option<u64>,
    #[serde(default)]
    pub gc_pricing: Option<CostPricing>,
    /// Apply this policy once a day while the store's owner runs.
    #[serde(default)]
    pub auto: bool,
}

/// Per-worker or per-profile overrides for machine and network pricing.
/// Any omitted field falls back to the store-wide global value in `CostPricing`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerPricing {
    #[serde(default)]
    pub worker_usd_per_s: Option<f64>,
    #[serde(default)]
    pub upload_mb_per_s: Option<f64>,
    #[serde(default)]
    pub upload_usd_per_gb: Option<f64>,
    #[serde(default)]
    pub egress_usd_per_gb: Option<f64>,
}

impl WorkerPricing {
    pub fn valid(&self) -> bool {
        [self.worker_usd_per_s, self.upload_mb_per_s, self.upload_usd_per_gb, self.egress_usd_per_gb]
            .into_iter()
            .flatten()
            .all(|n| n.is_finite() && n >= 0.0)
    }
}

/// Shared store-level and per-operation pricing parameters used by both
/// write-time `auto` persistence planning and GC break-even eviction.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CostPricing {
    pub storage_usd_per_gb_day: f64,
    pub worker_usd_per_s: f64,
    #[serde(default)]
    pub upload_usd_per_gb: f64,
    #[serde(default)]
    pub egress_usd_per_gb: f64,
    #[serde(default)]
    pub upload_mb_per_s: f64,
    #[serde(default)]
    pub input_usd: f64,
    #[serde(default = "default_one")]
    pub expected_reuses: f64,
    #[serde(default)]
    pub recovery_savings_usd: f64,
    #[serde(default)]
    pub restore_usd: f64,
    #[serde(default)]
    pub write_usd: f64,
    #[serde(default = "default_one")]
    pub retention_days: f64,
    #[serde(default)]
    pub maintenance_usd: f64,
    #[serde(default = "default_one", rename = "min_break_even")]
    pub min_break_even_days: f64,
    #[serde(default, skip_serializing_if = "tl_core::Map::is_empty")]
    pub workers: tl_core::Map<String, WorkerPricing>,
}

impl Default for CostPricing {
    fn default() -> Self {
        Self {
            storage_usd_per_gb_day: 0.0,
            worker_usd_per_s: 0.0,
            upload_usd_per_gb: 0.0,
            egress_usd_per_gb: 0.0,
            upload_mb_per_s: 0.0,
            input_usd: 0.0,
            expected_reuses: 1.0,
            recovery_savings_usd: 0.0,
            restore_usd: 0.0,
            write_usd: 0.0,
            retention_days: 1.0,
            maintenance_usd: 0.0,
            min_break_even_days: 1.0,
            workers: tl_core::Map::new(),
        }
    }
}

/// Observed work and payload metrics fed into the shared cost model.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CostSample {
    pub rows: u64,
    pub rows_cached: u64,
    pub worker_s: f64,
    pub bytes: u64,
    pub usd: f64,
    pub upload_s: f64,
    pub upload_bytes: u64,
}

impl CostPricing {
    pub fn valid(&self) -> bool {
        [
            self.storage_usd_per_gb_day,
            self.worker_usd_per_s,
            self.upload_usd_per_gb,
            self.egress_usd_per_gb,
            self.upload_mb_per_s,
            self.input_usd,
            self.expected_reuses,
            self.recovery_savings_usd,
            self.restore_usd,
            self.write_usd,
            self.retention_days,
            self.maintenance_usd,
            self.min_break_even_days,
        ]
        .iter()
        .all(|n| n.is_finite() && *n >= 0.0)
            && self.workers.values().all(WorkerPricing::valid)
    }

    /// Apply a single worker/profile override over the global defaults.
    pub fn for_worker(&self, key: &str) -> Self {
        let mut resolved = self.clone();
        resolved.workers.clear();
        if let Some(w) = self.workers.get(key) {
            if let Some(v) = w.worker_usd_per_s {
                resolved.worker_usd_per_s = v;
            }
            if let Some(v) = w.upload_mb_per_s {
                resolved.upload_mb_per_s = v;
            }
            if let Some(v) = w.upload_usd_per_gb {
                resolved.upload_usd_per_gb = v;
            }
            if let Some(v) = w.egress_usd_per_gb {
                resolved.egress_usd_per_gb = v;
            }
        }
        resolved
    }

    /// Resolve effective pricing for an operation's `profile` or recorded
    /// per-worker `placements` (`worker_id -> (rows, worker_s)`), falling back
    /// to store-wide global values whenever no per-worker entry matches.
    pub fn resolve(&self, profile: Option<&str>, placements: &tl_core::Map<String, (u64, f64)>) -> Self {
        if self.workers.is_empty() {
            return self.clone();
        }
        if let Some(p) = profile
            && self.workers.contains_key(p)
        {
            return self.for_worker(p);
        }
        if placements.is_empty() || !placements.keys().any(|w| self.workers.contains_key(w)) {
            return self.clone();
        }
        let mut resolved = self.clone();
        resolved.workers.clear();
        let (mut total_s, mut weighted_worker_usd) = (0.0, 0.0);
        let (mut total_rows, mut weighted_upload_usd, mut weighted_egress_usd) = (0.0, 0.0, 0.0);
        let (mut bw_rows, mut weighted_inv_mb_s) = (0.0, 0.0);
        for (worker, &(rows, secs)) in placements {
            let w = self.workers.get(worker);
            let rate = w.and_then(|o| o.worker_usd_per_s).unwrap_or(self.worker_usd_per_s);
            if secs.is_finite() && secs > 0.0 {
                total_s += secs;
                weighted_worker_usd += secs * rate;
            }
            let r = rows as f64;
            if r > 0.0 {
                total_rows += r;
                weighted_upload_usd +=
                    r * w.and_then(|o| o.upload_usd_per_gb).unwrap_or(self.upload_usd_per_gb);
                weighted_egress_usd +=
                    r * w.and_then(|o| o.egress_usd_per_gb).unwrap_or(self.egress_usd_per_gb);
                let mb_s = w.and_then(|o| o.upload_mb_per_s).unwrap_or(self.upload_mb_per_s);
                if mb_s > 0.0 {
                    bw_rows += r;
                    weighted_inv_mb_s += r / mb_s;
                }
            }
        }
        if total_s > 0.0 {
            resolved.worker_usd_per_s = weighted_worker_usd / total_s;
        }
        if total_rows > 0.0 {
            resolved.upload_usd_per_gb = weighted_upload_usd / total_rows;
            resolved.egress_usd_per_gb = weighted_egress_usd / total_rows;
            if bw_rows > 0.0 && weighted_inv_mb_s > 0.0 {
                // Harmonic mean weighted by row share so total transfer time matches sum(bytes_i / mb_s_i).
                resolved.upload_mb_per_s = bw_rows / weighted_inv_mb_s;
            }
        }
        resolved
    }

    /// Recompute cost in USD for the measured sample (measured USD overrides
    /// `worker_s * worker_usd_per_s` when present).
    pub fn compute_usd(&self, sample: &CostSample) -> f64 {
        let base = if sample.usd > 0.0 { sample.usd } else { self.worker_usd_per_s * sample.worker_s };
        base + self.input_usd * sample.rows as f64
    }

    /// Ongoing daily storage cost in USD for `bytes`.
    pub fn storage_usd_per_day(&self, bytes: u64) -> f64 {
        (bytes as f64 / 1e9) * self.storage_usd_per_gb_day
    }

    /// Transfer and write overhead in USD incurred when persisting `sample`.
    pub fn upload_cost_usd(&self, sample: &CostSample) -> f64 {
        let transfer_bytes = if sample.upload_bytes > 0 { sample.upload_bytes } else { sample.bytes };
        let gb = transfer_bytes as f64 / 1e9;
        let upload_s = if sample.upload_s > 0.0 {
            sample.upload_s
        } else if self.upload_mb_per_s > 0.0 {
            transfer_bytes as f64 / (self.upload_mb_per_s * 1e6)
        } else {
            0.0
        };
        self.write_usd * sample.rows as f64 + gb * self.upload_usd_per_gb + upload_s * self.worker_usd_per_s
    }

    /// Restore/download cost in USD incurred on a cache hit.
    pub fn restore_cost_usd(&self, sample: &CostSample) -> f64 {
        self.restore_usd * sample.rows as f64 + (sample.bytes as f64 / 1e9) * self.egress_usd_per_gb
    }

    /// GC-time break-even in days: upload is already sunk, so compare ongoing
    /// daily storage cost against future recompute + transfer cost.
    pub fn break_even_days(&self, sample: &CostSample) -> f64 {
        if !self.valid() {
            return f64::INFINITY;
        }
        let per_day = self.storage_usd_per_day(sample.bytes);
        if per_day <= 0.0 {
            return f64::INFINITY;
        }
        let rebuild = self.compute_usd(sample) + (sample.bytes as f64 / 1e9) * self.egress_usd_per_gb;
        rebuild / per_day
    }

    /// Write-time persistence decision for `PersistMode::Auto`: returns `false`
    /// only when dropping the intermediate beats persisting it on both retention
    /// gain and break-even threshold. Conservatively returns `true` on missing
    /// or invalid evidence.
    pub fn should_store(&self, sample: &CostSample) -> bool {
        if !self.valid()
            || self.storage_usd_per_gb_day <= 0.0
            || sample.rows == 0
            || sample.rows_cached != 0
            || sample.bytes <= sample.rows.saturating_mul(ONE_MIB)
            || !sample.worker_s.is_finite()
            || sample.worker_s <= 0.0
            || !sample.upload_s.is_finite()
            || sample.upload_s < 0.0
        {
            return true;
        }
        let rows = sample.rows as f64;
        let per_day = self.storage_usd_per_day(sample.bytes);
        let compute = self.compute_usd(sample);
        let restore = self.restore_cost_usd(sample);
        let write = self.upload_cost_usd(sample);
        let gain = self.expected_reuses * (compute - restore) + self.recovery_savings_usd * rows
            - write
            - per_day * self.retention_days
            - self.maintenance_usd * rows;
        let break_even = self.break_even_days(sample);
        !(gain.is_finite() && gain < 0.0 && break_even < self.min_break_even_days)
    }
}

impl GcPolicy {
    pub fn grace_s(&self) -> u64 {
        self.orphan_grace_s.max(MIN_ORPHAN_GRACE_S)
    }

    /// Seconds that a replaced version stays, whatever else the policy says.
    pub fn history_s(&self) -> u64 {
        self.keep_history.max(self.grace_s())
    }

    pub fn validate(&self) -> Result<()> {
        if let Some(price) = &self.gc_pricing
            && (!price.valid()
                || price.storage_usd_per_gb_day <= 0.
                || price.worker_usd_per_s <= 0.
                || price.workers.values().any(|w| w.worker_usd_per_s.is_some_and(|v| v <= 0.)))
        {
            return Err(invalid("expected positive finite storage and worker prices"));
        }
        if self.auto && self.eviction == Eviction::Manual && self.keep_failed.is_none() {
            return Err(invalid("an automatic cleanup needs a mode or keep_failed"));
        }
        let days = match self.eviction {
            Eviction::BreakEven { min_days } => min_days,
            Eviction::Budget { min_break_even_days, .. } => min_break_even_days,
            _ => return Ok(()),
        };
        if !days.is_finite() || days < 0. || self.gc_pricing.is_none() {
            return Err(invalid("expected nonnegative min_break_even days and gc_pricing"));
        }
        Ok(())
    }
}

/// A stored result that the code of a branch no longer has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcCandidate {
    pub execution: String,
    pub port: String,
    pub bytes: u64,
    /// When the branch got a version without it, in milliseconds since the epoch.
    pub replaced_ms: u64,
    /// The history of the branch never expires.
    pub protected: bool,
}
