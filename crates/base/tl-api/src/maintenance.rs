use serde::{Deserialize, Serialize};
use tl_core::{Result, invalid};
use tl_run::Eviction;

mod removal;
#[cfg(test)]
mod tests;
pub use removal::{Consumer, Removal, RemovalPreview};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Maintenance {
    Policy(Option<String>),
    Gc(Gc),
    Diff { range: String },
    Pin { target: String, reference: Option<String> },
    Pins,
    Unpin(String),
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Gc {
    pub dry_run: bool,
    /// Withdraw this table or column instead of what the policy selects.
    pub drop: Option<String>,
    pub branch: String,
    /// A dry run under this policy, which is never stored.
    #[serde(default)]
    pub policy: Option<String>,
    /// Go on only if nothing changed since the dry run that returned this.
    #[serde(default)]
    pub stamp: Option<u64>,
    /// Leave the single candidates out of the answer.
    #[serde(default)]
    pub brief: bool,
    #[serde(default)]
    pub mode: CollectionMode,
}

impl Gc {
    /// Fail if parts of it contradict each other.
    pub fn check(&self) -> Result<()> {
        if self.policy.is_some() && !self.dry_run {
            return Err(invalid("only a dry run takes another policy"));
        }
        if self.drop.is_some() && self.mode != CollectionMode::Manual {
            return Err(invalid("mode cannot be used with drop"));
        }
        Ok(())
    }
}

/// How much a collection does.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CollectionMode {
    #[default]
    Manual,
    Auto,
    Compact,
    Full,
}

impl Change {
    /// What a policy makes of a result that the code no longer has.
    pub fn candidate(found: tl_run::GcCandidate, policy: &tl_run::GcPolicy, now_ms: u64) -> Self {
        let (now, replaced_at) = (now_ms / 1000, found.replaced_ms / 1000);
        let eligible_at = replaced_at.saturating_add(policy.history_s());
        let kept = "the code no longer has it, but its history is still kept";
        let (selected, reason) = match policy.eviction {
            _ if found.protected => {
                (false, "the code no longer has it, kept by a protected branch, pin, or tag")
            }
            Eviction::Manual => (false, "the code no longer has it, no automatic eviction rule is set"),
            Eviction::Ttl { seconds } => match eligible_at.max(replaced_at.saturating_add(seconds)) < now {
                true => (true, "the code no longer has it, and its time is over"),
                false => (false, kept),
            },
            // Only a collection knows the costs of each version.
            Eviction::BreakEven { .. } | Eviction::Budget { .. } if eligible_at < now => {
                (false, "the code no longer has it, evaluated by rebuild cost during cleanup")
            }
            Eviction::BreakEven { .. } | Eviction::Budget { .. } => (false, kept),
        };
        Self::Candidate {
            execution: found.execution,
            port: found.port,
            bytes: found.bytes,
            rebuild_usd: None,
            break_even_days: None,
            selected,
            reason: reason.into(),
            eligible_at,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Change {
    Policy(tl_run::GcPolicy),
    Candidate {
        execution: String,
        port: String,
        bytes: u64,
        rebuild_usd: Option<f64>,
        break_even_days: Option<f64>,
        selected: bool,
        reason: String,
        /// Seconds since the epoch when history and grace stop protecting it.
        eligible_at: u64,
    },
    Source(String),
    Operation {
        lineage: String,
        before: Option<String>,
        after: Option<String>,
    },
    /// [before, after] measurements. Missing telemetry is distinct from zero work.
    Metrics {
        lineage: String,
        rows: [Option<u64>; 2],
        bytes: [Option<u64>; 2],
        worker_s: [Option<f64>; 2],
        usd: [Option<f64>; 2],
    },
    Collection {
        dry_run: bool,
        target: Option<String>,
        protected: bool,
        retired_bytes: u64,
        expired_failures: u64,
        reclaimable_bytes: u64,
        deleted_bytes: u64,
        /// Outputs the policy selects, and their bytes.
        selected: u64,
        selected_bytes: u64,
        /// The state of the catalog this read.
        stamp: u64,
        #[serde(default)]
        mode: CollectionMode,
        /// Versions that the policy gives up, and the data that only they have.
        #[serde(default)]
        evicted_commits: u64,
        #[serde(default)]
        evicted_bytes: u64,
        /// Packs that were mostly unused and are written again without that.
        #[serde(default)]
        compacted_packs: u64,
    },
    Pin {
        kind: String,
        id: String,
        path: String,
        canonical_path: Option<String>,
        column: Option<usize>,
        port: Option<String>,
        commit: String,
        lineage: Option<String>,
        snapshot: Option<String>,
    },
    Output {
        lineage: String,
        port: String,
        block: Option<u64>,
        before: Option<String>,
        after: Option<String>,
    },
}
