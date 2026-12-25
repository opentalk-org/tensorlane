use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tl_catalog::{BaseSnapshot, InputSnapshots, KeepMap, Pricing, ProbeResult, ProbeSpec, ResolvedNode};
use tl_core::{Hash, Map, Result, Set};
use tl_graph::{LineageId, NodeId, TargetPort};
use tl_pack::Scoped;
use tl_run::{Caller, CommitId, GitRun, RunId};
use tl_work::TelemetrySnapshot;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RunStats {
    #[serde(default, skip_serializing_if = "CallHistory::is_empty")]
    pub call_history: CallHistory,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub workers: Map<String, u64>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub failures: Map<NodeId, tl_catalog::FailedAssignment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_of: Option<RunId>,
    pub plan_hash: Hash,
    pub leases: u64,
    pub cached: usize,
    pub sequence: u64,
    pub completed_rows: u64,
    pub failed_rows: u64,
    pub error: Option<tl_core::Error>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RunSelection {
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub overrides: Map<String, tl_run::Preview>,
    /// Exact fully downloaded inputs, frozen independently of the tracking aliases.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub copies: Map<String, Hash>,
    /// Frozen before dispatch. Absence of a node here forbids an automatic drop.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub auto_drops: Map<NodeId, Hash>,
    pub paths: Vec<String>,
    pub cache: Option<String>,
    pub locked: bool,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub versions: Map<u64, (TargetPort, CommitId)>,
    /// Visible physical ordinals only for historical views narrower than their port.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub version_limits: Map<u64, Set<usize>>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CommitManifest {
    /// Alias to private Git identity. No checkout or payload paths are portable.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub overrides: Map<String, tl_run::Preview>,
    /// Origin of a complete local copy. No remote grants are needed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offline: Option<tl_run::Origin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stats: Option<RunStats>,
    /// Historical producers in this Git revision, indexed by source occurrence.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub versions: Map<u64, (TargetPort, CommitId)>,
    /// Visible physical ordinals only for historical views narrower than their port.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub version_limits: Map<u64, Set<usize>>,
    pub blobs_root: Option<Hash>,
    pub id: CommitId,
    pub parent: Option<CommitId>,
    pub branch: String,
    pub created_at: u64,
    #[serde(flatten)]
    pub git: GitRun,
    pub nodes: Map<NodeId, ResolvedNode>,
    pub targets: Vec<TargetPort>,
    pub keep_map: KeepMap,
    /// See `BaseSnapshot::answers`.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub answers: Map<Hash, Vec<Hash>>,
    pub origin_stores: Map<Hash, CommitId>,
    pub eviction_epoch: u64,
    pub ops: Map<NodeId, Hash>,
    pub metrics: Map<NodeId, TelemetrySnapshot>,
    pub segments_root: Option<Hash>,
    pub status: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RefEntry {
    pub commit: CommitId,
    pub updated_at: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PinEntry {
    pub id: String,
    pub path: String,
    pub canonical_path: Option<String>,
    pub column: Option<usize>,
    pub port: Option<String>,
    pub commit: CommitId,
    pub lineage: Option<LineageId>,
    pub snapshot_hash: Option<Hash>,
    pub objects_root: Hash,
    pub created_at: u64,
}

impl PinEntry {
    pub fn kind(&self) -> &'static str {
        match (&self.lineage, self.column) {
            (Some(_), Some(_)) => "column",
            (Some(_), None) => "table",
            _ if self.id.starts_with("tag/") => "tag",
            _ => "commit",
        }
    }
}

/// One immutable view of the selected base. A branch seeded with --from
/// can have a base commit even when its destination head does not yet exist.
pub struct PlanningBase {
    /// A preview can use fetched metadata. Admission requires every download.
    pub downloads: Map<String, tl_run::Origin>,
    /// Immutable copies authenticated when this catalog snapshot was read.
    pub local_origins: Map<Hash, CommitId>,
    pub manifest: Arc<CommitManifest>,
    pub authorization: Hash,
    pub destination: Option<CommitId>,
    pub generation: u64,
    pub owner_term: u64,
    pub eviction_epoch: u64,
    pub imports: Map<NodeId, ResolvedNode>,
    pub pricing: Pricing,
}

impl PlanningBase {
    /// Build a publication fence from this authorized snapshot. Reopening
    /// the named branch here could substitute a different generation.
    pub fn head(&self, branch: String) -> Head {
        Head {
            authorization: self.authorization.clone(),
            branch,
            expected: self.destination.clone(),
            generation: self.generation,
            owner_term: self.owner_term,
            eviction_epoch: self.eviction_epoch,
        }
    }

    pub fn snapshot(&self) -> BaseSnapshot<'_> {
        BaseSnapshot {
            authorization: &self.authorization,
            destination: self.destination.as_ref(),
            generation: self.generation,
            owner_term: self.owner_term,
            imports: Some(&self.imports),
            id: &self.manifest.id,
            nodes: &self.manifest.nodes,
            ops: &self.manifest.ops,
            keep_map: &self.manifest.keep_map,
            answers: &self.manifest.answers,
        }
    }
}

/// Read-only metadata access. The store can share an existing snapshot.
/// One probe covers all selected units, recovery, versions and external inputs.
pub trait Catalog: Scoped + Sync {
    /// Pin the destination and seed together. Default to the destination head,
    /// or an empty manifest on an unborn branch. Explicit refs must resolve
    /// uniquely. A linked retry reopens its original seed and locks.
    fn base(
        &self,
        caller: &Caller,
        branch: &str,
        from: Option<&str>,
        retry: Option<&RunId>,
        selected: &Set<NodeId>,
    ) -> impl Future<Output = Result<PlanningBase>> + Send;
    /// Extend the same immutable seed after KEEP binding. Never reopen a mutable name.
    fn load_selected(
        &self,
        base: &mut PlanningBase,
        ids: &Set<NodeId>,
    ) -> impl Future<Output = Result<()>> + Send;
    /// For a retry, load the failed run's pinned inputs, order and samples.
    /// Return VersionGone if an original version is no longer available.
    fn probe(
        &self,
        base: &PlanningBase,
        spec: &ProbeSpec,
    ) -> impl Future<Output = Result<(ProbeResult, InputSnapshots)>> + Send;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Head {
    pub authorization: Hash,
    pub branch: String,
    pub expected: Option<CommitId>,
    pub generation: u64,
    pub owner_term: u64,
    pub eviction_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Publication {
    Advanced(CommitId),
    FailedRef { run: RunId, commit: CommitId, head_changed: bool },
}

pub enum RefEdit {
    Branch { head: Head, from: CommitId },
    Reset { head: Head, to: String },
    Delete { head: Head },
    Unpin(String),
}

pub enum Edit<Batch> {
    Replace { block: u64, column: usize, positions: Vec<u64>, values: Batch },
    Append(Batch),
    Upsert(Batch),
    DeleteKeys(Batch),
    ById { delete: bool, input: Batch },
}

impl<T> Edit<T> {
    pub fn by_id(&self) -> bool {
        matches!(self, Self::ById { .. })
    }
    pub fn deleting(&self) -> bool {
        matches!(self, Self::DeleteKeys(_) | Self::ById { delete: true, .. })
    }
}

pub struct FailedRun {
    pub git: GitRun,
    pub selection: RunSelection,
    pub stats: Option<RunStats>,
}

/// The first assignment of an operation lives in its existing totals.
/// Additional placements spill individual records in immutable batches.
/// Only the published run links the chain into readable history.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CallHistory {
    pub previous: Option<Hash>,
    pub job: RunId,
    pub entries: Vec<CompletedCall>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CompletedCall {
    pub op: NodeId,
    pub call: tl_work::CallInfo,
    pub activity: Option<tl_work::CallActivity>,
    pub rows: u64,
    pub cached: u64,
    pub seconds: f64,
}

impl CallHistory {
    const BATCH: usize = 64;

    fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.previous.is_none()
    }

    pub fn record<S>(
        &mut self,
        store: &crate::Owner<S>,
        job: &RunId,
        op: &NodeId,
        call: tl_work::CallInfo,
        metrics: &mut TelemetrySnapshot,
    ) -> Result<()> {
        self.job.clone_from(job);
        self.entries.push(CompletedCall {
            op: op.clone(),
            call,
            activity: metrics.activity.take(),
            rows: metrics.rows,
            cached: metrics.rows_cached,
            seconds: metrics.worker_s,
        });
        if self.entries.len() >= Self::BATCH {
            store.write(|tx, _| self.flush(tx))?;
        }
        Ok(())
    }

    pub fn flush(&mut self, tx: &dyn tl_db::Transaction) -> Result<()> {
        if !self.entries.is_empty() {
            self.previous = Some(crate::pages::save_record(tx, &tl_db::encode(self)?)?);
            self.entries.clear();
        }
        Ok(())
    }

    pub fn read(tx: &dyn tl_db::Transaction, job: &str, hash: &str) -> Result<Self> {
        let page: Self = crate::pages::load_record(tx, hash)?;
        if page.job != job || !(1..=Self::BATCH).contains(&page.entries.len()) {
            return Err(tl_core::Error::PlanStale);
        }
        Ok(page)
    }
}
