//! Worker assignments, capacity, leases and ordered progress events.
//! Validates supplied values without contacting workers or storage.
#![forbid(unsafe_code)]
mod actor;
pub use actor::SecretGrant;
mod build;
mod peer;
mod receipt;
mod resources;
pub use build::{JobPayload, RustSource};
pub use peer::{PeerGrant, RelayGrant};
pub use resources::Capacity;

pub use peer::{QueryAssignment, QueryTask};

use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Map, Result, Set, invalid};
use tl_graph::{
    ActorId, ActorSpec, InvocationScope, OpKind, OpNode, PersistMode, SlotKey, TargetPort, lineage,
};
use tl_run::{ArtifactId, CostPricing, GitRevision, GitRun, RunId, StoreId};
use tl_work::{
    BucketKey, CheckpointRef, MaskSpec, StageWork, TelemetrySnapshot, UnitKey, UnitReceipt, WorkKind,
    WorkVolume,
};

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WorkerId(pub Hash);

impl std::fmt::Display for WorkerId {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct JobId(pub Hash);

impl std::fmt::Display for JobId {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Heartbeat {
    pub worker: WorkerId,
    pub region: String,
    pub labels: Set<String>,
    pub abi: String,
    pub free: Capacity,
    pub warm_ops: Set<Hash>,
    pub warm_artifacts: Set<ArtifactId>,
    pub peer_addr: String,
    pub can_build_rust: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum JobTask {
    Build { build_key: Hash, abi: String },
    StartActor { id: ActorId, spec: Box<ActorSpec> },
    Execute(Box<Execution>),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobAssignment {
    pub lease: Lease,
    pub git_sha: GitRevision,
    pub resources: Capacity,
    pub task: JobTask,
}

impl JobAssignment {
    /// The coordinator uses its captured revision, never a SHA chosen per job.
    pub fn for_run(source: &GitRun, lease: Lease, resources: Capacity, task: JobTask) -> Result<Self> {
        if source.run_id != lease.run {
            return Err(invalid("lease does not belong to a captured run"));
        }
        let job = Self { git_sha: GitRevision::parse(&source.git_sha)?, lease, resources, task };
        job.validate()?;
        Ok(job)
    }

    /// Check the same structural invariants on assignment and after decoding.
    /// The receiving endpoint must separately verify its live grant and revision.
    pub fn validate(&self) -> Result<()> {
        let lease = &self.lease;
        if lease.authorization.is_empty()
            || lease.store.0.is_empty()
            || lease.run.is_empty()
            || lease.job.0.is_empty()
            || lease.worker.0.is_empty()
        {
            return Err(invalid("incomplete lease identity"));
        }
        match &self.task {
            JobTask::Build { build_key, abi } if build_key.is_empty() || abi.is_empty() => {
                Err(invalid("missing build key or ABI"))
            }
            JobTask::StartActor { id, spec } => actor::declaration(id, &spec.call),
            JobTask::Execute(work) => work.validate(),
            _ => Ok(()),
        }
    }

    /// Check the live lease, delivery order and output scope before publication.
    pub fn accepts(&self, event: &JobEvent, epoch: u64, next_sequence: u64) -> bool {
        if !event.matches(Some(&self.lease), epoch, next_sequence) {
            return false;
        }
        match (&self.task, &event.update) {
            (JobTask::StartActor { id, .. }, JobUpdate::ActorReady { actor, address }) => {
                next_sequence == 0 && id == actor && !address.is_empty()
            }
            (JobTask::StartActor { .. }, JobUpdate::Finished { failed_rows: 0, segments_root: None, .. }) => {
                next_sequence == 1
            }
            (JobTask::StartActor { .. }, JobUpdate::LeaseLost | JobUpdate::Failed(_)) => true,
            (JobTask::StartActor { .. }, _) => false,
            (JobTask::Execute(work), JobUpdate::Committed(receipt)) => {
                work.accepts_receipt(receipt, self.lease.generation)
            }
            (JobTask::Build { build_key, .. }, JobUpdate::Built { build_key: actual, binary }) => {
                build_key == actual && !binary.0.is_empty()
            }
            (JobTask::Execute(work), JobUpdate::Streaming { output, .. }) => work.has_output(output),
            (JobTask::Execute(work), JobUpdate::Checkpoint { bucket, checkpoint }) => {
                work.units.iter().any(|unit| unit.key() == bucket)
                    && checkpoint.matches(&work.operation, self.lease.generation)
            }
            (JobTask::Execute(work), JobUpdate::Persistence(mode)) => match work.operation.persist {
                PersistMode::Disk | PersistMode::Stored => *mode == PersistMode::Stored,
                PersistMode::Auto => {
                    *mode == PersistMode::Stored
                        || (work.auto_pricing.is_some() && *mode == PersistMode::Ephemeral)
                }
                PersistMode::Ephemeral => *mode == PersistMode::Ephemeral,
            },
            (JobTask::Execute(_), JobUpdate::Skipped(_)) => true,
            (
                _,
                JobUpdate::PendingUpload(_)
                | JobUpdate::Finished { .. }
                | JobUpdate::Failed(_)
                | JobUpdate::LeaseLost,
            ) => true,
            _ => false,
        }
    }
}

/// The owner issues a fresh generation for each reassignment. Worker IDs
/// identify machines, never graph nodes. The store epoch fences GC races.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lease {
    pub owner_term: u64,
    pub authorization: Hash,
    pub store: StoreId,
    pub run: RunId,
    pub job: JobId,
    pub worker: WorkerId,
    pub generation: u64,
    pub eviction_epoch: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum JobInput {
    Stored(Vec<ArtifactId>),
    /// Restore exactly one journal. Grants never expose the predecessor table.
    Actor {
        execution: Hash,
    },
    Peer {
        worker: WorkerId,
        stream: Hash,
    },
}

/// Only the assigned operation and units travel to the worker. The complete
/// plan, source map and manifest stay with the owner.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Execution {
    /// Accepted standalone executables keyed by the exact source module.
    pub binaries: Map<String, ArtifactId>,
    pub operation: OpNode,
    /// Shared by every assigned range and output of this execution.
    pub execution: Hash,
    /// Immutable projected input versions for this execution.
    pub dependencies: Hash,
    pub stage: StageWork,
    pub inputs: Map<SlotKey, JobInput>,
    pub units: Set<UnitKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_pricing: Option<CostPricing>,
}

/// The lease must still be active and its full identity must match. Sequence
/// numbers start at zero per lease and advance only after acceptance.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobEvent {
    pub lease: Lease,
    pub sequence: u64,
    pub update: JobUpdate,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum JobUpdate {
    PendingUpload(ArtifactId),
    Skipped(ArtifactId),
    Persistence(PersistMode),
    Committed(UnitReceipt),
    Checkpoint { bucket: BucketKey, checkpoint: CheckpointRef },
    Built { build_key: Hash, binary: ArtifactId },
    ActorReady { actor: ActorId, address: String },
    Streaming { output: TargetPort, stream: Hash },
    Finished { metrics: TelemetrySnapshot, failed_rows: u64, segments_root: Option<Hash> },
    Failed(Error),
    LeaseLost,
}

impl JobEvent {
    /// Pass None after cancellation, expiry or completion. Never infer the
    /// active lease or current epoch from an incoming event.
    pub fn matches(&self, active: Option<&Lease>, epoch: u64, next_sequence: u64) -> bool {
        active == Some(&self.lease) && self.lease.eviction_epoch == epoch && self.sequence == next_sequence
    }
}

impl Execution {
    /// Validate the assignment before admission. Each logical input slot
    /// must have exactly one binding, with no ambient repository or store.
    pub fn validate(&self) -> Result<()> {
        let op = &self.operation;
        let stage = &self.stage;
        let required = RustSource::calls(&op.kind).map(|call| &call.file).collect::<Set<_>>();
        if self.binaries.keys().ne(required)
            || self
                .binaries
                .values()
                .any(|id| id.0.len() != 64 || !id.0.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err(invalid("expected exactly one accepted binary per assigned Rust module"));
        }
        if stage.node_id != op.id
            || stage.lineage_hash != op.id.0
            || lineage(&stage.canonical_op_hash, &op.inputs) != op.id
        {
            return Err(invalid("stage and operation identities disagree"));
        }
        if matches!(&op.kind,OpKind::Sql(spec) if stage.provenance.keys().ne(spec.provenance.keys()))
            || (!stage.provenance.is_empty()
                && !matches!(&op.kind, OpKind::Sql(spec) if spec.volatile && stage.provenance.keys().all(|slot|spec.system_inputs.contains(slot))))
        {
            return Err(invalid("unexpected SQL provenance binding"));
        }
        if self.execution.is_empty() || self.dependencies.is_empty() || self.units.is_empty() {
            return Err(invalid("missing execution, dependency root or assigned units"));
        }
        if self.units.iter().any(|unit| !unit.matches(op)) {
            return Err(invalid("assigned unit does not match invocation scope"));
        }
        if matches!(op.kind, OpKind::Loop { .. }) != matches!(stage.work, WorkKind::Loop)
            || matches!(stage.work, WorkKind::Loop)
                && (!matches!(stage.volume, WorkVolume::Exact { chunks: 1, .. })
                    || !matches!(stage.mask, MaskSpec::None)
                    || self.units.len() != 1
                    || self.units.first().map(UnitKey::key)
                        != Some(
                            tl_core::digest("feedback-unit", [&op.id.0, &op.op_hash, &self.dependencies])
                                .as_str(),
                        ))
        {
            return Err(invalid("expected one closed feedback assignment"));
        }
        self.validate_inputs()?;
        self.validate_auto_pricing()?;
        if let OpKind::Input(tl_graph::InputSpec::External { .. }) = &op.kind {
            // The input version is closed, only its row count is unknown.
            if !matches!(stage.work, WorkKind::Source)
                || !matches!(&stage.volume, WorkVolume::Dynamic { blocked_by } if blocked_by.is_empty())
                || !matches!(stage.mask, MaskSpec::None)
                || !matches!(stage.row_filter, tl_work::RowFilter::All)
                || !stage.checkpoints.is_empty()
                || !op.inputs.is_empty()
                || !op.actors.is_empty()
                || op.outputs.len() != 1
                || !op.outputs.contains_key("")
                || self.units.len() != 1
                || !matches!(self.units.first(), Some(UnitKey::Chunk(hash)) if hash == &self.dependencies)
            {
                return Err(invalid("expected one complete file version"));
            }
            return Ok(());
        }
        if matches!(stage.volume, WorkVolume::Dynamic { .. }) {
            return self.validate_peer();
        }
        if matches!(stage.work, WorkKind::Actor(_) | WorkKind::Dynamic | WorkKind::Blocks(_))
            || matches!(stage.mask, MaskSpec::Pages(_))
            || matches!(stage.work, WorkKind::Selected) && !matches!(stage.mask, MaskSpec::Changes(_))
        {
            return Err(invalid("execution requires a ready stage with assigned units"));
        }
        if let OpKind::Compute { call, .. } = &op.kind {
            let grouped = !matches!(call.scope, InvocationScope::Once | InvocationScope::Row);
            if grouped != matches!(stage.work, WorkKind::Bucketed)
                || grouped
                    && matches!(stage.mask, MaskSpec::None)
                    && (self.units.len() != 1 || !matches!(stage.volume, WorkVolume::Exact { chunks: 1, .. }))
            {
                return Err(invalid("grouped assignment differs from invocation scope or work volume"));
            }
        }
        for (bucket, cp) in &stage.checkpoints {
            if !self.units.iter().any(|unit| unit.key() == bucket) || !cp.matches(op, cp.attempt) {
                return Err(invalid("invalid assigned checkpoint"));
            }
        }
        if let MaskSpec::PushdownSql(actions) = &stage.mask
            && (actions.is_empty()
                || !op.actors.is_empty()
                || actions
                    .iter()
                    .filter_map(tl_work::SliceAction::predicate)
                    .any(|(port, _)| !op.outputs.contains_key(port))
                || match &stage.work {
                    WorkKind::Source => {
                        !op.scalar_once() && !matches!(op.kind, OpKind::Input(tl_graph::InputSpec::Inline(_)))
                    }
                    WorkKind::Bucketed => !op.one_row_scope(),
                    WorkKind::Chunked(c) => c.len() != 1 || op.stream_driver() != Some("row"),
                    _ => true,
                })
        {
            return Err(invalid("predicate selection needs an aligned row assignment"));
        }
        if let MaskSpec::Changes(changes) = &stage.mask {
            let WorkVolume::Exact { chunks, rows_upper_bound } = stage.volume else {
                return Err(invalid("unresolved selection volume"));
            };
            let rows = changes
                .iter()
                .try_fold(0_u64, |sum, c| sum.checked_add(c.rows))
                .ok_or_else(|| invalid("selected row count overflow"))?;
            if rows > rows_upper_bound
                || changes.len() as u64 > chunks
                || matches!(stage.work, WorkKind::Selected)
                    && (rows != rows_upper_bound || changes.len() as u64 != chunks)
            {
                return Err(invalid("sparse selection disagrees with stage volume"));
            }
            let selected: Set<_> = changes.iter().map(|c| &c.unit).collect();
            if selected.is_empty()
                || selected.len() != changes.len()
                || changes.iter().any(|c| c.positions.is_empty())
                || selected.into_iter().ne(self.units.iter())
            {
                return Err(invalid("sparse selection differs from assigned units"));
            }
        }
        if let WorkKind::Chunked(chunks) = &stage.work {
            let expected: Set<_> = chunks.iter().map(|c| UnitKey::Chunk(c.hash.clone())).collect();
            if expected != self.units || chunks.len() != expected.len() {
                return Err(invalid("job units differ from assigned chunks"));
            }
        }
        Ok(())
    }
}

/// Admission and cancellation must remain available while jobs run.
/// The node sends heartbeats and progress independently.
pub trait Dispatch: Send + Sync {
    fn assign(&self, job: JobAssignment) -> impl Future<Output = Result<()>> + Send;
    fn cancel(&self, lease: &Lease) -> impl Future<Output = Result<()>> + Send;
}

/// Feedback from an assigned node to the owner.
pub trait WorkerEvents: Send + Sync {
    fn heartbeat(&self, capabilities: Heartbeat) -> impl Future<Output = Result<()>> + Send;
    fn report(&self, event: JobEvent) -> impl Future<Output = Result<()>> + Send;
}
