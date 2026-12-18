//! Worker assignments, capacity, leases and ordered progress events.
//! Validates supplied values without contacting workers or storage.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Map, Result, Set, invalid};
use tl_graph::{ActorId, ActorSpec, OpNode, PersistMode, SlotKey, TargetPort, lineage};
use tl_run::{ArtifactId, GitRevision, GitRun, RunId, StoreId};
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

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Capacity {
    pub cpu_millis: u32,
    pub gpus: u32,
    pub ram_bytes: u64,
    pub disk_bytes: u64,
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
        if source.run_id.is_empty() || source.run_id != lease.run || lease.authorization.is_empty() {
            return Err(invalid("lease does not belong to a captured run"));
        }
        if let JobTask::Execute(work) = &task {
            work.validate()?;
        }
        Ok(Self { git_sha: GitRevision::parse(&source.git_sha)?, lease, resources, task })
    }

    /// Check the live lease, delivery order and output scope before publication.
    pub fn accepts(&self, event: &JobEvent, epoch: u64, next_sequence: u64) -> bool {
        if !event.matches(Some(&self.lease), epoch, next_sequence) {
            return false;
        }
        match (&self.task, &event.update) {
            (JobTask::Execute(work), JobUpdate::Committed(receipt)) => {
                work.accepts_receipt(receipt, self.lease.generation)
            }
            (JobTask::Build { build_key, .. }, JobUpdate::Built { build_key: actual, .. }) => {
                build_key == actual
            }
            (JobTask::Execute(work), JobUpdate::Streaming { output, .. }) => work.has_output(output),
            (JobTask::Execute(work), JobUpdate::Checkpoint { bucket, checkpoint }) => {
                work.units.iter().any(|unit| unit.key() == bucket)
                    && checkpoint.matches(&work.operation, self.lease.generation)
            }
            (JobTask::Execute(work), JobUpdate::Persistence(mode)) => {
                // A worker cannot waive a durable requirement. The owner must
                // authorize any drop before dispatch. Unresolved auto defaults to stored.
                match work.operation.persist {
                    PersistMode::Stored | PersistMode::Auto => *mode == PersistMode::Stored,
                    PersistMode::Ephemeral => *mode == PersistMode::Ephemeral,
                }
            }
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
    Peer { worker: WorkerId, stream: Hash },
}

/// Only the assigned operation and units travel to the worker. The complete
/// plan, source map and manifest stay with the owner.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Execution {
    pub operation: OpNode,
    /// Shared by every assigned range and output of this execution.
    pub execution: Hash,
    /// Immutable projected input versions for this execution.
    pub dependencies: Hash,
    pub stage: StageWork,
    pub inputs: Map<SlotKey, JobInput>,
    pub units: Set<UnitKey>,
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
    fn accepts_receipt(&self, receipt: &UnitReceipt, attempt: u64) -> bool {
        if self.execution != receipt.execution
            || self.dependencies != receipt.dependencies
            || !self.units.contains(&receipt.unit)
            || !receipt.matches(&self.operation, attempt)
        {
            return false;
        }
        let count = match (&self.stage.mask, &self.stage.work, &receipt.unit) {
            (MaskSpec::Changes(units), _, key) => units.iter().find(|u| &u.unit == key).map(|u| u.rows),
            (_, WorkKind::Chunked(chunks), UnitKey::Chunk(key)) => {
                chunks.iter().find(|c| &c.hash == key).map(|c| c.rows)
            }
            _ => None,
        };
        let tl_graph::OpKind::Compute { call, .. } = &self.operation.kind else { return true };
        let scopes = receipt.coverage.scopes;
        call.scope != tl_graph::InvocationScope::Row || count == Some(scopes)
    }

    pub fn has_output(&self, target: &TargetPort) -> bool {
        target.node == self.stage.node_id
            && target.port.as_deref() != Some("")
            && self.operation.outputs.contains_key(target.port.as_deref().unwrap_or_default())
    }

    /// Validate the assignment before admission. Each logical input slot
    /// must have exactly one binding, with no ambient repository or store.
    pub fn validate(&self) -> Result<()> {
        let op = &self.operation;
        let stage = &self.stage;
        if stage.node_id != op.id
            || stage.lineage_hash != op.id.0
            || lineage(&stage.canonical_op_hash, &op.inputs) != op.id
        {
            return Err(invalid("stage and operation identities disagree"));
        }
        if self.execution.is_empty() || self.dependencies.is_empty() || self.units.is_empty() {
            return Err(invalid("missing execution, dependency root or assigned units"));
        }
        if self.units.iter().any(|unit| !unit.matches(op)) {
            return Err(invalid("assigned unit does not match invocation scope"));
        }
        if self.inputs.keys().ne(op.inputs.keys()) {
            return Err(invalid("job input slots differ from the operation"));
        }
        if matches!(stage.work, WorkKind::Actor(_) | WorkKind::Dynamic | WorkKind::Blocks(_))
            || matches!(stage.volume, WorkVolume::Dynamic { .. })
            || matches!(stage.mask, MaskSpec::Pages(_))
            || matches!(stage.work, WorkKind::Selected) && !matches!(stage.mask, MaskSpec::Changes(_))
        {
            return Err(invalid("execution requires a ready stage with assigned units"));
        }
        for (bucket, cp) in &stage.checkpoints {
            if !self.units.iter().any(|unit| unit.key() == bucket) || !cp.matches(op, cp.attempt) {
                return Err(invalid("invalid assigned checkpoint"));
            }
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
