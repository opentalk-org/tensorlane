//! Pure scheduler and worker messages. No sockets, process handles or storage access.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Map, Result, Set, invalid};
use tl_graph::{ActorId, ActorSpec, OpNode, PersistMode, SlotKey, TargetPort, lineage};
use tl_run::{ArtifactId, GitRevision, GitRun, RunId, StoreId};
use tl_work::{BucketKey, CheckpointRef, StageWork, TelemetrySnapshot, UnitKey, WorkKind, WorkVolume};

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
        if source.run_id.is_empty() || source.run_id != lease.run {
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
                work.has_output(&receipt.output) && work.units.contains(&receipt.unit)
            }
            (JobTask::Build { build_key, .. }, JobUpdate::Built { build_key: actual, .. }) => {
                build_key == actual
            }
            (JobTask::Execute(work), JobUpdate::Streaming { output, .. }) => work.has_output(output),
            (
                JobTask::Execute(_),
                JobUpdate::Persistence(_) | JobUpdate::Skipped(_) | JobUpdate::Checkpoint { .. },
            ) => true,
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
    pub stage: StageWork,
    pub inputs: Map<SlotKey, JobInput>,
    pub units: Set<UnitKey>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnitReceipt {
    pub output: TargetPort,
    pub unit: UnitKey,
    pub artifact: ArtifactId,
    pub rows: u64,
    pub blob_refs: Set<ArtifactId>,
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
    Finished { metrics: TelemetrySnapshot, failed_rows: u64, segments: Vec<ArtifactId> },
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
        if self.inputs.keys().ne(op.inputs.keys()) {
            return Err(invalid("job input slots differ from the operation"));
        }
        if matches!(stage.work, WorkKind::Actor(_) | WorkKind::Dynamic)
            || matches!(stage.volume, WorkVolume::Dynamic { .. })
        {
            return Err(invalid("execution requires a ready non-actor stage"));
        }
        if let WorkKind::Chunked(chunks) = &stage.work {
            let expected: Set<_> = chunks.iter().map(|c| UnitKey::Chunk(c.hash.clone())).collect();
            if expected != self.units {
                return Err(invalid("job units differ from assigned chunks"));
            }
        }
        Ok(())
    }
}
