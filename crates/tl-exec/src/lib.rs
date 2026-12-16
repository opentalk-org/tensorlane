//! Pure shape transitions and the narrow capabilities of the execution driver.
#![forbid(unsafe_code)]
use tl_core::{Error, Hash, Map, Result, invalid};
use tl_graph::{ActorId, CallSpec, OpKind, OpNode, PortId, Runtime, SlotKey};
use tl_job::{Execution, JobUpdate};
use tl_run::ArtifactId;
use tl_sql::Engine;
use tl_store::{ArtifactReader, ArtifactWriter, Batches, RecordBatch};
use tl_work::{BucketKey, CheckpointRef, UnitKey};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delta {
    Insert,
    Retract,
}

/// Metadata only. No processes, timers, sockets, batch contents or callbacks.
#[derive(Clone, Debug)]
pub enum InputEvent {
    Ready { unit: UnitKey, rows: u64, change: Delta },
    Emitted { parent: Hash, prefix: u64, digest: Hash },
    Restored { bucket: BucketKey, checkpoint: CheckpointRef },
    Committed { unit: UnitKey, artifact: ArtifactId },
    ActorReply { call: u64, outcome: Result<()> },
    Iteration { iteration: u32, stop: bool },
    OutOfMemory { rows: u32 },
    Failed(Error),
    RetryDue,
    Cancel,
    End,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Read(UnitKey),
    Invoke { rows: u32 },
    Resume { parent: Hash, prefix: u64 },
    Persist(UnitKey),
    Checkpoint(BucketKey),
    Iterate(u32),
    RetryAfterMs(u64),
    AwaitInput,
    Finish,
    Fail(Error),
}

/// A state machine consumes one fact at a time. Equal state and event give
/// equal actions. Reject divergent replay prefixes, preserve row order and
/// emit deadlines as durations. The driver supplies elapsed-time events.
pub trait Machine: Sized {
    fn start(execution: &Execution) -> Result<Self>;
    fn step(&mut self, event: InputEvent) -> Result<Vec<Action>>;
}

pub struct Invocation<'a> {
    pub runtime: Runtime,
    pub call: &'a CallSpec,
    pub actor: Option<&'a ActorId>,
    pub batches: Map<SlotKey, RecordBatch>,
}

impl<'a> Invocation<'a> {
    /// Bind one call without giving a subprocess access to the full execution.
    pub fn bind(
        operation: &'a OpNode,
        actor: Option<&'a ActorId>,
        batches: Map<SlotKey, RecordBatch>,
    ) -> Result<Self> {
        let OpKind::Compute { runtime, call, .. } = &operation.kind else {
            return Err(invalid("expected a compute call"));
        };
        if batches.keys().ne(operation.inputs.keys()) {
            return Err(invalid("worker input slots differ from the operation"));
        }
        if actor.is_some_and(|id| !operation.actors.contains(id)) {
            return Err(invalid("actor outside the operation"));
        }
        Ok(Self { runtime: *runtime, call, actor, batches })
    }
}

pub struct Emission {
    pub port: Option<PortId>,
    pub batch: RecordBatch,
}

pub trait Output: Send {
    fn emit(&mut self, item: Emission) -> impl Future<Output = Result<()>> + Send;
}

/// Implemented by the node. Apply backpressure at each emission. Cancellation
/// and actor recovery are explicit, with no silent defaults.
pub trait WorkerCall: Send {
    fn call(
        &mut self,
        input: Invocation<'_>,
        output: &mut impl Output,
    ) -> impl Future<Output = Result<()>> + Send;
    fn cancelled(&self) -> bool;
    fn actor_log(&self) -> &Map<BucketKey, CheckpointRef>;
}

pub trait Progress: Send {
    fn report(&mut self, update: JobUpdate) -> impl Future<Output = Result<()>> + Send;
}

/// A lease-scoped binding for temporary data. The node owns peer connections.
pub trait Streams: Sync {
    type Input: Batches;
    fn input(&self, slot: &SlotKey) -> impl Future<Output = Result<Self::Input>> + Send;
    fn emit(&self, item: Emission) -> impl Future<Output = Result<()>> + Send;
}

/// The node owns OS resources, transport, batching capacity and the lease.
/// The driver sees only one assignment and the capabilities needed to execute it.
pub trait Driver: Streams {
    fn execute(
        &self,
        execution: Execution,
        reader: &impl ArtifactReader,
        writer: &impl ArtifactWriter,
        sql: &impl Engine,
        worker: &mut impl WorkerCall,
        progress: &mut impl Progress,
    ) -> impl Future<Output = Result<()>> + Send;
}
