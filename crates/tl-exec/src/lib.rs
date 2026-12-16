//! Pure shape transitions and the narrow capabilities of the execution driver.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use arrow_array::RecordBatch;
use futures_core::Stream;
use tl_core::{Error, Hash, Map, Result, Set, invalid};
use tl_graph::{ActorId, CallSpec, OpKind, OpNode, PersistMode, PortId, Runtime, SlotKey, SqlSpec};
use tl_run::ArtifactId;
use tl_work::{BucketKey, CheckpointRef, Destination, StageWork, TelemetrySnapshot, UnitKey, UnitReceipt};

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

/// Borrow just the executable part of a validated assignment. Input locations,
/// worker identity and lease management stay with the host.
#[derive(Clone, Copy)]
pub struct Task<'a> {
    pub operation: &'a OpNode,
    pub stage: &'a StageWork,
    pub units: &'a Set<UnitKey>,
}

/// A state machine consumes one fact at a time. Equal state and event give
/// equal actions. Reject divergent replay prefixes, preserve row order and
/// emit deadlines as durations. The driver supplies elapsed-time events.
pub trait Machine: Sized {
    fn start(task: Task<'_>) -> Result<Self>;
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

/// The host attaches lease and sequence information. Stream announcements
/// and pending uploads belong to the stream provider.
pub trait Progress: Send {
    fn committed(&mut self, receipt: UnitReceipt) -> impl Future<Output = Result<()>> + Send;
    fn skipped(&mut self, artifact: ArtifactId) -> impl Future<Output = Result<()>> + Send;
    fn persistence(&mut self, mode: PersistMode) -> impl Future<Output = Result<()>> + Send;
    fn checkpoint(
        &mut self,
        bucket: BucketKey,
        checkpoint: CheckpointRef,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub struct Report {
    pub metrics: TelemetrySnapshot,
    pub failed_rows: u64,
    pub segments: Vec<ArtifactId>,
}

/// Reads name a unit of an assigned slot or a saved checkpoint bucket.
/// The host validates each request against the execution bound to this stream.
#[derive(Clone, Copy, Debug)]
pub enum Read<'a> {
    Unit { slot: &'a SlotKey, unit: &'a UnitKey },
    Checkpoint(&'a BucketKey),
}

impl Read<'_> {
    pub fn validate(self, task: Task<'_>) -> Result<()> {
        let assigned = match self {
            Self::Unit { slot, unit } => {
                task.operation.inputs.contains_key(slot) && task.units.contains(unit)
            }
            Self::Checkpoint(bucket) => task.stage.checkpoints.contains_key(bucket),
        };
        if !assigned {
            return Err(invalid("read outside assigned inputs or checkpoints"));
        }
        Ok(())
    }
}

/// The host binds stored artifacts and peer streams to the assignment.
/// Drivers cannot open arbitrary artifacts or choose a store.
pub trait Streams: Sync {
    type Input: Stream<Item = Result<RecordBatch>> + Send + 'static;
    fn input(&self, read: Read<'_>) -> impl Future<Output = Result<Self::Input>> + Send;
    fn emit(&self, item: Emission) -> impl Future<Output = Result<()>> + Send;
    fn persist(
        &self,
        destination: Destination,
        batches: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> impl Future<Output = Result<UnitReceipt>> + Send;
}

/// One assignment. The supplied view operation sees only ordered input
/// streams and a compiled SELECT. Only the host holds the SQL engine.
pub trait Driver: Streams {
    fn execute<B>(
        &self,
        task: Task<'_>,
        view: impl Fn(&SqlSpec, Vec<Self::Input>) -> B + Send + Sync,
        worker: &mut impl WorkerCall,
        progress: &mut impl Progress,
    ) -> impl Future<Output = Result<Report>> + Send
    where
        B: Stream<Item = Result<RecordBatch>> + Send;
}
