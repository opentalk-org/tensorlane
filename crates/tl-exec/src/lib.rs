//! Pure execution transitions and a driver for one borrowed task.
//! The driver receives scoped streams, worker calls, a SQL view and progress reporting.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]

use arrow_array::RecordBatch;
use futures_core::Stream;
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid};
use tl_graph::{
    ActorId, CallSpec, ComputeShape, InputOrder, InvocationScope, OpKind, OpNode, PersistMode, PortId,
    Runtime, Schema, SlotKey, SqlSpec,
};
use tl_run::ArtifactId;
use tl_work::{
    BucketKey, CheckpointRef, Destination, PortReceipt, StageWork, TelemetrySnapshot, UnitKey, UnitReceipt,
};

/// Metadata only. No processes, timers, sockets, batch contents or callbacks.
#[derive(Clone, Debug)]
pub enum InputEvent {
    Ready { unit: UnitKey, rows: u64 },
    Emitted { parent: Hash, prefix: u64, digest: Hash },
    Restored { bucket: BucketKey, checkpoint: CheckpointRef },
    Committed(Box<UnitReceipt>),
    ActorReply { call: u64, outcome: Result<()> },
    Iteration { iteration: u32, stop: bool },
    OutOfMemory { rows: u32 },
    Failed(Error),
    RetryDue,
    Cancel,
    End,
}

impl InputEvent {
    /// Seal one iteration after consuming the complete until result across frames.
    pub fn iteration(
        operation: &OpNode,
        iteration: u32,
        values: impl IntoIterator<Item = Option<bool>>,
    ) -> Result<Self> {
        let OpKind::Loop { stop_cond, max_iters, .. } = &operation.kind else {
            return Err(invalid("expected a loop"));
        };
        if iteration == 0
            || max_iters.is_some_and(|max| iteration > max)
            || (max_iters.is_none() && stop_cond.is_none())
        {
            return Err(invalid("invalid loop iteration or bound"));
        }
        let mut rows = values.into_iter();
        let done = match (stop_cond.is_some(), rows.next(), rows.next()) {
            (true, Some(Some(value)), None) => value,
            (false, None, None) => false,
            _ => return Err(invalid("expected exactly one non-null boolean for an until condition")),
        };
        Ok(Self::Iteration { iteration, stop: done || *max_iters == Some(iteration) })
    }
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
    pub execution: &'a str,
    pub dependencies: &'a str,
    pub attempt: u64,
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

mod feedback;

/// A bound loop body supplies snapshot handles and its evaluated stop column.
/// The first call uses the seeds in the graph. Later calls borrow only the
/// last sealed snapshot. No stop expression means an empty predicate stream.
pub trait LoopBody: Send {
    type Snapshot: Send + Sync;
    type Predicate: Stream<Item = Result<RecordBatch>> + Send;

    fn evaluate(
        &mut self,
        task: Task<'_>,
        iteration: u32,
        previous: Option<&Self::Snapshot>,
    ) -> impl Future<Output = Result<(Self::Snapshot, Self::Predicate)>> + Send;

    /// Seal feedback, stop inputs and actor state together. A retried seal
    /// for the same task and iteration must be idempotent. Protect the
    /// final exports from intermediate checkpoint expiry when stop is true.
    fn seal(
        &mut self,
        task: Task<'_>,
        iteration: u32,
        snapshot: &Self::Snapshot,
        stop: bool,
    ) -> impl Future<Output = Result<()>> + Send;

    fn cancelled(&self) -> bool;
}

/// Advances one assignment without copying its payloads or retaining history.
pub struct LoopDriver<'a, S> {
    task: Task<'a>,
    completed: u32,
    previous: Option<S>,
    finished: bool,
}

impl<'a, S: Send + Sync> LoopDriver<'a, S> {
    pub fn new(task: Task<'a>) -> Result<Self> {
        feedback::start(task)
    }

    /// A failed evaluation or seal leaves the last completed iteration
    /// unchanged. Calling run again retries from that boundary.
    pub async fn run(&mut self, body: &mut impl LoopBody<Snapshot = S>) -> Result<&S> {
        feedback::run(self, body).await
    }
}

pub struct Invocation<'a> {
    pub runtime: Runtime,
    pub shape: ComputeShape,
    pub call: &'a CallSpec,
    /// Empty port for one table, numeric ports for tuples, record names for alternatives.
    pub outputs: &'a Map<PortId, Schema>,
    pub batch: Option<u32>,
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
        let OpKind::Compute { runtime, call, shape } = &operation.kind else {
            return Err(invalid("expected a compute call"));
        };
        if batches.keys().ne(operation.inputs.keys()) {
            return Err(invalid("worker input slots differ from the operation"));
        }
        if actor.is_some_and(|id| !operation.actors.contains(id)) {
            return Err(invalid("actor outside the operation"));
        }
        let batch = operation
            .hints
            .get("batch")
            .map(|width| {
                width.parse::<u32>().ok().filter(|n| *n > 0).ok_or_else(|| invalid("invalid vector width"))
            })
            .transpose()?;
        if call.vectorized() != batch.is_some() {
            return Err(invalid("batch width must match the worker signature"));
        }
        Ok(Self {
            runtime: *runtime,
            shape: *shape,
            call,
            outputs: &operation.outputs,
            batch,
            actor,
            batches,
        })
    }
}

pub struct Emission {
    /// Per-parent batches carry the invocation-relative parent position.
    pub parent: Option<u32>,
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
    pub segments_root: Option<Hash>,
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
            Self::Checkpoint(bucket) => {
                task.units.iter().any(|u| u.key() == bucket)
                    && task
                        .stage
                        .checkpoints
                        .get(bucket)
                        .is_some_and(|cp| cp.matches(task.operation, cp.attempt))
            }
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
    ) -> impl Future<Output = Result<PortReceipt>> + Send;
}

/// One assignment. The supplied view operation sees only ordered input
/// streams and a compiled SELECT. Only the host holds the SQL engine.
pub trait Driver: Streams {
    fn execute<B>(
        &self,
        task: Task<'_>,
        view: impl Fn(&SqlSpec, Vec<(Schema, Self::Input)>) -> Result<B> + Send + Sync,
        worker: &mut impl WorkerCall,
        progress: &mut impl Progress,
    ) -> impl Future<Output = Result<Report>> + Send
    where
        B: Stream<Item = Result<RecordBatch>> + Send;
}

/// Keys are digests of the ordered typed key fields. Row IDs are stable
/// source identities, never indices into a physical worker batch.
#[derive(Clone, Copy, Debug)]
pub enum InvocationId<'a> {
    Once,
    Row(&'a str),
    Group(&'a str),
    Window { group: Option<&'a str>, index: u64 },
    Rank(u32),
}

impl InvocationId<'_> {
    fn identity(self, scope: InvocationScope) -> Result<Hash> {
        use InvocationScope as Scope;
        Ok(match (self, scope) {
            (Self::Once, Scope::Once | Scope::Global) => digest("singleton", [""]),
            (Self::Row(row), Scope::Row) => digest("parent", [row]),
            (Self::Group(group), Scope::Keyed { .. }) => digest("group", [group]),
            (Self::Window { group, index }, Scope::Window { keys, count })
                if group.is_some() == (keys > 0) =>
            {
                digest("window", [group.unwrap_or_default().into(), count.to_string(), index.to_string()])
            }
            (Self::Rank(rank), Scope::Ranks { count, .. }) if rank < count => {
                digest("round-robin-v1", [count.to_string(), rank.to_string()])
            }
            _ => return Err(invalid("identity outside invocation scope")),
        })
    }
}

impl Task<'_> {
    /// Compute CheckpointRef::input_digest for one invocation. The driver
    /// provides ordered, projected digests for this scope only, including
    /// empty collections and the exact versions of shared inputs consumed.
    pub fn input_digest(
        self,
        id: InvocationId<'_>,
        versions: &Map<SlotKey, Hash>,
        ready_order: Option<&Hash>,
    ) -> Result<Hash> {
        let OpKind::Compute { call, .. } = &self.operation.kind else {
            return Err(invalid("expected a compute operation"));
        };
        if self.operation.inputs.keys().ne(versions.keys()) {
            return Err(invalid("missing or unexpected invocation dependency"));
        }
        if (call.order == InputOrder::Ready) != ready_order.is_some() {
            return Err(invalid("ready delivery requires a recorded order"));
        }
        let identity = id.identity(call.scope)?;
        let parts = [&self.stage.canonical_op_hash, &identity]
            .into_iter()
            .chain(ready_order)
            .chain(versions.iter().flat_map(|(slot, version)| [slot, version]));
        Ok(digest("invocation-input", parts))
    }
}
