//! Pure execution transitions and a driver for one borrowed task.
//! The driver receives scoped streams, worker calls, a SQL view and progress reporting.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]

use arrow_array::RecordBatch;
use futures_core::Stream;
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid};
use tl_graph::{InputOrder, InvocationScope, OpKind, OpNode, PersistMode, PortId, Schema, SlotKey, SqlSpec};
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

mod attempt;
pub use attempt::Attempts;
mod batch;
mod cursors;
mod driver;
mod groups;
pub use groups::replay::{Earlier, EarlierPort, replay_groups};
mod values;
pub use cursors::Cursors;
pub use values::index::{ValueEntry, ValueIndex, ValueKey};
mod projection;
use projection::Projection;
mod relational;
pub use relational::relational;
mod until;
pub use batch::worker_fields;
pub use driver::{RetryPredicate, execute, literal, retry_rows};

mod invocation;
mod order;
pub use invocation::{CheckedOutput, Invocation, Replica};

pub struct Emission {
    /// Set only by the invocation checker on the first frame of a keyed scope.
    pub group: Option<tl_core::Hash>,
    /// Per-parent batches carry the relative position from workers, absolute position to the sink.
    pub parent: Option<u64>,
    pub port: Option<PortId>,
    pub batch: RecordBatch,
}

pub trait Output: Send {
    /// Count restored rows separately from fresh worker emissions.
    fn reused(&mut self, _rows: u64) {}
    /// Set only after validating the worker's terminal consumption report.
    fn consumed(&mut self) -> Option<&mut Option<tl_work::IteratorPositions>> {
        None
    }
    /// A sparse terminal is accepted only by a recovery-aware map sink.
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        None
    }
    /// Whether the successes of a failed call are still kept after `bytes` more
    /// output. Past its capacity the sink keeps none and the call fails whole.
    fn retains(&mut self, _bytes: usize) -> bool {
        false
    }
    /// A tagged map result can be delivered before lower ordinals only if
    /// the sink restores canonical output and records the actual order.
    fn completion_order(&self) -> bool {
        false
    }
    fn emit(&mut self, item: Emission) -> impl Future<Output = Result<()>> + Send;
    /// Brackets emissions split from one joined worker frame (unchanged).
    fn burst(&mut self, _open: bool) -> impl Future<Output = Result<()>> + Send {
        std::future::ready(Ok(()))
    }
}

/// Implemented by the node. Apply backpressure at each emission. Cancellation
/// and actor recovery are explicit, with no silent defaults.
pub trait WorkerCall: Send {
    /// Non-IPC time of the last successful call and whether it ran on
    /// a joined node. Consume each measurement at most once.
    fn compute_sample(&mut self) -> Option<(u64, bool)> {
        None
    }
    /// Independent processes admitted to the same assignment.
    fn parallelism(&self) -> usize {
        1
    }
    fn call(
        &mut self,
        input: Invocation<'_>,
        output: &mut CheckedOutput<'_, impl Output>,
    ) -> impl Future<Output = Result<()>> + Send;
    fn cancelled(&self) -> bool;
    /// End a complete assignment. Validate the worker exit before publication
    /// and return an ordered state journal only for an actor.
    fn close(&mut self) -> impl Future<Output = Result<Option<Vec<u8>>>> + Send;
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

/// A lease-local spool. Drop releases any unread projections.
pub trait Lag: Send {
    fn push(&mut self, slot: usize, page: RecordBatch) -> futures_util::future::BoxFuture<'_, Result<()>>;
    fn pop(&mut self, slot: usize) -> futures_util::future::BoxFuture<'_, Result<Option<RecordBatch>>>;
    fn discard(&mut self, slot: usize);
}

/// Joins the pages of one input into one page. Blocks can keep the same
/// values in different layouts, which only the host can reconcile.
pub type Join = std::sync::Arc<dyn Fn(&[RecordBatch]) -> Result<RecordBatch> + Send + Sync>;

/// The host binds stored artifacts and peer streams to the assignment.
/// Drivers cannot open arbitrary artifacts or choose a store.
pub trait Streams: Sync {
    fn spool(&self, _domains: usize) -> Result<Box<dyn Lag>> {
        Err(invalid("host cannot retain partitioned iterator inputs"))
    }
    fn value_index(&self) -> Option<&dyn ValueIndex> {
        None
    }
    fn join(&self) -> Option<Join> {
        None
    }
    type Input: Stream<Item = Result<RecordBatch>> + Send + 'static;
    fn input(&self, read: Read<'_>) -> impl Future<Output = Result<Self::Input>> + Send;
    /// Return the sealed delivery sequence for a closed collection.
    /// A canonical domain does not allocate a permutation.
    fn delivery_order(&self, unit: &UnitKey, domain: &str, rows: usize) -> Result<Option<Vec<u32>>>;
    /// Materialize a grant-owned literal. No payload or alternate schema is accepted.
    fn literal(&self, destination: Destination) -> impl Future<Output = Result<PortReceipt>> + Send;
    fn persist(
        &self,
        destination: Destination,
        batches: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> impl Future<Output = Result<PortReceipt>> + Send;
}

/// One assignment. The supplied view operation sees only ordered input
/// streams and a compiled SELECT. Only the host holds the SQL engine.
/// Poll the session request only when invoking user code.
pub trait Driver: Streams {
    fn execute<B, W: WorkerCall>(
        &self,
        task: Task<'_>,
        view: impl Fn(&SqlSpec, Vec<(Schema, Self::Input)>) -> Result<B> + Send + Sync,
        worker: impl Future<Output = Result<W>> + Send,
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
