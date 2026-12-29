//! What the host supplies to a running task.
use crate::{
    CheckedOutput, Destination, Invocation, IteratorPositions, PortReceipt, Read, UnitRef, ValueIndex,
};
use arrow_array::RecordBatch;
use futures_core::{Stream, future::BoxFuture, stream::BoxStream};
use std::{sync::Arc, time::Duration};
use tl_core::{Hash, Result, invalid};
use tl_graph::PortId;

pub struct Emission {
    /// Set only by the invocation checker on the first frame of a keyed scope.
    pub group: Option<Hash>,
    /// Per-parent batches carry the relative position from workers, absolute position to the sink.
    pub parent: Option<u64>,
    pub port: Option<PortId>,
    pub batch: RecordBatch,
}

pub trait Output: Send {
    /// Count restored rows separately from fresh worker emissions.
    fn reused(&mut self, _rows: u64) {}
    /// Set only after validating the worker's terminal consumption report.
    fn consumed(&mut self) -> Option<&mut Option<IteratorPositions>> {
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

/// Runs user code. Apply backpressure at each emission. Cancellation is
/// explicit, with no silent default.
pub trait WorkerCall: Send {
    /// Non-IPC time of the last successful call and whether it ran on
    /// another machine. Consume each measurement at most once.
    fn compute_sample(&mut self) -> Option<(u64, bool)> {
        None
    }
    /// Independent processes admitted to the same task.
    fn parallelism(&self) -> usize {
        1
    }
    /// A call that runs out of memory asks `CheckedOutput::divide` whether
    /// to end with an error at once or to retry the same rows itself.
    /// Deliver each vector before the next one starts: when a call fails, its
    /// first undelivered vector is the one that failed. A call that names
    /// failed rows in `Output::missing` must then end with `Error::Call`.
    fn call(
        &mut self,
        input: Invocation<'_>,
        output: &mut CheckedOutput<'_, impl Output>,
    ) -> impl Future<Output = Result<()>> + Send;
    fn cancelled(&self) -> bool;
    /// End a complete task. Validate the worker exit before publication
    /// and return an ordered state journal only for an actor.
    fn close(&mut self) -> impl Future<Output = Result<Option<Vec<u8>>>> + Send;
}

/// A task-local spool. Drop releases any unread projections.
pub trait Lag: Send {
    fn push(&mut self, slot: usize, page: RecordBatch) -> BoxFuture<'_, Result<()>>;
    fn pop(&mut self, slot: usize) -> BoxFuture<'_, Result<Option<RecordBatch>>>;
    fn discard(&mut self, slot: usize);
}

/// Joins the pages of one input into one page. Blocks can keep the same
/// values in different layouts, which only the host can reconcile.
pub type Join = Arc<dyn Fn(&[RecordBatch]) -> Result<RecordBatch> + Send + Sync>;

/// The host binds stored tables and peer streams to the task. Drivers cannot
/// open arbitrary artifacts or choose a store.
pub trait Streams: Sync {
    type Input: Stream<Item = Result<RecordBatch>> + Send + 'static;

    /// Asked for before a task knows whether it must spill. An error counts
    /// only at the first spill, and opening should cost nothing before it.
    fn spool(&self, _domains: usize) -> Result<Box<dyn Lag>> {
        Err(invalid("host cannot retain partitioned iterator inputs"))
    }
    fn value_index(&self) -> Option<&dyn ValueIndex> {
        None
    }
    fn join(&self) -> Option<Join> {
        None
    }
    /// Monotonic time since a fixed origin. Automatic value reuse compares
    /// the time spent probing with the compute that it saved.
    fn clock(&self) -> Duration;
    fn input(&self, read: Read<'_>) -> impl Future<Output = Result<Self::Input>> + Send;
    /// Return the sealed delivery sequence for a closed collection.
    /// A canonical domain does not allocate a permutation.
    fn delivery_order(&self, unit: &UnitRef, domain: &str, rows: usize) -> Result<Option<Vec<u32>>>;
    /// Store the rows declared inline in the operation. No payload or
    /// alternate schema is accepted.
    fn literal(&self, destination: Destination) -> impl Future<Output = Result<PortReceipt>> + Send;
}

/// An argument of an actor method whose values arrive while the method runs, and the reader of what it yields
/// meanwhile. All values are JSON.
pub struct Feed {
    /// Name of the parameter.
    pub field: String,
    /// An error ends the call, which then has no effect on the actor, and is the error of the call.
    pub values: BoxStream<'static, Result<Vec<u8>>>,
    /// Takes one yielded value. The actor waits for a slow reader, and an error ends the call as above.
    pub yields: Box<dyn FnMut(Vec<u8>) -> BoxFuture<'static, Result<()>> + Send>,
}
