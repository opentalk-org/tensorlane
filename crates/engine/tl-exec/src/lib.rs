//! Pure execution of one assigned task: compute shapes, retries and value reuse.
//! The host supplies input streams, worker calls, output sinks and the clock.
//! Nothing here opens a file, a socket, a process or a timer.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]

mod attempt;
mod batch;
mod cursors;
mod driver;
mod groups;
mod host;
mod invocation;
mod projection;
mod receipt;
mod relational;
mod task;
mod unit;
mod values;

pub use attempt::{Action, Attempts, InputEvent};
pub use batch::worker_fields;
pub use cursors::Cursors;
pub use driver::{RetryPredicate, execute, literal, retry_rows};
pub use groups::replay::{Earlier, EarlierPort, replay_groups};
pub use host::{Emission, Feed, Join, Lag, Output, Streams, WorkerCall};
pub use invocation::{CheckedOutput, Invocation, Replica};
pub use receipt::{Destination, PortReceipt, UnitReceipt};
pub use relational::relational;
pub use task::{InvocationId, Read, Task};
pub use unit::{AssignedUnit, BucketKey, CheckpointRef, Cursor, IteratorPositions, UnitRef};
pub use values::index::{ValueEntry, ValueIndex, ValueKey};
